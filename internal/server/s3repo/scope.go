//go:build linux

package s3repo

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/objectstore"
	"github.com/pbs-plus/pbs-plus/internal/validate"
)

const (
	DefaultRotationGrace = 24 * time.Hour
	MaximumRotationGrace = 7 * 24 * time.Hour

	bucketPrefix = "db-"
	ownerRealm   = "@pbs-plus"
)

var (
	databaseRe    = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,58}$`)
	environmentRe = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,31}$`)
	authIDRe      = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._@!=-]{0,199}$`)

	ErrRepositoryNotFound       = errors.New("no such repository")
	ErrScopeNotFound            = errors.New("no such scope")
	ErrScopeConflict            = errors.New("scope already exists in another environment")
	ErrEnvironmentDenied        = errors.New("provisioner is not bound to this environment")
	ErrObjectNotFound           = errors.New("no such object")
	ErrEnvironmentNotConfigured = errors.New("environment is not configured on this repository")
	ErrPublicURLRequired        = errors.New("repository needs public-url to issue reachable restore urls")
	ErrScopeArchived            = errors.New("backup scope is archived")
	ErrInvalidInput             = errors.New("invalid input")
)

// Scope is one database's backup scope: a dedicated bucket backed by one PBS group, and the workload keys for it.
type Scope struct {
	Database    string      `json:"database"`
	Environment string      `json:"environment"`
	Bucket      string      `json:"bucket"`
	AccessKey   string      `json:"access_key"`
	Previous    *RotatedKey `json:"previous,omitempty"`
	Permissions Permissions `json:"permissions"`
	CreatedAt   int64       `json:"created_at"`
	RotatedAt   int64       `json:"rotated_at,omitempty"`
	ArchivedAt  int64       `json:"archived_at,omitempty"`
}

// RotatedKey is a superseded workload key that stays valid until RetireAt so the workload can pick up its replacement.
type RotatedKey struct {
	AccessKey string `json:"access_key"`
	RetireAt  int64  `json:"retire_at"`
}

// Permissions is what a scope's workload key may do inside its own bucket.
type Permissions struct {
	Read   bool `json:"read"`
	Write  bool `json:"write"`
	Delete bool `json:"delete"`
}

func (p Permissions) any() bool { return p.Read || p.Write || p.Delete }

// Provisioner binds a PBS API token identity (the token id before the colon) to the environments it may provision.
type Provisioner struct {
	AuthID       string   `json:"auth_id"`
	Environments []string `json:"environments,omitempty"`
	CreatedAt    int64    `json:"created_at"`
}

// Environment pins the storage every scope in that environment lands in; the console never chooses a datastore.
type Environment struct {
	Name       string `json:"name"`
	Datastore  string `json:"datastore"`
	Namespace  string `json:"namespace,omitempty"`
	BackupType string `json:"backup_type,omitempty"`
}

func (e Environment) backupType() string {
	if e.BackupType == "" {
		return "host"
	}
	return e.BackupType
}

// ScopeRequest is what the console submits to provision a database: storage comes from the environment.
type ScopeRequest struct {
	Database    string
	Environment string
	Permissions Permissions
}

// ScopeBucketName is the bucket a database's scope owns.
func ScopeBucketName(database string) string { return bucketPrefix + database }

// ScopeOwner is the PBS backup group owner for a database; it never changes across key rotations.
func ScopeOwner(database string) string { return database + ownerRealm }

// ScopeAllowed reports whether the token identity authID may provision environment in r.
func (r Repository) ScopeAllowed(authID, environment string) bool {
	for _, p := range r.Provisioners {
		if p.AuthID != authID {
			continue
		}
		return len(p.Environments) == 0 || slices.Contains(p.Environments, environment)
	}
	return false
}

// ProvisionerBound reports whether the token identity authID has any binding in r.
func (r Repository) ProvisionerBound(authID string) bool {
	return slices.ContainsFunc(r.Provisioners, func(p Provisioner) bool { return p.AuthID == authID })
}

func (r Repository) scope(database string) (int, Scope, bool) {
	for i, s := range r.Scopes {
		if s.Database == database {
			return i, s, true
		}
	}
	return 0, Scope{}, false
}

func (r Repository) environment(name string) (Environment, bool) {
	for _, e := range r.Environments {
		if e.Name == name {
			return e, true
		}
	}
	return Environment{}, false
}

func ScopeKeyGrants(scope Scope) []objectstore.Grant {
	return []objectstore.Grant{{Bucket: scope.Bucket, Read: scope.Permissions.Read, Write: scope.Permissions.Write, Delete: scope.Permissions.Delete}}
}

func validateScopes(r Repository) error {
	ownedKeys := make(map[string]struct{}, len(r.Scopes)*2)
	for _, s := range r.Scopes {
		if !databaseRe.MatchString(s.Database) {
			return fmt.Errorf("scope database %q: lowercase alphanumerics and dashes, max 59 chars", s.Database)
		}
		if !environmentRe.MatchString(s.Environment) {
			return fmt.Errorf("scope %s: invalid environment %q", s.Database, s.Environment)
		}
		if s.Bucket != ScopeBucketName(s.Database) {
			return fmt.Errorf("scope %s: bucket must be %q", s.Database, ScopeBucketName(s.Database))
		}
		if !s.Permissions.any() {
			return fmt.Errorf("scope %s: permissions must include read, write or delete", s.Database)
		}
		if !slices.ContainsFunc(r.Config.Buckets, func(b objectstore.Bucket) bool { return b.Name == s.Bucket }) {
			return fmt.Errorf("scope %s: bucket %q is not configured", s.Database, s.Bucket)
		}
		if s.ArchivedAt != 0 {
			if s.AccessKey != "" || s.Previous != nil {
				return fmt.Errorf("archived scope %s cannot have workload keys", s.Database)
			}
			continue
		}
		keys := []string{s.AccessKey}
		if s.Previous != nil {
			if s.Previous.AccessKey == s.AccessKey {
				return fmt.Errorf("scope %s: previous key equals the current key", s.Database)
			}
			keys = append(keys, s.Previous.AccessKey)
		}
		for _, key := range keys {
			matches := slices.Collect(func(yield func(objectstore.Credential) bool) {
				for _, c := range r.Config.Credentials {
					if c.AccessKey == key && !yield(c) {
						return
					}
				}
			})
			if len(matches) != 1 {
				return fmt.Errorf("scope %s: key %q must be configured exactly once", s.Database, key)
			}
			if err := validateScopeCredential(s, matches[0]); err != nil {
				return err
			}
			ownedKeys[key] = struct{}{}
		}
	}
	for _, c := range r.Config.Credentials {
		if database, ok := strings.CutSuffix(c.AuthID, ownerRealm); ok && databaseRe.MatchString(database) {
			if _, owned := ownedKeys[c.AccessKey]; !owned {
				return fmt.Errorf("s3 credential %q carries scope owner %q but belongs to no scope", c.AccessKey, c.AuthID)
			}
		}
	}
	seen := make(map[string]struct{}, len(r.Provisioners))
	for _, p := range r.Provisioners {
		if !authIDRe.MatchString(p.AuthID) {
			return fmt.Errorf("provisioner %q: invalid auth id", p.AuthID)
		}
		if _, dup := seen[p.AuthID]; dup {
			return fmt.Errorf("provisioner %q is configured more than once", p.AuthID)
		}
		seen[p.AuthID] = struct{}{}
		for _, e := range p.Environments {
			if !environmentRe.MatchString(e) {
				return fmt.Errorf("provisioner %q: invalid environment %q", p.AuthID, e)
			}
		}
	}
	return validateEnvironments(r.Environments)
}

func validateEnvironments(environments []Environment) error {
	seen := make(map[string]struct{}, len(environments))
	for _, e := range environments {
		if !environmentRe.MatchString(e.Name) {
			return fmt.Errorf("%w: environment %q: lowercase alphanumerics and dashes, max 32 chars", ErrInvalidInput, e.Name)
		}
		if _, dup := seen[e.Name]; dup {
			return fmt.Errorf("%w: environment %q is configured more than once", ErrInvalidInput, e.Name)
		}
		seen[e.Name] = struct{}{}
		if err := validate.ValidateDatastore(e.Datastore); err != nil {
			return fmt.Errorf("%w: environment %q datastore: %w", ErrInvalidInput, e.Name, err)
		}
		if err := validate.ValidateNamespace(e.Namespace); err != nil {
			return fmt.Errorf("%w: environment %q namespace: %w", ErrInvalidInput, e.Name, err)
		}
		if e.BackupType != "" {
			if err := validate.ValidateBackupType(e.BackupType); err != nil {
				return fmt.Errorf("%w: environment %q backup-type: %w", ErrInvalidInput, e.Name, err)
			}
		}
	}
	return nil
}

func validateScopeCredential(scope Scope, credential objectstore.Credential) error {
	if credential.AuthID != ScopeOwner(scope.Database) {
		return fmt.Errorf("scope %s: key %q has owner %q, want %q", scope.Database, credential.AccessKey, credential.AuthID, ScopeOwner(scope.Database))
	}
	want := ScopeKeyGrants(scope)
	if len(credential.Grants) != 1 || credential.Grants[0] != want[0] {
		return fmt.Errorf("scope %s: key %q must hold exactly the scope's grant on %s", scope.Database, credential.AccessKey, scope.Bucket)
	}
	return nil
}

// Normalize trims and validates req, filling in defaults; its errors are client errors.
func (req *ScopeRequest) Normalize() error {
	req.Database = strings.TrimSpace(req.Database)
	req.Environment = strings.TrimSpace(req.Environment)
	if !databaseRe.MatchString(req.Database) {
		return fmt.Errorf("database %q: lowercase alphanumerics and dashes, max 59 chars", req.Database)
	}
	if !environmentRe.MatchString(req.Environment) {
		return fmt.Errorf("environment %q: lowercase alphanumerics and dashes, max 32 chars", req.Environment)
	}
	if !req.Permissions.any() {
		req.Permissions = Permissions{Read: true, Write: true}
	}
	return nil
}

func newAccessKey(database string) (string, error) {
	buf := make([]byte, 6)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate access key: %w", err)
	}
	return "db-" + database + "-" + hex.EncodeToString(buf), nil
}

func newSecretKey() (string, error) {
	buf := make([]byte, 24)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate secret key: %w", err)
	}
	return hex.EncodeToString(buf), nil
}

func removeCredential(credentials []objectstore.Credential, accessKey string) []objectstore.Credential {
	return slices.DeleteFunc(credentials, func(c objectstore.Credential) bool { return c.AccessKey == accessKey })
}

// CreateScope provisions database idempotently; the secret key is returned only when the scope is newly created.
func CreateScope(ctx context.Context, repo string, req ScopeRequest, actor string) (Scope, string, bool, error) {
	if err := req.Normalize(); err != nil {
		return Scope{}, "", false, err
	}
	repoMu.Lock()
	defer repoMu.Unlock()
	r, ok, err := Load(repo)
	if err != nil {
		return Scope{}, "", false, err
	}
	if !ok {
		return Scope{}, "", false, ErrRepositoryNotFound
	}
	if _, existing, ok := r.scope(req.Database); ok {
		if existing.Environment != req.Environment {
			return Scope{}, "", false, ErrScopeConflict
		}
		if existing.ArchivedAt != 0 {
			return Scope{}, "", false, ErrScopeArchived
		}
		audit(r.Name, actor, "scope.create.existing", existing, "")
		return existing, "", false, nil
	}
	environment, ok := r.environment(req.Environment)
	if !ok {
		return Scope{}, "", false, ErrEnvironmentNotConfigured
	}
	accessKey, err := newAccessKey(req.Database)
	if err != nil {
		return Scope{}, "", false, err
	}
	secret, err := newSecretKey()
	if err != nil {
		return Scope{}, "", false, err
	}
	scope := Scope{
		Database: req.Database, Environment: req.Environment, Bucket: ScopeBucketName(req.Database),
		AccessKey: accessKey, Permissions: req.Permissions, CreatedAt: time.Now().Unix(),
	}
	r.Config.Buckets = append(r.Config.Buckets, objectstore.Bucket{
		Name: scope.Bucket, Datastore: environment.Datastore, Namespace: environment.Namespace, BackupType: environment.backupType(), BackupID: req.Database,
	})
	r.Config.Credentials = append(r.Config.Credentials, objectstore.Credential{
		AccessKey: accessKey, SecretKey: secret, AuthID: ScopeOwner(req.Database), Grants: ScopeKeyGrants(scope),
	})
	r.Scopes = append(r.Scopes, scope)
	if err := applyLocked(ctx, r); err != nil {
		return Scope{}, "", false, fmt.Errorf("provision scope: %w", err)
	}
	audit(r.Name, actor, "scope.create", scope, "")
	return scope, secret, true, nil
}

func ListScopes(repo string) ([]Scope, error) {
	r, ok, err := Load(repo)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrRepositoryNotFound
	}
	return r.Scopes, nil
}

func ListEnvironments(repo string) ([]Environment, error) {
	r, ok, err := Load(repo)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrRepositoryNotFound
	}
	return r.Environments, nil
}

func GetScope(repo, database string) (Scope, error) {
	r, ok, err := Load(repo)
	if err != nil {
		return Scope{}, err
	}
	if !ok {
		return Scope{}, ErrRepositoryNotFound
	}
	_, scope, ok := r.scope(database)
	if !ok {
		return Scope{}, ErrScopeNotFound
	}
	return scope, nil
}

// RotateScope issues a new workload key; the previous key stays valid for grace so uploads can switch over.
func RotateScope(ctx context.Context, repo, database string, grace time.Duration, actor string) (Scope, string, error) {
	if grace <= 0 {
		grace = DefaultRotationGrace
	}
	if grace > MaximumRotationGrace {
		return Scope{}, "", fmt.Errorf("grace must be at most %s", MaximumRotationGrace)
	}
	repoMu.Lock()
	defer repoMu.Unlock()
	r, ok, err := Load(repo)
	if err != nil {
		return Scope{}, "", err
	}
	if !ok {
		return Scope{}, "", ErrRepositoryNotFound
	}
	i, scope, ok := r.scope(database)
	if !ok {
		return Scope{}, "", ErrScopeNotFound
	}
	if scope.ArchivedAt != 0 {
		return Scope{}, "", ErrScopeArchived
	}
	accessKey, err := newAccessKey(database)
	if err != nil {
		return Scope{}, "", err
	}
	secret, err := newSecretKey()
	if err != nil {
		return Scope{}, "", err
	}
	now := time.Now()
	if scope.Previous != nil {
		r.Config.Credentials = removeCredential(r.Config.Credentials, scope.Previous.AccessKey)
	}
	previous := scope.AccessKey
	scope.Previous = &RotatedKey{AccessKey: previous, RetireAt: now.Add(grace).Unix()}
	scope.AccessKey = accessKey
	scope.RotatedAt = now.Unix()
	r.Config.Credentials = append(r.Config.Credentials, objectstore.Credential{
		AccessKey: accessKey, SecretKey: secret, AuthID: ScopeOwner(database), Grants: ScopeKeyGrants(scope),
	})
	r.Scopes[i] = scope
	if err := applyLocked(ctx, r); err != nil {
		return Scope{}, "", fmt.Errorf("rotate scope: %w", err)
	}
	audit(r.Name, actor, "scope.rotate", scope, fmt.Sprintf("previous key %s retires %s", previous, now.Add(grace).UTC().Format(time.RFC3339)))
	return scope, secret, nil
}

// ArchiveScope removes workload credentials without removing the scope or its recovery bucket.
func ArchiveScope(ctx context.Context, repo, database, actor string) error {
	repoMu.Lock()
	defer repoMu.Unlock()
	r, ok, err := Load(repo)
	if err != nil {
		return err
	}
	if !ok {
		return ErrRepositoryNotFound
	}
	i, scope, ok := r.scope(database)
	if !ok {
		return ErrScopeNotFound
	}
	if scope.ArchivedAt != 0 {
		if Handler(repo) == nil {
			return applyLocked(ctx, r)
		}
		return nil
	}
	r.Config.Credentials = removeCredential(r.Config.Credentials, scope.AccessKey)
	if scope.Previous != nil {
		r.Config.Credentials = removeCredential(r.Config.Credentials, scope.Previous.AccessKey)
	}
	scope.AccessKey, scope.Previous, scope.ArchivedAt = "", nil, time.Now().Unix()
	r.Scopes[i] = scope
	if err := applyLocked(ctx, r); err != nil {
		return fmt.Errorf("archive scope: %w", err)
	}
	audit(r.Name, actor, "scope.archive", scope, "")
	return nil
}

// RevokeScope removes the scope's keys and bucket from the served config; stored snapshots are left in place.
func RevokeScope(ctx context.Context, repo, database, actor string) error {
	repoMu.Lock()
	defer repoMu.Unlock()
	r, ok, err := Load(repo)
	if err != nil {
		return err
	}
	if !ok {
		return ErrRepositoryNotFound
	}
	i, scope, ok := r.scope(database)
	if !ok {
		return ErrScopeNotFound
	}
	if scope.ArchivedAt != 0 {
		return ErrScopeArchived
	}
	r.Config.Credentials = removeCredential(r.Config.Credentials, scope.AccessKey)
	if scope.Previous != nil {
		r.Config.Credentials = removeCredential(r.Config.Credentials, scope.Previous.AccessKey)
	}
	r.Config.Buckets = slices.DeleteFunc(r.Config.Buckets, func(b objectstore.Bucket) bool { return b.Name == scope.Bucket })
	r.Scopes = slices.Delete(r.Scopes, i, i+1)
	if err := applyLocked(ctx, r); err != nil {
		return fmt.Errorf("revoke scope: %w", err)
	}
	audit(r.Name, actor, "scope.revoke", scope, "")
	return nil
}

// pruneRetireable drops superseded keys whose grace elapsed, returning the scope each removed key belonged to.
func pruneRetireable(r *Repository, now time.Time) []retiredKey {
	var retired []retiredKey
	for i := range r.Scopes {
		scope := &r.Scopes[i]
		if scope.Previous == nil || scope.Previous.RetireAt > now.Unix() {
			continue
		}
		retired = append(retired, retiredKey{scope: *scope, accessKey: scope.Previous.AccessKey})
		r.Config.Credentials = removeCredential(r.Config.Credentials, scope.Previous.AccessKey)
		scope.Previous = nil
	}
	return retired
}

type retiredKey struct {
	scope     Scope
	accessKey string
}

// RetireExpired removes superseded scope keys whose grace period has elapsed.
func RetireExpired(ctx context.Context, repo string, now time.Time) ([]string, error) {
	repoMu.Lock()
	defer repoMu.Unlock()
	r, ok, err := Load(repo)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrRepositoryNotFound
	}
	retired := pruneRetireable(&r, now)
	if len(retired) == 0 {
		return nil, nil
	}
	if err := applyLocked(ctx, r); err != nil {
		return nil, fmt.Errorf("retire scope keys: %w", err)
	}
	keys := make([]string, 0, len(retired))
	for _, key := range retired {
		keys = append(keys, key.accessKey)
		audit(r.Name, "system", "scope.retire", key.scope, "access key "+key.accessKey)
	}
	return keys, nil
}

// UpsertProvisioner binds or rebinds a PBS API token identity to environments; an empty list allows every environment.
func UpsertProvisioner(ctx context.Context, repo string, p Provisioner, actor string) (Repository, error) {
	p.AuthID = strings.TrimSpace(p.AuthID)
	if !authIDRe.MatchString(p.AuthID) {
		return Repository{}, fmt.Errorf("%w: invalid auth id %q", ErrInvalidInput, p.AuthID)
	}
	p.Environments = slices.Clone(p.Environments)
	for i, e := range p.Environments {
		p.Environments[i] = strings.TrimSpace(e)
		if !environmentRe.MatchString(p.Environments[i]) {
			return Repository{}, fmt.Errorf("%w: invalid environment %q", ErrInvalidInput, p.Environments[i])
		}
	}
	slices.Sort(p.Environments)
	p.Environments = slices.Compact(p.Environments)
	repoMu.Lock()
	defer repoMu.Unlock()
	r, ok, err := Load(repo)
	if err != nil {
		return Repository{}, err
	}
	if !ok {
		return Repository{}, ErrRepositoryNotFound
	}
	replaced := false
	for i := range r.Provisioners {
		if r.Provisioners[i].AuthID == p.AuthID {
			p.CreatedAt = r.Provisioners[i].CreatedAt
			r.Provisioners[i] = p
			replaced = true
		}
	}
	if !replaced {
		p.CreatedAt = time.Now().Unix()
		r.Provisioners = append(r.Provisioners, p)
	}
	if err := applyLocked(ctx, r); err != nil {
		return Repository{}, fmt.Errorf("bind provisioner: %w", err)
	}
	audit(r.Name, actor, "provisioner.upsert", Scope{}, fmt.Sprintf("auth id %s environments %v", p.AuthID, p.Environments))
	return r, nil
}

// DeleteProvisioner removes a binding; it is a no-op when the identity is not bound.
func DeleteProvisioner(ctx context.Context, repo, authID, actor string) error {
	repoMu.Lock()
	defer repoMu.Unlock()
	r, ok, err := Load(repo)
	if err != nil {
		return err
	}
	if !ok {
		return ErrRepositoryNotFound
	}
	provisioners := slices.DeleteFunc(r.Provisioners, func(p Provisioner) bool { return p.AuthID == authID })
	if len(provisioners) == len(r.Provisioners) {
		return nil
	}
	r.Provisioners = provisioners
	if err := applyLocked(ctx, r); err != nil {
		return fmt.Errorf("unbind provisioner: %w", err)
	}
	audit(r.Name, actor, "provisioner.delete", Scope{}, fmt.Sprintf("auth id %s", authID))
	return nil
}

// SetEnvironments replaces the storage pinned to each environment; scopes already provisioned keep their buckets.
func SetEnvironments(ctx context.Context, repo string, environments []Environment, actor string) (Repository, error) {
	environments = slices.Clone(environments)
	for i := range environments {
		environments[i].Name = strings.TrimSpace(environments[i].Name)
		environments[i].Datastore = strings.TrimSpace(environments[i].Datastore)
		environments[i].Namespace = strings.TrimSpace(environments[i].Namespace)
		environments[i].BackupType = strings.TrimSpace(environments[i].BackupType)
	}
	if err := validateEnvironments(environments); err != nil {
		return Repository{}, err
	}
	repoMu.Lock()
	defer repoMu.Unlock()
	r, ok, err := Load(repo)
	if err != nil {
		return Repository{}, err
	}
	if !ok {
		return Repository{}, ErrRepositoryNotFound
	}
	r.Environments = environments
	if err := applyLocked(ctx, r); err != nil {
		return Repository{}, fmt.Errorf("set environments: %w", err)
	}
	for _, e := range environments {
		audit(r.Name, actor, "environment.set", Scope{Environment: e.Name}, "datastore "+e.Datastore+" namespace "+e.Namespace)
	}
	return r, nil
}

// restoreOrigin is the base restore URLs are signed against: the configured public_url, or the listener when it binds a routable address.
func restoreOrigin(r Repository, inst *instance) (string, error) {
	if r.PublicURL != "" {
		return r.PublicURL, nil
	}
	host, _, err := net.SplitHostPort(inst.listener.Addr().String())
	if err != nil || host == "" || net.ParseIP(host) == nil || net.ParseIP(host).IsUnspecified() {
		return "", ErrPublicURLRequired
	}
	return inst.endpoint(""), nil
}

// RestoreURL presigns a read-only GET for one stored object of a scope; the URL is returned once and never persisted.
func RestoreURL(ctx context.Context, repo, database, key string, expires time.Duration, actor string) (string, time.Time, error) {
	if err := ValidateObjectKey(key); err != nil {
		return "", time.Time{}, err
	}
	repoMu.Lock()
	defer repoMu.Unlock()
	r, ok, err := Load(repo)
	if err != nil {
		return "", time.Time{}, err
	}
	if !ok {
		return "", time.Time{}, ErrRepositoryNotFound
	}
	_, scope, ok := r.scope(database)
	if !ok {
		return "", time.Time{}, ErrScopeNotFound
	}
	mgr.mu.RLock()
	inst := mgr.instances[r.Name]
	mgr.mu.RUnlock()
	if inst == nil {
		return "", time.Time{}, fmt.Errorf("repository %s is not running", r.Name)
	}
	if r.Config.PresignSecret == "" {
		if r.Config.PresignSecret, err = objectstore.GeneratePresignSecret(); err != nil {
			return "", time.Time{}, err
		}
		if err := applyLocked(ctx, r); err != nil {
			return "", time.Time{}, fmt.Errorf("issue restore url: %w", err)
		}
	}
	if err := inst.handler.StatObject(ctx, scope.Bucket, key); err != nil {
		return "", time.Time{}, ErrObjectNotFound
	}
	now := time.Now()
	origin, err := restoreOrigin(r, inst)
	if err != nil {
		return "", time.Time{}, err
	}
	target := strings.TrimSuffix(origin, "/") + "/" + scope.Bucket + "/" + escapeKey(key)
	signed, err := objectstore.PresignURL(r.Config, http.MethodGet, target, expires, now)
	if err != nil {
		return "", time.Time{}, err
	}
	audit(r.Name, actor, "restore-url.issue", scope, fmt.Sprintf("key %s expires %s", key, now.Add(expires).UTC().Format(time.RFC3339)))
	return signed, now.Add(expires), nil
}

func escapeKey(key string) string {
	segments := strings.Split(key, "/")
	for i, s := range segments {
		segments[i] = url.PathEscape(s)
	}
	return strings.Join(segments, "/")
}

// ValidateObjectKey rejects keys that cannot name exactly one object.
func ValidateObjectKey(key string) error {
	if key == "" || len(key) > 1024 || strings.HasPrefix(key, "/") || strings.ContainsAny(key, "?#\\") || strings.ContainsFunc(key, unicode.IsControl) {
		return fmt.Errorf("invalid object key %q", key)
	}
	for segment := range strings.SplitSeq(key, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return fmt.Errorf("invalid object key %q", key)
		}
	}
	return nil
}

var sweeperOnce sync.Once

// startRetireSweeper retires superseded keys once their grace elapses, without waiting for another API call.
func startRetireSweeper(ctx context.Context) {
	sweeperOnce.Do(func() {
		go func() {
			ticker := time.NewTicker(time.Minute)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					repos, err := List()
					if err != nil {
						log.Error(err, "s3 scope sweeper listing repositories")
						continue
					}
					for _, r := range repos {
						if _, err := RetireExpired(ctx, r.Name, time.Now()); err != nil {
							log.Error(err, "s3 scope sweeper "+r.Name)
						}
					}
				}
			}
		}()
	})
}
