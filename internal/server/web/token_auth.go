//go:build linux

package web

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/pbsapi"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/v1api"
)

// TokenAuthIDHeader carries the verified PBS API token identity to provisioning handlers.
const TokenAuthIDHeader = "X-PBS-Authenticated-Token" //nolint:gosec

// TokenUserHeader carries the PBS ticket userid to provisioning handlers authenticated by cookie.
const TokenUserHeader = "X-PBS-Authenticated-User" //nolint:gosec

const tokenVerifyTTL = time.Minute

// PBSAPIToken is a PBS API token credential: the token id before the colon and its secret.
type PBSAPIToken struct {
	AuthID string
	Secret string
}

// PBSUnavailable reports that PBS could not be reached to verify a credential; callers fail closed with 503.
type PBSUnavailable struct{ Err error }

func (e *PBSUnavailable) Error() string {
	return "pbs verification unavailable: " + e.Err.Error()
}

// requiredPrivilege is what managing pbs-plus storage needs: the privilege PBS itself requires to change ACLs.
const requiredPrivilege = "Permissions.Modify"

var ticketAdminCache = map[string]time.Time{}

// verifyTicketAdmin checks the ticket's own /access privileges for requiredPrivilege; tests replace it.
var verifyTicketAdmin = verifyTicketAdminViaPBS

func verifyTicketAdminViaPBS(ctx context.Context, cookie string) error {
	return verifyTicketAdminWith(ctx, pbsapi.NewLocal(), cookie)
}

// accessPermissionsPath is PBS's effective-privileges endpoint; pbsapi.Client.Get takes the full API path.
const accessPermissionsPath = "/api2/json/access/permissions"

func verifyTicketAdminWith(ctx context.Context, client *pbsapi.Client, cookie string) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "/", nil)
	if err != nil {
		return err
	}
	request.Header.Set("Cookie", cookie)
	var permissions map[string]map[string]bool
	if err := client.Get(ctx, request, accessPermissionsPath, url.Values{"path": {"/access"}}, &permissions); err != nil {
		return classifyPBSError(err)
	}
	if _, held := permissions["/access"][requiredPrivilege]; !held {
		return fmt.Errorf("ticket lacks %s on /access", requiredPrivilege)
	}
	return nil
}

// verifyPBSAPIToken authenticates a token against PBS; tests replace it.
var verifyPBSAPIToken = verifyPBSAPITokenViaPBS

func verifyPBSAPITokenViaPBS(ctx context.Context, token PBSAPIToken) error {
	return verifyPBSAPITokenWith(ctx, pbsapi.NewLocal(), token)
}

func verifyPBSAPITokenWith(ctx context.Context, client *pbsapi.Client, token PBSAPIToken) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "/", nil)
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", pbsAPITokenHeader(token))
	var permissions any
	err = client.Get(ctx, request, accessPermissionsPath, nil, &permissions)
	return classifyPBSError(err)
}

// verifyPBSAPITokenPermissions authenticates a token against PBS and fetches its ACL map; tests replace it.
var verifyPBSAPITokenPermissions = verifyPBSAPITokenPermissionsViaPBS

func verifyPBSAPITokenPermissionsViaPBS(ctx context.Context, token PBSAPIToken) (map[string]map[string]bool, error) {
	return verifyPBSAPITokenPermissionsWith(ctx, pbsapi.NewLocal(), token)
}

func verifyPBSAPITokenPermissionsWith(ctx context.Context, client *pbsapi.Client, token PBSAPIToken) (map[string]map[string]bool, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "/", nil)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Authorization", pbsAPITokenHeader(token))
	var permissions map[string]map[string]bool
	if err := client.Get(ctx, request, accessPermissionsPath, nil, &permissions); err != nil {
		return nil, classifyPBSError(err)
	}
	if permissions == nil {
		permissions = map[string]map[string]bool{}
	}
	return permissions, nil
}

// classifyPBSError turns a PBS answer into a rejection (401/403) or an outage; nil stays nil.
func classifyPBSError(err error) error {
	var apiErr *pbsapi.Error
	if errors.As(err, &apiErr) && (apiErr.Status == http.StatusUnauthorized || apiErr.Status == http.StatusForbidden) {
		return fmt.Errorf("pbs rejected the credential: %w", err)
	}
	if err != nil {
		return &PBSUnavailable{Err: err}
	}
	return nil
}

func pbsAPITokenHeader(token PBSAPIToken) string {
	return "PBSAPIToken=" + token.AuthID + ":" + token.Secret
}

// parsePBSAPIToken extracts a PBSAPIToken credential from the Authorization header.
func parsePBSAPIToken(r *http.Request) (PBSAPIToken, bool) {
	value, ok := strings.CutPrefix(r.Header.Get("Authorization"), "PBSAPIToken")
	if !ok || value == "" || value[0] != '=' && value[0] != ' ' && value[0] != '\t' {
		return PBSAPIToken{}, false
	}
	value = strings.TrimSpace(strings.TrimPrefix(value, "="))
	authID, secret, ok := strings.Cut(value, ":")
	if !ok || authID == "" || secret == "" || strings.ContainsAny(authID+secret, " \t\r\n") {
		return PBSAPIToken{}, false
	}
	return PBSAPIToken{AuthID: authID, Secret: secret}, true
}

type tokenPermEntry struct {
	perms  map[string]map[string]bool
	expiry time.Time
}

var (
	tokenCacheMu   sync.Mutex
	tokenCache     = map[string]time.Time{}
	tokenPermCache = map[string]tokenPermEntry{}
)

// checkPBSAPITokenPermissions verifies the presented token and returns its effective ACL permissions,
// caching accepted tokens for a minute so PBS is queried once per token per TTL.
func checkPBSAPITokenPermissions(ctx context.Context, r *http.Request) (PBSAPIToken, map[string]map[string]bool, error) {
	token, ok := parsePBSAPIToken(r)
	if !ok {
		return PBSAPIToken{}, nil, errors.New("no PBS API token presented")
	}
	sum := sha256.Sum256([]byte(token.AuthID + ":" + token.Secret))
	key := hex.EncodeToString(sum[:])
	now := time.Now()
	tokenCacheMu.Lock()
	if entry, cached := tokenPermCache[key]; cached && now.Before(entry.expiry) {
		tokenCacheMu.Unlock()
		return token, entry.perms, nil
	}
	for k, entry := range tokenPermCache {
		if !now.Before(entry.expiry) {
			delete(tokenPermCache, k)
		}
	}
	tokenCacheMu.Unlock()
	perms, err := verifyPBSAPITokenPermissions(ctx, token)
	if err != nil {
		return PBSAPIToken{}, nil, err
	}
	tokenCacheMu.Lock()
	tokenPermCache[key] = tokenPermEntry{perms: perms, expiry: now.Add(tokenVerifyTTL)}
	tokenCacheMu.Unlock()
	return token, perms, nil
}

// checkPBSAPIToken verifies the presented token, caching accepted tokens for a minute so PBS is asked once per token per TTL.
func checkPBSAPIToken(ctx context.Context, r *http.Request) (PBSAPIToken, error) {
	token, ok := parsePBSAPIToken(r)
	if !ok {
		return PBSAPIToken{}, errors.New("no PBS API token presented")
	}
	sum := sha256.Sum256([]byte(token.AuthID + ":" + token.Secret))
	key := hex.EncodeToString(sum[:])
	now := time.Now()
	tokenCacheMu.Lock()
	if expiry, cached := tokenCache[key]; cached && now.Before(expiry) {
		tokenCacheMu.Unlock()
		return token, nil
	}
	for k, expiry := range tokenCache {
		if !now.Before(expiry) {
			delete(tokenCache, k)
		}
	}
	tokenCacheMu.Unlock()
	if err := verifyPBSAPIToken(ctx, token); err != nil {
		return PBSAPIToken{}, err
	}
	tokenCacheMu.Lock()
	tokenCache[key] = now.Add(tokenVerifyTTL)
	tokenCacheMu.Unlock()
	return token, nil
}

// ticketCookie returns the PBS ticket cookie name and value, if presented.
func ticketCookie(r *http.Request) (string, string, bool) {
	for _, name := range []string{"__Host-PBSAuthCookie", "PBSAuthCookie"} {
		if cookie, err := r.Cookie(name); err == nil && cookie.Value != "" {
			return name, cookie.Value, true
		}
	}
	return "", "", false
}

// ticketUser returns the userid embedded in a valid PBS ticket cookie, or "".
func ticketUser(r *http.Request) string {
	_, value, ok := ticketCookie(r)
	if !ok {
		return ""
	}
	left, _, err := splitPBS(value)
	if err != nil {
		return ""
	}
	user, _, _ := strings.Cut(left, ":")
	return user
}

// checkTicketAdmin verifies the ticket's user may manage storage, caching acceptance for a minute.
func checkTicketAdmin(ctx context.Context, r *http.Request) error {
	name, value, ok := ticketCookie(r)
	if !ok {
		return errors.New("no PBS ticket presented")
	}
	sum := sha256.Sum256([]byte(name + "=" + value))
	key := hex.EncodeToString(sum[:])
	now := time.Now()
	tokenCacheMu.Lock()
	if expiry, cached := ticketAdminCache[key]; cached && now.Before(expiry) {
		tokenCacheMu.Unlock()
		return nil
	}
	for k, expiry := range ticketAdminCache {
		if !now.Before(expiry) {
			delete(ticketAdminCache, k)
		}
	}
	tokenCacheMu.Unlock()
	if err := verifyTicketAdmin(ctx, name+"="+value); err != nil {
		return err
	}
	tokenCacheMu.Lock()
	ticketAdminCache[key] = now.Add(tokenVerifyTTL)
	tokenCacheMu.Unlock()
	return nil
}

func admitTicketAdmin(w http.ResponseWriter, r *http.Request) bool {
	if IsLocalhost(r) {
		return true
	}
	if err := checkProxyAuth(r); err != nil {
		log.Error(err, "", "hostname", getClientInfo(r), "mode", "ticket_admin")
		respond.Error(w, http.StatusUnauthorized, errors.New("authentication failed - no authentication credentials provided"))
		return false
	}
	if err := checkTicketAdmin(r.Context(), r); err != nil {
		log.Error(err, "", "hostname", getClientInfo(r), "mode", "ticket_admin")
		if _, ok := errors.AsType[*PBSUnavailable](err); ok {
			respond.Error(w, http.StatusServiceUnavailable, errors.New("privilege verification is unavailable"))
			return false
		}
		respond.Error(w, http.StatusForbidden, errors.New("administrator privileges are required"))
		return false
	}
	if user := ticketUser(r); user != "" {
		r.Header.Set(TokenUserHeader, user)
	}
	return true
}

// ProvisionerOnly admits a verified PBS API token (TokenAuthIDHeader) or an administrator ticket or localhost (TokenUserHeader).
func ProvisionerOnly(app *application.Runtime, next http.Handler) http.HandlerFunc {
	return CORS(app, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Del(TokenAuthIDHeader)
		r.Header.Del(TokenUserHeader)
		if _, presented := parsePBSAPIToken(r); presented {
			token, err := checkPBSAPIToken(r.Context(), r)
			if err != nil {
				if _, ok := errors.AsType[*PBSUnavailable](err); ok {
					log.Error(err, "", "hostname", getClientInfo(r), "mode", "provisioner_only")
					respond.Error(w, http.StatusServiceUnavailable, errors.New("token verification is unavailable"))
					return
				}
				log.Error(err, "", "hostname", getClientInfo(r), "mode", "provisioner_only")
				respond.Error(w, http.StatusUnauthorized, errors.New("authentication failed - no authentication credentials provided"))
				return
			}
			r.Header.Set(TokenAuthIDHeader, token.AuthID)
			next.ServeHTTP(w, r)
			return
		}
		if !admitTicketAdmin(w, r) {
			return
		}
		next.ServeHTTP(w, r)
	}))
}

// AdminOnly admits an administrator ticket or localhost; API tokens never manage bindings or environments.
func AdminOnly(app *application.Runtime, next http.Handler) http.HandlerFunc {
	return CORS(app, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Del(TokenAuthIDHeader)
		r.Header.Del(TokenUserHeader)
		if _, presented := parsePBSAPIToken(r); presented {
			respond.Error(w, http.StatusForbidden, errors.New("API tokens cannot manage provisioner bindings"))
			return
		}
		if !admitTicketAdmin(w, r) {
			return
		}
		next.ServeHTTP(w, r)
	}))
}

// SetPBSAPITokenVerifier replaces the token verifier and returns a function restoring the PBS-backed default.
func SetPBSAPITokenVerifier(verify func(ctx context.Context, token PBSAPIToken) error) func() {
	previous := verifyPBSAPIToken
	verifyPBSAPIToken = verify
	tokenCacheMu.Lock()
	tokenCache = map[string]time.Time{}
	tokenCacheMu.Unlock()
	return func() {
		verifyPBSAPIToken = previous
		tokenCacheMu.Lock()
		tokenCache = map[string]time.Time{}
		tokenCacheMu.Unlock()
	}
}

// ExternalAPIAuth admits a verified PBS API token (attaching a Caller with PBS ACLs),
// an administrator ticket, or localhost requests for /api/v1/... endpoints.
func ExternalAPIAuth(app *application.Runtime, next http.Handler) http.HandlerFunc {
	return CORS(app, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Del(TokenAuthIDHeader)
		r.Header.Del(TokenUserHeader)
		if _, presented := parsePBSAPIToken(r); presented {
			token, perms, err := checkPBSAPITokenPermissions(r.Context(), r)
			if err != nil {
				if _, ok := errors.AsType[*PBSUnavailable](err); ok {
					log.Error(err, "", "hostname", getClientInfo(r), "mode", "external_api")
					respond.Error(w, http.StatusServiceUnavailable, errors.New("token verification is unavailable"))
					return
				}
				log.Error(err, "", "hostname", getClientInfo(r), "mode", "external_api")
				respond.Error(w, http.StatusUnauthorized, errors.New("authentication failed - no authentication credentials provided"))
				return
			}
			caller := v1api.Caller{
				Identity:    token.AuthID,
				Permissions: perms,
			}
			caller.Admin = caller.IsAdmin()
			if !caller.HasAnyAPIAccess() {
				respond.Error(w, http.StatusForbidden, errors.New("API token lacks required PBS permissions"))
				return
			}
			r.Header.Set(TokenAuthIDHeader, token.AuthID)
			next.ServeHTTP(w, r.WithContext(v1api.WithCaller(r.Context(), caller)))
			return
		}
		if IsLocalhost(r) {
			caller := v1api.Caller{Identity: "localhost", Admin: true}
			next.ServeHTTP(w, r.WithContext(v1api.WithCaller(r.Context(), caller)))
			return
		}
		if !admitTicketAdmin(w, r) {
			return
		}
		caller := v1api.Caller{
			Identity: "ticket:" + r.Header.Get(TokenUserHeader),
			Admin:    true,
		}
		next.ServeHTTP(w, r.WithContext(v1api.WithCaller(r.Context(), caller)))
	}))
}

// SetPBSAPITokenPermissionsVerifier replaces the permission-fetching token verifier and returns a restore function.
func SetPBSAPITokenPermissionsVerifier(verify func(ctx context.Context, token PBSAPIToken) (map[string]map[string]bool, error)) func() {
	previous := verifyPBSAPITokenPermissions
	verifyPBSAPITokenPermissions = verify
	tokenCacheMu.Lock()
	tokenPermCache = map[string]tokenPermEntry{}
	tokenCacheMu.Unlock()
	return func() {
		verifyPBSAPITokenPermissions = previous
		tokenCacheMu.Lock()
		tokenPermCache = map[string]tokenPermEntry{}
		tokenCacheMu.Unlock()
	}
}

// SetTicketAdminProbe replaces the ticket privilege probe and returns a function restoring the PBS-backed default.
func SetTicketAdminProbe(verify func(ctx context.Context, cookie string) error) func() {
	previous := verifyTicketAdmin
	verifyTicketAdmin = verify
	tokenCacheMu.Lock()
	ticketAdminCache = map[string]time.Time{}
	tokenCacheMu.Unlock()
	return func() {
		verifyTicketAdmin = previous
		tokenCacheMu.Lock()
		ticketAdminCache = map[string]time.Time{}
		tokenCacheMu.Unlock()
	}
}
