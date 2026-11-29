//go:build linux

package s3repoapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/objectstore"
	"github.com/pbs-plus/pbs-plus/internal/server/s3repo"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
)

// ProvisionerOnly sets these headers after authenticating the caller; they are never trusted from clients.
const (
	tokenAuthIDHeader = "X-PBS-Authenticated-Token"
	tokenUserHeader   = "X-PBS-Authenticated-User"
)

type scopeView struct {
	Database    string             `json:"database"`
	Environment string             `json:"environment"`
	Bucket      string             `json:"bucket"`
	AccessKey   string             `json:"access_key"`
	Permissions s3repo.Permissions `json:"permissions"`
	Previous    *s3repo.RotatedKey `json:"previous,omitempty"`
	CreatedAt   int64              `json:"created_at"`
	RotatedAt   int64              `json:"rotated_at,omitempty"`
	ArchivedAt  int64              `json:"archived_at,omitempty"`
}

func toScopeView(scope s3repo.Scope) scopeView {
	return scopeView{
		Database: scope.Database, Environment: scope.Environment, Bucket: scope.Bucket, AccessKey: scope.AccessKey,
		Permissions: scope.Permissions, Previous: scope.Previous, CreatedAt: scope.CreatedAt, RotatedAt: scope.RotatedAt, ArchivedAt: scope.ArchivedAt,
	}
}

type scopeCreateRequest struct {
	Database    string              `json:"database"`
	Environment string              `json:"environment"`
	Permissions *s3repo.Permissions `json:"permissions,omitempty"`
}

type provisionerRequest struct {
	AuthID       string `json:"auth_id"`
	Environments string `json:"environments"`
}

func decodeJSON(w http.ResponseWriter, r *http.Request, into any) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(into); err != nil {
		respond.BadRequest(w, "invalid request body: %v", err)
		return false
	}
	return true
}

func writeStatus(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(struct {
		Status  int  `json:"status"`
		Success bool `json:"success"`
		Data    any  `json:"data"`
	}{Status: status, Success: true, Data: data}); err != nil {
		log.Error(err, "")
	}
}

// actor names who is provisioning: the token identity, the ticket user, or localhost.
func actor(r *http.Request) string {
	switch {
	case r.Header.Get(tokenAuthIDHeader) != "":
		return r.Header.Get(tokenAuthIDHeader)
	case r.Header.Get(tokenUserHeader) != "":
		return "ticket:" + r.Header.Get(tokenUserHeader)
	}
	return "localhost"
}

// boundRepo loads name and, for token callers, checks the provisioner may act on environment.
func boundRepo(w http.ResponseWriter, r *http.Request, name, environment string) (s3repo.Repository, bool) {
	repo, ok, err := s3repo.Load(name)
	if err != nil {
		respond.WriteErrorResponse(w, err)
		return s3repo.Repository{}, false
	}
	if !ok {
		respond.NotFound(w, "no such repository: %s", name)
		return s3repo.Repository{}, false
	}
	if token := r.Header.Get(tokenAuthIDHeader); token != "" && !repo.ScopeAllowed(token, environment) {
		respond.Error(w, http.StatusForbidden, s3repo.ErrEnvironmentDenied)
		return s3repo.Repository{}, false
	}
	return repo, true
}

func writeScopeError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, s3repo.ErrRepositoryNotFound), errors.Is(err, s3repo.ErrScopeNotFound), errors.Is(err, s3repo.ErrObjectNotFound):
		respond.NotFound(w, "%v", err)
	case errors.Is(err, s3repo.ErrScopeConflict), errors.Is(err, s3repo.ErrScopeArchived), errors.Is(err, s3repo.ErrPublicURLRequired):
		respond.Error(w, http.StatusConflict, err)
	case errors.Is(err, s3repo.ErrEnvironmentDenied):
		respond.Error(w, http.StatusForbidden, err)
	case errors.Is(err, s3repo.ErrEnvironmentNotConfigured):
		respond.BadRequest(w, "%v", err)
	default:
		respond.WriteErrorResponse(w, err)
	}
}

// ScopeCollectionHandler serves GET (list) and POST (idempotent create) on a repository's scopes.
func ScopeCollectionHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		name := r.PathValue("name")
		switch r.Method {
		case http.MethodGet:
			repo, ok, err := s3repo.Load(name)
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}
			if !ok {
				respond.NotFound(w, "no such repository: %s", name)
				return
			}
			if token := r.Header.Get(tokenAuthIDHeader); token != "" && !repo.ProvisionerBound(token) {
				respond.Error(w, http.StatusForbidden, s3repo.ErrEnvironmentDenied)
				return
			}
			scopes, err := s3repo.ListScopes(name)
			if err != nil {
				writeScopeError(w, err)
				return
			}
			views := make([]scopeView, 0, len(scopes))
			for _, scope := range scopes {
				if token := r.Header.Get(tokenAuthIDHeader); token != "" && !repo.ScopeAllowed(token, scope.Environment) {
					continue
				}
				views = append(views, toScopeView(scope))
			}
			writeStatus(w, http.StatusOK, views)
		case http.MethodPost:
			var request scopeCreateRequest
			if !decodeJSON(w, r, &request) {
				return
			}
			req := s3repo.ScopeRequest{Database: request.Database, Environment: request.Environment}
			if request.Permissions != nil {
				req.Permissions = *request.Permissions
			}
			if err := req.Normalize(); err != nil {
				respond.BadRequest(w, "%v", err)
				return
			}
			if _, ok := boundRepo(w, r, name, req.Environment); !ok {
				return
			}
			scope, secret, created, err := s3repo.CreateScope(r.Context(), name, req, actor(r))
			if err != nil {
				writeScopeError(w, err)
				return
			}
			view := toScopeView(scope)
			if !created {
				writeStatus(w, http.StatusOK, view)
				return
			}
			writeStatus(w, http.StatusCreated, struct {
				scopeView
				SecretKey string `json:"secret_key"`
			}{scopeView: view, SecretKey: secret})
		default:
			respond.MethodNotAllowed(w, r)
		}
	}
}

func ScopeHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodDelete {
			respond.MethodNotAllowed(w, r)
			return
		}
		name, database := r.PathValue("name"), r.PathValue("database")
		scope, err := s3repo.GetScope(name, database)
		if err != nil {
			writeScopeError(w, err)
			return
		}
		if _, ok := boundRepo(w, r, name, scope.Environment); !ok {
			return
		}
		switch r.Method {
		case http.MethodGet:
			writeStatus(w, http.StatusOK, toScopeView(scope))
		case http.MethodDelete:
			if err := s3repo.RevokeScope(r.Context(), name, database, actor(r)); err != nil {
				writeScopeError(w, err)
				return
			}
			writeStatus(w, http.StatusOK, nil)
		}
	}
}

// ScopeArchiveHandler disables the workload keys but retains the scope for signed restores.
func ScopeArchiveHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			respond.MethodNotAllowed(w, r)
			return
		}
		name, database := r.PathValue("name"), r.PathValue("database")
		scope, err := s3repo.GetScope(name, database)
		if err != nil {
			writeScopeError(w, err)
			return
		}
		if _, ok := boundRepo(w, r, name, scope.Environment); !ok {
			return
		}
		if err := s3repo.ArchiveScope(r.Context(), name, database, actor(r)); err != nil {
			writeScopeError(w, err)
			return
		}
		writeStatus(w, http.StatusOK, nil)
	}
}

// ScopeRotateHandler issues a new workload key for a scope; the previous key stays valid for the grace period.
func ScopeRotateHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}
		name, database := r.PathValue("name"), r.PathValue("database")
		var request struct {
			GraceSeconds int64 `json:"grace_seconds"`
		}
		if r.ContentLength != 0 && !decodeJSON(w, r, &request) {
			return
		}
		grace := s3repo.DefaultRotationGrace
		if request.GraceSeconds != 0 {
			grace = time.Duration(request.GraceSeconds) * time.Second
		}
		if grace < time.Second || grace > s3repo.MaximumRotationGrace {
			respond.BadRequest(w, "grace_seconds must be between 1 and %d", int(s3repo.MaximumRotationGrace/time.Second))
			return
		}
		scope, err := s3repo.GetScope(name, database)
		if err != nil {
			writeScopeError(w, err)
			return
		}
		if _, ok := boundRepo(w, r, name, scope.Environment); !ok {
			return
		}
		rotated, secret, err := s3repo.RotateScope(r.Context(), name, database, grace, actor(r))
		if err != nil {
			writeScopeError(w, err)
			return
		}
		writeStatus(w, http.StatusOK, struct {
			scopeView
			SecretKey string `json:"secret_key"`
		}{scopeView: toScopeView(rotated), SecretKey: secret})
	}
}

// ScopeRestoreURLHandler issues a short-lived presigned GET for exactly one stored dump.
func ScopeRestoreURLHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}
		name, database := r.PathValue("name"), r.PathValue("database")
		var request struct {
			Key            string `json:"key"`
			ExpiresSeconds int64  `json:"expires_seconds"`
		}
		if !decodeJSON(w, r, &request) {
			return
		}
		if err := s3repo.ValidateObjectKey(request.Key); err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}
		expires := objectstore.DefaultPresignExpiry
		if request.ExpiresSeconds != 0 {
			expires = time.Duration(request.ExpiresSeconds) * time.Second
		}
		if expires < time.Second || expires > objectstore.MaximumPresignExpiry {
			respond.BadRequest(w, "expires_seconds must be between 1 and %d", int(objectstore.MaximumPresignExpiry/time.Second))
			return
		}
		scope, err := s3repo.GetScope(name, database)
		if err != nil {
			writeScopeError(w, err)
			return
		}
		if _, ok := boundRepo(w, r, name, scope.Environment); !ok {
			return
		}
		signed, expiry, err := s3repo.RestoreURL(r.Context(), name, database, request.Key, expires, actor(r))
		if err != nil {
			writeScopeError(w, err)
			return
		}
		writeStatus(w, http.StatusOK, struct {
			URL       string `json:"url"`
			Key       string `json:"key"`
			ExpiresAt string `json:"expires_at"`
		}{URL: signed, Key: request.Key, ExpiresAt: expiry.UTC().Format(time.RFC3339)})
	}
}

// ProvisionerCollectionHandler serves GET (list) and POST (upsert) on a repository's provisioner bindings.
func ProvisionerCollectionHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		name := r.PathValue("name")
		switch r.Method {
		case http.MethodGet:
			repo, ok, err := s3repo.Load(name)
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}
			if !ok {
				respond.NotFound(w, "no such repository: %s", name)
				return
			}
			writeStatus(w, http.StatusOK, repo.Provisioners)
		case http.MethodPost:
			var request provisionerRequest
			if strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
				if !decodeJSON(w, r, &request) {
					return
				}
			} else if err := r.ParseForm(); err != nil {
				respond.WriteErrorResponse(w, err)
				return
			} else {
				request.AuthID = r.FormValue("auth_id")
				request.Environments = r.FormValue("environments")
			}
			if request.AuthID == "" {
				respond.BadRequest(w, "auth_id is required")
				return
			}
			provisioner := s3repo.Provisioner{AuthID: request.AuthID}
			for _, environment := range strings.FieldsFunc(request.Environments, func(r rune) bool { return r == ',' || r == '\n' }) {
				provisioner.Environments = append(provisioner.Environments, strings.TrimSpace(environment))
			}
			repo, err := s3repo.UpsertProvisioner(r.Context(), name, provisioner, "ticket:"+r.Header.Get(tokenUserHeader))
			if err != nil {
				if errors.Is(err, s3repo.ErrRepositoryNotFound) {
					respond.NotFound(w, "no such repository: %s", name)
					return
				}
				if strings.Contains(err.Error(), "invalid") {
					respond.BadRequest(w, "%v", err)
					return
				}
				respond.WriteErrorResponse(w, err)
				return
			}
			writeStatus(w, http.StatusOK, repo.Provisioners)
		default:
			respond.MethodNotAllowed(w, r)
		}
	}
}

// EnvironmentCollectionHandler serves GET (list) and PUT (replace) on the storage pinned to each environment.
func EnvironmentCollectionHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodPut {
			respond.MethodNotAllowed(w, r)
			return
		}
		name := r.PathValue("name")
		if _, ok, err := s3repo.Load(name); err != nil {
			respond.WriteErrorResponse(w, err)
			return
		} else if !ok {
			respond.NotFound(w, "no such repository: %s", name)
			return
		}
		switch r.Method {
		case http.MethodGet:
			scopes, err := s3repo.ListEnvironments(name)
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}
			writeStatus(w, http.StatusOK, scopes)
		case http.MethodPut:
			var environments []s3repo.Environment
			if !decodeJSON(w, r, &environments) {
				return
			}
			repo, err := s3repo.SetEnvironments(r.Context(), name, environments, actor(r))
			if err != nil {
				if errors.Is(err, s3repo.ErrRepositoryNotFound) {
					respond.NotFound(w, "no such repository: %s", name)
					return
				}
				if strings.Contains(err.Error(), "environment") {
					respond.BadRequest(w, "%v", err)
					return
				}
				respond.WriteErrorResponse(w, err)
				return
			}
			writeStatus(w, http.StatusOK, repo.Environments)
		}
	}
}

func ProvisionerHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			respond.MethodNotAllowed(w, r)
			return
		}
		name, authID := r.PathValue("name"), r.PathValue("auth_id")
		if err := s3repo.DeleteProvisioner(r.Context(), name, authID, "ticket:"+r.Header.Get(tokenUserHeader)); err != nil {
			if errors.Is(err, s3repo.ErrRepositoryNotFound) {
				respond.NotFound(w, "no such repository: %s", name)
				return
			}
			respond.WriteErrorResponse(w, err)
			return
		}
		writeStatus(w, http.StatusOK, nil)
	}
}
