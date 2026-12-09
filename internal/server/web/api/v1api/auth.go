//go:build linux

package v1api

import (
	"context"
	"path"
	"strings"
)

type callerContextKey struct{}

// Caller represents the authenticated identity and PBS ACL map for /api/v1 requests.
type Caller struct {
	Identity    string
	Admin       bool
	Permissions map[string]map[string]bool
}

// WithCaller attaches caller to ctx.
func WithCaller(ctx context.Context, caller Caller) context.Context {
	return context.WithValue(ctx, callerContextKey{}, caller)
}

// CallerFromContext returns the Caller attached by ExternalAPIAuth.
func CallerFromContext(ctx context.Context) (Caller, bool) {
	if ctx == nil {
		return Caller{}, false
	}
	c, ok := ctx.Value(callerContextKey{}).(Caller)
	return c, ok
}

var anyDatastorePrivileges = []string{
	"Datastore.Audit",
	"Datastore.Backup",
	"Datastore.Read",
	"Datastore.Modify",
	"Datastore.Verify",
}

func normalizeACLPath(aclPath string) string {
	cleaned := path.Clean("/" + strings.TrimSpace(aclPath))
	if cleaned == "." {
		return "/"
	}
	return cleaned
}

// HasPrivilege checks PBS ACL semantics against Permissions: presence of the
// privilege key on the exact ACL path, or on any ancestor path with propagate=true.
func (c Caller) HasPrivilege(aclPath, privilege string) bool {
	if len(c.Permissions) == 0 {
		return false
	}
	norm := normalizeACLPath(aclPath)
	if perms, ok := c.Permissions[norm]; ok {
		if _, granted := perms[privilege]; granted {
			return true
		}
	}
	for norm != "/" {
		norm = path.Dir(norm)
		if perms, ok := c.Permissions[norm]; ok {
			if propagate, granted := perms[privilege]; granted && propagate {
				return true
			}
		}
	}
	return false
}

func (c Caller) hasAnyPrivilege(aclPath string, privileges ...string) bool {
	for _, priv := range privileges {
		if c.HasPrivilege(aclPath, priv) {
			return true
		}
	}
	return false
}

// IsAdmin returns true for localhost, admin cookie tickets, or PBS tokens holding Permissions.Modify on /access.
func (c Caller) IsAdmin() bool {
	return c.Admin || c.HasPrivilege("/access", "Permissions.Modify")
}

// HasAnyAPIAccess reports whether the caller holds administrative privileges, Sys.Audit at "/",
// or at least one datastore privilege on any ACL path.
func (c Caller) HasAnyAPIAccess() bool {
	if c.IsAdmin() || c.HasPrivilege("/", "Sys.Audit") {
		return true
	}
	for _, perms := range c.Permissions {
		for _, priv := range anyDatastorePrivileges {
			if _, ok := perms[priv]; ok {
				return true
			}
		}
	}
	return false
}

func datastoreACLPath(store string) string {
	store = strings.TrimSpace(store)
	if store == "" {
		return "/datastore"
	}
	return "/datastore/" + store
}

// CanReadStore reports whether the caller can inspect jobs/snapshots for store.
func (c Caller) CanReadStore(store string) bool {
	if c.IsAdmin() || c.HasPrivilege("/", "Sys.Audit") {
		return true
	}
	return c.hasAnyPrivilege(datastoreACLPath(store), anyDatastorePrivileges...)
}

// CanTriggerBackup reports whether the caller can run or stop backup jobs on store.
func (c Caller) CanTriggerBackup(store string) bool {
	if c.IsAdmin() {
		return true
	}
	if strings.TrimSpace(store) == "" {
		return false
	}
	return c.hasAnyPrivilege(datastoreACLPath(store), "Datastore.Backup", "Datastore.Modify")
}

// CanCreateBackup reports whether the caller can create backup jobs writing into store.
func (c Caller) CanCreateBackup(store string) bool {
	if c.IsAdmin() {
		return true
	}
	if strings.TrimSpace(store) == "" {
		return false
	}
	return c.HasPrivilege(datastoreACLPath(store), "Datastore.Modify")
}

func (c Caller) CanTriggerRestore(store string) bool {
	if c.IsAdmin() {
		return true
	}
	if strings.TrimSpace(store) == "" {
		return false
	}
	return c.hasAnyPrivilege(datastoreACLPath(store), "Datastore.Read", "Datastore.Modify")
}

// CanTriggerVerification reports whether the caller can run or stop verification jobs on store.
func (c Caller) CanTriggerVerification(store string) bool {
	if c.IsAdmin() {
		return true
	}
	if strings.TrimSpace(store) == "" {
		return false
	}
	return c.hasAnyPrivilege(datastoreACLPath(store), "Datastore.Verify", "Datastore.Modify")
}

// CanTriggerMtf reports whether the caller can run or stop MTF migration jobs on store.
func (c Caller) CanTriggerMtf(store string) bool {
	if c.IsAdmin() {
		return true
	}
	if strings.TrimSpace(store) == "" {
		return false
	}
	return c.hasAnyPrivilege(datastoreACLPath(store), "Datastore.Backup", "Datastore.Modify")
}

// CanReadTargets reports whether the caller can read target status/inventory.
func (c Caller) CanReadTargets() bool {
	return c.HasAnyAPIAccess()
}

// CanReadTasks reports whether the caller can inspect PBS task status and logs.
func (c Caller) CanReadTasks() bool {
	return c.HasAnyAPIAccess()
}
