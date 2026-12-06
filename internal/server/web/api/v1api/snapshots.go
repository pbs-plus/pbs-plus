//go:build linux

package v1api

import (
	"errors"
	"net/http"
	"strings"

	"github.com/pbs-plus/pbs-plus/internal/proxmox/pbsapi"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/restoreapi"
	"github.com/pbs-plus/pbs-plus/internal/validate"
)

// SnapshotsHandler serves GET /api/v1/snapshots.
func (a *API) SnapshotsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}
		caller, ok := callerOrForbid(w, r)
		if !ok {
			return
		}

		q := r.URL.Query()
		store := strings.TrimSpace(q.Get("store"))
		ns := strings.TrimSpace(q.Get("ns"))
		destTarget := strings.TrimSpace(q.Get("target"))
		sourceTarget := strings.TrimSpace(q.Get("source_target"))
		backupID := strings.TrimSpace(q.Get("backup_id"))

		if err := validate.ValidateDatastore(store); err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}
		if err := validate.ValidateNamespace(ns); err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}
		latest, err := parseBoolQuery(r, "latest")
		if err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}

		if !caller.CanReadStore(store) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions for datastore"))
			return
		}

		authReq, err := a.authReqFactory(r.Context(), r)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		snapshots, err := a.pbsClient.HostSnapshots(r.Context(), authReq, store, ns)
		if apiErr, ok := errors.AsType[*pbsapi.Error](err); ok {
			respond.Error(w, apiErr.Status, apiErr)
			return
		}
		if err != nil {
			writeDomainError(w, err)
			return
		}

		targets, err := a.app.Target.GetAllTargets()
		if err != nil {
			writeDomainError(w, err)
			return
		}

		compatible := restoreapi.CompatibleSnapshots(snapshots, targets, destTarget)
		out := make([]restoreapi.RestoreSnapshot, 0, len(compatible))
		for _, snap := range compatible {
			if sourceTarget != "" && snap.SourceTarget != sourceTarget {
				continue
			}
			if backupID != "" && snap.BackupID != backupID {
				continue
			}
			out = append(out, snap)
		}
		if latest && len(out) > 1 {
			out = out[:1]
		}
		writeJSON(w, http.StatusOK, out)
	}
}
