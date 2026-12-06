//go:build linux

package restoreapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/proxmox"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/cli"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/pbsapi"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/extjs"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
	"github.com/pbs-plus/pbs-plus/internal/validate"
)

var triggerAgentRestore = startCreatedRestore

type AgentRestoreRequest struct {
	ID                   string   `json:"id"`
	Store                string   `json:"store"`
	Namespace            string   `json:"namespace,omitempty"`
	DestTarget           string   `json:"dest_target"`
	SourceTarget         string   `json:"source_target,omitempty"`
	BackupJob            string   `json:"backup_job,omitempty"`
	Snapshot             string   `json:"snapshot,omitempty"`
	AllowedSourceTargets []string `json:"allowed_source_targets,omitempty"`
	SrcPath              string   `json:"src_path,omitempty"`
	DestSubpath          string   `json:"dest_subpath,omitempty"`
	Mode                 int      `json:"mode,omitempty"`
	SourceDatabase       string   `json:"source_database,omitempty"`
	DestinationDatabase  string   `json:"destination_database,omitempty"`
	ReplaceExisting      bool     `json:"replace_existing,omitempty"`
	Comment              string   `json:"comment,omitempty"`
}

type AgentRestoreResponse struct {
	ID        string `json:"id"`
	Snapshot  string `json:"snapshot"`
	UPID      string `json:"upid,omitempty"`
	State     string `json:"state,omitempty"`
	JobStatus string `json:"job_status,omitempty"`
}

func defaultAgentPBSAuthRequest(ctx context.Context) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "/", nil)
	if err != nil {
		return nil, err
	}
	token := strings.TrimSpace(cli.GetToken())
	if token != "" {
		req.Header.Set("Authorization", fmt.Sprintf("PBSAPIToken=%s:%s", proxmox.AuthID, token))
	}
	return req, nil
}

func agentRestoreResponseFromJob(app *application.Runtime, ctx context.Context, job coredb.Restore) AgentRestoreResponse {
	active := extjs.LoadActiveJobs(ctx, app.Engine, jobs.WorkflowRestore)
	flat := extjs.FlattenRestores([]coredb.Restore{job}, active)
	jobStatus := ""
	if len(flat) > 0 {
		jobStatus = flat[0].JobStatus
	}
	return AgentRestoreResponse{
		ID:        job.ID,
		Snapshot:  job.Snapshot,
		UPID:      job.History.LastRunUpid,
		State:     job.History.LastRunState,
		JobStatus: jobStatus,
	}
}

func k8sVolumeNamespace(volumeID string) string {
	v := strings.Trim(strings.TrimSpace(volumeID), "/")
	if strings.HasPrefix(v, "db/") {
		v = strings.TrimPrefix(v, "db/")
	}
	ns, _, ok := strings.Cut(v, "/")
	if !ok {
		return ""
	}
	return ns
}

func resolveAgentSnapshot(
	compatible []RestoreSnapshot,
	destTargetName string,
	req AgentRestoreRequest,
) (RestoreSnapshot, error) {
	wantSnap := strings.TrimSpace(req.Snapshot)
	if wantSnap != "" && !strings.EqualFold(wantSnap, "latest") {
		for _, s := range compatible {
			if s.Value == wantSnap {
				return s, nil
			}
		}
		return RestoreSnapshot{}, fmt.Errorf("compatible snapshot %q not found", wantSnap)
	}

	sourceTarget := strings.TrimSpace(req.SourceTarget)
	backupJob := strings.TrimSpace(req.BackupJob)
	if sourceTarget == "" && backupJob == "" {
		sourceTarget = destTargetName
	}

	for _, s := range compatible {
		if backupJob != "" && s.BackupID != backupJob {
			continue
		}
		if sourceTarget != "" && s.SourceTarget != sourceTarget {
			continue
		}
		return s, nil
	}
	return RestoreSnapshot{}, errors.New("no matching compatible snapshot found")
}

func AgentRestoreCreateHandler(
	app *application.Runtime,
	pbsClient *pbsapi.Client,
	authReqFactory func(context.Context) (*http.Request, error),
) http.HandlerFunc {
	if authReqFactory == nil {
		authReqFactory = defaultAgentPBSAuthRequest
	}
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}

		authHostname := strings.TrimSpace(r.Header.Get("X-PBS-Authenticated-Agent"))
		if authHostname == "" {
			respond.Error(w, http.StatusForbidden, errors.New("authenticated agent identity is required"))
			return
		}

		var req AgentRestoreRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
			respond.Error(w, http.StatusBadRequest, fmt.Errorf("decode restore request: %w", err))
			return
		}

		req.ID = strings.TrimSpace(req.ID)
		if req.ID != "" {
			if err := validate.ValidateJobId(req.ID); err != nil {
				respond.Error(w, http.StatusBadRequest, err)
				return
			}
		}
		req.Store = strings.TrimSpace(req.Store)
		if err := validate.ValidateDatastore(req.Store); err != nil {
			respond.Error(w, http.StatusBadRequest, err)
			return
		}
		req.Namespace = strings.TrimSpace(req.Namespace)
		if err := validate.ValidateNamespace(req.Namespace); err != nil {
			respond.Error(w, http.StatusBadRequest, err)
			return
		}
		req.DestTarget = strings.TrimSpace(req.DestTarget)
		if req.DestTarget == "" {
			respond.Error(w, http.StatusBadRequest, errors.New("dest_target is required"))
			return
		}
		if req.SrcPath == "" {
			req.SrcPath = "/"
		}
		if err := validate.ValidateSubpath("src_path", req.SrcPath); err != nil {
			respond.Error(w, http.StatusBadRequest, err)
			return
		}
		if err := validate.ValidateSubpath("dest_subpath", req.DestSubpath); err != nil {
			respond.Error(w, http.StatusBadRequest, err)
			return
		}
		if req.Mode < 0 || req.Mode > 2 {
			respond.Error(w, http.StatusBadRequest, fmt.Errorf("invalid restore mode %d", req.Mode))
			return
		}

		destTarget, err := app.Target.GetTarget(req.DestTarget)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		if !destTarget.IsAgent() || destTarget.AgentHost.Name != authHostname {
			respond.Error(w, http.StatusForbidden, fmt.Errorf("target %q does not belong to authenticated agent %q", req.DestTarget, authHostname))
			return
		}

		// Idempotent replay handling when caller supplies a deterministic restore ID.
		if req.ID != "" {
			existing, getErr := app.Restore.GetRestore(req.ID)
			if getErr == nil {
				if !existing.DestTarget.IsAgent() || existing.DestTarget.AgentHost.Name != authHostname || existing.DestTarget.Name != destTarget.Name {
					respond.Error(w, http.StatusConflict, fmt.Errorf("restore job %q already exists for another target", req.ID))
					return
				}
				resp := agentRestoreResponseFromJob(app, r.Context(), existing)
				if existing.History.LastRunUpid == "" && resp.JobStatus != "running" {
					if err := triggerAgentRestore(app, existing.ID); err != nil {
						respond.WriteErrorResponse(w, err)
						return
					}
					if refreshed, rErr := app.Restore.GetRestore(existing.ID); rErr == nil {
						resp = agentRestoreResponseFromJob(app, r.Context(), refreshed)
					}
				}
				respondJSONOK(w, resp)
				return
			} else if !errors.Is(getErr, coredb.ErrRestoreNotFound) && !errors.Is(getErr, sql.ErrNoRows) {
				respond.WriteErrorResponse(w, getErr)
				return
			}
		}

		authReq, err := authReqFactory(r.Context())
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		snapshots, err := pbsClient.HostSnapshots(r.Context(), authReq, req.Store, req.Namespace)
		if apiErr, ok := errors.AsType[*pbsapi.Error](err); ok {
			respond.Error(w, apiErr.Status, apiErr)
			return
		}
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		allTargets, err := app.Target.GetAllTargets()
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		targetByName := make(map[string]coredb.Target, len(allTargets))
		for _, t := range allTargets {
			targetByName[t.Name] = t
		}

		compatible := restoreSnapshots(snapshots, allTargets, destTarget.Name)
		resolved, err := resolveAgentSnapshot(compatible, destTarget.Name, req)
		if err != nil {
			respond.Error(w, http.StatusNotFound, err)
			return
		}

		srcTarget, ok := targetByName[resolved.SourceTarget]
		if !ok {
			respond.Error(w, http.StatusForbidden, fmt.Errorf("snapshot %q source target %q is unknown and cannot be authorized", resolved.Value, resolved.SourceTarget))
			return
		}
		if !srcTarget.IsAgent() || srcTarget.AgentHost.Name != authHostname {
			respond.Error(w, http.StatusForbidden, fmt.Errorf("snapshot source target %q does not belong to authenticated agent %q", resolved.SourceTarget, authHostname))
			return
		}

		srcNS := k8sVolumeNamespace(srcTarget.VolumeID)
		destNS := k8sVolumeNamespace(destTarget.VolumeID)
		if srcNS == "" || destNS == "" {
			respond.Error(w, http.StatusForbidden, errors.New("cross-namespace check failed: invalid Kubernetes target volume identifier"))
			return
		}
		if srcNS != destNS && !slices.Contains(req.AllowedSourceTargets, resolved.SourceTarget) {
			respond.Error(w, http.StatusForbidden, fmt.Errorf("cross-namespace restore from %q to %q is not permitted", resolved.SourceTarget, destTarget.Name))
			return
		}
		if len(req.AllowedSourceTargets) > 0 && !slices.Contains(req.AllowedSourceTargets, resolved.SourceTarget) {
			respond.Error(w, http.StatusForbidden, fmt.Errorf("source target %q is not in allowed_source_targets", resolved.SourceTarget))
			return
		}

		newRestore := coredb.Restore{
			ID:                  req.ID,
			Store:               req.Store,
			Namespace:           req.Namespace,
			Snapshot:            resolved.Value,
			SrcPath:             req.SrcPath,
			Mode:                req.Mode,
			DestTarget:          coredb.Target{Name: destTarget.Name},
			DestSubpath:         req.DestSubpath,
			Comment:             req.Comment,
			SourceDatabase:      strings.TrimSpace(req.SourceDatabase),
			DestinationDatabase: strings.TrimSpace(req.DestinationDatabase),
			ReplaceExisting:     req.ReplaceExisting,
			RemoveOnSuccess:     false,
		}
		if err := app.Restore.CreateRestore(&newRestore); err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		if err := triggerAgentRestore(app, newRestore.ID); err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		created, gErr := app.Restore.GetRestore(newRestore.ID)
		if gErr != nil {
			respondJSONOK(w, AgentRestoreResponse{ID: newRestore.ID, Snapshot: resolved.Value})
			return
		}
		respondJSONOK(w, agentRestoreResponseFromJob(app, r.Context(), created))
	}
}

func AgentRestoreStatusHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodDelete {
			respond.MethodNotAllowed(w, r)
			return
		}

		authHostname := strings.TrimSpace(r.Header.Get("X-PBS-Authenticated-Agent"))
		if authHostname == "" {
			respond.Error(w, http.StatusForbidden, errors.New("authenticated agent identity is required"))
			return
		}

		restoreID := strings.TrimSpace(r.PathValue("restore"))
		if err := validate.ValidateJobId(restoreID); err != nil {
			respond.Error(w, http.StatusBadRequest, err)
			return
		}

		if r.Method == http.MethodDelete {
			if !strings.HasPrefix(restoreID, "k8s-rr-") {
				respond.Error(w, http.StatusForbidden, errors.New("only operator-managed restore jobs may be deleted via agent API"))
				return
			}
			restore, err := app.Restore.GetRestore(restoreID)
			if err != nil {
				if errors.Is(err, coredb.ErrRestoreNotFound) || errors.Is(err, sql.ErrNoRows) {
					respondJSONOK(w, map[string]string{"id": restoreID})
					return
				}
				respond.WriteErrorResponse(w, err)
				return
			}
			if !restore.DestTarget.IsAgent() || restore.DestTarget.AgentHost.Name != authHostname {
				respond.Error(w, http.StatusForbidden, fmt.Errorf("restore job %q does not belong to authenticated agent %q", restoreID, authHostname))
				return
			}
			resp := agentRestoreResponseFromJob(app, r.Context(), restore)
			if resp.JobStatus == "running" {
				respond.Error(w, http.StatusConflict, fmt.Errorf("restore job %q is still running", restoreID))
				return
			}
			if err := app.Restore.DeleteRestore(restoreID); err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}
			respondJSONOK(w, map[string]string{"id": restoreID})
			return
		}

		restore, err := app.Restore.GetRestore(restoreID)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		if !restore.DestTarget.IsAgent() || restore.DestTarget.AgentHost.Name != authHostname {
			respond.Error(w, http.StatusForbidden, fmt.Errorf("restore job %q does not belong to authenticated agent %q", restoreID, authHostname))
			return
		}

		respondJSONOK(w, agentRestoreResponseFromJob(app, r.Context(), restore))
	}
}

func respondJSONOK(w http.ResponseWriter, payload any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		log.Error(err, "")
	}
}
