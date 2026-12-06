//go:build linux

package v1api

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/pbsapi"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs/jobdb"
	"github.com/pbs-plus/pbs-plus/internal/server/restore"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/extjs"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/restoreapi"
	"github.com/pbs-plus/pbs-plus/internal/validate"
)

type RestoreView struct {
	ID                  string        `json:"id"`
	Store               string        `json:"store"`
	Namespace           string        `json:"namespace,omitempty"`
	Snapshot            string        `json:"snapshot"`
	SrcPath             string        `json:"src_path,omitempty"`
	DestTarget          string        `json:"dest_target"`
	DestSubpath         string        `json:"dest_subpath,omitempty"`
	Mode                int           `json:"mode"`
	Comment             string        `json:"comment,omitempty"`
	SourceDatabase      string        `json:"source_database,omitempty"`
	DestinationDatabase string        `json:"destination_database,omitempty"`
	ReplaceExisting     bool          `json:"replace_existing,omitempty"`
	RemoveOnSuccess     bool          `json:"remove_on_success,omitempty"`
	JobStatus           string        `json:"job_status"`
	ActiveExecutionID   string        `json:"active_execution_id,omitempty"`
	LastRunUPID         string        `json:"last_run_upid,omitempty"`
	LastRunState        string        `json:"last_run_state,omitempty"`
	LastRunEndtime      int64         `json:"last_run_endtime,omitempty"`
	Duration            int64         `json:"duration,omitempty"`
	RecentRuns          []TaskSummary `json:"recent_runs,omitempty"`
}

type RestoreRunRequest struct {
	SkipCheck          *bool  `json:"skip_check,omitempty"`
	IdempotencyKey     string `json:"idempotency_key,omitempty"`
	Wait               bool   `json:"wait,omitempty"`
	WaitTimeoutSeconds int    `json:"wait_timeout_seconds,omitempty"`
}

type RestoreTriggerRequest struct {
	ID                         string `json:"id,omitempty"`
	Store                      string `json:"store"`
	Namespace                  string `json:"namespace,omitempty"`
	Snapshot                   string `json:"snapshot,omitempty"`
	SourceTarget               string `json:"source_target,omitempty"`
	BackupID                   string `json:"backup_id,omitempty"`
	SrcPath                    string `json:"src_path,omitempty"`
	DestTarget                 string `json:"dest_target"`
	DestSubpath                string `json:"dest_subpath,omitempty"`
	Mode                       int    `json:"mode,omitempty"`
	SourceDatabase             string `json:"source_database,omitempty"`
	DestinationDatabase        string `json:"destination_database,omitempty"`
	ReplaceExisting            bool   `json:"replace_existing,omitempty"`
	DovecotSourceUsername      string `json:"dovecot_source_username,omitempty"`
	DovecotDestinationUsername string `json:"dovecot_destination_username,omitempty"`
	DovecotMailbox             string `json:"dovecot_mailbox,omitempty"`
	DovecotDestinationMailbox  string `json:"dovecot_destination_mailbox,omitempty"`
	DovecotMessages            string `json:"dovecot_messages,omitempty"`
	PreScript                  string `json:"pre_script,omitempty"`
	PostScript                 string `json:"post_script,omitempty"`
	Comment                    string `json:"comment,omitempty"`
	RemoveOnSuccess            *bool  `json:"remove_on_success,omitempty"`
	Retry                      int    `json:"retry,omitempty"`
	RetryInterval              int    `json:"retry_interval,omitempty"`
	SkipCheck                  *bool  `json:"skip_check,omitempty"`
	IdempotencyKey             string `json:"idempotency_key,omitempty"`
	Wait                       bool   `json:"wait,omitempty"`
	WaitTimeoutSeconds         int    `json:"wait_timeout_seconds,omitempty"`
}

func restoreToView(r coredb.Restore, activeExecID string, includeRecent bool) RestoreView {
	parsed := extjs.ParseTaskStatus(r.History.LastRunState)
	running := activeExecID != "" || parsed.Category == "queued" || (r.History.LastRunUpid != "" && r.History.LastRunEndtime == 0)
	jobStatus := extjs.ClassifyJob(running, r.History, parsed)

	v := RestoreView{
		ID:                  r.ID,
		Store:               r.Store,
		Namespace:           r.Namespace,
		Snapshot:            r.Snapshot,
		SrcPath:             r.SrcPath,
		DestTarget:          r.DestTarget.Name,
		DestSubpath:         r.DestSubpath,
		Mode:                r.Mode,
		Comment:             r.Comment,
		SourceDatabase:      r.SourceDatabase,
		DestinationDatabase: r.DestinationDatabase,
		ReplaceExisting:     r.ReplaceExisting,
		RemoveOnSuccess:     r.RemoveOnSuccess,
		JobStatus:           jobStatus,
		ActiveExecutionID:   activeExecID,
		LastRunUPID:         r.History.LastRunUpid,
		LastRunState:        r.History.LastRunState,
		LastRunEndtime:      r.History.LastRunEndtime,
		Duration:            r.History.Duration,
	}
	if includeRecent {
		v.RecentRuns = taskSummariesFromCoreTasks(r.RecentTasks(extjs.RecentRunCount))
	}
	return v
}

// RestoresHandler serves GET /api/v1/restores.
func (a *API) RestoresHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}
		caller, ok := callerOrForbid(w, r)
		if !ok {
			return
		}

		all, err := a.app.Restore.GetAllRestores()
		if err != nil {
			writeDomainError(w, err)
			return
		}
		activeMap := loadActiveExecutionMap(r.Context(), a.app.Engine, jobs.WorkflowRestore)

		q := r.URL.Query()
		filterStore := strings.TrimSpace(q.Get("store"))
		filterTarget := strings.TrimSpace(q.Get("dest_target"))
		filterNS := strings.TrimSpace(q.Get("ns"))
		filterStatus := strings.TrimSpace(q.Get("status"))

		out := make([]RestoreView, 0, len(all))
		for _, item := range all {
			if !caller.CanReadStore(item.Store) {
				continue
			}
			if filterStore != "" && item.Store != filterStore {
				continue
			}
			if filterTarget != "" && item.DestTarget.Name != filterTarget {
				continue
			}
			if filterNS != "" && item.Namespace != filterNS {
				continue
			}
			view := restoreToView(item, activeMap[item.ID], false)
			if filterStatus != "" && !strings.EqualFold(view.JobStatus, filterStatus) {
				continue
			}
			out = append(out, view)
		}
		writeJSON(w, http.StatusOK, out)
	}
}

// RestoreSingleHandler serves GET /api/v1/restores/{id}.
func (a *API) RestoreSingleHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}
		caller, ok := callerOrForbid(w, r)
		if !ok {
			return
		}

		id := strings.TrimSpace(r.PathValue("id"))
		if err := validate.ValidateJobId(id); err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}

		job, err := a.app.Restore.GetRestore(id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !caller.CanReadStore(job.Store) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions for restore datastore"))
			return
		}

		activeID := ""
		if a.app.Engine != nil {
			if exec, err := a.app.Engine.ActiveExecution(r.Context(), jobs.WorkflowRestore, job.ID); err == nil {
				activeID = exec.ID
			}
		}
		writeJSON(w, http.StatusOK, restoreToView(job, activeID, true))
	}
}

// RestoreRunsHandler serves GET /api/v1/restores/{id}/runs.
func (a *API) RestoreRunsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}
		caller, ok := callerOrForbid(w, r)
		if !ok {
			return
		}

		id := strings.TrimSpace(r.PathValue("id"))
		if err := validate.ValidateJobId(id); err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}

		job, err := a.app.Restore.GetRestore(id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !caller.CanReadStore(job.Store) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions for restore datastore"))
			return
		}

		execViews := []ExecutionView{}
		if a.app.Engine != nil {
			execs, err := a.app.Engine.ListExecutions(r.Context(), jobdb.ListExecutionsFilter{
				Kind:         jobs.WorkflowRestore,
				DefinitionID: job.ID,
				Limit:        20,
			})
			if err != nil {
				writeDomainError(w, err)
				return
			}
			execViews = a.executionsToViews(r.Context(), execs)
		}

		writeJSON(w, http.StatusOK, JobRunsView{
			JobID:      job.ID,
			Tasks:      taskSummariesFromCoreTasks(job.GetAllUPIDs()),
			Executions: execViews,
		})
	}
}

// RestoreRunHandler serves POST /api/v1/restores/{id}/run.
func (a *API) RestoreRunHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}
		caller, ok := callerOrForbid(w, r)
		if !ok {
			return
		}
		if !requireEngine(w, a.app) {
			return
		}

		id := strings.TrimSpace(r.PathValue("id"))
		if err := validate.ValidateJobId(id); err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}

		job, err := a.app.Restore.GetRestore(id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !caller.CanTriggerRestore(job.Store) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions to trigger restore"))
			return
		}

		var req RestoreRunRequest
		if !decodeOptionalJSON(w, r, &req) {
			return
		}

		idemKey, err := idempotencyKeyFromRequest(r, req.IdempotencyKey)
		if err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}
		dedupeKey := ""
		if idemKey != "" {
			dedupeKey = "api:restore:" + job.ID + ":" + idemKey
			existing, getErr := a.app.Engine.GetByDedupeKey(r.Context(), dedupeKey)
			if getErr == nil {
				timedOut := false
				if req.Wait && !isTerminalExecutionState(existing.State) {
					var waitErr error
					existing, timedOut, waitErr = waitForExecution(w, r, a.app.Engine, existing.ID, req.WaitTimeoutSeconds)
					if waitErr != nil && r.Context().Err() != nil {
						return
					}
				}
				writeTriggerResult(w, http.StatusOK, TriggerResponse{
					JobID:     job.ID,
					RestoreID: job.ID,
					Snapshot:  job.Snapshot,
					Replayed:  true,
					TimedOut:  timedOut,
					Execution: a.executionToView(r.Context(), existing, false),
				})
				return
			} else if !errors.Is(getErr, jobdb.ErrNotFound) {
				writeDomainError(w, getErr)
				return
			}
		}

		if active, err := a.app.Engine.ActiveExecution(r.Context(), jobs.WorkflowRestore, job.ID); err == nil {
			writeActiveConflict(w, "restore", job.ID, active.ID)
			return
		} else if !errors.Is(err, jobdb.ErrNotFound) {
			writeDomainError(w, err)
			return
		}

		skipCheck := true
		if req.SkipCheck != nil {
			skipCheck = *req.SkipCheck
		}

		submitReq, err := jobs.NewWorkflowSubmit(
			jobs.WorkflowRestore,
			job.ID,
			"api",
			dedupeKey,
			jobs.RestoreInput{SkipCheck: skipCheck, Web: false},
			[]string{"restore:" + job.ID},
			job.Retry+1,
			time.Duration(max(job.RetryInterval, 1))*time.Minute,
		)
		if err != nil {
			writeDomainError(w, err)
			return
		}

		execution, created, err := a.app.Engine.Submit(r.Context(), submitReq)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if created {
			if prepErr := restore.PrepareQueue(a.app, job, false); prepErr != nil {
				log.Error(prepErr, "v1api: failed to prepare restore queue task", "restoreID", job.ID)
			}
		}

		timedOut := false
		status := http.StatusAccepted
		if !created {
			status = http.StatusOK
		}
		if req.Wait {
			waited, tOut, waitErr := waitForExecution(w, r, a.app.Engine, execution.ID, req.WaitTimeoutSeconds)
			if waitErr != nil && r.Context().Err() != nil {
				return
			}
			if waitErr == nil {
				execution = waited
			}
			timedOut = tOut
			if !timedOut {
				status = http.StatusOK
			}
		}

		writeTriggerResult(w, status, TriggerResponse{
			JobID:     job.ID,
			RestoreID: job.ID,
			Snapshot:  job.Snapshot,
			Replayed:  !created,
			TimedOut:  timedOut,
			Execution: a.executionToView(r.Context(), execution, false),
		})
	}
}

// RestoreStopHandler serves POST /api/v1/restores/{id}/stop.
func (a *API) RestoreStopHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}
		caller, ok := callerOrForbid(w, r)
		if !ok {
			return
		}
		if !requireEngine(w, a.app) {
			return
		}

		id := strings.TrimSpace(r.PathValue("id"))
		if err := validate.ValidateJobId(id); err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}

		job, err := a.app.Restore.GetRestore(id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !caller.CanTriggerRestore(job.Store) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions to stop restore"))
			return
		}

		active, err := a.app.Engine.ActiveExecution(r.Context(), jobs.WorkflowRestore, job.ID)
		if errors.Is(err, jobdb.ErrNotFound) {
			writeJSON(w, http.StatusOK, StopResponse{JobID: job.ID, Stopped: false})
			return
		}
		if err != nil {
			writeDomainError(w, err)
			return
		}

		if err := restore.CancelQueued(a.app, job); err != nil {
			writeDomainError(w, err)
			return
		}

		state := active.State
		if updated, getErr := a.app.Engine.Get(r.Context(), active.ID); getErr == nil {
			state = updated.State
		}
		writeJSON(w, http.StatusOK, StopResponse{
			JobID:       job.ID,
			ExecutionID: active.ID,
			Stopped:     true,
			State:       state,
		})
	}
}

func resolveTriggerSnapshot(
	compatible []restoreapi.RestoreSnapshot,
	destTargetName string,
	req RestoreTriggerRequest,
) (string, error) {
	want := strings.TrimSpace(req.Snapshot)
	if want != "" && !strings.EqualFold(want, "latest") {
		if err := validate.ValidateSnapshot(want); err != nil {
			return "", err
		}
		return want, nil
	}

	sourceTarget := strings.TrimSpace(req.SourceTarget)
	backupID := strings.TrimSpace(req.BackupID)
	if sourceTarget == "" && backupID == "" {
		sourceTarget = destTargetName
	}

	for _, snap := range compatible {
		if backupID != "" && snap.BackupID != backupID {
			continue
		}
		if sourceTarget != "" && snap.SourceTarget != sourceTarget {
			continue
		}
		return snap.Value, nil
	}
	return "", errors.New("no matching compatible snapshot found")
}

// RestoreTriggerHandler serves POST /api/v1/restores/trigger for ad-hoc one-shot restores.
func (a *API) RestoreTriggerHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}
		caller, ok := callerOrForbid(w, r)
		if !ok {
			return
		}
		if !requireEngine(w, a.app) {
			return
		}

		var req RestoreTriggerRequest
		if !decodeRequiredJSON(w, r, &req) {
			return
		}

		req.ID = strings.TrimSpace(req.ID)
		if req.ID != "" {
			if err := validate.ValidateJobId(req.ID); err != nil {
				respond.BadRequest(w, "%v", err)
				return
			}
		}
		req.Store = strings.TrimSpace(req.Store)
		if err := validate.ValidateDatastore(req.Store); err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}
		req.Namespace = strings.TrimSpace(req.Namespace)
		if err := validate.ValidateNamespace(req.Namespace); err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}
		req.DestTarget = strings.TrimSpace(req.DestTarget)
		if req.DestTarget == "" {
			respond.BadRequest(w, "dest_target is required")
			return
		}
		if !caller.CanTriggerRestore(req.Store) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions to trigger restore"))
			return
		}

		if req.SrcPath == "" {
			req.SrcPath = "/"
		}
		if err := validate.ValidateSubpath("src_path", req.SrcPath); err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}
		if err := validate.ValidateSubpath("dest_subpath", req.DestSubpath); err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}
		if err := validate.ValidateScriptPath("pre_script", req.PreScript); err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}
		if err := validate.ValidateScriptPath("post_script", req.PostScript); err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}
		if req.Mode < 0 || req.Mode > 2 {
			respond.BadRequest(w, "invalid restore mode %d", req.Mode)
			return
		}
		if req.Retry < 0 {
			respond.BadRequest(w, "retry must be non-negative")
			return
		}
		retryInterval := req.RetryInterval
		if retryInterval <= 0 {
			retryInterval = 1
		}

		idemKey, err := idempotencyKeyFromRequest(r, req.IdempotencyKey)
		if err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}
		dedupeKey := ""
		if idemKey != "" {
			dedupeKey = "api:restore-trigger:" + idemKey
			existing, getErr := a.app.Engine.GetByDedupeKey(r.Context(), dedupeKey)
			if getErr == nil {
				timedOut := false
				if req.Wait && !isTerminalExecutionState(existing.State) {
					var waitErr error
					existing, timedOut, waitErr = waitForExecution(w, r, a.app.Engine, existing.ID, req.WaitTimeoutSeconds)
					if waitErr != nil && r.Context().Err() != nil {
						return
					}
				}
				snapshot := req.Snapshot
				if restored, rErr := a.app.Restore.GetRestore(existing.DefinitionID); rErr == nil {
					snapshot = restored.Snapshot
				}
				writeTriggerResult(w, http.StatusOK, TriggerResponse{
					JobID:     existing.DefinitionID,
					RestoreID: existing.DefinitionID,
					Snapshot:  snapshot,
					Replayed:  true,
					TimedOut:  timedOut,
					Execution: a.executionToView(r.Context(), existing, false),
				})
				return
			} else if !errors.Is(getErr, jobdb.ErrNotFound) {
				writeDomainError(w, getErr)
				return
			}
		}

		destTarget, err := a.app.Target.GetTarget(req.DestTarget)
		if err != nil {
			writeDomainError(w, err)
			return
		}

		resolvedSnapshot := strings.TrimSpace(req.Snapshot)
		if resolvedSnapshot == "" || strings.EqualFold(resolvedSnapshot, "latest") {
			authReq, err := a.authReqFactory(r.Context(), r)
			if err != nil {
				writeDomainError(w, err)
				return
			}
			snapshots, err := a.pbsClient.HostSnapshots(r.Context(), authReq, req.Store, req.Namespace)
			if apiErr, ok := errors.AsType[*pbsapi.Error](err); ok {
				respond.Error(w, apiErr.Status, apiErr)
				return
			}
			if err != nil {
				writeDomainError(w, err)
				return
			}
			allTargets, err := a.app.Target.GetAllTargets()
			if err != nil {
				writeDomainError(w, err)
				return
			}
			compatible := restoreapi.CompatibleSnapshots(snapshots, allTargets, destTarget.Name)
			resolvedSnapshot, err = resolveTriggerSnapshot(compatible, destTarget.Name, req)
			if err != nil {
				respond.NotFound(w, "%v", err)
				return
			}
		} else if err := validate.ValidateSnapshot(resolvedSnapshot); err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}

		restoreID := req.ID
		if restoreID == "" && idemKey != "" {
			sum := sha256.Sum256([]byte(idemKey))
			restoreID = "api-rr-" + hex.EncodeToString(sum[:])[:12]
		}

		removeOnSuccess := true
		if req.RemoveOnSuccess != nil {
			removeOnSuccess = *req.RemoveOnSuccess
		}
		skipCheck := true
		if req.SkipCheck != nil {
			skipCheck = *req.SkipCheck
		}

		newRestore := coredb.Restore{
			ID:                         restoreID,
			Store:                      req.Store,
			Namespace:                  req.Namespace,
			Snapshot:                   resolvedSnapshot,
			SrcPath:                    req.SrcPath,
			Mode:                       req.Mode,
			DestTarget:                 coredb.Target{Name: destTarget.Name},
			DestSubpath:                req.DestSubpath,
			PreScript:                  req.PreScript,
			PostScript:                 req.PostScript,
			Comment:                    req.Comment,
			Retry:                      req.Retry,
			RetryInterval:              retryInterval,
			SourceDatabase:             strings.TrimSpace(req.SourceDatabase),
			DestinationDatabase:        strings.TrimSpace(req.DestinationDatabase),
			DovecotSourceUsername:      strings.TrimSpace(req.DovecotSourceUsername),
			DovecotDestinationUsername: strings.TrimSpace(req.DovecotDestinationUsername),
			DovecotMailbox:             strings.TrimSpace(req.DovecotMailbox),
			DovecotDestinationMailbox:  strings.TrimSpace(req.DovecotDestinationMailbox),
			DovecotMessages:            strings.TrimSpace(req.DovecotMessages),
			ReplaceExisting:            req.ReplaceExisting,
			RemoveOnSuccess:            removeOnSuccess,
		}
		if err := a.app.Restore.CreateRestore(&newRestore); err != nil {
			writeDomainError(w, err)
			return
		}

		submitReq, err := jobs.NewWorkflowSubmit(
			jobs.WorkflowRestore,
			newRestore.ID,
			"api",
			dedupeKey,
			jobs.RestoreInput{SkipCheck: skipCheck, Web: false},
			[]string{"restore:" + newRestore.ID},
			newRestore.Retry+1,
			time.Duration(max(newRestore.RetryInterval, 1))*time.Minute,
		)
		if err != nil {
			if delErr := a.app.Restore.DeleteRestore(newRestore.ID); delErr != nil {
				log.Error(delErr, "v1api: failed to roll back restore after submit build failure", "restoreID", newRestore.ID)
			}
			writeDomainError(w, err)
			return
		}

		execution, created, err := a.app.Engine.Submit(r.Context(), submitReq)
		if err != nil {
			if delErr := a.app.Restore.DeleteRestore(newRestore.ID); delErr != nil {
				log.Error(delErr, "v1api: failed to roll back restore after engine submit failure", "restoreID", newRestore.ID)
			}
			writeDomainError(w, err)
			return
		}

		if created {
			if prepErr := restore.PrepareQueue(a.app, newRestore, false); prepErr != nil {
				log.Error(prepErr, "v1api: failed to prepare triggered restore queue task", "restoreID", newRestore.ID)
			}
		}

		timedOut := false
		status := http.StatusAccepted
		if !created {
			status = http.StatusOK
		}
		if req.Wait {
			waited, tOut, waitErr := waitForExecution(w, r, a.app.Engine, execution.ID, req.WaitTimeoutSeconds)
			if waitErr != nil && r.Context().Err() != nil {
				return
			}
			if waitErr == nil {
				execution = waited
			}
			timedOut = tOut
			if !timedOut {
				status = http.StatusOK
			}
		}

		writeTriggerResult(w, status, TriggerResponse{
			JobID:     newRestore.ID,
			RestoreID: newRestore.ID,
			Snapshot:  resolvedSnapshot,
			Replayed:  !created,
			TimedOut:  timedOut,
			Execution: a.executionToView(r.Context(), execution, false),
		})
	}
}
