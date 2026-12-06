//go:build linux

package v1api

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs/jobdb"
	"github.com/pbs-plus/pbs-plus/internal/server/verification"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/extjs"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
	"github.com/pbs-plus/pbs-plus/internal/validate"
)

type VerificationView struct {
	ID                    string `json:"id"`
	BackupJobID           string `json:"backup_job_id,omitempty"`
	Store                 string `json:"store"`
	Namespace             string `json:"namespace,omitempty"`
	Mode                  string `json:"mode"`
	TargetMode            string `json:"target_mode,omitempty"`
	Schedule              string `json:"schedule,omitempty"`
	Comment               string `json:"comment,omitempty"`
	Retry                 int    `json:"retry"`
	RetryInterval         int    `json:"retry_interval"`
	Recursive             bool   `json:"recursive"`
	RunOnBackupComplete   bool   `json:"run_on_backup_complete"`
	JobStatus             string `json:"job_status"`
	ActiveExecutionID     string `json:"active_execution_id,omitempty"`
	LastRunUPID           string `json:"last_run_upid,omitempty"`
	LastRunState          string `json:"last_run_state,omitempty"`
	LastRunEndtime        int64  `json:"last_run_endtime,omitempty"`
	LastSuccessfulUPID    string `json:"last_successful_upid,omitempty"`
	LastSuccessfulEndtime int64  `json:"last_successful_endtime,omitempty"`
	Duration              int64  `json:"duration,omitempty"`
	NextRun               int64  `json:"next_run,omitempty"`
}

type VerificationRunRequest struct {
	IdempotencyKey     string `json:"idempotency_key,omitempty"`
	Wait               bool   `json:"wait,omitempty"`
	WaitTimeoutSeconds int    `json:"wait_timeout_seconds,omitempty"`
}

func verificationToView(v coredb.VerificationJob, activeExecID string) VerificationView {
	parsed := extjs.ParseTaskStatus(v.History.LastRunState)
	running := activeExecID != "" || parsed.Category == "queued" || (v.History.LastRunUpid != "" && v.History.LastRunEndtime == 0)
	jobStatus := extjs.ClassifyJob(running, v.History, parsed)

	return VerificationView{
		ID:                    v.ID,
		BackupJobID:           v.BackupJobID,
		Store:                 v.Store,
		Namespace:             v.Namespace,
		Mode:                  v.Mode,
		TargetMode:            v.TargetMode,
		Schedule:              v.Schedule,
		Comment:               v.Comment,
		Retry:                 v.Retry,
		RetryInterval:         v.RetryInterval,
		Recursive:             v.Recursive,
		RunOnBackupComplete:   v.RunOnBackupComplete,
		JobStatus:             jobStatus,
		ActiveExecutionID:     activeExecID,
		LastRunUPID:           v.History.LastRunUpid,
		LastRunState:          v.History.LastRunState,
		LastRunEndtime:        v.History.LastRunEndtime,
		LastSuccessfulUPID:    v.History.LastSuccessfulUpid,
		LastSuccessfulEndtime: v.History.LastSuccessfulEndtime,
		Duration:              v.History.Duration,
		NextRun:               v.NextRun,
	}
}

// VerificationsHandler serves GET /api/v1/verifications.
func (a *API) VerificationsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}
		caller, ok := callerOrForbid(w, r)
		if !ok {
			return
		}

		all, err := a.app.Verification.ListVerificationJobs()
		if err != nil {
			writeDomainError(w, err)
			return
		}
		activeMap := loadActiveExecutionMap(r.Context(), a.app.Engine, jobs.WorkflowVerification)

		q := r.URL.Query()
		filterStore := strings.TrimSpace(q.Get("store"))
		filterBackupJob := strings.TrimSpace(q.Get("backup_job_id"))
		filterStatus := strings.TrimSpace(q.Get("status"))

		out := make([]VerificationView, 0, len(all))
		for _, item := range all {
			if !caller.CanReadStore(item.Store) {
				continue
			}
			if filterStore != "" && item.Store != filterStore {
				continue
			}
			if filterBackupJob != "" && item.BackupJobID != filterBackupJob {
				continue
			}
			view := verificationToView(item, activeMap[item.ID])
			if filterStatus != "" && !strings.EqualFold(view.JobStatus, filterStatus) {
				continue
			}
			out = append(out, view)
		}
		writeJSON(w, http.StatusOK, out)
	}
}

// VerificationSingleHandler serves GET /api/v1/verifications/{id}.
func (a *API) VerificationSingleHandler() http.HandlerFunc {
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

		job, err := a.app.Verification.GetVerificationJob(id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !caller.CanReadStore(job.Store) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions for verification datastore"))
			return
		}

		activeID := ""
		if a.app.Engine != nil {
			if exec, err := a.app.Engine.ActiveExecution(r.Context(), jobs.WorkflowVerification, job.ID); err == nil {
				activeID = exec.ID
			}
		}
		writeJSON(w, http.StatusOK, verificationToView(job, activeID))
	}
}

// VerificationResultsHandler serves GET /api/v1/verifications/{id}/results.
func (a *API) VerificationResultsHandler() http.HandlerFunc {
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

		job, err := a.app.Verification.GetVerificationJob(id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !caller.CanReadStore(job.Store) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions for verification datastore"))
			return
		}

		latest, err := parseBoolQuery(r, "latest")
		if err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}
		if latest {
			res, err := a.app.Verification.GetLatestVerificationResult(job.ID)
			if err != nil {
				writeDomainError(w, err)
				return
			}
			writeJSON(w, http.StatusOK, res)
			return
		}

		results, err := a.app.Verification.GetVerificationResults(job.ID)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if results == nil {
			results = []coredb.VerificationResult{}
		}
		writeJSON(w, http.StatusOK, results)
	}
}

// VerificationRunHandler serves POST /api/v1/verifications/{id}/run.
func (a *API) VerificationRunHandler() http.HandlerFunc {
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

		job, err := a.app.Verification.GetVerificationJob(id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !caller.CanTriggerVerification(job.Store) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions to trigger verification"))
			return
		}

		var req VerificationRunRequest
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
			dedupeKey = "api:verification:" + job.ID + ":" + idemKey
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

		if active, err := a.app.Engine.ActiveExecution(r.Context(), jobs.WorkflowVerification, job.ID); err == nil {
			writeActiveConflict(w, "verification", job.ID, active.ID)
			return
		} else if !errors.Is(err, jobdb.ErrNotFound) {
			writeDomainError(w, err)
			return
		}

		submitReq, err := jobs.NewWorkflowSubmit(
			jobs.WorkflowVerification,
			job.ID,
			"api",
			dedupeKey,
			jobs.VerificationInput{Web: false},
			[]string{"verification:" + job.ID},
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
			if prepErr := verification.PrepareQueue(a.app, job, false); prepErr != nil {
				log.Error(prepErr, "v1api: failed to prepare verification queue task", "verificationJobID", job.ID)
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
			Replayed:  !created,
			TimedOut:  timedOut,
			Execution: a.executionToView(r.Context(), execution, false),
		})
	}
}

// VerificationStopHandler serves POST /api/v1/verifications/{id}/stop.
func (a *API) VerificationStopHandler() http.HandlerFunc {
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

		job, err := a.app.Verification.GetVerificationJob(id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !caller.CanTriggerVerification(job.Store) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions to stop verification"))
			return
		}

		active, err := a.app.Engine.ActiveExecution(r.Context(), jobs.WorkflowVerification, job.ID)
		if errors.Is(err, jobdb.ErrNotFound) {
			writeJSON(w, http.StatusOK, StopResponse{JobID: job.ID, Stopped: false})
			return
		}
		if err != nil {
			writeDomainError(w, err)
			return
		}

		if err := verification.CancelQueued(a.app, job); err != nil {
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
