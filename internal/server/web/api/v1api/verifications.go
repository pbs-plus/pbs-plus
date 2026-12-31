//go:build linux

package v1api

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/verification"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/extjs"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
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
		caller, ok := a.guardRequest(w, r, http.MethodGet, false)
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
		caller, id, ok := a.guardJobRequest(w, r, http.MethodGet, false)
		if !ok {
			return
		}

		job, err := a.app.Verification.GetVerificationJob(id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !requireScope(w, caller.CanReadStore(job.Store), "insufficient PBS permissions for verification datastore") {
			return
		}

		activeID := a.activeExecutionID(r.Context(), jobs.WorkflowVerification, job.ID)
		writeJSON(w, http.StatusOK, verificationToView(job, activeID))
	}
}

// VerificationResultsHandler serves GET /api/v1/verifications/{id}/results.
func (a *API) VerificationResultsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, id, ok := a.guardJobRequest(w, r, http.MethodGet, false)
		if !ok {
			return
		}

		job, err := a.app.Verification.GetVerificationJob(id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !requireScope(w, caller.CanReadStore(job.Store), "insufficient PBS permissions for verification datastore") {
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
		caller, id, ok := a.guardJobRequest(w, r, http.MethodPost, true)
		if !ok {
			return
		}

		job, err := a.app.Verification.GetVerificationJob(id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !requireScope(w, caller.CanTriggerVerification(job.Store), "insufficient PBS permissions to trigger verification") {
			return
		}

		var req VerificationRunRequest
		if !decodeOptionalJSON(w, r, &req) {
			return
		}

		a.triggerJobExecution(w, r, jobTriggerSpec{
			workflowKind:       jobs.WorkflowVerification,
			jobKindLabel:       "verification",
			jobID:              job.ID,
			idempotencyKey:     req.IdempotencyKey,
			wait:               req.Wait,
			waitTimeoutSeconds: req.WaitTimeoutSeconds,
			input:              jobs.VerificationInput{Web: false},
			locks:              []string{"verification:" + job.ID},
			maxAttempts:        job.Retry + 1,
			retryInterval:      time.Duration(max(job.RetryInterval, 1)) * time.Minute,
			onCreated: func(ctx context.Context) {
				if prepErr := verification.PrepareQueue(ctx, a.app, job, false); prepErr != nil {
					log.Error(prepErr, "v1api: failed to prepare verification queue task", "verificationJobID", job.ID)
				}
			},
		})
	}
}

// VerificationStopHandler serves POST /api/v1/verifications/{id}/stop.
func (a *API) VerificationStopHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, id, ok := a.guardJobRequest(w, r, http.MethodPost, true)
		if !ok {
			return
		}

		job, err := a.app.Verification.GetVerificationJob(id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !requireScope(w, caller.CanTriggerVerification(job.Store), "insufficient PBS permissions to stop verification") {
			return
		}

		a.stopJobExecution(w, r, jobs.WorkflowVerification, job.ID, func(ctx context.Context) error {
			return verification.CancelQueued(ctx, a.app, job)
		})
	}
}
