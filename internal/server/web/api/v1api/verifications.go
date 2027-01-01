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
		JobStatus:             jobStatus(activeExecID, v.History),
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

func (a *API) getVerificationJob(_ context.Context, id string) (coredb.VerificationJob, error) {
	return a.app.Verification.GetVerificationJob(id)
}

func (a *API) readVerificationLookup() jobLookup[coredb.VerificationJob] {
	return jobLookup[coredb.VerificationJob]{
		method:       http.MethodGet,
		fetch:        a.getVerificationJob,
		allowed:      func(c Caller, item coredb.VerificationJob) bool { return c.CanReadStore(item.Store) },
		forbiddenMsg: "insufficient PBS permissions for verification datastore",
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

		filterBackupJob := strings.TrimSpace(r.URL.Query().Get("backup_job_id"))

		writeFilteredJobList(a, w, r, caller, jobListSpec[coredb.VerificationJob, VerificationView]{
			workflowKind: jobs.WorkflowVerification,
			items:        all,
			id:           func(item coredb.VerificationJob) string { return item.ID },
			store:        func(item coredb.VerificationJob) string { return item.Store },
			match: func(item coredb.VerificationJob) bool {
				return filterBackupJob == "" || item.BackupJobID == filterBackupJob
			},
			toView: func(_ context.Context, item coredb.VerificationJob, activeExecID string) (VerificationView, string) {
				v := verificationToView(item, activeExecID)
				return v, v.JobStatus
			},
		})
	}
}

// VerificationSingleHandler serves GET /api/v1/verifications/{id}.
func (a *API) VerificationSingleHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		job, ok := loadAuthorizedJob(a, w, r, a.readVerificationLookup())
		if !ok {
			return
		}

		writeSingleJobView(a, w, r, jobs.WorkflowVerification, job.ID, func(_ context.Context, activeID string) VerificationView {
			return verificationToView(job, activeID)
		})
	}
}

// VerificationResultsHandler serves GET /api/v1/verifications/{id}/results.
func (a *API) VerificationResultsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		job, ok := loadAuthorizedJob(a, w, r, a.readVerificationLookup())
		if !ok {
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
		job, ok := loadAuthorizedJob(a, w, r, jobLookup[coredb.VerificationJob]{
			method:       http.MethodPost,
			needEngine:   true,
			fetch:        a.getVerificationJob,
			allowed:      func(c Caller, item coredb.VerificationJob) bool { return c.CanTriggerVerification(item.Store) },
			forbiddenMsg: "insufficient PBS permissions to trigger verification",
		})
		if !ok {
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
		job, ok := loadAuthorizedJob(a, w, r, jobLookup[coredb.VerificationJob]{
			method:       http.MethodPost,
			needEngine:   true,
			fetch:        a.getVerificationJob,
			allowed:      func(c Caller, item coredb.VerificationJob) bool { return c.CanTriggerVerification(item.Store) },
			forbiddenMsg: "insufficient PBS permissions to stop verification",
		})
		if !ok {
			return
		}

		a.stopJobExecution(w, r, jobs.WorkflowVerification, job.ID, func(ctx context.Context) error {
			return verification.CancelQueued(ctx, a.app, job)
		})
	}
}
