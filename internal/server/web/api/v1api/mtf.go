//go:build linux

package v1api

import (
	"context"
	"net/http"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/mtf"
	"github.com/pbs-plus/pbs-plus/internal/server/mtf/mtfdb"
)

type MtfJobView struct {
	ID                    string `json:"id"`
	SourceKind            string `json:"source_kind"`
	SourceRef             string `json:"source_ref"`
	SourceLabel           string `json:"source_label,omitempty"`
	Datastore             string `json:"datastore"`
	Namespace             string `json:"namespace,omitempty"`
	Comment               string `json:"comment,omitempty"`
	Spanning              bool   `json:"spanning"`
	OverwriteMappings     bool   `json:"overwrite_mappings"`
	KeepLoaded            bool   `json:"keep_loaded"`
	Changer               string `json:"changer,omitempty"`
	Drive                 string `json:"drive,omitempty"`
	JobStatus             string `json:"job_status"`
	ActiveExecutionID     string `json:"active_execution_id,omitempty"`
	LastRunUPID           string `json:"last_run_upid,omitempty"`
	LastRunState          string `json:"last_run_state,omitempty"`
	LastRunEndtime        int64  `json:"last_run_endtime,omitempty"`
	LastSuccessfulUPID    string `json:"last_successful_upid,omitempty"`
	LastSuccessfulEndtime int64  `json:"last_successful_endtime,omitempty"`
	Duration              int64  `json:"duration,omitempty"`
	CreatedAt             int64  `json:"created_at,omitempty"`
}

type MtfRunRequest struct {
	IdempotencyKey     string `json:"idempotency_key,omitempty"`
	Wait               bool   `json:"wait,omitempty"`
	WaitTimeoutSeconds int    `json:"wait_timeout_seconds,omitempty"`
}

func mtfJobToView(j mtfdb.MTFJob, activeExecID string) MtfJobView {
	hist := coredb.JobHistory{
		LastRunUpid:           j.History.LastRunUpid,
		LastRunStarttime:      j.History.LastRunStarttime,
		LastRunState:          j.History.LastRunState,
		LastRunStatus:         j.History.LastRunStatus,
		LastRunEndtime:        j.History.LastRunEndtime,
		LastSuccessfulEndtime: j.History.LastSuccessfulEndtime,
		LastSuccessfulUpid:    j.History.LastSuccessfulUpid,
		RetryCount:            j.History.RetryCount,
		Duration:              j.History.Duration,
	}
	return MtfJobView{
		ID:                    j.ID,
		SourceKind:            j.SourceKind,
		SourceRef:             j.SourceRef,
		SourceLabel:           j.SourceLabel,
		Datastore:             j.Datastore,
		Namespace:             j.Namespace,
		Comment:               j.Comment,
		Spanning:              j.Spanning,
		OverwriteMappings:     j.OverwriteMappings,
		KeepLoaded:            j.KeepLoaded,
		Changer:               j.Changer,
		Drive:                 j.Drive,
		JobStatus:             jobStatus(activeExecID, hist),
		ActiveExecutionID:     activeExecID,
		LastRunUPID:           j.History.LastRunUpid,
		LastRunState:          j.History.LastRunState,
		LastRunEndtime:        j.History.LastRunEndtime,
		LastSuccessfulUPID:    j.History.LastSuccessfulUpid,
		LastSuccessfulEndtime: j.History.LastSuccessfulEndtime,
		Duration:              j.History.Duration,
		CreatedAt:             j.CreatedAt,
	}
}

func (a *API) listMtfJobs(ctx context.Context) ([]mtfdb.MTFJob, error) {
	if a.app == nil || a.app.MtfDB == nil {
		return nil, errMtfStoreUnavailable
	}
	return a.app.MtfDB.ListMtfJobs(ctx)
}

func (a *API) getMtfJob(ctx context.Context, id string) (mtfdb.MTFJob, error) {
	if a.app == nil || a.app.MtfDB == nil {
		return mtfdb.MTFJob{}, errMtfStoreUnavailable
	}
	return a.app.MtfDB.GetMtfJob(ctx, id)
}

func (a *API) readMtfJobLookup() jobLookup[mtfdb.MTFJob] {
	return jobLookup[mtfdb.MTFJob]{
		method:       http.MethodGet,
		fetch:        a.getMtfJob,
		allowed:      func(c Caller, item mtfdb.MTFJob) bool { return c.CanReadStore(item.Datastore) },
		forbiddenMsg: "insufficient PBS permissions for MTF job datastore",
	}
}

// MtfJobsHandler serves GET /api/v1/mtf-jobs.
func (a *API) MtfJobsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, ok := a.guardRequest(w, r, http.MethodGet, false)
		if !ok {
			return
		}

		all, err := a.listMtfJobs(r.Context())
		if err != nil {
			writeDomainError(w, err)
			return
		}

		writeFilteredJobList(a, w, r, caller, jobListSpec[mtfdb.MTFJob, MtfJobView]{
			workflowKind: jobs.WorkflowMtfMigration,
			items:        all,
			id:           func(item mtfdb.MTFJob) string { return item.ID },
			store:        func(item mtfdb.MTFJob) string { return item.Datastore },
			toView: func(_ context.Context, item mtfdb.MTFJob, activeExecID string) (MtfJobView, string) {
				v := mtfJobToView(item, activeExecID)
				return v, v.JobStatus
			},
		})
	}
}

// MtfJobSingleHandler serves GET /api/v1/mtf-jobs/{id}.
func (a *API) MtfJobSingleHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		job, ok := loadAuthorizedJob(a, w, r, a.readMtfJobLookup())
		if !ok {
			return
		}

		writeSingleJobView(a, w, r, jobs.WorkflowMtfMigration, job.ID, func(_ context.Context, activeID string) MtfJobView {
			return mtfJobToView(job, activeID)
		})
	}
}

// MtfJobRunsHandler serves GET /api/v1/mtf-jobs/{id}/runs.
func (a *API) MtfJobRunsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		job, ok := loadAuthorizedJob(a, w, r, a.readMtfJobLookup())
		if !ok {
			return
		}

		a.writeJobRuns(w, r, jobs.WorkflowMtfMigration, job.ID, func(context.Context) []TaskSummary {
			tasks := []TaskSummary{}
			if job.History.LastRunUpid != "" {
				tasks = append(tasks, taskSummaryFromHistory(job.History.LastRunUpid, job.History.LastRunStarttime, job.History.LastRunEndtime, job.History.LastRunState))
			}
			return tasks
		})
	}
}

// MtfJobRunHandler serves POST /api/v1/mtf-jobs/{id}/run.
func (a *API) MtfJobRunHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		job, ok := loadAuthorizedJob(a, w, r, jobLookup[mtfdb.MTFJob]{
			method:       http.MethodPost,
			needEngine:   true,
			fetch:        a.getMtfJob,
			allowed:      func(c Caller, item mtfdb.MTFJob) bool { return c.CanTriggerMtf(item.Datastore) },
			forbiddenMsg: "insufficient PBS permissions to trigger MTF job",
		})
		if !ok {
			return
		}

		var req MtfRunRequest
		if !decodeOptionalJSON(w, r, &req) {
			return
		}

		a.triggerJobExecution(w, r, jobTriggerSpec{
			workflowKind:       jobs.WorkflowMtfMigration,
			jobKindLabel:       "mtf",
			jobID:              job.ID,
			idempotencyKey:     req.IdempotencyKey,
			wait:               req.Wait,
			waitTimeoutSeconds: req.WaitTimeoutSeconds,
			input:              struct{}{},
			locks:              []string{"mtf:" + job.ID, "mtf-tape"},
			maxAttempts:        1,
			retryInterval:      time.Minute,
			onCreated: func(ctx context.Context) {
				if prepErr := mtf.PrepareQueue(ctx, a.app, job.ID, false); prepErr != nil {
					log.Error(prepErr, "v1api: failed to prepare MTF queue task", "mtfJobID", job.ID)
				}
			},
		})
	}
}

// MtfJobStopHandler serves POST /api/v1/mtf-jobs/{id}/stop.
func (a *API) MtfJobStopHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		job, ok := loadAuthorizedJob(a, w, r, jobLookup[mtfdb.MTFJob]{
			method:       http.MethodPost,
			needEngine:   true,
			fetch:        a.getMtfJob,
			allowed:      func(c Caller, item mtfdb.MTFJob) bool { return c.CanTriggerMtf(item.Datastore) },
			forbiddenMsg: "insufficient PBS permissions to stop MTF job",
		})
		if !ok {
			return
		}

		a.stopJobExecution(w, r, jobs.WorkflowMtfMigration, job.ID, func(ctx context.Context) error {
			return mtf.CancelQueued(ctx, a.app, job.ID)
		})
	}
}
