//go:build linux

package v1api

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/mtf"
	"github.com/pbs-plus/pbs-plus/internal/server/mtf/mtfdb"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/extjs"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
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
	parsed := extjs.ParseTaskStatus(hist.LastRunState)
	running := activeExecID != "" || parsed.Category == "queued" || (hist.LastRunUpid != "" && hist.LastRunEndtime == 0)
	jobStatus := extjs.ClassifyJob(running, hist, parsed)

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
		JobStatus:             jobStatus,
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

func (a *API) requireMtfStore(w http.ResponseWriter) (*mtfdb.Store, bool) {
	if a.app == nil || a.app.MtfDB == nil {
		respond.Error(w, http.StatusServiceUnavailable, errors.New("MTF store is unavailable"))
		return nil, false
	}
	return a.app.MtfDB, true
}

// MtfJobsHandler serves GET /api/v1/mtf-jobs.
func (a *API) MtfJobsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, ok := a.guardRequest(w, r, http.MethodGet, false)
		if !ok {
			return
		}
		ms, ok := a.requireMtfStore(w)
		if !ok {
			return
		}

		all, err := ms.ListMtfJobs(r.Context())
		if err != nil {
			writeDomainError(w, err)
			return
		}
		activeMap := loadActiveExecutionMap(r.Context(), a.app.Engine, jobs.WorkflowMtfMigration)

		q := r.URL.Query()
		filterStore := strings.TrimSpace(q.Get("store"))
		filterStatus := strings.TrimSpace(q.Get("status"))

		out := make([]MtfJobView, 0, len(all))
		for _, item := range all {
			if !caller.CanReadStore(item.Datastore) {
				continue
			}
			if filterStore != "" && item.Datastore != filterStore {
				continue
			}
			view := mtfJobToView(item, activeMap[item.ID])
			if filterStatus != "" && !strings.EqualFold(view.JobStatus, filterStatus) {
				continue
			}
			out = append(out, view)
		}
		writeJSON(w, http.StatusOK, out)
	}
}

// MtfJobSingleHandler serves GET /api/v1/mtf-jobs/{id}.
func (a *API) MtfJobSingleHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, id, ok := a.guardJobRequest(w, r, http.MethodGet, false)
		if !ok {
			return
		}
		ms, ok := a.requireMtfStore(w)
		if !ok {
			return
		}

		job, err := ms.GetMtfJob(r.Context(), id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !requireScope(w, caller.CanReadStore(job.Datastore), "insufficient PBS permissions for MTF job datastore") {
			return
		}

		activeID := a.activeExecutionID(r.Context(), jobs.WorkflowMtfMigration, job.ID)
		writeJSON(w, http.StatusOK, mtfJobToView(job, activeID))
	}
}

// MtfJobRunsHandler serves GET /api/v1/mtf-jobs/{id}/runs.
func (a *API) MtfJobRunsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, id, ok := a.guardJobRequest(w, r, http.MethodGet, false)
		if !ok {
			return
		}
		ms, ok := a.requireMtfStore(w)
		if !ok {
			return
		}

		job, err := ms.GetMtfJob(r.Context(), id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !requireScope(w, caller.CanReadStore(job.Datastore), "insufficient PBS permissions for MTF job datastore") {
			return
		}

		tasks := []TaskSummary{}
		if job.History.LastRunUpid != "" {
			tasks = append(tasks, taskSummaryFromHistory(job.History.LastRunUpid, job.History.LastRunStarttime, job.History.LastRunEndtime, job.History.LastRunState))
		}

		execViews, err := a.listJobExecutions(r.Context(), jobs.WorkflowMtfMigration, job.ID)
		if err != nil {
			writeDomainError(w, err)
			return
		}

		writeJSON(w, http.StatusOK, JobRunsView{
			JobID:      job.ID,
			Tasks:      tasks,
			Executions: execViews,
		})
	}
}

// MtfJobRunHandler serves POST /api/v1/mtf-jobs/{id}/run.
func (a *API) MtfJobRunHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, id, ok := a.guardJobRequest(w, r, http.MethodPost, true)
		if !ok {
			return
		}
		ms, ok := a.requireMtfStore(w)
		if !ok {
			return
		}

		job, err := ms.GetMtfJob(r.Context(), id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !requireScope(w, caller.CanTriggerMtf(job.Datastore), "insufficient PBS permissions to trigger MTF job") {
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
		caller, id, ok := a.guardJobRequest(w, r, http.MethodPost, true)
		if !ok {
			return
		}
		ms, ok := a.requireMtfStore(w)
		if !ok {
			return
		}

		job, err := ms.GetMtfJob(r.Context(), id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !requireScope(w, caller.CanTriggerMtf(job.Datastore), "insufficient PBS permissions to stop MTF job") {
			return
		}

		a.stopJobExecution(w, r, jobs.WorkflowMtfMigration, job.ID, func(ctx context.Context) error {
			return mtf.CancelQueued(ctx, a.app, job.ID)
		})
	}
}
