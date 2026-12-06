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
	"github.com/pbs-plus/pbs-plus/internal/server/mtf"
	"github.com/pbs-plus/pbs-plus/internal/server/mtf/mtfdb"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/extjs"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
	"github.com/pbs-plus/pbs-plus/internal/validate"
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
		if r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}
		caller, ok := callerOrForbid(w, r)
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
		if r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}
		caller, ok := callerOrForbid(w, r)
		if !ok {
			return
		}
		ms, ok := a.requireMtfStore(w)
		if !ok {
			return
		}

		id := strings.TrimSpace(r.PathValue("id"))
		if err := validate.ValidateJobId(id); err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}

		job, err := ms.GetMtfJob(r.Context(), id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !caller.CanReadStore(job.Datastore) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions for MTF job datastore"))
			return
		}

		activeID := ""
		if a.app.Engine != nil {
			if exec, err := a.app.Engine.ActiveExecution(r.Context(), jobs.WorkflowMtfMigration, job.ID); err == nil {
				activeID = exec.ID
			}
		}
		writeJSON(w, http.StatusOK, mtfJobToView(job, activeID))
	}
}

// MtfJobRunsHandler serves GET /api/v1/mtf-jobs/{id}/runs.
func (a *API) MtfJobRunsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}
		caller, ok := callerOrForbid(w, r)
		if !ok {
			return
		}
		ms, ok := a.requireMtfStore(w)
		if !ok {
			return
		}

		id := strings.TrimSpace(r.PathValue("id"))
		if err := validate.ValidateJobId(id); err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}

		job, err := ms.GetMtfJob(r.Context(), id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !caller.CanReadStore(job.Datastore) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions for MTF job datastore"))
			return
		}

		tasks := []TaskSummary{}
		if job.History.LastRunUpid != "" {
			tasks = append(tasks, taskSummaryFromHistory(job.History.LastRunUpid, job.History.LastRunStarttime, job.History.LastRunEndtime, job.History.LastRunState))
		}

		execViews := []ExecutionView{}
		if a.app.Engine != nil {
			execs, err := a.app.Engine.ListExecutions(r.Context(), jobdb.ListExecutionsFilter{
				Kind:         jobs.WorkflowMtfMigration,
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
			Tasks:      tasks,
			Executions: execViews,
		})
	}
}

// MtfJobRunHandler serves POST /api/v1/mtf-jobs/{id}/run.
func (a *API) MtfJobRunHandler() http.HandlerFunc {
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
		ms, ok := a.requireMtfStore(w)
		if !ok {
			return
		}

		id := strings.TrimSpace(r.PathValue("id"))
		if err := validate.ValidateJobId(id); err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}

		job, err := ms.GetMtfJob(r.Context(), id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !caller.CanTriggerMtf(job.Datastore) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions to trigger MTF job"))
			return
		}

		var req MtfRunRequest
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
			dedupeKey = "api:mtf:" + job.ID + ":" + idemKey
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

		if active, err := a.app.Engine.ActiveExecution(r.Context(), jobs.WorkflowMtfMigration, job.ID); err == nil {
			writeActiveConflict(w, "mtf", job.ID, active.ID)
			return
		} else if !errors.Is(err, jobdb.ErrNotFound) {
			writeDomainError(w, err)
			return
		}

		submitReq, err := jobs.NewWorkflowSubmit(
			jobs.WorkflowMtfMigration,
			job.ID,
			"api",
			dedupeKey,
			struct{}{},
			[]string{"mtf:" + job.ID, "mtf-tape"},
			1,
			time.Minute,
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
			if prepErr := mtf.PrepareQueue(a.app, job.ID, false); prepErr != nil {
				log.Error(prepErr, "v1api: failed to prepare MTF queue task", "mtfJobID", job.ID)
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

// MtfJobStopHandler serves POST /api/v1/mtf-jobs/{id}/stop.
func (a *API) MtfJobStopHandler() http.HandlerFunc {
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
		ms, ok := a.requireMtfStore(w)
		if !ok {
			return
		}

		id := strings.TrimSpace(r.PathValue("id"))
		if err := validate.ValidateJobId(id); err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}

		job, err := ms.GetMtfJob(r.Context(), id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !caller.CanTriggerMtf(job.Datastore) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions to stop MTF job"))
			return
		}

		active, err := a.app.Engine.ActiveExecution(r.Context(), jobs.WorkflowMtfMigration, job.ID)
		if errors.Is(err, jobdb.ErrNotFound) {
			writeJSON(w, http.StatusOK, StopResponse{JobID: job.ID, Stopped: false})
			return
		}
		if err != nil {
			writeDomainError(w, err)
			return
		}

		if err := mtf.CancelQueued(a.app, job.ID); err != nil {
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
