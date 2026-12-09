//go:build linux

package v1api

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/backup"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs/jobdb"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/extjs"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
	"github.com/pbs-plus/pbs-plus/internal/validate"
)

type BackupView struct {
	ID                    string        `json:"id"`
	Store                 string        `json:"store"`
	Namespace             string        `json:"namespace,omitempty"`
	Target                string        `json:"target"`
	Subpath               string        `json:"subpath,omitempty"`
	Mode                  string        `json:"mode,omitempty"`
	SourceMode            string        `json:"source_mode,omitempty"`
	ReadMode              string        `json:"read_mode,omitempty"`
	Schedule              string        `json:"schedule,omitempty"`
	Comment               string        `json:"comment,omitempty"`
	Retry                 int           `json:"retry"`
	RetryInterval         int           `json:"retry_interval"`
	DatabaseScope         string        `json:"database_scope,omitempty"`
	DatabaseName          string        `json:"database_name,omitempty"`
	DovecotScope          string        `json:"dovecot_scope,omitempty"`
	DovecotUsername       string        `json:"dovecot_username,omitempty"`
	DovecotMailbox        string        `json:"dovecot_mailbox,omitempty"`
	JobStatus             string        `json:"job_status"`
	ActiveExecutionID     string        `json:"active_execution_id,omitempty"`
	LastRunUPID           string        `json:"last_run_upid,omitempty"`
	LastRunState          string        `json:"last_run_state,omitempty"`
	LastRunEndtime        int64         `json:"last_run_endtime,omitempty"`
	LastSuccessfulUPID    string        `json:"last_successful_upid,omitempty"`
	LastSuccessfulEndtime int64         `json:"last_successful_endtime,omitempty"`
	Duration              int64         `json:"duration,omitempty"`
	NextRun               int64         `json:"next_run,omitempty"`
	RecentRuns            []TaskSummary `json:"recent_runs,omitempty"`
}

type BackupRunRequest struct {
	ExtraExclusions    []string `json:"extra_exclusions,omitempty"`
	SkipCheck          *bool    `json:"skip_check,omitempty"`
	IdempotencyKey     string   `json:"idempotency_key,omitempty"`
	Wait               bool     `json:"wait,omitempty"`
	WaitTimeoutSeconds int      `json:"wait_timeout_seconds,omitempty"`
}

type JobRunsView struct {
	JobID      string          `json:"job_id"`
	Tasks      []TaskSummary   `json:"tasks"`
	Executions []ExecutionView `json:"executions"`
}

func backupToView(b coredb.Backup, activeExecID string, includeRecent bool) BackupView {
	parsed := extjs.ParseTaskStatus(b.History.LastRunState)
	running := activeExecID != "" || parsed.Category == "queued" || (b.History.LastRunUpid != "" && b.History.LastRunEndtime == 0)
	jobStatus := extjs.ClassifyJob(running, b.History, parsed)

	v := BackupView{
		ID:                    b.ID,
		Store:                 b.Store,
		Namespace:             b.Namespace,
		Target:                b.Target.Name,
		Subpath:               b.Subpath,
		Mode:                  b.Mode,
		SourceMode:            b.SourceMode,
		ReadMode:              b.ReadMode,
		Schedule:              b.Schedule,
		Comment:               b.Comment,
		Retry:                 b.Retry,
		RetryInterval:         b.RetryInterval,
		DatabaseScope:         b.DatabaseScope,
		DatabaseName:          b.DatabaseName,
		DovecotScope:          b.DovecotScope,
		DovecotUsername:       b.DovecotUsername,
		DovecotMailbox:        b.DovecotMailbox,
		JobStatus:             jobStatus,
		ActiveExecutionID:     activeExecID,
		LastRunUPID:           b.History.LastRunUpid,
		LastRunState:          b.History.LastRunState,
		LastRunEndtime:        b.History.LastRunEndtime,
		LastSuccessfulUPID:    b.History.LastSuccessfulUpid,
		LastSuccessfulEndtime: b.History.LastSuccessfulEndtime,
		Duration:              b.History.Duration,
		NextRun:               b.NextRun,
	}
	if includeRecent {
		v.RecentRuns = taskSummariesFromCoreTasks(b.RecentTasks(extjs.RecentRunCount))
	}
	return v
}

// BackupsHandler serves GET and POST /api/v1/backups.
func (a *API) BackupsHandler() http.HandlerFunc {
	create := a.backupCreate()
	return func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
		case http.MethodPost:
			create(w, r)
			return
		default:
			respond.MethodNotAllowed(w, r)
			return
		}
		caller, ok := callerOrForbid(w, r)
		if !ok {
			return
		}

		all, err := a.app.Backup.ListBackups()
		if err != nil {
			writeDomainError(w, err)
			return
		}
		activeMap := loadActiveExecutionMap(r.Context(), a.app.Engine, jobs.WorkflowBackup)

		q := r.URL.Query()
		filterStore := strings.TrimSpace(q.Get("store"))
		filterTarget := strings.TrimSpace(q.Get("target"))
		filterNS := strings.TrimSpace(q.Get("ns"))
		filterStatus := strings.TrimSpace(q.Get("status"))

		out := make([]BackupView, 0, len(all))
		for _, b := range all {
			if !caller.CanReadStore(b.Store) {
				continue
			}
			if filterStore != "" && b.Store != filterStore {
				continue
			}
			if filterTarget != "" && b.Target.Name != filterTarget {
				continue
			}
			if filterNS != "" && b.Namespace != filterNS {
				continue
			}
			view := backupToView(b, activeMap[b.ID], false)
			if filterStatus != "" && !strings.EqualFold(view.JobStatus, filterStatus) {
				continue
			}
			out = append(out, view)
		}
		writeJSON(w, http.StatusOK, out)
	}
}

// BackupSingleHandler serves GET /api/v1/backups/{id}.
func (a *API) BackupSingleHandler() http.HandlerFunc {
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

		job, err := a.app.Backup.GetBackup(id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !caller.CanReadStore(job.Store) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions for backup datastore"))
			return
		}

		activeID := ""
		if a.app.Engine != nil {
			if exec, err := a.app.Engine.ActiveExecution(r.Context(), jobs.WorkflowBackup, job.ID); err == nil {
				activeID = exec.ID
			}
		}
		writeJSON(w, http.StatusOK, backupToView(job, activeID, true))
	}
}

// BackupRunsHandler serves GET /api/v1/backups/{id}/runs.
func (a *API) BackupRunsHandler() http.HandlerFunc {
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

		job, err := a.app.Backup.GetBackup(id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !caller.CanReadStore(job.Store) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions for backup datastore"))
			return
		}

		execViews := []ExecutionView{}
		if a.app.Engine != nil {
			execs, err := a.app.Engine.ListExecutions(r.Context(), jobdb.ListExecutionsFilter{
				Kind:         jobs.WorkflowBackup,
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

// BackupRunHandler serves POST /api/v1/backups/{id}/run.
func (a *API) BackupRunHandler() http.HandlerFunc {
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

		job, err := a.app.Backup.GetBackup(id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !caller.CanTriggerBackup(job.Store) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions to trigger backup"))
			return
		}

		var req BackupRunRequest
		if !decodeOptionalJSON(w, r, &req) {
			return
		}
		for _, excl := range req.ExtraExclusions {
			if err := validate.ValidateExclusionPath(excl); err != nil {
				respond.BadRequest(w, "invalid extra_exclusions entry %q: %v", excl, err)
				return
			}
		}

		idemKey, err := idempotencyKeyFromRequest(r, req.IdempotencyKey)
		if err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}
		dedupeKey := ""
		if idemKey != "" {
			dedupeKey = "api:backup:" + job.ID + ":" + idemKey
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

		if active, err := a.app.Engine.ActiveExecution(r.Context(), jobs.WorkflowBackup, job.ID); err == nil {
			writeActiveConflict(w, "backup", job.ID, active.ID)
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
			jobs.WorkflowBackup,
			job.ID,
			"api",
			dedupeKey,
			jobs.BackupInput{
				SkipCheck:       skipCheck,
				Web:             false,
				ExtraExclusions: req.ExtraExclusions,
			},
			[]string{"backup:" + job.ID},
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
			if prepErr := backup.PrepareQueue(a.app, job, false); prepErr != nil {
				log.Error(prepErr, "v1api: failed to prepare backup queue task", "backupID", job.ID)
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

// BackupStopHandler serves POST /api/v1/backups/{id}/stop.
func (a *API) BackupStopHandler() http.HandlerFunc {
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

		job, err := a.app.Backup.GetBackup(id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !caller.CanTriggerBackup(job.Store) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions to stop backup"))
			return
		}

		active, err := a.app.Engine.ActiveExecution(r.Context(), jobs.WorkflowBackup, job.ID)
		if errors.Is(err, jobdb.ErrNotFound) {
			writeJSON(w, http.StatusOK, StopResponse{JobID: job.ID, Stopped: false})
			return
		}
		if err != nil {
			writeDomainError(w, err)
			return
		}

		if err := backup.CancelQueued(a.app, job); err != nil {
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
