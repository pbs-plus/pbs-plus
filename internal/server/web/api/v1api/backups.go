//go:build linux

package v1api

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/backup"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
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

func backupToView(ctx context.Context, b coredb.Backup, activeExecID string, includeRecent bool) BackupView {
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
		v.RecentRuns = taskSummariesFromCoreTasks(b.RecentTasks(ctx, extjs.RecentRunCount))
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
			view := backupToView(r.Context(), b, activeMap[b.ID], false)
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
		caller, id, ok := a.guardJobRequest(w, r, http.MethodGet, false)
		if !ok {
			return
		}

		job, err := a.app.Backup.GetBackup(id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !requireScope(w, caller.CanReadStore(job.Store), "insufficient PBS permissions for backup datastore") {
			return
		}

		activeID := a.activeExecutionID(r.Context(), jobs.WorkflowBackup, job.ID)
		writeJSON(w, http.StatusOK, backupToView(r.Context(), job, activeID, true))
	}
}

// BackupRunsHandler serves GET /api/v1/backups/{id}/runs.
func (a *API) BackupRunsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, id, ok := a.guardJobRequest(w, r, http.MethodGet, false)
		if !ok {
			return
		}

		job, err := a.app.Backup.GetBackup(id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !requireScope(w, caller.CanReadStore(job.Store), "insufficient PBS permissions for backup datastore") {
			return
		}

		execViews, err := a.listJobExecutions(r.Context(), jobs.WorkflowBackup, job.ID)
		if err != nil {
			writeDomainError(w, err)
			return
		}

		writeJSON(w, http.StatusOK, JobRunsView{
			JobID:      job.ID,
			Tasks:      taskSummariesFromCoreTasks(job.GetAllUPIDs(r.Context())),
			Executions: execViews,
		})
	}
}

// BackupRunHandler serves POST /api/v1/backups/{id}/run.
func (a *API) BackupRunHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, id, ok := a.guardJobRequest(w, r, http.MethodPost, true)
		if !ok {
			return
		}

		job, err := a.app.Backup.GetBackup(id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !requireScope(w, caller.CanTriggerBackup(job.Store), "insufficient PBS permissions to trigger backup") {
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

		skipCheck := true
		if req.SkipCheck != nil {
			skipCheck = *req.SkipCheck
		}

		a.triggerJobExecution(w, r, jobTriggerSpec{
			workflowKind:       jobs.WorkflowBackup,
			jobKindLabel:       "backup",
			jobID:              job.ID,
			idempotencyKey:     req.IdempotencyKey,
			wait:               req.Wait,
			waitTimeoutSeconds: req.WaitTimeoutSeconds,
			input: jobs.BackupInput{
				SkipCheck:       skipCheck,
				Web:             false,
				ExtraExclusions: req.ExtraExclusions,
			},
			locks:         []string{"backup:" + job.ID},
			maxAttempts:   job.Retry + 1,
			retryInterval: time.Duration(max(job.RetryInterval, 1)) * time.Minute,
			onCreated: func(ctx context.Context) {
				if prepErr := backup.PrepareQueue(ctx, a.app, job, false); prepErr != nil {
					log.Error(prepErr, "v1api: failed to prepare backup queue task", "backupID", job.ID)
				}
			},
		})
	}
}

// BackupStopHandler serves POST /api/v1/backups/{id}/stop.
func (a *API) BackupStopHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, id, ok := a.guardJobRequest(w, r, http.MethodPost, true)
		if !ok {
			return
		}

		job, err := a.app.Backup.GetBackup(id)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		if !requireScope(w, caller.CanTriggerBackup(job.Store), "insufficient PBS permissions to stop backup") {
			return
		}

		a.stopJobExecution(w, r, jobs.WorkflowBackup, job.ID, func(ctx context.Context) error {
			return backup.CancelQueued(ctx, a.app, job)
		})
	}
}
