//go:build linux

package v1api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/backup"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs/jobdb"
	"github.com/pbs-plus/pbs-plus/internal/server/mtf"
	"github.com/pbs-plus/pbs-plus/internal/server/restore"
	"github.com/pbs-plus/pbs-plus/internal/server/verification"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
)

type ExecutionEventView struct {
	Sequence  int64           `json:"sequence"`
	Type      string          `json:"type"`
	Data      json.RawMessage `json:"data,omitempty"`
	CreatedAt string          `json:"created_at"`
}

type ExecutionView struct {
	ID              string               `json:"id"`
	Kind            string               `json:"kind"`
	DefinitionID    string               `json:"definition_id"`
	Trigger         string               `json:"trigger"`
	State           string               `json:"state"`
	Attempt         int                  `json:"attempt"`
	MaxAttempts     int                  `json:"max_attempts"`
	CancelRequested bool                 `json:"cancel_requested"`
	LastError       string               `json:"last_error,omitempty"`
	CreatedAt       string               `json:"created_at"`
	StartedAt       string               `json:"started_at,omitempty"`
	FinishedAt      string               `json:"finished_at,omitempty"`
	UPID            string               `json:"upid,omitempty"`
	Task            *TaskSummary         `json:"task,omitempty"`
	Events          []ExecutionEventView `json:"events,omitempty"`
}

func formatOptionalRFC3339(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

func executionDatastore(ctx context.Context, app *application.Runtime, exec jobdb.Execution) string {
	if app == nil {
		return ""
	}
	switch exec.Kind {
	case jobs.WorkflowBackup:
		if b, err := app.Backup.GetBackup(exec.DefinitionID); err == nil {
			return b.Store
		}
	case jobs.WorkflowRestore:
		if r, err := app.Restore.GetRestore(exec.DefinitionID); err == nil {
			return r.Store
		}
	case jobs.WorkflowVerification:
		if v, err := app.Verification.GetVerificationJob(exec.DefinitionID); err == nil {
			return v.Store
		}
	case jobs.WorkflowMtfMigration:
		if app.MtfDB != nil {
			if m, err := app.MtfDB.GetMtfJob(ctx, exec.DefinitionID); err == nil {
				return m.Datastore
			}
		}
	}
	return ""
}

func executionActiveLastUPID(ctx context.Context, app *application.Runtime, exec jobdb.Execution) string {
	if app == nil || isTerminalExecutionState(exec.State) {
		return ""
	}
	switch exec.Kind {
	case jobs.WorkflowBackup:
		if b, err := app.Backup.GetBackup(exec.DefinitionID); err == nil {
			return b.History.LastRunUpid
		}
	case jobs.WorkflowRestore:
		if r, err := app.Restore.GetRestore(exec.DefinitionID); err == nil {
			return r.History.LastRunUpid
		}
	case jobs.WorkflowVerification:
		if v, err := app.Verification.GetVerificationJob(exec.DefinitionID); err == nil {
			return v.History.LastRunUpid
		}
	case jobs.WorkflowMtfMigration:
		if app.MtfDB != nil {
			if m, err := app.MtfDB.GetMtfJob(ctx, exec.DefinitionID); err == nil {
				return m.History.LastRunUpid
			}
		}
	}
	return ""
}

func canReadExecution(caller Caller, store string) bool {
	if store != "" {
		return caller.CanReadStore(store)
	}
	return caller.CanReadStore("")
}

func canCancelExecution(caller Caller, kind, store string) bool {
	if caller.IsAdmin() {
		return true
	}
	if store == "" {
		return false
	}
	switch kind {
	case jobs.WorkflowBackup:
		return caller.CanTriggerBackup(store)
	case jobs.WorkflowRestore:
		return caller.CanTriggerRestore(store)
	case jobs.WorkflowVerification:
		return caller.CanTriggerVerification(store)
	case jobs.WorkflowMtfMigration:
		return caller.CanTriggerMtf(store)
	default:
		return false
	}
}

func (a *API) executionToView(ctx context.Context, exec jobdb.Execution, includeEvents bool) ExecutionView {
	view := ExecutionView{
		ID:              exec.ID,
		Kind:            exec.Kind,
		DefinitionID:    exec.DefinitionID,
		Trigger:         exec.Trigger,
		State:           exec.State,
		Attempt:         exec.Attempt,
		MaxAttempts:     exec.MaxAttempts,
		CancelRequested: exec.CancelRequested,
		LastError:       exec.LastError,
		CreatedAt:       formatOptionalRFC3339(exec.CreatedAt),
		StartedAt:       formatOptionalRFC3339(exec.StartedAt),
		FinishedAt:      formatOptionalRFC3339(exec.FinishedAt),
	}

	if a.app != nil && a.app.Engine != nil {
		if upid, err := a.app.Engine.ExecutionUPID(ctx, exec.ID); err == nil && upid != "" {
			view.UPID = upid
		}
		if includeEvents {
			if events, err := a.app.Engine.Events(ctx, exec.ID); err == nil {
				view.Events = make([]ExecutionEventView, 0, len(events))
				for _, ev := range events {
					evView := ExecutionEventView{
						Sequence:  ev.Sequence,
						Type:      ev.Type,
						CreatedAt: formatOptionalRFC3339(ev.CreatedAt),
					}
					if len(ev.Data) > 0 && json.Valid(ev.Data) && string(ev.Data) != "null" && string(ev.Data) != "{}" {
						evView.Data = json.RawMessage(ev.Data)
					}
					view.Events = append(view.Events, evView)
				}
			}
		}
	}

	if view.UPID == "" {
		view.UPID = executionActiveLastUPID(ctx, a.app, exec)
	}
	if view.UPID != "" {
		if parsed, err := tasklog.GetTaskByUPID(ctx, view.UPID); err == nil {
			summary := taskSummaryFromProxmoxTask(parsed)
			view.Task = &summary
		}
	}

	return view
}

func (a *API) executionsToViews(ctx context.Context, execs []jobdb.Execution) []ExecutionView {
	out := make([]ExecutionView, 0, len(execs))
	for _, exec := range execs {
		out = append(out, a.executionToView(ctx, exec, false))
	}
	return out
}

// ExecutionsHandler serves GET /api/v1/executions.
func (a *API) ExecutionsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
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

		limit, hasLimit, err := parseOptionalIntQuery(r, "limit")
		if err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}
		if !hasLimit || limit <= 0 {
			limit = 50
		}
		if limit > 200 {
			limit = 200
		}

		offset, hasOffset, err := parseOptionalIntQuery(r, "offset")
		if err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}
		if !hasOffset || offset < 0 {
			offset = 0
		}

		q := r.URL.Query()
		filter := jobdb.ListExecutionsFilter{
			Kind:         strings.TrimSpace(q.Get("kind")),
			DefinitionID: strings.TrimSpace(q.Get("definition_id")),
			State:        strings.TrimSpace(q.Get("state")),
			Trigger:      strings.TrimSpace(q.Get("trigger")),
			Limit:        limit,
			Offset:       offset,
		}

		execs, err := a.app.Engine.ListExecutions(r.Context(), filter)
		if err != nil {
			writeDomainError(w, err)
			return
		}

		out := make([]ExecutionView, 0, len(execs))
		for _, exec := range execs {
			store := executionDatastore(r.Context(), a.app, exec)
			if !canReadExecution(caller, store) {
				continue
			}
			out = append(out, a.executionToView(r.Context(), exec, false))
		}

		writeList(w, out, &PageMeta{
			Total:   len(out),
			Limit:   limit,
			Offset:  offset,
			HasMore: len(execs) == limit,
		})
	}
}

// ExecutionSingleHandler serves GET /api/v1/executions/{id}.
func (a *API) ExecutionSingleHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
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
		if id == "" {
			respond.BadRequest(w, "execution id is required")
			return
		}

		includeEvents, err := parseBoolQuery(r, "include_events")
		if err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}

		exec, err := a.app.Engine.Get(r.Context(), id)
		if err != nil {
			writeDomainError(w, err)
			return
		}

		store := executionDatastore(r.Context(), a.app, exec)
		if !canReadExecution(caller, store) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions to view execution"))
			return
		}

		writeJSON(w, http.StatusOK, a.executionToView(r.Context(), exec, includeEvents))
	}
}

// ExecutionCancelHandler serves POST /api/v1/executions/{id}/cancel.
func (a *API) ExecutionCancelHandler() http.HandlerFunc {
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
		if id == "" {
			respond.BadRequest(w, "execution id is required")
			return
		}

		exec, err := a.app.Engine.Get(r.Context(), id)
		if err != nil {
			writeDomainError(w, err)
			return
		}

		store := executionDatastore(r.Context(), a.app, exec)
		if !canCancelExecution(caller, exec.Kind, store) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions to cancel execution"))
			return
		}

		if isTerminalExecutionState(exec.State) {
			respond.Error(w, http.StatusConflict, fmt.Errorf("execution %q is already %s", exec.ID, exec.State))
			return
		}

		canceledViaDefinition := false
		if active, err := a.app.Engine.ActiveExecution(r.Context(), exec.Kind, exec.DefinitionID); err == nil && active.ID == exec.ID {
			switch exec.Kind {
			case jobs.WorkflowBackup:
				if b, err := a.app.Backup.GetBackup(exec.DefinitionID); err == nil {
					if cancelErr := backup.CancelQueued(r.Context(), a.app, b); cancelErr != nil {
						writeDomainError(w, cancelErr)
						return
					}
					canceledViaDefinition = true
				}
			case jobs.WorkflowRestore:
				if rst, err := a.app.Restore.GetRestore(exec.DefinitionID); err == nil {
					if cancelErr := restore.CancelQueued(r.Context(), a.app, rst); cancelErr != nil {
						writeDomainError(w, cancelErr)
						return
					}
					canceledViaDefinition = true
				}
			case jobs.WorkflowVerification:
				if vj, err := a.app.Verification.GetVerificationJob(exec.DefinitionID); err == nil {
					if cancelErr := verification.CancelQueued(r.Context(), a.app, vj); cancelErr != nil {
						writeDomainError(w, cancelErr)
						return
					}
					canceledViaDefinition = true
				}
			case jobs.WorkflowMtfMigration:
				if a.app.MtfDB != nil {
					if _, err := a.app.MtfDB.GetMtfJob(r.Context(), exec.DefinitionID); err == nil {
						if cancelErr := mtf.CancelQueued(r.Context(), a.app, exec.DefinitionID); cancelErr != nil {
							writeDomainError(w, cancelErr)
							return
						}
						canceledViaDefinition = true
					}
				}
			}
		}

		if !canceledViaDefinition {
			if _, err := a.app.Engine.Cancel(r.Context(), exec.ID); err != nil {
				writeDomainError(w, err)
				return
			}
		}

		updated, err := a.app.Engine.Get(r.Context(), exec.ID)
		if err != nil {
			updated = exec
		}
		writeJSON(w, http.StatusOK, a.executionToView(r.Context(), updated, false))
	}
}
