//go:build linux

package v1api

import (
	"errors"
	"net/http"
	"strings"

	"github.com/pbs-plus/pbs-plus/internal/proxmox"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/extjs"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
)

type TaskSummary struct {
	UPID       string `json:"upid"`
	Node       string `json:"node,omitempty"`
	WorkerType string `json:"worker_type,omitempty"`
	WorkerID   string `json:"worker_id,omitempty"`
	User       string `json:"user,omitempty"`
	Status     string `json:"status,omitempty"`
	ExitStatus string `json:"exit_status,omitempty"`
	StartTime  int64  `json:"start_time,omitempty"`
	EndTime    int64  `json:"end_time,omitempty"`
	Duration   *int64 `json:"duration,omitempty"`
}

type TaskLogView struct {
	UPID    string            `json:"upid"`
	Start   int               `json:"start"`
	Limit   int               `json:"limit"`
	Total   int               `json:"total"`
	HasMore bool              `json:"has_more"`
	Lines   []tasklog.LogLine `json:"lines"`
}

func taskSummaryFromProxmoxTask(t proxmox.Task) TaskSummary {
	var dur *int64
	if t.EndTime > 0 && t.StartTime > 0 {
		d := t.EndTime - t.StartTime
		dur = &d
	}
	return TaskSummary{
		UPID:       t.UPID,
		Node:       t.Node,
		WorkerType: t.WorkerType,
		WorkerID:   t.WID,
		User:       t.User,
		Status:     t.Status,
		ExitStatus: t.ExitStatus,
		StartTime:  t.StartTime,
		EndTime:    t.EndTime,
		Duration:   dur,
	}
}

func taskSummaryFromHistory(upid string, startTime, endTime int64, state string) TaskSummary {
	status := "stopped"
	if endTime == 0 {
		status = "running"
	}
	parsed := extjs.ParseTaskStatus(state)
	exitStatus := parsed.Text
	if state != "" {
		exitStatus = state
	}
	var dur *int64
	if endTime > 0 && startTime > 0 {
		d := endTime - startTime
		dur = &d
	}
	summary := TaskSummary{
		UPID:       upid,
		Status:     status,
		ExitStatus: exitStatus,
		StartTime:  startTime,
		EndTime:    endTime,
		Duration:   dur,
	}
	if parsedUPID, err := proxmox.ParseUPID(upid); err == nil {
		summary.Node = parsedUPID.Node
		summary.WorkerType = parsedUPID.WorkerType
		summary.WorkerID = parsedUPID.WID
		summary.User = parsedUPID.User
	}
	return summary
}

func taskSummariesFromCoreTasks(tasks []coredb.Tasks) []TaskSummary {
	out := make([]TaskSummary, 0, len(tasks))
	for _, t := range tasks {
		out = append(out, taskSummaryFromHistory(t.UPID, t.Starttime, t.Endtime, t.Status))
	}
	return out
}

// TaskSingleHandler serves GET /api/v1/tasks/{upid}.
func (a *API) TaskSingleHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}
		caller, ok := callerOrForbid(w, r)
		if !ok {
			return
		}
		if !caller.CanReadTasks() {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions to inspect tasks"))
			return
		}

		upid := strings.TrimSpace(r.PathValue("upid"))
		if _, err := proxmox.ParseUPID(upid); err != nil {
			respond.BadRequest(w, "invalid upid: %v", err)
			return
		}

		task, err := tasklog.GetTaskByUPID(upid)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, taskSummaryFromProxmoxTask(task))
	}
}

// TaskLogHandler serves GET /api/v1/tasks/{upid}/log.
func (a *API) TaskLogHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}
		caller, ok := callerOrForbid(w, r)
		if !ok {
			return
		}
		if !caller.CanReadTasks() {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions to inspect task logs"))
			return
		}

		upid := strings.TrimSpace(r.PathValue("upid"))
		if _, err := proxmox.ParseUPID(upid); err != nil {
			respond.BadRequest(w, "invalid upid: %v", err)
			return
		}

		start, hasStart, err := parseOptionalIntQuery(r, "start")
		if err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}
		if !hasStart || start < 1 {
			start = 1
		}

		limit, hasLimit, err := parseOptionalIntQuery(r, "limit")
		if err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}
		if !hasLimit || limit <= 0 {
			limit = tasklog.DefaultLogLimit
		}
		if limit > tasklog.MaxLogLimit {
			limit = tasklog.MaxLogLimit
		}

		tail, _, err := parseOptionalIntQuery(r, "tail")
		if err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}
		if tail < 0 {
			respond.BadRequest(w, "tail must be positive")
			return
		}

		lines, total, err := tasklog.ReadTaskLog(upid, start, limit, tail)
		if err != nil {
			writeDomainError(w, err)
			return
		}

		effectiveStart := start
		effectiveLimit := limit
		hasMore := false
		if tail > 0 {
			effectiveLimit = min(tail, tasklog.MaxLogLimit)
			if len(lines) > 0 {
				effectiveStart = lines[0].Line
			} else {
				effectiveStart = 1
			}
			hasMore = effectiveStart > 1
		} else if len(lines) > 0 {
			lastLine := lines[len(lines)-1].Line
			hasMore = lastLine < total
		}

		writeJSON(w, http.StatusOK, TaskLogView{
			UPID:    upid,
			Start:   effectiveStart,
			Limit:   effectiveLimit,
			Total:   total,
			HasMore: hasMore,
			Lines:   lines,
		})
	}
}
