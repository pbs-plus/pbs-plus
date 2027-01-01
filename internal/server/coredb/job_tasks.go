package coredb

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/proxmox"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
)

type taskEntry struct {
	upid      string
	starttime int64
}

func jobTasks(ctx context.Context, baseDir, id string, limit int) []Tasks {
	logsPath := filepath.Join(baseDir, id)
	logs, err := os.ReadDir(logsPath)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Error(fmt.Errorf("jobTasks: failed to read dir: %w", err), "", "id", id)
		}
		return nil
	}

	entries := make([]taskEntry, 0, len(logs))
	for _, entry := range logs {
		if tasklog.IsQueuedUPID(entry.Name()) {
			if err := os.Remove(filepath.Join(logsPath, entry.Name())); err != nil && !os.IsNotExist(err) {
				log.Error(fmt.Errorf("jobTasks: failed removing queued task link: %w", err), "", "id", id)
			}
			continue
		}
		parsed, err := proxmox.ParseUPID(entry.Name())
		if err != nil {
			continue
		}
		entries = append(entries, taskEntry{upid: entry.Name(), starttime: parsed.StartTime})
	}

	slices.SortFunc(entries, func(a, b taskEntry) int { return cmp.Compare(b.starttime, a.starttime) })
	if limit > 0 && len(entries) > limit {
		entries = entries[:limit]
	}

	tasks := make([]Tasks, 0, len(entries))
	for _, e := range entries {
		task, err := tasklog.GetTaskByUPID(ctx, e.upid)
		if err != nil {
			continue
		}
		tasks = append(tasks, Tasks{UPID: task.UPID, Starttime: e.starttime, Endtime: task.EndTime, Status: task.ExitStatus})
	}
	return tasks
}

func linkJobLog(basePath, op, jobID, upid string) {
	logsPath := filepath.Join(basePath, jobID)
	if err := os.MkdirAll(logsPath, 0o755); err != nil {
		log.Error(fmt.Errorf("%s: failed to create log dir: %w", op, err), "", "id", jobID)
		return
	}

	logPath := filepath.Join(logsPath, upid)
	if _, err := os.Lstat(logPath); err != nil && !os.IsNotExist(err) {
		log.Error(fmt.Errorf("%s: failed to stat potential symlink: %w", op, err), "", "path", logPath)
		return
	}

	origLogPath, err := tasklog.UPIDLogPath(upid)
	if err != nil {
		log.Error(fmt.Errorf("%s: failed to get original log path: %w", op, err), "", "upid", upid, "id", jobID)
		return
	}

	if _, err := os.Stat(origLogPath); err != nil {
		log.Error(fmt.Errorf("%s: original log path does not exist: %w", op, err), "", "id", jobID, "orig_path", origLogPath)
		return
	}

	if err := os.Remove(logPath); err != nil && !os.IsNotExist(err) {
		log.Error(err, "")
	}

	if err := os.Symlink(origLogPath, logPath); err != nil {
		log.Error(fmt.Errorf("%s: failed to create symlink: %w", op, err), "", "link", logPath, "source", origLogPath, "id", jobID)
	}
}
