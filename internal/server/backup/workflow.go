//go:build linux

package backup

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/proxmox"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobrun"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
)

// ErrTaskFailed marks a PBS backup task that terminated unsuccessfully;
// the workflow invalidates the start activity so a retry launches a
// fresh backup instead of re-watching the dead task.
var ErrTaskFailed = errors.New("backup task failed")

type startResult struct {
	UPID  string `json:"upid"`
	Owner string `json:"owner"`
}

type startCheckpoint struct {
	WorkerID string   `json:"worker_id"`
	Owner    string   `json:"owner"`
	Before   []string `json:"before"`
}

type waitResult struct {
	Succeeded bool `json:"succeeded"`
	Warnings  int  `json:"warnings"`
}

// Register keeps workflow version 1 available for existing executions and
// registers database-aware version 2 for new executions.
func Register(engine *jobs.Engine, app *application.Runtime) error {
	register := func(version string, databaseAware bool) error {
		return engine.RegisterVersion(jobs.WorkflowBackup, version, func(w *jobs.WorkflowContext) error {
			var input jobs.BackupInput
			if err := json.Unmarshal(w.Execution.Payload, &input); err != nil {
				return jobs.NonRetryable(fmt.Errorf("decoding backup workflow input: %w", err))
			}
			job, err := app.CoreDB.GetBackup(w.Execution.DefinitionID)
			if err != nil {
				return jobs.NonRetryable(fmt.Errorf("getting backup workflow definition: %w", err))
			}
			return runWorkflow(w, app, job, input, databaseAware)
		})
	}
	if err := register("1", false); err != nil {
		return err
	}
	return register("2", true)
}

func runWorkflow(w *jobs.WorkflowContext, app *application.Runtime, job coredb.Backup, input jobs.BackupInput, databaseAware bool) error {
	b := &backupJob{
		job:             job,
		app:             app,
		skipCheck:       input.SkipCheck,
		logger:          log.WithScope(log.Scope{JobID: job.ID}),
		extraExclusions: input.ExtraExclusions,
		databaseAware:   databaseAware,
	}
	defer b.cleanup()
	workerID, err := backupWorkerID(job)
	if err != nil {
		return jobs.NonRetryable(fmt.Errorf("determining backup worker identity: %w", err))
	}
	queued, err := jobrun.Begin(w.Context, w, job.ID, "backup", workerID, input.Web)
	if err != nil {
		return fmt.Errorf("creating queued backup task: %w", err)
	}
	b.mu.Lock()
	b.workerID = workerID
	b.workflowStart = queued.Task.StartTime
	b.executionID = w.ExecutionID()
	b.scriptTask = queued
	b.mu.Unlock()

	if err := jobrun.IgnoreFinalized(updateBackupStatus(w.Context, false, 0, b.job, proxmox.Task{UPID: queued.UPID()}, b.executionID, queued.Task.StartTime, 0, b.app)); err != nil {
		b.logger.Error(err, "failed to assign queued task to backup job")
	}

	if err := CleanUnfinishedSnapshot(w.Context, job, job.ID); err != nil {
		b.logger.Error(err, "failed to clean unfinished snapshots before the run", "backupID", job.ID)
	}

	if err := w.Step("pre-script", b.runPreScript); err != nil {
		return b.finalizeFailed(w, err)
	}
	if err := w.Step("validate", b.validateTargetConnection); err != nil {
		return b.finalizeFailed(w, err)
	}
	if err := w.Step("mount-script", func(ctx context.Context) error {
		return b.runTargetMountScript(ctx, job.Target)
	}); err != nil {
		return b.finalizeFailed(w, err)
	}

	startResRaw, err := w.Activity("start", json.RawMessage(`{}`), func(ctx context.Context, info jobs.ActivityInfo) (json.RawMessage, error) {
		return b.start(ctx, info)
	})
	if err != nil {
		return b.finalizeFailed(w, err)
	}
	var startRes startResult
	if err := json.Unmarshal(startResRaw, &startRes); err != nil {
		return jobs.NonRetryable(fmt.Errorf("decoding backup start result: %w", err))
	}
	b.upid = startRes.UPID
	queued.Close()
	b.mu.Lock()
	b.scriptTask = nil
	b.mu.Unlock()
	if err := updateBackupStatus(w.Context, false, 0, b.job, proxmox.Task{UPID: startRes.UPID}, b.executionID, b.workflowStart, 0, b.app); err != nil {
		b.logger.Error(err, "failed to assign backup task to job", "upid", startRes.UPID)
	}

	waitResRaw, err := w.Activity("wait", json.RawMessage(`{}`), func(ctx context.Context, _ jobs.ActivityInfo) (json.RawMessage, error) {
		if err := b.waitForCompletion(ctx, b.cmd, startRes.UPID); err != nil {
			if errors.Is(err, jobs.ErrCanceled) && ctx.Err() == nil {
				if exec, aerr := app.Engine.ActiveExecution(ctx, jobs.WorkflowBackup, job.ID); aerr == nil {
					_, _ = app.Engine.Cancel(context.WithoutCancel(ctx), exec.ID)
				}
			}
			return nil, err
		}
		succeeded, warnings := b.processPBSLogs(ctx, nil, b.upid)
		if !succeeded {
			if reason := taskFailureReason(startRes.UPID); reason != "" {
				return nil, fmt.Errorf("%w: %s (task %s)", ErrTaskFailed, reason, startRes.UPID)
			}
			return nil, fmt.Errorf("%w: task %s ended without a success marker", ErrTaskFailed, startRes.UPID)
		}
		return json.Marshal(waitResult{Succeeded: succeeded, Warnings: warnings})
	})
	if err != nil {
		if errors.Is(err, ErrTaskFailed) {
			if invErr := w.Invalidate("start"); invErr != nil {
				b.logger.Error(invErr, "failed to invalidate start activity")
			}
		}
		return b.finalizeFailed(w, err)
	}
	var waitRes waitResult
	if err := json.Unmarshal(waitResRaw, &waitRes); err != nil {
		return jobs.NonRetryable(fmt.Errorf("decoding backup wait result: %w", err))
	}

	return w.Step("finalize", func(ctx context.Context) error {
		b.finalizeSuccess(ctx, waitRes.Succeeded, waitRes.Warnings)
		return nil
	})
}

// start mounts the source and launches proxmox-backup-client, returning
// the durable task identity for the wait activity.
func (b *backupJob) start(ctx context.Context, info jobs.ActivityInfo) (json.RawMessage, error) {
	srcPath, err := b.mountSource(ctx, b.job.Target)
	if err != nil {
		return nil, err
	}

	b.mu.Lock()
	b.srcPath = srcPath
	b.mu.Unlock()

	cmd, task, currOwner, err := b.startBackup(ctx, srcPath, info)
	if err != nil {
		return nil, err
	}

	b.mu.Lock()
	b.Task = task
	b.currOwner = currOwner
	b.cmd = cmd
	b.mu.Unlock()

	if err := updateBackupStatus(ctx, false, 0, b.job, task, b.executionID, b.workflowStart, 0, b.app); err != nil {
		if currOwner != "" {
			if err := SetDatastoreOwner(context.WithoutCancel(ctx), b.job, b.app, currOwner); err != nil {
				b.logger.Error(err, "failed to update backup status after task creation")
			}
		}
	}

	b.started.Store(true)
	b.logger.Info("backup task started", "upid", task.UPID)

	return json.Marshal(startResult{UPID: task.UPID, Owner: currOwner})
}

func (b *backupJob) finalizeFailed(w *jobs.WorkflowContext, runErr error) error {
	return jobrun.FinalizeFailed(w, runErr, jobrun.Failure{
		Finalize: func(ctx context.Context, _ error) error {
			b.finalizeFailure(ctx, runErr)
			return nil
		},
		Skipped: b.createOK,
		OnError: func(err error) {
			b.logger.Error(err, "failed to run backup failure finalizer")
		},
	})
}
