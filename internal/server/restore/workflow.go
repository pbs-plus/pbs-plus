//go:build linux

package restore

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/proxmox"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobrun"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
)

type startResult struct {
	UPID string `json:"upid"`
}

type runResult struct {
	ErrCount int32 `json:"errCount"`
}

// Register keeps workflow version 1 available for existing executions and
// registers database-aware version 2 for new executions.
func Register(engine *jobs.Engine, app *application.Runtime) error {
	register := func(version string, databaseAware bool) error {
		return engine.RegisterVersion(jobs.WorkflowRestore, version, func(w *jobs.WorkflowContext) error {
			var input jobs.RestoreInput
			if err := json.Unmarshal(w.Execution.Payload, &input); err != nil {
				return jobs.NonRetryable(fmt.Errorf("decoding restore workflow input: %w", err))
			}
			job, err := app.CoreDB.GetRestore(w.Execution.DefinitionID)
			if err != nil {
				return jobs.NonRetryable(fmt.Errorf("getting restore workflow definition: %w", err))
			}
			return runWorkflow(w, app, job, input, databaseAware)
		})
	}
	if err := register("1", false); err != nil {
		return err
	}
	return register("2", true)
}

func runWorkflow(w *jobs.WorkflowContext, app *application.Runtime, job coredb.Restore, input jobs.RestoreInput, databaseAware bool) error {
	b := &restoreJob{
		job:           job,
		app:           app,
		skipCheck:     input.SkipCheck,
		databaseAware: databaseAware,
		waitGroup:     &sync.WaitGroup{},
		logger:        log.WithScope(log.Scope{JobID: job.ID}),
		executionID:   w.Execution.ID,
	}
	defer b.cleanup(w.Context)
	queued, err := jobrun.Begin(w.Context, w, job.ID, "reader", restoreWorkerID(job), input.Web)
	if err != nil {
		return fmt.Errorf("creating queued restore task: %w", err)
	}

	if err := jobrun.IgnoreFinalized(updateRestoreStatus(w.Context, false, 0, job, proxmox.Task{UPID: queued.UPID()}, b.executionID, app)); err != nil {
		b.logger.Error(err, "failed to assign queued task to restore job")
	}

	if err := w.Step("pre-script", b.runPreScript); err != nil {
		return b.finalizeFailed(w, err)
	}

	startResRaw, err := w.Activity("start-task", json.RawMessage(`{}`), func(_ context.Context, _ jobs.ActivityInfo) (json.RawMessage, error) {
		task, err := GetRestoreTask(job)
		if err != nil {
			return nil, err
		}
		b.mu.Lock()
		b.task = task
		b.mu.Unlock()
		w.BindTask(task)
		return json.Marshal(startResult{UPID: task.UPID()})
	})
	if err != nil {
		return b.finalizeFailed(w, err)
	}
	var startRes startResult
	if err := json.Unmarshal(startResRaw, &startRes); err != nil {
		return jobs.NonRetryable(fmt.Errorf("decoding restore start result: %w", err))
	}
	b.upid = startRes.UPID
	queued.Close()
	if err := updateRestoreStatus(w.Context, false, 0, job, proxmox.Task{UPID: startRes.UPID}, b.executionID, app); err != nil {
		b.logger.Error(err, "failed to assign restore task to job", "upid", startRes.UPID)
	}

	runResRaw, err := w.Activity("run", json.RawMessage(`{}`), func(ctx context.Context, info jobs.ActivityInfo) (json.RawMessage, error) {
		if err := b.ensureTask(func(task *RestoreTask) { w.BindTask(task) }); err != nil {
			return nil, err
		}
		if err := b.execute(ctx, info.IdempotencyKey); err != nil {
			return nil, err
		}
		return json.Marshal(runResult{ErrCount: b.errCount.Load()})
	})
	if err != nil {
		return b.finalizeFailed(w, err)
	}
	var runRes runResult
	if err := json.Unmarshal(runResRaw, &runRes); err != nil {
		return jobs.NonRetryable(fmt.Errorf("decoding restore run result: %w", err))
	}
	b.errCount.Store(runRes.ErrCount)

	return w.Step("finalize", func(ctx context.Context) error {
		_ = b.ensureTask(nil)
		b.finalizeSuccess(ctx)
		return nil
	})
}

func (b *restoreJob) ensureTask(bind func(*RestoreTask)) error {
	return jobrun.EnsureTask(b.task, b.upid, func(upid string) (*RestoreTask, error) {
		return ReopenRestoreTask(b.job, upid)
	}, func(task *RestoreTask) {
		b.mu.Lock()
		b.task = task
		b.mu.Unlock()
		if bind != nil {
			bind(task)
		}
	})
}

func (b *restoreJob) finalizeFailed(w jobrun.Workflow, runErr error) error {
	return jobrun.FinalizeFailed(w, runErr, jobrun.Failure{
		Finalize: func(ctx context.Context, _ error) error {
			_ = b.ensureTask(nil)
			b.finalizeFailure(ctx, runErr)
			return nil
		},
		Skipped: b.createOK,
		OnError: func(err error) {
			b.logger.Error(err, "failed to run restore failure finalizer")
		},
	})
}
