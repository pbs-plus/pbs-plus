//go:build linux

package mtf

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/proxmox"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobrun"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
)

type taskResult struct {
	UPID string `json:"upid"`
}

// RegisterMigration registers the MTF migration workflow: start-task,
// run, finalize. Task creation is exactly-once; the tape run reattaches
// to the task log by UPID across retries.
func RegisterMigration(engine *jobs.Engine, app *application.Runtime) error {
	return engine.RegisterVersion(jobs.WorkflowMtfMigration, "1", func(w *jobs.WorkflowContext) error {
		j, err := newMigrationJob(w.Execution.DefinitionID, app)
		if err != nil {
			return jobs.NonRetryable(err)
		}
		return runMigration(w, j)
	})
}

func runMigration(w *jobs.WorkflowContext, j *mtfJob) error {
	defer j.cleanup()
	j.executionID = w.ExecutionID()
	queued, err := jobrun.Begin(w.Context, w, j.job.ID, mtfWorkerType, tasklog.FormatWorkerID(j.job.Datastore, "mtf-", j.job.ID), w.Execution.Trigger == "manual")
	if err != nil {
		return fmt.Errorf("creating queued MTF migration task: %w", err)
	}

	if err := jobrun.IgnoreFinalized(j.persistHistory(w.Context, proxmox.Task{UPID: queued.UPID()}, coredb.JobStatusUnknown, true)); err != nil {
		j.logger.Error(err, "failed to assign queued task to MTF job")
	}

	startResRaw, err := w.Activity("start-task", json.RawMessage(`{}`), func(_ context.Context, _ jobs.ActivityInfo) (json.RawMessage, error) {
		task, err := startTask(j.job)
		if err != nil {
			return nil, fmt.Errorf("start task: %w", err)
		}
		j.mu.Lock()
		j.task = task
		j.mu.Unlock()
		w.BindTask(task)
		return json.Marshal(taskResult{UPID: task.UPID()})
	})
	if err != nil {
		return j.finalizeFailed(w, "", err)
	}
	var startRes taskResult
	if err := json.Unmarshal(startResRaw, &startRes); err != nil {
		return jobs.NonRetryable(fmt.Errorf("decoding mtf start result: %w", err))
	}
	queued.Close()

	_, err = w.Activity("run", json.RawMessage(`{}`), func(ctx context.Context, info jobs.ActivityInfo) (json.RawMessage, error) {
		if len(info.ResumeCheckpoint) != 0 {
			return nil, jobs.NonRetryable(errors.New("MTF migration interrupted after tape I/O started; submit a new execution to retry"))
		}
		if err := info.Checkpoint(ctx, json.RawMessage(`{"started":true}`)); err != nil {
			return nil, err
		}
		if err := j.ensureTask(startRes.UPID, func(task *Task) { w.BindTask(task) }); err != nil {
			return nil, err
		}
		if err := j.execute(ctx); err != nil {
			return nil, err
		}
		return json.RawMessage(`{}`), nil
	})
	if err != nil {
		return j.finalizeFailed(w, startRes.UPID, err)
	}

	return w.Step("finalize", func(ctx context.Context) error {
		if err := j.ensureTask(startRes.UPID, nil); err != nil {
			return err
		}
		j.finalizeSuccess(ctx)
		return nil
	})
}

func (j *mtfJob) finalizeFailed(w jobrun.Workflow, upid string, runErr error) error {
	return jobrun.FinalizeFailed(w, runErr, jobrun.Failure{
		Finalize: func(ctx context.Context, _ error) error {
			_ = j.ensureTask(upid, nil)
			j.finalizeFailure(ctx, runErr)
			return nil
		},
		OnError: func(err error) {
			j.logger.Error(err, "failed to run mtf failure finalizer")
		},
	})
}

// RegisterScan registers the MTF inventory scan workflow: start-task,
// scan, finalize, under the global mtf-scan resource lock.
func RegisterScan(engine *jobs.Engine, app *application.Runtime) error {
	return engine.RegisterVersion(jobs.WorkflowMtfScan, "1", func(w *jobs.WorkflowContext) error {
		var input jobs.MtfScanInput
		if err := json.Unmarshal(w.Execution.Payload, &input); err != nil {
			return jobs.NonRetryable(fmt.Errorf("decoding mtf scan workflow input: %w", err))
		}
		if app.MtfDB == nil {
			return jobs.NonRetryable(fmt.Errorf("mtf store unavailable"))
		}
		opts := Options{
			ChangerDevice: input.ChangerDevice,
			TapeDevice:    input.TapeDevice,
			DriveIndex:    input.DriveIndex,
			BKFPath:       input.BKFPath,
			Label:         input.Label,
			Barcodes:      input.Barcodes,
		}
		return runScan(w, app, opts)
	})
}

func runScan(w *jobs.WorkflowContext, app *application.Runtime, opts Options) error {
	var task *ScanTask
	queued, err := jobrun.Begin(w.Context, w, "", "mtfscan", scanWID(opts), w.Execution.Trigger == "manual")
	if err != nil {
		return fmt.Errorf("creating queued MTF scan task: %w", err)
	}

	startResRaw, err := w.Activity("start-task", json.RawMessage(`{}`), func(_ context.Context, _ jobs.ActivityInfo) (json.RawMessage, error) {
		var err error
		task, err = NewScanTask(opts)
		if err != nil {
			return nil, fmt.Errorf("create scan task: %w", err)
		}
		w.BindTask(task)
		return json.Marshal(taskResult{UPID: task.UPID()})
	})
	if err != nil {
		return finalizeScanFailed(w, task, "", err)
	}
	var startRes taskResult
	if err := json.Unmarshal(startResRaw, &startRes); err != nil {
		return jobs.NonRetryable(fmt.Errorf("decoding mtf scan start result: %w", err))
	}
	queued.Close()

	scanResRaw, err := w.Activity("run", json.RawMessage(`{}`), func(ctx context.Context, _ jobs.ActivityInfo) (json.RawMessage, error) {
		if err := ensureScanTask(&task, startRes.UPID, func(t *ScanTask) { w.BindTask(t) }); err != nil {
			return nil, err
		}
		return runScanActivity(ctx, app, opts, task)
	})
	if err != nil {
		return finalizeScanFailed(w, task, startRes.UPID, err)
	}
	var scanRes Result
	if err := json.Unmarshal(scanResRaw, &scanRes); err != nil {
		return jobs.NonRetryable(fmt.Errorf("decoding mtf scan result: %w", err))
	}

	return w.Step("finalize", func(context.Context) error {
		if err := ensureScanTask(&task, startRes.UPID, nil); err != nil {
			return err
		}
		task.CloseOK(&scanRes)
		return nil
	})
}

func runScanActivity(ctx context.Context, app *application.Runtime, opts Options, st *ScanTask) (result json.RawMessage, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("scan panic: %v", r)
			st.LogString(err.Error())
		}
	}()

	st.LogString("MTF inventory scan started")
	res, err := NewScanner(app.MtfDB).ScanWithLog(ctx, opts, log.WithScope(log.Scope{Task: st.WorkerTask}))
	if err != nil {
		st.LogString(err.Error())
		return nil, err
	}
	return json.Marshal(res)
}

func ensureScanTask(task **ScanTask, upid string, bind func(*ScanTask)) error {
	return jobrun.EnsureTask(*task, upid, func(upid string) (*ScanTask, error) {
		wt, err := tasklog.ReopenWorkerTask(upid)
		if err != nil {
			return nil, err
		}
		return &ScanTask{WorkerTask: wt}, nil
	}, func(t *ScanTask) {
		*task = t
		if bind != nil {
			bind(t)
		}
	})
}

func finalizeScanFailed(w jobrun.Workflow, task *ScanTask, upid string, runErr error) error {
	failure := jobrun.Failure{
		OnError: func(err error) {
			log.Error(err, "failed to run MTF scan failure finalizer", "upid", upid)
		},
	}
	if upid != "" {
		failure.Finalize = func(context.Context, error) error {
			if err := ensureScanTask(&task, upid, nil); err != nil {
				return err
			}
			task.CloseErr(runErr)
			return nil
		}
	}
	return jobrun.FinalizeFailed(w, runErr, failure)
}
