//go:build linux

package jobrun

import (
	"context"
	"errors"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs/jobdb"
)

type Executions interface {
	ActiveExecution(ctx context.Context, kind, definitionID string) (jobdb.Execution, error)
	Cancel(ctx context.Context, id string) (jobdb.Execution, error)
}

type Queue struct {
	Engine     Executions
	Kind       string
	JobID      string
	WorkerType string
	WorkerID   func() (string, error)
	Record     func(ctx context.Context, executionID string, queued *tasklog.QueuedTask, end int64) error
}

func (q Queue) Prepare(ctx context.Context, web bool) error {
	exec, err := q.Engine.ActiveExecution(ctx, q.Kind, q.JobID)
	if errors.Is(err, jobdb.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	workerID, err := q.WorkerID()
	if err != nil {
		return err
	}
	queued, err := tasklog.NewQueuedTask(context.WithoutCancel(ctx), q.WorkerType, workerID, web)
	if err != nil {
		return err
	}
	abortCtx := context.WithoutCancel(ctx)
	queued.OnAbort(func() { _ = q.Cancel(abortCtx) })
	if err := q.Record(abortCtx, exec.ID, queued, 0); err != nil {
		if errors.Is(err, jobs.ErrRunFinalized) {
			queued.Close()
			return nil
		}
		return err
	}
	return nil
}

func (q Queue) Cancel(ctx context.Context) error {
	exec, err := q.Engine.ActiveExecution(ctx, q.Kind, q.JobID)
	if errors.Is(err, jobdb.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	exec, err = q.Engine.Cancel(ctx, exec.ID)
	if errors.Is(err, jobdb.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if exec.State != jobdb.StateCanceled {
		return nil
	}
	workerID, err := q.WorkerID()
	if err != nil {
		return err
	}
	cancelCtx := context.WithoutCancel(ctx)
	queued, err := tasklog.NewQueuedTask(cancelCtx, q.WorkerType, workerID, false)
	if err != nil {
		return err
	}
	queued.CloseErr(jobs.ErrCanceled)
	return IgnoreFinalized(q.Record(cancelCtx, exec.ID, queued, time.Now().Unix()))
}

func StaticWorkerID(id string) func() (string, error) {
	return func() (string, error) { return id, nil }
}
