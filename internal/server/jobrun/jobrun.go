//go:build linux

package jobrun

import (
	"context"
	"errors"

	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
)

var ErrNoTask = errors.New("job run has no task to reopen")

type Workflow interface {
	BindTask(task jobs.Abortable)
	Finalize(finalizer func(context.Context) error) error
	ExecutionID() string
	FinalAttempt() bool
}

type Disposition int

const (
	OK Disposition = iota
	Finalize
	Retry
)

func (d Disposition) String() string {
	switch d {
	case OK:
		return "ok"
	case Finalize:
		return "finalize"
	case Retry:
		return "retry"
	default:
		return "unknown"
	}
}

func Classify(err error, finalAttempt bool) Disposition {
	switch {
	case err == nil, errors.Is(err, jobs.ErrOneInstance), errors.Is(err, jobs.ErrMountEmpty):
		return OK
	case errors.Is(err, context.Canceled), errors.Is(err, jobs.ErrCanceled), finalAttempt:
		return Finalize
	default:
		return Retry
	}
}

func IgnoreFinalized(err error) error {
	if errors.Is(err, jobs.ErrRunFinalized) {
		return nil
	}
	return err
}

type Failure struct {
	Finalize func(ctx context.Context, runErr error) error
	Skipped  func(runErr error)
	OnError  func(err error)
}

func FinalizeFailed(w Workflow, runErr error, f Failure) error {
	switch Classify(runErr, w.FinalAttempt()) {
	case OK:
		if errors.Is(runErr, jobs.ErrMountEmpty) && f.Skipped != nil {
			f.Skipped(runErr)
		}
		return nil
	case Retry:
		return runErr
	case Finalize:
	}
	if f.Finalize == nil {
		return runErr
	}
	err := w.Finalize(func(ctx context.Context) error {
		return f.Finalize(ctx, runErr)
	})
	if err != nil && f.OnError != nil {
		f.OnError(err)
	}
	return runErr
}

func Begin(ctx context.Context, w Workflow, jobID, workerType, workerID string, web bool) (*tasklog.QueuedTask, error) {
	queued, err := tasklog.NewQueuedTask(context.WithoutCancel(ctx), workerType, workerID, web)
	if err != nil {
		return nil, err
	}
	w.BindTask(queued)
	jobs.ClearRunFinalized(jobID, w.ExecutionID())
	return queued, nil
}

func EnsureTask[T comparable](current T, upid string, reopen func(upid string) (T, error), adopt func(T)) error {
	var zero T
	if current != zero {
		return nil
	}
	if upid == "" {
		return ErrNoTask
	}
	task, err := reopen(upid)
	if err != nil {
		return err
	}
	adopt(task)
	return nil
}

func ApplyBounds(history *coredb.JobHistory, start, end int64, succeeded bool) {
	if start <= 0 {
		return
	}
	history.LastRunStarttime = start
	history.LastRunEndtime = end
	history.Duration = max(end-start, 0)
	if succeeded && end > 0 {
		history.LastSuccessfulEndtime = end
	}
}
