//go:build linux

package jobrun_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/jobrun"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs/jobdb"
)

var queueSeq atomic.Int64

func uniqueWorkerID() string {
	return tasklog.FormatWorkerID("store", "host-", fmt.Sprintf("queue-%d", queueSeq.Add(1)))
}

type fakeExecutions struct {
	active      jobdb.Execution
	activeErr   error
	cancelState string
	cancelErr   error
	cancels     int
}

func (f *fakeExecutions) ActiveExecution(ctx context.Context, kind, definitionID string) (jobdb.Execution, error) {
	return f.active, f.activeErr
}

func (f *fakeExecutions) Cancel(ctx context.Context, id string) (jobdb.Execution, error) {
	f.cancels++
	if f.cancelErr != nil {
		return jobdb.Execution{}, f.cancelErr
	}
	exec := f.active
	exec.State = f.cancelState
	return exec, nil
}

func newQueue(t *testing.T, execs *fakeExecutions, workerID func() (string, error), record func(ctx context.Context, executionID string, queued *tasklog.QueuedTask, end int64) error) jobrun.Queue {
	t.Helper()
	t.Cleanup(tasklog.UseTaskDir(t.TempDir()))
	return jobrun.Queue{
		Engine:     execs,
		Kind:       "test.jobrun.queue",
		JobID:      "queue-job",
		WorkerType: "backup",
		WorkerID:   workerID,
		Record:     record,
	}
}

func TestQueuePrepareWithoutActiveExecution(t *testing.T) {
	execs := &fakeExecutions{activeErr: jobdb.ErrNotFound}
	calls := 0
	q := newQueue(t, execs, jobrun.StaticWorkerID(uniqueWorkerID()), func(context.Context, string, *tasklog.QueuedTask, int64) error {
		calls++
		return nil
	})
	if err := q.Prepare(context.Background(), true); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if calls != 0 {
		t.Fatalf("Record calls = %d, want 0", calls)
	}
}

func TestQueuePrepareRecordsOpenQueuedTask(t *testing.T) {
	execs := &fakeExecutions{active: jobdb.Execution{ID: "exec-1", Kind: "test.jobrun.queue", DefinitionID: "queue-job"}}
	var (
		gotExecID string
		gotEnd    int64
		queued    *tasklog.QueuedTask
	)
	q := newQueue(t, execs, func() (string, error) { return uniqueWorkerID(), nil }, func(_ context.Context, executionID string, task *tasklog.QueuedTask, end int64) error {
		gotExecID = executionID
		gotEnd = end
		queued = task
		return nil
	})
	if err := q.Prepare(context.Background(), true); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	t.Cleanup(func() { queued.Close() })
	if gotExecID != "exec-1" {
		t.Fatalf("Record executionID = %q, want exec-1", gotExecID)
	}
	if gotEnd != 0 {
		t.Fatalf("Record end = %d, want 0", gotEnd)
	}
	upid := queued.UPID()
	if !tasklog.IsQueuedUPID(upid) {
		t.Fatalf("UPID %q is not a queued UPID", upid)
	}
	if tasklog.QueuedState(upid) == "" {
		t.Fatal("queued task not open after Prepare")
	}
}

func TestQueuePrepareClosesTaskOnFinalizedRun(t *testing.T) {
	execs := &fakeExecutions{active: jobdb.Execution{ID: "exec-1"}}
	var queued *tasklog.QueuedTask
	q := newQueue(t, execs, jobrun.StaticWorkerID(uniqueWorkerID()), func(_ context.Context, executionID string, task *tasklog.QueuedTask, end int64) error {
		queued = task
		return fmt.Errorf("w: %w", jobs.ErrRunFinalized)
	})
	if err := q.Prepare(context.Background(), true); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if tasklog.QueuedState(queued.UPID()) != "" {
		t.Fatal("queued task still open after finalized run")
	}
}

func TestQueuePrepareReturnsRecordError(t *testing.T) {
	execs := &fakeExecutions{active: jobdb.Execution{ID: "exec-1"}}
	recordErr := errors.New("store unavailable")
	var queued *tasklog.QueuedTask
	q := newQueue(t, execs, jobrun.StaticWorkerID(uniqueWorkerID()), func(_ context.Context, executionID string, task *tasklog.QueuedTask, end int64) error {
		queued = task
		return recordErr
	})
	if err := q.Prepare(context.Background(), true); !errors.Is(err, recordErr) {
		t.Fatalf("Prepare error = %v, want %v", err, recordErr)
	}
	t.Cleanup(func() { queued.Close() })
}

func TestQueuePrepareReturnsWorkerIDError(t *testing.T) {
	execs := &fakeExecutions{active: jobdb.Execution{ID: "exec-1"}}
	workerErr := errors.New("no worker")
	calls := 0
	q := newQueue(t, execs, func() (string, error) { return "", workerErr }, func(context.Context, string, *tasklog.QueuedTask, int64) error {
		calls++
		return nil
	})
	if err := q.Prepare(context.Background(), true); !errors.Is(err, workerErr) {
		t.Fatalf("Prepare error = %v, want %v", err, workerErr)
	}
	if calls != 0 {
		t.Fatalf("Record calls = %d, want 0", calls)
	}
}

func TestStaticWorkerID(t *testing.T) {
	wid := uniqueWorkerID()
	got, err := jobrun.StaticWorkerID(wid)()
	if err != nil {
		t.Fatalf("StaticWorkerID error = %v", err)
	}
	if got != wid {
		t.Fatalf("StaticWorkerID = %q, want %q", got, wid)
	}
}

func TestQueueCancelSkipsRunningExecution(t *testing.T) {
	execs := &fakeExecutions{active: jobdb.Execution{ID: "exec-1"}, cancelState: jobdb.StateRunning}
	calls := 0
	q := newQueue(t, execs, jobrun.StaticWorkerID(uniqueWorkerID()), func(context.Context, string, *tasklog.QueuedTask, int64) error {
		calls++
		return nil
	})
	if err := q.Cancel(context.Background()); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if calls != 0 {
		t.Fatalf("Record calls = %d, want 0", calls)
	}
	if execs.cancels != 1 {
		t.Fatalf("Engine.Cancel calls = %d, want 1", execs.cancels)
	}
}

func TestQueueCancelRecordsCanceledTask(t *testing.T) {
	execs := &fakeExecutions{active: jobdb.Execution{ID: "exec-1"}, cancelState: jobdb.StateCanceled}
	var (
		gotExecID string
		gotEnd    int64
		queued    *tasklog.QueuedTask
	)
	q := newQueue(t, execs, jobrun.StaticWorkerID(uniqueWorkerID()), func(_ context.Context, executionID string, task *tasklog.QueuedTask, end int64) error {
		gotExecID = executionID
		gotEnd = end
		queued = task
		return nil
	})
	if err := q.Cancel(context.Background()); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if gotExecID != "exec-1" {
		t.Fatalf("Record executionID = %q, want exec-1", gotExecID)
	}
	if gotEnd <= 0 {
		t.Fatalf("Record end = %d, want > 0", gotEnd)
	}
	upid := queued.UPID()
	if _, ok := tasklog.LookupTask(upid); ok {
		t.Fatal("queued task worker still live after cancel")
	}
	task, err := tasklog.GetTaskByUPID(t.Context(), upid)
	if err != nil {
		t.Fatalf("GetTaskByUPID: %v", err)
	}
	if task.ExitStatus != jobs.ErrCanceled.Error() {
		t.Fatalf("task exit = %q, want %q", task.ExitStatus, jobs.ErrCanceled.Error())
	}
}

func TestQueueCancelIgnoresFinalizedRun(t *testing.T) {
	execs := &fakeExecutions{active: jobdb.Execution{ID: "exec-1"}, cancelState: jobdb.StateCanceled}
	q := newQueue(t, execs, jobrun.StaticWorkerID(uniqueWorkerID()), func(context.Context, string, *tasklog.QueuedTask, int64) error {
		return jobs.ErrRunFinalized
	})
	if err := q.Cancel(context.Background()); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
}

func TestQueueCancelReturnsRecordError(t *testing.T) {
	execs := &fakeExecutions{active: jobdb.Execution{ID: "exec-1"}, cancelState: jobdb.StateCanceled}
	recordErr := errors.New("store unavailable")
	q := newQueue(t, execs, jobrun.StaticWorkerID(uniqueWorkerID()), func(context.Context, string, *tasklog.QueuedTask, int64) error {
		return recordErr
	})
	if err := q.Cancel(context.Background()); !errors.Is(err, recordErr) {
		t.Fatalf("Cancel error = %v, want %v", err, recordErr)
	}
}

func TestQueueCancelWithoutActiveExecution(t *testing.T) {
	execs := &fakeExecutions{activeErr: jobdb.ErrNotFound}
	q := newQueue(t, execs, jobrun.StaticWorkerID(uniqueWorkerID()), func(context.Context, string, *tasklog.QueuedTask, int64) error {
		t.Fatal("Record must not be called")
		return nil
	})
	if err := q.Cancel(context.Background()); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if execs.cancels != 0 {
		t.Fatalf("Engine.Cancel calls = %d, want 0", execs.cancels)
	}
}
