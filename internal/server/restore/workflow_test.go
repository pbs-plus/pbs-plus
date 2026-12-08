//go:build linux

package restore

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
)

type fakeWorkflow struct {
	final     bool
	finalized int
}

func (f *fakeWorkflow) BindTask(jobs.Abortable) {}

func (f *fakeWorkflow) Finalize(finalizer func(context.Context) error) error {
	f.finalized++
	return finalizer(context.Background())
}

func (f *fakeWorkflow) ExecutionID() string { return "restore-exec" }

func (f *fakeWorkflow) FinalAttempt() bool { return f.final }

func newFailureHarness(t *testing.T) *restoreJob {
	t.Helper()
	t.Cleanup(tasklog.UseTaskDir(t.TempDir()))
	ctx := context.Background()
	cdb, err := coredb.Initialize(ctx, filepath.Join(t.TempDir(), "core.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cdb.Close() })
	job := coredb.Restore{
		ID:         "restore-cancel",
		Store:      "store",
		Snapshot:   "host/restore/2024-01-01T00:00:00Z",
		DestTarget: coredb.Target{Name: "restore-host", Type: coredb.TargetTypeFilesystem},
	}
	if err := cdb.CreateRestore(nil, &job); err != nil {
		t.Fatal(err)
	}
	return &restoreJob{
		job:         job,
		app:         &application.Runtime{Ctx: ctx, CoreDB: cdb},
		waitGroup:   &sync.WaitGroup{},
		logger:      log.WithScope(log.Scope{JobID: job.ID}),
		executionID: "restore-exec",
	}
}

func TestRestoreFinalizesOnEngineCancel(t *testing.T) {
	b := newFailureHarness(t)
	w := &fakeWorkflow{}

	if err := b.finalizeFailed(w, jobs.ErrCanceled); !errors.Is(err, jobs.ErrCanceled) {
		t.Fatalf("err = %v, want ErrCanceled", err)
	}
	if w.finalized != 1 {
		t.Fatalf("finalizer runs = %d, want 1", w.finalized)
	}
	if b.task == nil {
		t.Fatal("a run canceled before start-task must still get a task to report on")
	}
	got, err := b.app.CoreDB.GetRestore(b.job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.History.LastRunUpid != b.task.UPID() {
		t.Fatalf("last run upid = %q, want %q", got.History.LastRunUpid, b.task.UPID())
	}
	if got.History.LastRunStatus != coredb.JobStatusCanceled {
		t.Fatalf("last run status = %v, want canceled", got.History.LastRunStatus)
	}
}

func TestRestoreRetriesBeforeFinalAttempt(t *testing.T) {
	b := newFailureHarness(t)
	w := &fakeWorkflow{}
	runErr := errors.New("agent unreachable")

	if err := b.finalizeFailed(w, runErr); !errors.Is(err, runErr) {
		t.Fatalf("err = %v, want %v", err, runErr)
	}
	if w.finalized != 0 || b.task != nil {
		t.Fatalf("a retryable attempt must not finalize (runs = %d)", w.finalized)
	}
}
