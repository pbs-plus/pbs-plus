//go:build linux

package mtf

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs/jobdb"
	"github.com/pbs-plus/pbs-plus/internal/server/mtf/mtfdb"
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

func (f *fakeWorkflow) ExecutionID() string { return "mtf-exec" }

func (f *fakeWorkflow) FinalAttempt() bool { return f.final }

func TestScanFailureWithoutTaskSkipsFinalizer(t *testing.T) {
	w := &fakeWorkflow{final: true}
	runErr := errors.New("changer offline")
	if err := finalizeScanFailed(w, nil, "", runErr); !errors.Is(err, runErr) {
		t.Fatalf("err = %v, want %v", err, runErr)
	}
	if w.finalized != 0 {
		t.Fatalf("finalizer runs = %d, want 0 without a task UPID", w.finalized)
	}
}

func TestScanCancelReopensAndClosesTask(t *testing.T) {
	t.Cleanup(tasklog.UseTaskDir(t.TempDir()))
	wt, err := tasklog.NewWorkerTask("pbsplus", "mtfscan", "mtf-scan-test")
	if err != nil {
		t.Fatal(err)
	}
	upid := wt.UPID()

	w := &fakeWorkflow{}
	if err := finalizeScanFailed(w, nil, upid, jobs.ErrCanceled); !errors.Is(err, jobs.ErrCanceled) {
		t.Fatalf("err = %v, want ErrCanceled", err)
	}
	if w.finalized != 1 {
		t.Fatalf("finalizer runs = %d, want 1 on cancel", w.finalized)
	}
	task, err := tasklog.GetTaskByUPID(t.Context(), upid)
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != "stopped" {
		t.Fatalf("task status = %q, want stopped", task.Status)
	}
}

func TestCancelQueuedRecordsWithCanceledContext(t *testing.T) {
	t.Cleanup(tasklog.UseTaskDir(t.TempDir()))

	ctx := t.Context()
	mdb, err := mtfdb.Initialize(ctx, filepath.Join(t.TempDir(), "mtf.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mdb.Close() })

	engineDB, err := jobdb.Open(t.Context(), filepath.Join(t.TempDir(), "jobs.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = engineDB.Close() })

	engine, err := jobs.NewEngine(engineDB, jobs.EngineConfig{Owner: "test", MaxConcurrent: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.Register(jobs.WorkflowMtfMigration, func(*jobs.WorkflowContext) error { return nil }); err != nil {
		t.Fatal(err)
	}

	job, err := mdb.CreateMtfJob(ctx, mtfdb.MTFJob{
		ID:         "mtf-queue-cancel-ctx",
		Datastore:  "test-store",
		SourceKind: "bkf",
		SourceRef:  "/tmp/test.bkf",
	})
	if err != nil {
		t.Fatal(err)
	}
	app := &application.Runtime{Ctx: ctx, MtfDB: mdb, Engine: engine}

	request, err := jobs.NewWorkflowSubmit(jobs.WorkflowMtfMigration, job.ID, "manual", "", struct{}{}, []string{"mtf:" + job.ID}, 1, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, created, err := engine.Submit(ctx, request); err != nil || !created {
		t.Fatalf("submit: created=%v err=%v", created, err)
	}

	if err := PrepareQueue(t.Context(), app, job.ID, true); err != nil {
		t.Fatal(err)
	}

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := CancelQueued(canceledCtx, app, job.ID); err != nil {
		t.Fatalf("CancelQueued with canceled context: %v", err)
	}
	stored, err := mdb.GetMtfJob(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.History.LastRunStatus != coredb.JobStatusCanceled {
		t.Fatalf("status = %q, want %q", stored.History.LastRunStatus, coredb.JobStatusCanceled)
	}
	taskFound, err := tasklog.GetTaskByUPID(ctx, stored.History.LastRunUpid)
	if err != nil {
		t.Fatal(err)
	}
	if taskFound.ExitStatus != "operation canceled" {
		t.Fatalf("task exit = %q, want %q", taskFound.ExitStatus, "operation canceled")
	}
}
