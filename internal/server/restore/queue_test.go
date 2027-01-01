//go:build linux

package restore

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs/jobdb"
)

func TestConcurrentSameHostRestoreWorkerIDsAreDistinct(t *testing.T) {
	restoreTask := tasklog.UseTaskDir(t.TempDir())
	t.Cleanup(restoreTask)

	target := coredb.Target{
		Name: "kind-e2e - test-app/target",
		Type: coredb.TargetTypeFilesystem,
		AgentHost: coredb.AgentHost{
			Name: "kind-e2e",
		},
	}

	jobA := coredb.Restore{
		ID:         "k8s-rr-rwx-1",
		Store:      "test",
		DestTarget: target,
	}
	jobB := coredb.Restore{
		ID:         "k8s-rr-pg-2",
		Store:      "test",
		DestTarget: target,
	}
	fallbackJob := coredb.Restore{
		Store:      "test",
		DestTarget: target,
	}

	widA := restoreWorkerID(jobA)
	widB := restoreWorkerID(jobB)
	if widA == widB {
		t.Fatalf("expected distinct worker IDs for concurrent restores on same host, got %q", widA)
	}
	if widFallback := restoreWorkerID(fallbackJob); widFallback != tasklog.FormatWorkerID("test", "host-", "kind-e2e") {
		t.Fatalf("fallback worker ID = %q, want host-based worker ID", widFallback)
	}

	qA, err := tasklog.NewQueuedTask(t.Context(), "reader", widA, false)
	if err != nil {
		t.Fatalf("NewQueuedTask(jobA): %v", err)
	}
	qB, err := tasklog.NewQueuedTask(t.Context(), "reader", widB, false)
	if err != nil {
		qA.Close()
		t.Fatalf("NewQueuedTask(jobB): %v", err)
	}
	t.Cleanup(qB.Close)

	if qA.UPID() == qB.UPID() {
		qA.Close()
		t.Fatalf("concurrent restores on same host shared queued UPID %q", qA.UPID())
	}

	// Closing qA (simulating jobA transitioning to its worker task or finishing)
	// must leave qB's queued task log intact so UpdateJobHistory can still read it.
	qA.Close()

	gotB, err := tasklog.GetTaskByUPID(t.Context(), qB.UPID())
	if err != nil {
		t.Fatalf("GetTaskByUPID(qB) after qA.Close failed: %v", err)
	}
	if gotB.UPID != qB.UPID() {
		t.Fatalf("GetTaskByUPID returned %q, want %q", gotB.UPID, qB.UPID())
	}
}

func TestCancelQueuedRecordsWithCanceledContext(t *testing.T) {
	restoreTask := tasklog.UseTaskDir(t.TempDir())
	t.Cleanup(restoreTask)

	ctx := t.Context()
	cdb, err := coredb.Initialize(ctx, filepath.Join(t.TempDir(), "core.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cdb.Close() })

	engineDB, err := jobdb.Open(t.Context(), filepath.Join(t.TempDir(), "jobs.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = engineDB.Close() })

	engine, err := jobs.NewEngine(engineDB, jobs.EngineConfig{Owner: "test", MaxConcurrent: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.Register(jobs.WorkflowRestore, func(*jobs.WorkflowContext) error { return nil }); err != nil {
		t.Fatal(err)
	}

	job := coredb.Restore{
		ID:         "restore-queue-cancel-ctx",
		Store:      "test-store",
		Snapshot:   "host/h/2026-01-01T00:00:00Z",
		DestTarget: coredb.Target{Name: "test-host", Path: "/data", Type: coredb.TargetTypeFilesystem},
	}
	if err := cdb.CreateRestore(nil, &job); err != nil {
		t.Fatal(err)
	}
	app := &application.Runtime{Ctx: ctx, CoreDB: cdb, Engine: engine}

	request, err := jobs.NewWorkflowSubmit(jobs.WorkflowRestore, job.ID, "manual", "", jobs.RestoreInput{}, []string{"restore:" + job.ID}, 1, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, created, err := engine.Submit(ctx, request); err != nil || !created {
		t.Fatalf("submit: created=%v err=%v", created, err)
	}

	if err := PrepareQueue(t.Context(), app, job, true); err != nil {
		t.Fatal(err)
	}

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := CancelQueued(canceledCtx, app, job); err != nil {
		t.Fatalf("CancelQueued with canceled context: %v", err)
	}
	stored, err := cdb.GetRestore(job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.History.LastRunUpid == "" {
		t.Fatal("history upid not recorded on canceled context")
	}
	taskFound, err := tasklog.GetTaskByUPID(ctx, stored.History.LastRunUpid)
	if err != nil {
		t.Fatal(err)
	}
	if taskFound.ExitStatus != "operation canceled" {
		t.Fatalf("task exit = %q, want %q", taskFound.ExitStatus, "operation canceled")
	}
}
