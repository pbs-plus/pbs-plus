//go:build linux

package verification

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

func TestCancelQueuedRecordsWithCanceledContext(t *testing.T) {
	t.Cleanup(tasklog.UseTaskDir(t.TempDir()))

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
	if err := engine.Register(jobs.WorkflowVerification, func(*jobs.WorkflowContext) error { return nil }); err != nil {
		t.Fatal(err)
	}

	job := coredb.VerificationJob{
		ID:          "verify-queue-cancel-ctx",
		BackupJobID: "backup-1",
		Store:       "test-store",
	}
	if err := cdb.CreateVerificationJob(nil, job); err != nil {
		t.Fatal(err)
	}
	app := &application.Runtime{Ctx: ctx, CoreDB: cdb, Engine: engine}

	request, err := jobs.NewWorkflowSubmit(jobs.WorkflowVerification, job.ID, "manual", "", struct{}{}, []string{"verification:" + job.ID}, 1, time.Minute)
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
	stored, err := cdb.GetVerificationJob(job.ID)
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
