//go:build linux

package jobrpc

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs/jobdb"
)

func newTestJobEngine(t *testing.T) *jobs.Engine {
	t.Helper()
	db, err := jobdb.Open(t.Context(), filepath.Join(t.TempDir(), "jobs.db"))
	if err != nil {
		t.Fatalf("open jobdb: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	engine, err := jobs.NewEngine(db, jobs.EngineConfig{
		Owner:              "test:jobrpc",
		LeaseDuration:      2 * time.Second,
		PollInterval:       20 * time.Millisecond,
		CancelPollInterval: 20 * time.Millisecond,
		MaxConcurrent:      2,
	})
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	if err := engine.Register(jobs.WorkflowBackup, func(*jobs.WorkflowContext) error { return nil }); err != nil {
		t.Fatalf("register backup workflow: %v", err)
	}
	if err := engine.Register(jobs.WorkflowRestore, func(*jobs.WorkflowContext) error { return nil }); err != nil {
		t.Fatalf("register restore workflow: %v", err)
	}
	return engine
}

func TestHandleQueueStopSuccessAndError(t *testing.T) {
	svc := &Service{ctx: context.Background()}

	t.Run("cancel_succeeds", func(t *testing.T) {
		called := false
		var reply QueueReply
		svc.handleQueue(queueSpec{
			stop: true,
			cancel: func() error {
				called = true
				return nil
			},
		}, &reply)
		if !called {
			t.Fatal("expected cancel callback to be invoked")
		}
		if reply.Status != http.StatusOK {
			t.Fatalf("got status %d, want %d", reply.Status, http.StatusOK)
		}
	})

	t.Run("cancel_fails", func(t *testing.T) {
		var reply QueueReply
		svc.handleQueue(queueSpec{
			stop:   true,
			cancel: func() error { return errors.New("cancel failed") },
		}, &reply)
		if reply.Status != http.StatusInternalServerError {
			t.Fatalf("got status %d, want %d", reply.Status, http.StatusInternalServerError)
		}
		if !strings.Contains(reply.Message, "cancel failed") {
			t.Fatalf("got message %q, want cancel failed", reply.Message)
		}
	})
}

func TestHandleQueueSubmitAndConflict(t *testing.T) {
	engine := newTestJobEngine(t)
	svc := &Service{
		ctx:    context.Background(),
		Engine: engine,
	}

	prepareCalls := 0
	spec := queueSpec{
		checkBlocked:  true,
		workflowKind:  jobs.WorkflowBackup,
		definitionID:  "job-alpha",
		input:         jobs.BackupInput{Web: true},
		locks:         []string{"backup:job-alpha"},
		maxAttempts:   1,
		retryInterval: time.Minute,
		prepareQueue: func() error {
			prepareCalls++
			return nil
		},
		logField: "backupID",
	}

	var firstReply QueueReply
	svc.handleQueue(spec, &firstReply)
	if firstReply.Status != http.StatusOK {
		t.Fatalf("first submit status = %d (%s), want %d", firstReply.Status, firstReply.Message, http.StatusOK)
	}
	if firstReply.ExecutionID == "" {
		t.Fatal("expected non-empty ExecutionID on first submit")
	}
	if prepareCalls != 1 {
		t.Fatalf("prepareQueue called %d times, want 1", prepareCalls)
	}

	var secondReply QueueReply
	svc.handleQueue(spec, &secondReply)
	if secondReply.Status != http.StatusConflict {
		t.Fatalf("second submit status = %d (%s), want %d", secondReply.Status, secondReply.Message, http.StatusConflict)
	}
	if !strings.Contains(secondReply.Message, jobs.ErrOneInstance.Error()) {
		t.Fatalf("conflict message = %q, want %q", secondReply.Message, jobs.ErrOneInstance.Error())
	}
	if prepareCalls != 1 {
		t.Fatalf("prepareQueue should not run on conflict, called %d times", prepareCalls)
	}
}

func TestBackupAndRestoreQueueReturnConflictWhenActive(t *testing.T) {
	engine := newTestJobEngine(t)
	ctx := context.Background()
	svc := &Service{
		ctx:    ctx,
		Engine: engine,
	}

	backupReq, err := jobs.NewWorkflowSubmit(
		jobs.WorkflowBackup,
		"backup-active",
		"manual",
		"",
		jobs.BackupInput{Web: true},
		[]string{"backup:backup-active"},
		1,
		time.Minute,
	)
	if err != nil {
		t.Fatalf("new backup submit: %v", err)
	}
	if _, _, err := engine.Submit(ctx, backupReq); err != nil {
		t.Fatalf("submit active backup: %v", err)
	}

	var backupReply QueueReply
	if err := svc.BackupQueue(&BackupQueueArgs{Job: coredb.Backup{ID: "backup-active"}}, &backupReply); err != nil {
		t.Fatalf("BackupQueue RPC error: %v", err)
	}
	if backupReply.Status != http.StatusConflict {
		t.Fatalf("BackupQueue status = %d (%s), want %d", backupReply.Status, backupReply.Message, http.StatusConflict)
	}
	if !strings.Contains(backupReply.Message, jobs.ErrOneInstance.Error()) {
		t.Fatalf("BackupQueue message = %q, want %q", backupReply.Message, jobs.ErrOneInstance.Error())
	}

	restoreReq, err := jobs.NewWorkflowSubmit(
		jobs.WorkflowRestore,
		"restore-active",
		"manual",
		"",
		jobs.RestoreInput{Web: true},
		[]string{"restore:restore-active"},
		1,
		time.Minute,
	)
	if err != nil {
		t.Fatalf("new restore submit: %v", err)
	}
	if _, _, err := engine.Submit(ctx, restoreReq); err != nil {
		t.Fatalf("submit active restore: %v", err)
	}

	var restoreReply QueueReply
	if err := svc.RestoreQueue(&RestoreQueueArgs{Job: coredb.Restore{ID: "restore-active"}}, &restoreReply); err != nil {
		t.Fatalf("RestoreQueue RPC error: %v", err)
	}
	if restoreReply.Status != http.StatusConflict {
		t.Fatalf("RestoreQueue status = %d (%s), want %d", restoreReply.Status, restoreReply.Message, http.StatusConflict)
	}
	if !strings.Contains(restoreReply.Message, jobs.ErrOneInstance.Error()) {
		t.Fatalf("RestoreQueue message = %q, want %q", restoreReply.Message, jobs.ErrOneInstance.Error())
	}
}
