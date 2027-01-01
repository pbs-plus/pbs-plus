//go:build linux

package jobrun_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/jobrun"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs/jobdb"
)

var _ jobrun.Workflow = (*jobs.WorkflowContext)(nil)

func startEngine(t *testing.T, kind string, workflow jobs.Workflow) (*jobs.Engine, context.Context) {
	t.Helper()
	t.Cleanup(tasklog.UseTaskDir(t.TempDir()))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	db, err := jobdb.Open(t.Context(), filepath.Join(t.TempDir(), "jobs.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	engine, err := jobs.NewEngine(db, jobs.EngineConfig{
		Owner:         "jobrun-test",
		LeaseDuration: 3 * time.Second,
		PollInterval:  10 * time.Millisecond,
		MaxConcurrent: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.Register(kind, workflow); err != nil {
		t.Fatal(err)
	}
	if err := engine.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(engine.Close)
	return engine, ctx
}

func submit(ctx context.Context, t *testing.T, engine *jobs.Engine, kind, id string) jobdb.Execution {
	t.Helper()
	execution, created, err := engine.Submit(ctx, jobdb.SubmitRequest{
		ID:                id,
		Kind:              kind,
		DefinitionID:      "definition-" + id,
		Trigger:           "manual",
		DedupeKey:         "dedupe-" + id,
		Payload:           json.RawMessage(`{}`),
		MaxAttempts:       3,
		RetryInitialDelay: time.Second,
		RetryMaxDelay:     time.Second,
		RunAt:             time.Now(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !created {
		t.Fatal("execution not created")
	}
	return execution
}

func waitState(ctx context.Context, t *testing.T, engine *jobs.Engine, id, want string) jobdb.Execution {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		execution, err := engine.Get(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if execution.State == want {
			return execution
		}
		if time.Now().After(deadline) {
			t.Fatalf("state = %q, want %q", execution.State, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestLifecycleFinalizesOnceAfterRetries(t *testing.T) {
	const kind, jobID = "test.jobrun.retry", "lifecycle-job"
	var (
		mu        sync.Mutex
		upids     = map[string]bool{}
		cleared   int
		finalized atomic.Int32
	)
	runErr := errors.New("target unreachable")
	engine, ctx := startEngine(t, kind, func(w *jobs.WorkflowContext) error {
		jobs.MarkRunFinalized(jobID, w.ExecutionID())
		queued, err := jobrun.Begin(w.Context, w, jobID, "backup", tasklog.FormatWorkerID("store", "host-", "lifecycle"), false)
		if err != nil {
			return err
		}
		mu.Lock()
		upids[queued.UPID()] = true
		if !jobs.RunFinalized(jobID, w.ExecutionID()) {
			cleared++
		}
		mu.Unlock()
		return jobrun.FinalizeFailed(w, runErr, jobrun.Failure{
			Finalize: func(context.Context, error) error {
				finalized.Add(1)
				return nil
			},
		})
	})

	execution := submit(ctx, t, engine, kind, "lifecycle-retry")
	execution = waitState(ctx, t, engine, execution.ID, jobdb.StateFailed)

	if execution.Attempt != 3 {
		t.Fatalf("attempts = %d, want 3", execution.Attempt)
	}
	if got := finalized.Load(); got != 1 {
		t.Fatalf("finalizer runs = %d, want 1", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if cleared != 3 {
		t.Fatalf("finalized marker cleared on %d attempts, want 3", cleared)
	}
	if len(upids) != 1 {
		t.Fatalf("queued UPIDs = %v, want one task reused across retries", upids)
	}
	for upid := range upids {
		deadline := time.Now().Add(5 * time.Second)
		for tasklog.QueuedState(upid) != "" {
			if time.Now().After(deadline) {
				t.Fatalf("queued task %s still open after terminal state", upid)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func TestLifecycleSkippedRunSucceedsWithoutFinalizer(t *testing.T) {
	const kind = "test.jobrun.skip"
	var skipped, finalized atomic.Int32
	engine, ctx := startEngine(t, kind, func(w *jobs.WorkflowContext) error {
		if _, err := jobrun.Begin(w.Context, w, "skip-job", "backup", tasklog.FormatWorkerID("store", "host-", "skip"), false); err != nil {
			return err
		}
		return jobrun.FinalizeFailed(w, jobs.ErrMountEmpty, jobrun.Failure{
			Finalize: func(context.Context, error) error {
				finalized.Add(1)
				return nil
			},
			Skipped: func(error) { skipped.Add(1) },
		})
	})

	execution := submit(ctx, t, engine, kind, "lifecycle-skip")
	execution = waitState(ctx, t, engine, execution.ID, jobdb.StateSucceeded)
	if execution.Attempt != 1 {
		t.Fatalf("attempts = %d, want 1", execution.Attempt)
	}
	if skipped.Load() != 1 || finalized.Load() != 0 {
		t.Fatalf("skipped = %d finalized = %d, want 1 and 0", skipped.Load(), finalized.Load())
	}
}
