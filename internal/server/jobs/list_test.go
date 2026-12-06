//go:build linux

package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/server/jobs/jobdb"
)

func TestEngine_ListDedupeAndExecutionUPID(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	engine, _ := newTestEngine(t, ctx)
	if err := engine.Register("test.start", func(w *WorkflowContext) error {
		_, err := w.Activity("start", json.RawMessage(`{}`), func(context.Context, ActivityInfo) (json.RawMessage, error) {
			return json.RawMessage(`{"upid":"UPID:node1:00000001:00000002:00000003:67500000:backup:job1:root@pam:"}`), nil
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Register("test.starttask", func(w *WorkflowContext) error {
		_, err := w.Activity("start-task", json.RawMessage(`{}`), func(context.Context, ActivityInfo) (json.RawMessage, error) {
			return json.RawMessage(`{"upid":"UPID:node1:00000004:00000005:00000006:67500001:reader:job2:root@pam:"}`), nil
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Start(ctx); err != nil {
		t.Fatal(err)
	}

	req1, err := NewWorkflowSubmit("test.start", "job1", "api", "dedupe-1", struct{}{}, []string{"r1"}, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	exec1, created, err := engine.Submit(ctx, req1)
	if err != nil || !created {
		t.Fatalf("submit req1: created=%v err=%v", created, err)
	}

	req2, err := NewWorkflowSubmit("test.starttask", "job2", "manual", "dedupe-2", struct{}{}, []string{"r2"}, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	exec2, created, err := engine.Submit(ctx, req2)
	if err != nil || !created {
		t.Fatalf("submit req2: created=%v err=%v", created, err)
	}

	// Wait for both executions to succeed.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		e1, _ := engine.Get(ctx, exec1.ID)
		e2, _ := engine.Get(ctx, exec2.ID)
		if e1.State == jobdb.StateSucceeded && e2.State == jobdb.StateSucceeded {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	got1, err := engine.GetByDedupeKey(ctx, "dedupe-1")
	if err != nil || got1.ID != exec1.ID {
		t.Fatalf("GetByDedupeKey(dedupe-1) = %+v, %v", got1, err)
	}
	if _, err := engine.GetByDedupeKey(ctx, "missing"); !errors.Is(err, jobdb.ErrNotFound) {
		t.Fatalf("GetByDedupeKey(missing) = %v, want ErrNotFound", err)
	}

	upid1, err := engine.ExecutionUPID(ctx, exec1.ID)
	if err != nil || upid1 == "" {
		t.Fatalf("ExecutionUPID(exec1) = %q, %v", upid1, err)
	}
	upid2, err := engine.ExecutionUPID(ctx, exec2.ID)
	if err != nil || upid2 == "" {
		t.Fatalf("ExecutionUPID(exec2) = %q, %v", upid2, err)
	}

	filtered, err := engine.ListExecutions(ctx, jobdb.ListExecutionsFilter{Kind: "test.start", Trigger: "api"})
	if err != nil {
		t.Fatal(err)
	}
	if len(filtered) != 1 || filtered[0].ID != exec1.ID {
		t.Fatalf("filtered = %+v", filtered)
	}

	paged, err := engine.ListExecutions(ctx, jobdb.ListExecutionsFilter{Limit: 1, Offset: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(paged) != 1 {
		t.Fatalf("paged len = %d, want 1", len(paged))
	}
}
