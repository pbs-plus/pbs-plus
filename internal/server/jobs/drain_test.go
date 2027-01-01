//go:build linux

package jobs

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/server/jobs/jobdb"
)

func TestEngine_DrainWaitActiveAndCrossProcessCancelAndRetry(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	dbPath := filepath.Join(t.TempDir(), "jobs.db")
	db1, err := jobdb.Open(t.Context(), dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db1.Close() })

	db2, err := jobdb.Open(t.Context(), dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db2.Close() })

	p1, err := NewEngine(db1, EngineConfig{
		Owner:              "node:p1",
		LeaseDuration:      2 * time.Second,
		PollInterval:       20 * time.Millisecond,
		CancelPollInterval: 30 * time.Millisecond,
		MaxConcurrent:      4,
	})
	if err != nil {
		t.Fatal(err)
	}

	p2, err := NewEngine(db2, EngineConfig{
		Owner:              "node:p2",
		LeaseDuration:      2 * time.Second,
		PollInterval:       20 * time.Millisecond,
		CancelPollInterval: 30 * time.Millisecond,
		MaxConcurrent:      4,
	})
	if err != nil {
		t.Fatal(err)
	}

	jobAStarted := make(chan struct{})
	jobARelease := make(chan struct{})
	var p1RanB atomic.Bool
	var p2RanB atomic.Bool

	if err := p1.Register("test.drain", func(w *WorkflowContext) error {
		switch w.Execution.DefinitionID {
		case "definition-jobA":
			close(jobAStarted)
			select {
			case <-w.Context.Done():
				return w.Context.Err()
			case <-jobARelease:
				return nil
			}
		case "definition-jobB":
			p1RanB.Store(true)
			return nil
		default:
			return nil
		}
	}); err != nil {
		t.Fatal(err)
	}

	if err := p2.Register("test.drain", func(w *WorkflowContext) error {
		if w.Execution.DefinitionID == "definition-jobB" {
			p2RanB.Store(true)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	retryAttempt1Started := make(chan struct{})
	retryAttempt1Release := make(chan struct{})
	if err := p1.Register("test.retryhandover", func(w *WorkflowContext) error {
		close(retryAttempt1Started)
		<-retryAttempt1Release
		return &RetryableError{Err: errors.New("transient"), Delay: 20 * time.Millisecond}
	}); err != nil {
		t.Fatal(err)
	}
	var p2RetryAttempt atomic.Int32
	if err := p2.Register("test.retryhandover", func(w *WorkflowContext) error {
		p2RetryAttempt.Add(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := p1.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p1.Close)

	jobA, _, err := p1.Submit(ctx, testWorkflowSubmit("test.drain", "jobA"))
	if err != nil {
		t.Fatal(err)
	}
	<-jobAStarted

	if p1.ActiveCount() != 1 {
		t.Fatalf("p1 ActiveCount = %d, want 1", p1.ActiveCount())
	}

	// Pause claiming on p1 (simulating reload handoff to p2).
	p1.PauseClaiming()
	if !p1.IsDraining() {
		t.Fatal("expected p1.IsDraining() to be true")
	}

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- p1.WaitActive(ctx)
	}()

	// Start p2 and submit jobB: p2 must claim jobB while p1 holds jobA.
	if err := p2.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p2.Close)

	jobB, _, err := p2.Submit(ctx, testWorkflowSubmit("test.drain", "jobB"))
	if err != nil {
		t.Fatal(err)
	}
	waitForWorkflowState(ctx, t, p2, jobB.ID, jobdb.StateSucceeded)
	if p1RanB.Load() {
		t.Fatal("draining p1 should not have claimed jobB")
	}
	if !p2RanB.Load() {
		t.Fatal("active p2 should have claimed jobB")
	}

	// Verify cross-process cancellation: p2 cancels jobA while it runs in p1.
	if _, err := p2.Cancel(ctx, jobA.ID); err != nil {
		t.Fatalf("p2.Cancel(jobA): %v", err)
	}
	jobAFinal := waitForWorkflowState(ctx, t, p2, jobA.ID, jobdb.StateCanceled)
	if jobAFinal.State != jobdb.StateCanceled {
		t.Fatalf("jobA state = %q, want canceled", jobAFinal.State)
	}

	select {
	case err := <-waitDone:
		if err != nil {
			t.Fatalf("WaitActive returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("WaitActive timed out after jobA canceled")
	}

	if p1.ActiveCount() != 0 {
		t.Fatalf("p1 ActiveCount after drain = %d, want 0", p1.ActiveCount())
	}

	// Verify RetryHandover: if p1 fails a job while draining after resuming briefly
	// or if a job was already claimed before pause, p2 picks up the retry.
	p2.PauseClaiming()
	p1.ResumeClaiming()
	if p1.IsDraining() {
		t.Fatal("expected IsDraining=false after ResumeClaiming")
	}
	jobC, _, err := p1.Submit(ctx, testWorkflowSubmit("test.retryhandover", "jobC"))
	if err != nil {
		t.Fatal(err)
	}
	<-retryAttempt1Started
	p1.PauseClaiming()
	close(retryAttempt1Release)
	if err := p1.WaitActive(ctx); err != nil {
		t.Fatalf("WaitActive after retryable attempt 1: %v", err)
	}
	p2.ResumeClaiming()
	jobCFinal := waitForWorkflowState(ctx, t, p2, jobC.ID, jobdb.StateSucceeded)
	if jobCFinal.Attempt != 2 {
		t.Fatalf("jobC attempt = %d, want 2 (attempt 1 in p1, attempt 2 in p2)", jobCFinal.Attempt)
	}
	if p2RetryAttempt.Load() != 1 {
		t.Fatalf("p2RetryAttempt = %d, want 1", p2RetryAttempt.Load())
	}
}
