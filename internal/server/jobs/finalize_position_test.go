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

func TestEngine_FinalizerRunsAfterShorterReplay(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	engine, _ := newTestEngine(t)
	finalized := make(chan error, 1)
	errStart := errors.New("start failed")
	errWait := errors.New("wait failed")
	if err := engine.Register("test.finalize-position", func(workflow *WorkflowContext) error {
		first := workflow.Execution.Attempt == 1
		_, err := workflow.Activity("start", json.RawMessage(`{}`), func(context.Context, ActivityInfo) (json.RawMessage, error) {
			if first {
				return json.RawMessage(`{}`), nil
			}
			return nil, errStart
		})
		if err == nil {
			_, err = workflow.Activity("wait", json.RawMessage(`{}`), func(context.Context, ActivityInfo) (json.RawMessage, error) {
				return nil, errWait
			})
			if invErr := workflow.Invalidate("start"); invErr != nil {
				t.Errorf("invalidate start: %v", invErr)
			}
		}
		if !IsFinalAttempt(workflow.Execution) {
			return err
		}
		finalized <- workflow.Finalize(func(context.Context) error { return nil })
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(engine.Close)

	submit := testWorkflowSubmit("test.finalize-position", "finalize-position")
	submit.MaxAttempts = 2
	execution, _, err := engine.Submit(ctx, submit)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case ferr := <-finalized:
		if ferr != nil {
			t.Fatalf("finalizer failed: %v", ferr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("finalizer did not run on the final attempt")
	}
	waitForWorkflowState(ctx, t, engine, execution.ID, jobdb.StateFailed)
}
