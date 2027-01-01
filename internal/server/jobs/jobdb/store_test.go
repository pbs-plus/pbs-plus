//go:build linux

package jobdb

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func openTestJobStore(t *testing.T) *Store {
	t.Helper()
	store, err := Open(t.Context(), filepath.Join(t.TempDir(), "jobs.db"))
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})
	return store
}

func TestExecutionUPIDReturnsErrorOnMalformedJSON(t *testing.T) {
	ctx := context.Background()
	store := openTestJobStore(t)
	now := time.Now().Truncate(time.Second)

	exec, created, err := store.Submit(ctx, SubmitRequest{
		ID:                "exec-malformed",
		Kind:              "backup",
		DefinitionID:      "def-1",
		Trigger:           "manual",
		DedupeKey:         "dedupe-malformed",
		Payload:           []byte(`{}`),
		MaxAttempts:       1,
		RetryInitialDelay: time.Second,
		RetryMaxDelay:     time.Second,
		RunAt:             now,
	})
	if err != nil || !created {
		t.Fatalf("Submit failed: created=%v err=%v", created, err)
	}

	if _, err := store.Writer().ExecContext(ctx,
		`INSERT INTO job_execution_activities (execution_id, name, position, input_hash, state, attempt, result, created_at)
		 VALUES (?, 'start', 0, 'hash', 'completed', 1, '{not-json', ?)`,
		exec.ID, now.Unix(),
	); err != nil {
		t.Fatalf("insert malformed activity failed: %v", err)
	}

	if _, err := store.ExecutionUPID(ctx, exec.ID); err == nil {
		t.Fatal("ExecutionUPID succeeded on malformed JSON, want error")
	}
}

func TestSubmitDoesNotMaskNonUniqueConstraintError(t *testing.T) {
	ctx := context.Background()
	store := openTestJobStore(t)
	now := time.Now().Truncate(time.Second)

	baseReq := SubmitRequest{
		ID:                "exec-1",
		Kind:              "backup",
		DefinitionID:      "def-1",
		Trigger:           "manual",
		DedupeKey:         "shared-dedupe-key",
		Payload:           []byte(`{}`),
		MaxAttempts:       1,
		RetryInitialDelay: time.Second,
		RetryMaxDelay:     time.Second,
		RunAt:             now,
	}

	first, created, err := store.Submit(ctx, baseReq)
	if err != nil || !created {
		t.Fatalf("initial Submit failed: created=%v err=%v", created, err)
	}

	dupReq := baseReq
	dupReq.ID = "exec-2"
	existing, created, err := store.Submit(ctx, dupReq)
	if err != nil || created || existing.ID != first.ID {
		t.Fatalf("dedupe Submit = (%q, %v, %v), want (%q, false, nil)", existing.ID, created, err, first.ID)
	}

	if _, err := store.Writer().ExecContext(ctx,
		`CREATE TRIGGER fail_insert BEFORE INSERT ON job_executions
		 WHEN NEW.id = 'trigger-fail'
		 BEGIN
		     SELECT RAISE(ABORT, 'simulated write failure');
		 END;`,
	); err != nil {
		t.Fatalf("create trigger failed: %v", err)
	}

	failReq := baseReq
	failReq.ID = "trigger-fail"
	if _, _, err := store.Submit(ctx, failReq); err == nil {
		t.Fatal("Submit masked non-unique trigger error as dedupe hit, want error")
	}
}
