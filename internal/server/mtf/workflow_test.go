//go:build linux

package mtf

import (
	"context"
	"errors"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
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
	task, err := tasklog.GetTaskByUPID(upid)
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != "stopped" {
		t.Fatalf("task status = %q, want stopped", task.Status)
	}
}
