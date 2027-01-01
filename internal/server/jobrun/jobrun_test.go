//go:build linux

package jobrun_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobrun"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
)

type fakeWorkflow struct {
	execID      string
	final       bool
	bound       []jobs.Abortable
	finalized   int
	finalizeErr error
}

func (f *fakeWorkflow) BindTask(task jobs.Abortable) { f.bound = append(f.bound, task) }

func (f *fakeWorkflow) Finalize(finalizer func(context.Context) error) error {
	f.finalized++
	if err := finalizer(context.Background()); err != nil {
		return err
	}
	return f.finalizeErr
}

func (f *fakeWorkflow) ExecutionID() string { return f.execID }

func (f *fakeWorkflow) FinalAttempt() bool { return f.final }

func TestClassify(t *testing.T) {
	generic := errors.New("target unreachable")
	cases := []struct {
		name  string
		err   error
		final bool
		want  jobrun.Disposition
	}{
		{"nil", nil, false, jobrun.OK},
		{"nil final", nil, true, jobrun.OK},
		{"one instance", jobs.ErrOneInstance, true, jobrun.OK},
		{"wrapped one instance", fmt.Errorf("start: %w", jobs.ErrOneInstance), false, jobrun.OK},
		{"mount empty", jobs.ErrMountEmpty, false, jobrun.OK},
		{"wrapped mount empty", fmt.Errorf("mount: %w", jobs.ErrMountEmpty), true, jobrun.OK},
		{"context canceled", context.Canceled, false, jobrun.Finalize},
		{"wrapped context canceled", fmt.Errorf("run: %w", context.Canceled), false, jobrun.Finalize},
		{"jobs canceled", jobs.ErrCanceled, false, jobrun.Finalize},
		{"wrapped jobs canceled", fmt.Errorf("wait: %w", jobs.ErrCanceled), false, jobrun.Finalize},
		{"generic", generic, false, jobrun.Retry},
		{"wrapped generic", fmt.Errorf("run: %w", generic), false, jobrun.Retry},
		{"generic final", generic, true, jobrun.Finalize},
		{"wrapped generic final", fmt.Errorf("run: %w", generic), true, jobrun.Finalize},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := jobrun.Classify(tc.err, tc.final); got != tc.want {
				t.Fatalf("Classify(%v, %v) = %s, want %s", tc.err, tc.final, got, tc.want)
			}
		})
	}
}

func TestIgnoreFinalized(t *testing.T) {
	if err := jobrun.IgnoreFinalized(nil); err != nil {
		t.Fatalf("nil = %v", err)
	}
	if err := jobrun.IgnoreFinalized(fmt.Errorf("update: %w", jobs.ErrRunFinalized)); err != nil {
		t.Fatalf("finalized = %v, want nil", err)
	}
	other := errors.New("db locked")
	if err := jobrun.IgnoreFinalized(other); !errors.Is(err, other) {
		t.Fatalf("other = %v, want %v", err, other)
	}
}

type failureProbe struct {
	finalized []error
	skipped   []error
	errs      []error
}

func (p *failureProbe) failure() jobrun.Failure {
	return jobrun.Failure{
		Finalize: func(_ context.Context, runErr error) error {
			p.finalized = append(p.finalized, runErr)
			return nil
		},
		Skipped: func(runErr error) { p.skipped = append(p.skipped, runErr) },
		OnError: func(err error) { p.errs = append(p.errs, err) },
	}
}

func TestFinalizeFailedRetriesBeforeFinalAttempt(t *testing.T) {
	w := &fakeWorkflow{}
	p := &failureProbe{}
	runErr := errors.New("target unreachable")
	if err := jobrun.FinalizeFailed(w, runErr, p.failure()); !errors.Is(err, runErr) {
		t.Fatalf("err = %v, want %v", err, runErr)
	}
	if w.finalized != 0 || len(p.finalized) != 0 {
		t.Fatalf("finalizer ran on a retryable attempt")
	}
}

func TestFinalizeFailedFinalizesOnFinalAttempt(t *testing.T) {
	w := &fakeWorkflow{final: true}
	p := &failureProbe{}
	runErr := errors.New("target unreachable")
	if err := jobrun.FinalizeFailed(w, runErr, p.failure()); !errors.Is(err, runErr) {
		t.Fatalf("err = %v, want %v", err, runErr)
	}
	if w.finalized != 1 || len(p.finalized) != 1 || !errors.Is(p.finalized[0], runErr) {
		t.Fatalf("finalizer runs = %d/%v, want one with run error", w.finalized, p.finalized)
	}
}

func TestFinalizeFailedFinalizesOnCancel(t *testing.T) {
	for _, runErr := range []error{context.Canceled, jobs.ErrCanceled} {
		w := &fakeWorkflow{}
		p := &failureProbe{}
		if err := jobrun.FinalizeFailed(w, runErr, p.failure()); !errors.Is(err, runErr) {
			t.Fatalf("err = %v, want %v", err, runErr)
		}
		if len(p.finalized) != 1 {
			t.Fatalf("%v: finalizer runs = %d, want 1", runErr, len(p.finalized))
		}
	}
}

func TestFinalizeFailedTreatsSkipsAsSuccess(t *testing.T) {
	w := &fakeWorkflow{final: true}
	p := &failureProbe{}
	if err := jobrun.FinalizeFailed(w, jobs.ErrOneInstance, p.failure()); err != nil {
		t.Fatalf("one instance err = %v, want nil", err)
	}
	if len(p.skipped) != 0 {
		t.Fatalf("one instance must not report a skipped run")
	}
	mountErr := fmt.Errorf("mount: %w", jobs.ErrMountEmpty)
	if err := jobrun.FinalizeFailed(w, mountErr, p.failure()); err != nil {
		t.Fatalf("mount empty err = %v, want nil", err)
	}
	if len(p.skipped) != 1 || !errors.Is(p.skipped[0], mountErr) {
		t.Fatalf("skipped = %v, want the mount empty error", p.skipped)
	}
	if w.finalized != 0 || len(p.finalized) != 0 {
		t.Fatalf("finalizer ran for an OK outcome")
	}
}

func TestFinalizeFailedWithoutFinalizerReturnsError(t *testing.T) {
	w := &fakeWorkflow{final: true}
	runErr := errors.New("boom")
	if err := jobrun.FinalizeFailed(w, runErr, jobrun.Failure{}); !errors.Is(err, runErr) {
		t.Fatalf("err = %v, want %v", err, runErr)
	}
	if w.finalized != 0 {
		t.Fatalf("finalize activity recorded without a finalizer")
	}
	if err := jobrun.FinalizeFailed(w, jobs.ErrMountEmpty, jobrun.Failure{}); err != nil {
		t.Fatalf("mount empty without skip handler = %v", err)
	}
}

func TestFinalizeFailedReportsFinalizerError(t *testing.T) {
	finErr := errors.New("finalize lease lost")
	w := &fakeWorkflow{final: true, finalizeErr: finErr}
	p := &failureProbe{}
	runErr := errors.New("boom")
	if err := jobrun.FinalizeFailed(w, runErr, p.failure()); !errors.Is(err, runErr) {
		t.Fatalf("err = %v, want run error", err)
	}
	if len(p.errs) != 1 || !errors.Is(p.errs[0], finErr) {
		t.Fatalf("reported errors = %v, want %v", p.errs, finErr)
	}
}

type fakeTask struct{ upid string }

func (f *fakeTask) OnAbort(func()) {}

func TestEnsureTask(t *testing.T) {
	reopened := 0
	reopen := func(upid string) (*fakeTask, error) {
		reopened++
		return &fakeTask{upid: upid}, nil
	}

	var adopted *fakeTask
	if err := jobrun.EnsureTask(nil, "UPID:1", reopen, func(t *fakeTask) { adopted = t }); err != nil {
		t.Fatal(err)
	}
	if reopened != 1 || adopted == nil || adopted.upid != "UPID:1" {
		t.Fatalf("reopened = %d adopted = %v, want one reopen of UPID:1", reopened, adopted)
	}

	if err := jobrun.EnsureTask(adopted, "UPID:2", reopen, func(*fakeTask) { t.Fatal("adopt called for a live task") }); err != nil {
		t.Fatal(err)
	}
	if reopened != 1 {
		t.Fatalf("reopened a live task")
	}

	if err := jobrun.EnsureTask(nil, "", reopen, func(*fakeTask) { t.Fatal("adopt called without a UPID") }); !errors.Is(err, jobrun.ErrNoTask) {
		t.Fatalf("empty upid err = %v, want ErrNoTask", err)
	}

	reopenErr := errors.New("task log missing")
	failing := func(string) (*fakeTask, error) { return nil, reopenErr }
	if err := jobrun.EnsureTask(nil, "UPID:3", failing, func(*fakeTask) { t.Fatal("adopt called on failure") }); !errors.Is(err, reopenErr) {
		t.Fatalf("reopen err = %v, want %v", err, reopenErr)
	}
}

func TestApplyBounds(t *testing.T) {
	var h coredb.JobHistory
	jobrun.ApplyBounds(&h, 100, 160, true)
	if h.LastRunStarttime != 100 || h.LastRunEndtime != 160 || h.Duration != 60 || h.LastSuccessfulEndtime != 160 {
		t.Fatalf("success bounds = %+v", h)
	}

	h = coredb.JobHistory{LastSuccessfulEndtime: 50}
	jobrun.ApplyBounds(&h, 100, 160, false)
	if h.LastRunStarttime != 100 || h.LastRunEndtime != 160 || h.Duration != 60 || h.LastSuccessfulEndtime != 50 {
		t.Fatalf("failure bounds = %+v", h)
	}

	h = coredb.JobHistory{}
	jobrun.ApplyBounds(&h, 100, 0, true)
	if h.LastRunStarttime != 100 || h.LastRunEndtime != 0 || h.Duration != 0 || h.LastSuccessfulEndtime != 0 {
		t.Fatalf("running bounds = %+v", h)
	}

	h = coredb.JobHistory{LastRunStarttime: 7}
	jobrun.ApplyBounds(&h, 0, 160, true)
	if h.LastRunStarttime != 7 || h.LastRunEndtime != 0 {
		t.Fatalf("unknown start must leave history alone: %+v", h)
	}
}

func TestBeginBindsQueuedTaskAndReopensFinalizedRun(t *testing.T) {
	t.Cleanup(tasklog.UseTaskDir(t.TempDir()))
	const jobID, execID = "begin-job", "begin-exec"
	jobs.MarkRunFinalized(jobID, execID)

	w := &fakeWorkflow{execID: execID}
	queued, err := jobrun.Begin(t.Context(), w, jobID, "backup", tasklog.FormatWorkerID("store", "host-", "begin"), false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(queued.Close)

	if len(w.bound) != 1 || w.bound[0] != queued {
		t.Fatalf("bound = %v, want the queued task", w.bound)
	}
	if !tasklog.IsQueuedUPID(queued.UPID()) {
		t.Fatalf("upid %q is not a queued placeholder", queued.UPID())
	}
	if jobs.RunFinalized(jobID, execID) {
		t.Fatal("Begin must clear the finalized marker so a retried execution records itself again")
	}

	again, err := jobrun.Begin(t.Context(), w, jobID, "backup", tasklog.FormatWorkerID("store", "host-", "begin"), false)
	if err != nil {
		t.Fatal(err)
	}
	if again != queued {
		t.Fatal("a replayed Begin must attach to the same queued task")
	}
}
