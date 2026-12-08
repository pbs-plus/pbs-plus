package updater

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/conf"
)

func setupGateTest(t *testing.T) {
	t.Helper()
	resetJobGate()
	origVersion := conf.Version
	conf.Version = "v1.0.0"

	defaultMu.Lock()
	origUpdater := defaultUpdater
	defaultUpdater = nil
	defaultMu.Unlock()
	deferredTrigger.Store(false)

	t.Cleanup(func() {
		resetJobGate()
		conf.Version = origVersion
		defaultMu.Lock()
		defaultUpdater = origUpdater
		defaultMu.Unlock()
		deferredTrigger.Store(false)
	})
}

func TestJobGateTransitions(t *testing.T) {
	setupGateTest(t)

	if HasActiveJobs() {
		t.Fatal("expected no active jobs initially")
	}

	if err := AcquireJob(); err != nil {
		t.Fatalf("first AcquireJob failed: %v", err)
	}
	if err := AcquireJob(); err != nil {
		t.Fatalf("second AcquireJob failed: %v", err)
	}
	if got := ActiveJobCount(); got != 2 {
		t.Fatalf("ActiveJobCount = %d, want 2", got)
	}
	if !HasActiveJobs() {
		t.Fatal("expected HasActiveJobs true")
	}

	if TryBeginRestart() {
		t.Fatal("TryBeginRestart succeeded while jobs were active")
	}

	ReleaseJob()
	if got := ActiveJobCount(); got != 1 {
		t.Fatalf("ActiveJobCount = %d, want 1", got)
	}
	if TryBeginRestart() {
		t.Fatal("TryBeginRestart succeeded while 1 job was active")
	}

	ReleaseJob()
	if HasActiveJobs() {
		t.Fatal("expected HasActiveJobs false after releasing all jobs")
	}

	if !TryBeginRestart() {
		t.Fatal("TryBeginRestart failed when idle")
	}
	if TryBeginRestart() {
		t.Fatal("second TryBeginRestart succeeded while already restarting")
	}
	if err := AcquireJob(); !errors.Is(err, ErrRestartingForUpdate) {
		t.Fatalf("AcquireJob while restarting = %v, want ErrRestartingForUpdate", err)
	}

	CancelRestart()
	if err := AcquireJob(); err != nil {
		t.Fatalf("AcquireJob after CancelRestart failed: %v", err)
	}
	ReleaseJob()
}

func TestCheckNowDeferredWhileJobsActiveAndResumesOnIdle(t *testing.T) {
	setupGateTest(t)

	appliedCh := make(chan string, 1)
	var applyCount atomic.Int32

	up := &Updater{
		cfg: Config{
			MinConstraint:   ">= 0.52.0",
			UpgradeConfirm:  func(string) bool { return true },
			Context:         context.Background(),
			HasActiveJobs:   HasActiveJobs,
			TryBeginRestart: TryBeginRestart,
			CancelRestart:   CancelRestart,
		},
		fetchVersionFunc: func() (string, bool, error) {
			return "v99.0.0", true, nil
		},
		applyUpdateFunc: func(version string, embedded bool) error {
			applyCount.Add(1)
			appliedCh <- version
			return nil
		},
	}

	defaultMu.Lock()
	defaultUpdater = up
	defaultMu.Unlock()

	if err := AcquireJob(); err != nil {
		t.Fatalf("AcquireJob failed: %v", err)
	}

	err := up.CheckNow()
	if !errors.Is(err, ErrUpdateDeferred) {
		t.Fatalf("CheckNow while active = %v, want ErrUpdateDeferred", err)
	}
	if !up.deferred.Load() {
		t.Fatal("expected updater deferred flag to be set")
	}
	if applyCount.Load() != 0 {
		t.Fatalf("applyUpdate called %d times while job active, want 0", applyCount.Load())
	}

	ReleaseJob()

	select {
	case v := <-appliedCh:
		if v != "v99.0.0" {
			t.Fatalf("applied version = %q, want v99.0.0", v)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for deferred update after ReleaseJob")
	}

	deadline := time.Now().Add(3 * time.Second)
	for up.deferred.Load() {
		if time.Now().After(deadline) {
			t.Fatal("expected deferred flag cleared after update applied")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestMidDownloadJobStartDefersRestartThenRetriesOnIdle(t *testing.T) {
	setupGateTest(t)

	var attempts atomic.Int32
	doneCh := make(chan string, 1)
	jobStartedDuringDownload := false
	var mu sync.Mutex

	var up *Updater
	up = &Updater{
		cfg: Config{
			MinConstraint:   ">= 0.52.0",
			UpgradeConfirm:  func(string) bool { return true },
			Context:         context.Background(),
			HasActiveJobs:   HasActiveJobs,
			TryBeginRestart: TryBeginRestart,
			CancelRestart:   CancelRestart,
		},
		fetchVersionFunc: func() (string, bool, error) {
			return "v99.0.0", true, nil
		},
		applyUpdateFunc: func(version string, embedded bool) error {
			attempt := attempts.Add(1)
			if attempt == 1 {
				// Simulate a backup starting while the binary download was in flight.
				if err := AcquireJob(); err != nil {
					return err
				}
				mu.Lock()
				jobStartedDuringDownload = true
				mu.Unlock()
			}
			if !up.tryBeginRestart() {
				return ErrUpdateDeferred
			}
			doneCh <- version
			return nil
		},
	}

	defaultMu.Lock()
	defaultUpdater = up
	defaultMu.Unlock()

	err := up.CheckNow()
	if !errors.Is(err, ErrUpdateDeferred) {
		t.Fatalf("CheckNow on mid-download job race = %v, want ErrUpdateDeferred", err)
	}
	mu.Lock()
	started := jobStartedDuringDownload
	mu.Unlock()
	if !started {
		t.Fatal("expected simulated job to start during download")
	}
	if !up.deferred.Load() {
		t.Fatal("expected deferred flag to be set after mid-download race")
	}

	ReleaseJob()

	select {
	case v := <-doneCh:
		if v != "v99.0.0" {
			t.Fatalf("applied version = %q, want v99.0.0", v)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for deferred update retry after ReleaseJob")
	}

	if attempts.Load() != 2 {
		t.Fatalf("applyUpdate attempts = %d, want 2", attempts.Load())
	}
}

func TestTriggerUpdateDeferredWhileJobsActive(t *testing.T) {
	setupGateTest(t)

	appliedCh := make(chan string, 1)

	up := &Updater{
		cfg: Config{
			MinConstraint:   ">= 0.52.0",
			UpgradeConfirm:  func(string) bool { return true },
			Context:         context.Background(),
			HasActiveJobs:   HasActiveJobs,
			TryBeginRestart: TryBeginRestart,
			CancelRestart:   CancelRestart,
		},
		fetchVersionFunc: func() (string, bool, error) {
			return "v99.0.0", true, nil
		},
		applyUpdateFunc: func(version string, embedded bool) error {
			appliedCh <- version
			return nil
		},
	}

	defaultMu.Lock()
	defaultUpdater = up
	defaultMu.Unlock()

	if err := AcquireJob(); err != nil {
		t.Fatalf("AcquireJob failed: %v", err)
	}

	err := TriggerUpdate()
	if !errors.Is(err, ErrUpdateDeferred) {
		t.Fatalf("TriggerUpdate while job active = %v, want ErrUpdateDeferred", err)
	}

	ReleaseJob()

	select {
	case v := <-appliedCh:
		if v != "v99.0.0" {
			t.Fatalf("applied version = %q, want v99.0.0", v)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for deferred push update after ReleaseJob")
	}
}
