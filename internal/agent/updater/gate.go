package updater

import (
	"errors"
	"sync"
)

var (
	// ErrRestartingForUpdate indicates the agent is about to swap its binary
	// and restart for a pending update, so new job starts must not proceed.
	ErrRestartingForUpdate = errors.New("agent is restarting for update")

	// ErrUpdateDeferred indicates an update was deferred because at least one
	// agent backup, restore, or verification job is currently active.
	ErrUpdateDeferred = errors.New("agent update deferred while jobs are active")
)

type jobGate struct {
	mu         sync.Mutex
	activeJobs int
	restarting bool
}

var defaultJobGate = &jobGate{}

// AcquireJob registers an active agent job if the agent is not currently
// restarting for an update. Callers must pair every nil return with ReleaseJob.
func AcquireJob() error {
	defaultJobGate.mu.Lock()
	defer defaultJobGate.mu.Unlock()
	if defaultJobGate.restarting {
		return ErrRestartingForUpdate
	}
	defaultJobGate.activeJobs++
	return nil
}

// ReleaseJob unregisters an active agent job and notifies the updater when no
// jobs remain active so any deferred update can proceed.
func ReleaseJob() {
	defaultJobGate.mu.Lock()
	if defaultJobGate.activeJobs > 0 {
		defaultJobGate.activeJobs--
	}
	remaining := defaultJobGate.activeJobs
	defaultJobGate.mu.Unlock()

	if remaining == 0 {
		NotifyJobsIdle()
	}
}

// ActiveJobCount returns the number of currently active agent jobs.
func ActiveJobCount() int {
	defaultJobGate.mu.Lock()
	defer defaultJobGate.mu.Unlock()
	return defaultJobGate.activeJobs
}

// HasActiveJobs reports whether any agent backup, restore, or verification job
// is currently running.
func HasActiveJobs() bool {
	return ActiveJobCount() > 0
}

// TryBeginRestart atomically marks the gate as restarting if no jobs are
// currently active, preventing newly arriving jobs from starting during binary
// swap and restart.
func TryBeginRestart() bool {
	defaultJobGate.mu.Lock()
	defer defaultJobGate.mu.Unlock()
	if defaultJobGate.activeJobs > 0 || defaultJobGate.restarting {
		return false
	}
	defaultJobGate.restarting = true
	return true
}

// CancelRestart clears the restarting state, allowing new jobs to start again
// if a staged update failed before process exit.
func CancelRestart() {
	defaultJobGate.mu.Lock()
	defer defaultJobGate.mu.Unlock()
	defaultJobGate.restarting = false
}

func resetJobGate() {
	defaultJobGate.mu.Lock()
	defer defaultJobGate.mu.Unlock()
	defaultJobGate.activeJobs = 0
	defaultJobGate.restarting = false
}
