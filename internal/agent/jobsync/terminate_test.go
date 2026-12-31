//go:build !windows

package jobsync

import (
	"errors"
	"math"
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"testing"
	"time"
)

func TestStopJobProcessRemovesPidAfterSignal(t *testing.T) {
	if _, err := exec.LookPath("sleep"); err != nil {
		t.Skip("sleep not available")
	}
	cmd := exec.CommandContext(t.Context(), "sleep", "30")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	activePids.Set("job", cmd.Process.Pid)

	stopJobProcess("job", cmd.Process.Pid)

	if _, ok := activePids.Get("job"); ok {
		t.Fatal("pid entry kept after a successful signal")
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("sleep exited cleanly, want non-nil error from SIGTERM")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("child did not exit after SIGTERM")
	}
}

func TestStopJobProcessDropsMissingPid(t *testing.T) {
	activePids.Set("gone", math.MaxInt32)
	t.Cleanup(func() { activePids.Del("gone") })

	stopJobProcess("gone", math.MaxInt32)

	if _, ok := activePids.Get("gone"); ok {
		t.Fatal("pid entry kept for a process that does not exist")
	}
}

func TestStopJobProcessKeepsPidWhenSignalAndKillFail(t *testing.T) {
	pid, ok := foreignProcessPid()
	if !ok {
		t.Skip("no process owned by another user available")
	}
	activePids.Set("foreign", pid)
	t.Cleanup(func() { activePids.Del("foreign") })

	stopJobProcess("foreign", pid)

	if _, ok := activePids.Get("foreign"); !ok {
		t.Fatal("pid entry dropped while the process is still alive")
	}
}

func foreignProcessPid() (int, bool) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return 0, false
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(entry.Name())
		if err != nil || pid == 1 {
			continue
		}
		if errors.Is(syscall.Kill(pid, 0), syscall.EPERM) {
			return pid, true
		}
	}
	return 0, false
}
