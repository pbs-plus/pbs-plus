//go:build linux

package vfs

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMountLockLifecycle(t *testing.T) {
	lockDir := filepath.Join(t.TempDir(), "locks")

	if IsMountLocked(lockDir, "bkp-1") {
		t.Fatal("expected unlocked mount when lock dir does not exist")
	}

	lock, err := AcquireMountLock(lockDir, "bkp-1")
	if err != nil {
		t.Fatalf("AcquireMountLock: %v", err)
	}

	if !IsMountLocked(lockDir, "bkp-1") {
		t.Fatal("expected IsMountLocked to return true while lock is held")
	}

	if _, err := AcquireMountLock(lockDir, "bkp-1"); err == nil {
		t.Fatal("expected second AcquireMountLock on same mount to fail")
	}

	// Releasing unlocks and removes the lockfile.
	if err := lock.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}
	// Second release is a no-op.
	if err := lock.Release(); err != nil {
		t.Fatalf("second Release: %v", err)
	}

	if IsMountLocked(lockDir, "bkp-1") {
		t.Fatal("expected IsMountLocked to return false after Release")
	}

	// Can re-acquire cleanly after Release.
	lock2, err := AcquireMountLock(lockDir, "bkp-1")
	if err != nil {
		t.Fatalf("re-acquire after Release: %v", err)
	}
	if err := lock2.Release(); err != nil {
		t.Fatalf("Release second lock: %v", err)
	}

	// Simulate an unlocked stale lock file left behind on disk after crash.
	stalePath := filepath.Join(lockDir, "stale.lock")
	if err := os.WriteFile(stalePath, nil, 0o600); err != nil {
		t.Fatalf("write stale lock file: %v", err)
	}
	if IsMountLocked(lockDir, "stale") {
		t.Fatal("expected unlocked stale lock file to report IsMountLocked=false")
	}
}
