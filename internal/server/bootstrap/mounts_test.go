//go:build linux

package bootstrap

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/server/vfs"
)

func TestCleanupStaleMountsInPreservesLockedMounts(t *testing.T) {
	mountBase := filepath.Join(t.TempDir(), "mounts")
	lockDir := filepath.Join(t.TempDir(), "locks")

	activeDir := filepath.Join(mountBase, "active-job")
	staleDir := filepath.Join(mountBase, "stale-job")
	if err := os.MkdirAll(activeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(staleDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(activeDir, "marker"), []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staleDir, "marker"), []byte("remove"), 0o600); err != nil {
		t.Fatal(err)
	}

	lock, err := vfs.AcquireMountLock(lockDir, "active-job")
	if err != nil {
		t.Fatalf("AcquireMountLock: %v", err)
	}
	defer func() { _ = lock.Release() }()

	if err := os.WriteFile(filepath.Join(lockDir, "stale-job.lock"), nil, 0o600); err != nil {
		t.Fatal(err)
	}

	var unmounted []string
	err = cleanupStaleMountsIn(mountBase, lockDir, func(mp string) error {
		unmounted = append(unmounted, mp)
		return nil
	})
	if err != nil {
		t.Fatalf("cleanupStaleMountsIn: %v", err)
	}

	if len(unmounted) != 1 || unmounted[0] != staleDir {
		t.Fatalf("unmounted = %v, want [%s]", unmounted, staleDir)
	}
	if _, err := os.Stat(filepath.Join(activeDir, "marker")); err != nil {
		t.Fatalf("active mount directory should have been preserved: %v", err)
	}
	if _, err := os.Stat(staleDir); !os.IsNotExist(err) {
		t.Fatalf("stale mount directory should have been removed, got err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(lockDir, "stale-job.lock")); !os.IsNotExist(err) {
		t.Fatalf("stale lock file should have been removed, got err=%v", err)
	}
}

func TestCleanupStaleMountSocketsIn(t *testing.T) {
	runDir := t.TempDir()
	liveSock := filepath.Join(runDir, "pbs_agent_mount_111.sock")
	deadSock := filepath.Join(runDir, "pbs_agent_mount_222.sock")
	unrelated := filepath.Join(runDir, "pbs_agent_job_mutate.sock")

	for _, p := range []string{liveSock, deadSock, unrelated} {
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	err := cleanupStaleMountSocketsIn(runDir, func(pid int) bool {
		return pid == 111
	})
	if err != nil {
		t.Fatalf("cleanupStaleMountSocketsIn: %v", err)
	}

	if _, err := os.Stat(liveSock); err != nil {
		t.Fatalf("live socket should remain: %v", err)
	}
	if _, err := os.Stat(unrelated); err != nil {
		t.Fatalf("unrelated socket should remain: %v", err)
	}
	if _, err := os.Stat(deadSock); !os.IsNotExist(err) {
		t.Fatalf("dead socket should be removed, got err=%v", err)
	}
}
