//go:build linux

package snapshotmount

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
)

const testMountMarker = "marker"

func TestParseMountPoints(t *testing.T) {
	input := `24 1 0:20 / / rw - overlay overlay rw
25 24 0:21 / /mnt/Project\040A/D-100 ro - fuse.pxar pxar ro
26 24 0:22 / /mnt/with\011tab\012newline\134slash ro - fuse.pxar pxar ro
27 24 0:23 / /mnt/literal\134040 ro - fuse.pxar pxar ro
malformed
28 24 0:24 / /mnt/missing-separator ro
`
	got, err := parseMountPoints(strings.NewReader(input))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"/", "/mnt/Project A/D-100", "/mnt/with\ttab\nnewline\\slash", "/mnt/literal\\040"}
	if !slices.Equal(got, want) {
		t.Fatalf("mount points = %q, want %q", got, want)
	}
}

func TestParseMountPointsReadError(t *testing.T) {
	want := errors.New("mountinfo read failed")
	if _, err := parseMountPoints(iotest.ErrReader(want)); !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
}

func TestIsMountedSymlink(t *testing.T) {
	alias := filepath.Join(t.TempDir(), "Project A")
	if err := os.Symlink("/proc", alias); err != nil {
		t.Fatal(err)
	}
	if !IsMounted(alias) {
		t.Fatal("symlink to /proc not recognized as mounted")
	}
	if IsMounted(t.TempDir()) {
		t.Fatal("ordinary directory recognized as mounted")
	}
}

func TestUnmountPathIgnoresCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := UnmountPath(ctx, t.TempDir()); err != nil {
		t.Fatalf("UnmountPath with canceled context on unmounted dir returned %v, want nil", err)
	}
}

func TestRemoveUnmountedRemovesPlainDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "mountpoint")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "file"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := RemoveUnmounted(dir); err != nil {
		t.Fatalf("RemoveUnmounted(%q) returned %v, want nil", dir, err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("os.Stat(%q) = %v, want ErrNotExist", dir, err)
	}
}

func TestRemoveUnmountedRefusesMountedPath(t *testing.T) {
	if err := RemoveUnmounted("/proc"); !errors.Is(err, ErrStillMounted) {
		t.Fatalf("RemoveUnmounted(\"/proc\") = %v, want %v", err, ErrStillMounted)
	}
}

func TestRemoveUnmountedRefusesSymlinkToMountedPath(t *testing.T) {
	alias := filepath.Join(t.TempDir(), "proc-link")
	if err := os.Symlink("/proc", alias); err != nil {
		t.Fatal(err)
	}
	if err := RemoveUnmounted(alias); !errors.Is(err, ErrStillMounted) {
		t.Fatalf("RemoveUnmounted(%q) = %v, want %v", alias, err, ErrStillMounted)
	}
	if _, err := os.Lstat(alias); err != nil {
		t.Fatalf("symlink %q was removed despite mount check: %v", alias, err)
	}
}

func TestRemoveUnmountedWithMountsRefusesExactMount(t *testing.T) {
	mountDir := t.TempDir()
	marker := filepath.Join(mountDir, "marker")
	if err := os.WriteFile(marker, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := removeUnmountedWithMounts(mountDir, []string{mountDir}); !errors.Is(err, ErrStillMounted) {
		t.Fatalf("removeUnmountedWithMounts(%q) = %v, want %v", mountDir, err, ErrStillMounted)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("marker %q was removed despite exact mount guard: %v", marker, err)
	}
}

func TestRemoveUnmountedWithMountsRefusesParentOfMount(t *testing.T) {
	parentDir := t.TempDir()
	marker := filepath.Join(parentDir, "marker")
	if err := os.WriteFile(marker, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	childMount := filepath.Join(parentDir, "child")
	if err := removeUnmountedWithMounts(parentDir, []string{childMount}); !errors.Is(err, ErrStillMounted) {
		t.Fatalf("removeUnmountedWithMounts(%q) = %v, want %v", parentDir, err, ErrStillMounted)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("marker %q was removed despite child mount guard: %v", marker, err)
	}
}

func stubMountedPath(t *testing.T, mountPoint string) {
	t.Helper()
	prev := parseMountPointsFn
	parseMountPointsFn = func() ([]string, error) {
		return []string{mountPoint}, nil
	}
	t.Cleanup(func() { parseMountPointsFn = prev })
}

func TestUnmountSessionPreservesOverlayAndSessionWhenStillMounted(t *testing.T) {
	stateDir := t.TempDir()
	prevState := conf.StatePrefix
	conf.StatePrefix = stateDir
	t.Cleanup(func() { conf.StatePrefix = prevState })

	mountPoint := filepath.Join(t.TempDir(), "mp")
	if err := os.MkdirAll(mountPoint, 0o750); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(mountPoint, testMountMarker)
	if err := os.WriteFile(marker, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}

	overlayDir := filepath.Join(t.TempDir(), "overlay")
	if err := os.MkdirAll(overlayDir, 0o750); err != nil {
		t.Fatal(err)
	}
	overlayFile := filepath.Join(overlayDir, "dirty")
	if err := os.WriteFile(overlayFile, []byte("changes"), 0o600); err != nil {
		t.Fatal(err)
	}

	session := Session{
		Datastore:  "ds1",
		BackupType: "host",
		BackupID:   "id1",
		BackupTime: "2026-01-02T03:04:05Z",
		Mode:       ModeRW,
		MountPoint: mountPoint,
		OverlayDir: overlayDir,
		ServiceKey: "still-mounted-session",
	}
	if err := SaveSession(session); err != nil {
		t.Fatal(err)
	}

	stubMountedPath(t, mountPoint)

	err := unmountSession(t.Context(), nil, session, jobs.SnapshotUnmountInput{Force: true})
	if !errors.Is(err, ErrStillMounted) {
		t.Fatalf("unmountSession() = %v, want %v", err, ErrStillMounted)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("mount marker %q was removed despite mount guard: %v", marker, err)
	}
	if _, err := os.Stat(overlayFile); err != nil {
		t.Fatalf("overlay file %q was removed while still mounted: %v", overlayFile, err)
	}
	if _, err := LoadSession(session.ServiceKey); err != nil {
		t.Fatalf("session record %q was deleted while still mounted: %v", session.ServiceKey, err)
	}
}

func TestUnmountOutpostSessionPreservesOverlayAndSessionWhenStillMounted(t *testing.T) {
	stateDir := t.TempDir()
	prevState := conf.StatePrefix
	conf.StatePrefix = stateDir
	t.Cleanup(func() { conf.StatePrefix = prevState })

	mountPoint := filepath.Join(t.TempDir(), "mp")
	if err := os.MkdirAll(mountPoint, 0o750); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(mountPoint, testMountMarker)
	if err := os.WriteFile(marker, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}

	overlayDir := filepath.Join(t.TempDir(), "overlay")
	if err := os.MkdirAll(overlayDir, 0o750); err != nil {
		t.Fatal(err)
	}
	overlayFile := filepath.Join(overlayDir, "dirty")
	if err := os.WriteFile(overlayFile, []byte("changes"), 0o600); err != nil {
		t.Fatal(err)
	}

	session := Session{
		Datastore:  "ds1",
		BackupType: "host",
		BackupID:   "id1",
		BackupTime: "2026-01-02T03:04:05Z",
		Mode:       ModeRW,
		Outpost:    "outpost-test",
		ShareName:  "share-test",
		MountPoint: mountPoint,
		OverlayDir: overlayDir,
		ServiceKey: "still-mounted-outpost",
	}
	if err := SaveSession(session); err != nil {
		t.Fatal(err)
	}

	stubMountedPath(t, mountPoint)

	err := unmountOutpostSession(t.Context(), nil, session, jobs.SnapshotUnmountInput{Force: true})
	if !errors.Is(err, ErrStillMounted) {
		t.Fatalf("unmountOutpostSession() = %v, want %v", err, ErrStillMounted)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("mount marker %q was removed despite mount guard: %v", marker, err)
	}
	if _, err := os.Stat(overlayFile); err != nil {
		t.Fatalf("overlay file %q was removed while still mounted: %v", overlayFile, err)
	}
	if _, err := LoadSession(session.ServiceKey); err != nil {
		t.Fatalf("session record %q was deleted while still mounted: %v", session.ServiceKey, err)
	}
}

func TestCleanupMountPointRefusesMountedDirectory(t *testing.T) {
	mountPoint := filepath.Join(t.TempDir(), "mp")
	if err := os.MkdirAll(mountPoint, 0o750); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(mountPoint, testMountMarker)
	if err := os.WriteFile(marker, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}

	stubMountedPath(t, mountPoint)

	cleanupMountPoint(mountPoint, true)
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("marker %q was removed by cleanupMountPoint despite mount guard: %v", marker, err)
	}
}

func TestRollbackVFSMountRefusesMountedDirectory(t *testing.T) {
	stateDir := t.TempDir()
	prevState := conf.StatePrefix
	conf.StatePrefix = stateDir
	t.Cleanup(func() { conf.StatePrefix = prevState })

	mountPoint := filepath.Join(t.TempDir(), "mp")
	if err := os.MkdirAll(mountPoint, 0o750); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(mountPoint, testMountMarker)
	if err := os.WriteFile(marker, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}

	stubMountedPath(t, mountPoint)

	rollbackVFSMount(t.Context(), Session{
		MountPoint: mountPoint,
		ServiceKey: "rollback-mounted",
	})
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("marker %q was removed by rollbackVFSMount despite mount guard: %v", marker, err)
	}
}
