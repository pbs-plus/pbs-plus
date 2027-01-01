//go:build linux

package pbspublish

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/pbs-plus/pbs-plus/internal/proxmox"
)

func TestBackupLockPathMatchesPBS(t *testing.T) {
	if got := currentLocksDir(); got != "/run/proxmox-backup/locks" {
		t.Fatalf("default locks dir = %q, want %q", got, "/run/proxmox-backup/locks")
	}
	if got := currentActiveOperationsDir(); got != "/run/proxmox-backup/active-operations" {
		t.Fatalf("default active operations dir = %q, want %q", got, "/run/proxmox-backup/active-operations")
	}
	if got := currentOldLockingMarker(); got != "/run/proxmox-backup/old-locking" {
		t.Fatalf("default old-locking marker = %q, want %q", got, "/run/proxmox-backup/old-locking")
	}

	tests := []struct {
		namespace string
		path      string
		want      string
	}{
		{path: "vm/100", want: "/run/proxmox-backup/locks/store/vm-100"},
		{
			namespace: "one/two",
			path:      "host/node-a/2026-08-28T17:00:00Z",
			want:      `/run/proxmox-backup/locks/store/one:two/host-node\x2da-2026\x2d08\x2d28T17\x3a00\x3a00Z`,
		},
	}
	for _, test := range tests {
		if got := backupLockPath("store", test.namespace, test.path); got != test.want {
			t.Fatalf("backupLockPath(%q, %q) = %q, want %q", test.namespace, test.path, got, test.want)
		}
	}

	path254 := "host/" + strings.Repeat("a", 249)
	want254 := "/run/proxmox-backup/locks/store/ns/host-" + strings.Repeat("a", 249)
	if got := backupLockPath("store", "ns", path254); got != want254 {
		t.Fatalf("backupLockPath(254) = %q, want %q", got, want254)
	}

	path255 := "host/" + strings.Repeat("a", 250)
	escaped255 := "host-" + strings.Repeat("a", 250)
	sum255 := sha256.Sum256([]byte(path255))
	want255 := "/run/proxmox-backup/locks/store/ns/hashed/" +
		escaped255[:80] + "..." + escaped255[len(escaped255)-80:] + "-" + hex.EncodeToString(sum255[:])
	if got := backupLockPath("store", "ns", path255); got != want255 {
		t.Fatalf("backupLockPath(255) = %q, want %q", got, want255)
	}
}

func TestEnsureLockDirCreatesAndRejectsOutside(t *testing.T) {
	locksDir := t.TempDir()
	restoreDirs := SetRuntimeDirs(locksDir, t.TempDir())
	defer restoreDirs()

	lockDir := filepath.Join(locksDir, "store", "namespace", "hashed")
	if err := ensureLockDir(lockDir); err != nil {
		t.Fatal(err)
	}
	dirs := []string{
		locksDir,
		filepath.Join(locksDir, "store"),
		filepath.Join(locksDir, "store", "namespace"),
		lockDir,
	}
	for _, dir := range dirs {
		if _, err := os.Stat(dir); err != nil {
			t.Fatalf("stat %q: %v", dir, err)
		}
	}
	if os.Geteuid() == 0 {
		for _, dir := range dirs {
			var stat unix.Stat_t
			if err := unix.Stat(dir, &stat); err != nil {
				t.Fatalf("stat ownership of %q: %v", dir, err)
			}
			if stat.Uid != uint32(proxmox.BackupUID) || stat.Gid != uint32(proxmox.BackupGID) {
				t.Fatalf("owner of %q = %d:%d, want %d:%d", dir, stat.Uid, stat.Gid, proxmox.BackupUID, proxmox.BackupGID)
			}
		}
	}

	outside := filepath.Join(filepath.Dir(locksDir), "outside")
	if err := ensureLockDir(outside); err == nil {
		t.Fatal("expected outside lock directory to be rejected")
	}
	if _, err := os.Stat(outside); !os.IsNotExist(err) {
		t.Fatalf("outside lock directory was created: %v", err)
	}
}

func TestAcquireBackupLockEnforcesExclusiveAndSharedModes(t *testing.T) {
	locksDir := t.TempDir()
	restoreDirs := SetRuntimeDirs(locksDir, t.TempDir())
	defer restoreDirs()

	legacyDir := t.TempDir()
	first, err := AcquireBackupLock("store", "ns", "host/node-a", legacyDir, LockExclusive)
	if err != nil {
		t.Fatalf("acquire initial exclusive lock: %v", err)
	}
	lockInfo, err := os.Stat(backupLockPath("store", "ns", "host/node-a"))
	if err != nil {
		t.Fatalf("stat lock file: %v", err)
	}
	if lockInfo.Mode().Perm() != 0o660 {
		t.Fatalf("lock file mode = %o, want 0660", lockInfo.Mode().Perm())
	}
	if second, err := AcquireBackupLock("store", "ns", "host/node-a", legacyDir, LockExclusive); err == nil {
		_ = second.Close()
		t.Fatal("expected second exclusive lock to fail while first is held")
	}
	if shared, err := AcquireBackupLock("store", "ns", "host/node-a", legacyDir, LockShared); err == nil {
		_ = shared.Close()
		t.Fatal("expected shared lock to fail while exclusive lock is held")
	}
	if err := first.Close(); err != nil {
		t.Fatalf("release initial exclusive lock: %v", err)
	}

	sharedOne, err := AcquireBackupLock("store", "ns", "host/node-a", legacyDir, LockShared)
	if err != nil {
		t.Fatalf("acquire first shared lock: %v", err)
	}
	defer func() { _ = sharedOne.Close() }()

	sharedTwo, err := AcquireBackupLock("store", "ns", "host/node-a", legacyDir, LockShared)
	if err != nil {
		t.Fatalf("acquire concurrent shared lock: %v", err)
	}
	defer func() { _ = sharedTwo.Close() }()

	if excl, err := AcquireBackupLock("store", "ns", "host/node-a", legacyDir, LockExclusive); err == nil {
		_ = excl.Close()
		t.Fatal("expected exclusive lock to fail while shared locks are held")
	}
}

func TestAcquireBackupLockOldLockingLocksDirectory(t *testing.T) {
	locksDir := t.TempDir()
	restoreDirs := SetRuntimeDirs(locksDir, t.TempDir())
	defer restoreDirs()

	markerPath := filepath.Join(t.TempDir(), "old-locking")
	if err := os.WriteFile(markerPath, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	runtimeDirs.Lock()
	previousMarker := runtimeDirs.oldLockingMarker
	runtimeDirs.oldLockingMarker = markerPath
	runtimeDirs.Unlock()
	defer func() {
		runtimeDirs.Lock()
		runtimeDirs.oldLockingMarker = previousMarker
		runtimeDirs.Unlock()
	}()

	legacyDir := t.TempDir()
	first, err := AcquireBackupLock("store", "ns", "host/node-a", legacyDir, LockExclusive)
	if err != nil {
		t.Fatalf("acquire old-locking directory lock: %v", err)
	}
	entries, err := os.ReadDir(locksDir)
	if err != nil {
		t.Fatalf("read locks dir: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected no lock files in %q under old-locking, got %d entries", locksDir, len(entries))
	}
	if second, err := AcquireBackupLock("store", "ns", "host/node-a", legacyDir, LockExclusive); err == nil {
		_ = second.Close()
		t.Fatal("expected second exclusive directory lock to fail while first is held")
	}
	if err := first.Close(); err != nil {
		t.Fatalf("release old-locking directory lock: %v", err)
	}
	reacquired, err := AcquireBackupLock("store", "ns", "host/node-a", legacyDir, LockExclusive)
	if err != nil {
		t.Fatalf("reacquire old-locking directory lock after release: %v", err)
	}
	if err := reacquired.Close(); err != nil {
		t.Fatalf("close reacquired directory lock: %v", err)
	}
}

func TestAcquireChunkLockReferenceCount(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, ".lock"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	releaseOne, err := AcquireChunkLock(root)
	if err != nil {
		t.Fatal(err)
	}
	releaseTwo, err := AcquireChunkLock(root)
	if err != nil {
		t.Fatal(err)
	}
	if chunkLockProbe(t, filepath.Join(root, ".lock")) {
		t.Fatal("exclusive lock succeeded while shared locks were held")
	}
	if err := releaseOne(); err != nil {
		t.Fatal(err)
	}
	if chunkLockProbe(t, filepath.Join(root, ".lock")) {
		t.Fatal("exclusive lock succeeded before the final shared release")
	}
	if err := releaseTwo(); err != nil {
		t.Fatal(err)
	}
	if !chunkLockProbe(t, filepath.Join(root, ".lock")) {
		t.Fatal("exclusive lock failed after all shared locks were released")
	}
}

func chunkLockProbe(t *testing.T, path string) bool {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestChunkLockProbe$")
	cmd.Env = append(os.Environ(), "PBS_PLUS_CHUNK_LOCK_PROBE="+path)
	return cmd.Run() == nil
}

func TestChunkLockProbe(t *testing.T) {
	path := os.Getenv("PBS_PLUS_CHUNK_LOCK_PROBE")
	if path == "" {
		return
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		os.Exit(2)
	}
	lock := unix.Flock_t{Type: unix.F_WRLCK}
	if unix.FcntlFlock(file.Fd(), unix.F_SETLK, &lock) != nil {
		os.Exit(2)
	}
}

func TestBeginActiveWriteTracksCountAndPrunesDeadProcesses(t *testing.T) {
	activeDir := t.TempDir()
	restoreDirs := SetRuntimeDirs(t.TempDir(), activeDir)
	defer restoreDirs()

	deadPID := uint32(math.MaxInt32)
	if _, err := processStartTime(deadPID); err == nil {
		t.Fatalf("expected dead PID %d to fail processStartTime", deadPID)
	}
	stale := []TaskOperations{
		{
			PID:              uint32(os.Getpid()),
			StartTime:        1,
			ActiveOperations: ActiveOperationStats{Write: 99},
		},
		{
			PID:              deadPID,
			StartTime:        12345,
			ActiveOperations: ActiveOperationStats{Write: 42},
		},
	}
	rawStale, err := json.Marshal(stale)
	if err != nil {
		t.Fatal(err)
	}
	activeFile := filepath.Join(activeDir, "store")
	if err := os.WriteFile(activeFile, rawStale, 0o660); err != nil {
		t.Fatal(err)
	}

	releaseOne, err := BeginActiveWrite("store")
	if err != nil {
		t.Fatalf("first BeginActiveWrite: %v", err)
	}
	releaseTwo, err := BeginActiveWrite("store")
	if err != nil {
		t.Fatalf("second BeginActiveWrite: %v", err)
	}

	ops := readActiveOperations(t, activeFile)
	if len(ops) != 1 || ops[0].ActiveOperations.Write != 2 {
		t.Fatalf("expected 1 active entry with write=2 after pruning stale entry, got %+v", ops)
	}

	if err := releaseOne(); err != nil {
		t.Fatalf("release first active write: %v", err)
	}
	if err := releaseOne(); err != nil {
		t.Fatalf("idempotent repeat release: %v", err)
	}
	ops = readActiveOperations(t, activeFile)
	if len(ops) != 1 || ops[0].ActiveOperations.Write != 1 {
		t.Fatalf("expected write=1 after one release and duplicate release call, got %+v", ops)
	}

	if err := releaseTwo(); err != nil {
		t.Fatalf("release second active write: %v", err)
	}
	ops = readActiveOperations(t, activeFile)
	if len(ops) != 1 || ops[0].ActiveOperations.Write != 0 {
		t.Fatalf("expected write=0 after all releases, got %+v", ops)
	}
}

func readActiveOperations(t *testing.T, path string) []TaskOperations {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var ops []TaskOperations
	if err := json.Unmarshal(data, &ops); err != nil {
		t.Fatal(err)
	}
	return ops
}

func TestEnsureGroupOwnerCreatesAndVerifiesMatch(t *testing.T) {
	groupDir := t.TempDir()
	if err := EnsureGroupOwner(groupDir, "pbs-plus@pbs!local", true); err != nil {
		t.Fatalf("create owner file: %v", err)
	}
	if err := EnsureGroupOwner(groupDir, "pbs-plus@pbs!local", false); err != nil {
		t.Fatalf("verify matching owner: %v", err)
	}
	if err := EnsureGroupOwner(groupDir, "other@pbs!token", false); err == nil {
		t.Fatal("expected mismatched owner to be rejected")
	}
}

func TestUniqueSnapshotTimeSkipsExistingTimestamps(t *testing.T) {
	groupDir := t.TempDir()
	base := time.Date(2026, 8, 28, 17, 0, 0, 0, time.UTC)
	for offset := range int64(2) {
		dir := filepath.Join(groupDir, time.Unix(base.Unix()+offset, 0).UTC().Format(time.RFC3339))
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	got := UniqueSnapshotTime(groupDir, base)
	want := base.Unix() + 2
	if got != want {
		t.Fatalf("UniqueSnapshotTime = %d, want %d", got, want)
	}
}

func TestReplaceOwnedFileAtomicallyReplacesContents(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "manifest.blob")
	if err := os.WriteFile(target, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	var before unix.Stat_t
	if err := unix.Stat(target, &before); err != nil {
		t.Fatal(err)
	}
	if err := ReplaceOwnedFile(target, []byte("updated"), 0o644); err != nil {
		t.Fatalf("ReplaceOwnedFile: %v", err)
	}
	var after unix.Stat_t
	if err := unix.Stat(target, &after); err != nil {
		t.Fatal(err)
	}
	if after.Ino == before.Ino {
		t.Fatalf("inode unchanged (%d), expected atomic replacement via rename", after.Ino)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "manifest.blob" {
		t.Fatalf("unexpected directory entries after replace: %v", entries)
	}
	data, err := os.ReadFile(target)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "updated" {
		t.Fatalf("file content = %q, want %q", string(data), "updated")
	}
	info, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o644 {
		t.Fatalf("file mode = %o, want 0644", info.Mode().Perm())
	}
}

func TestParseProcessStartTimeHandlesParensInComm(t *testing.T) {
	stat := []byte("1234 (worker (sub)) S 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 987654321 20")
	got, err := parseProcessStartTime(stat)
	if err != nil {
		t.Fatalf("parseProcessStartTime: %v", err)
	}
	if got != 987654321 {
		t.Fatalf("start time = %d, want 987654321", got)
	}
	if _, err := parseProcessStartTime([]byte("1234 no-paren S 1 2 3")); err == nil {
		t.Fatal("expected error for stat without closing parenthesis")
	}
	if _, err := parseProcessStartTime([]byte("1234 (short) S 1 2 3")); err == nil {
		t.Fatal("expected error for truncated stat")
	}
}
