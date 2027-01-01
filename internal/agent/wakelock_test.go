package agent

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func resetWakeLock(t *testing.T) {
	t.Helper()
	wakeMu.Lock()
	defer wakeMu.Unlock()
	if len(wakeHolders) == 0 {
		return
	}
	wakeHolders = make(map[string]struct{})
	disableWakeLock()
}

func newTestBackupStore(dir string) *BackupStore {
	return &BackupStore{
		store: newSessionStore(
			filepath.Join(dir, "backup_sessions.json"),
			filepath.Join(dir, "backup_sessions.lock"),
			"backup:",
		),
	}
}

func newTestRestoreStore(dir string) *RestoreStore {
	return &RestoreStore{
		store: newSessionStore(
			filepath.Join(dir, "restore_sessions.json"),
			filepath.Join(dir, "restore_sessions.lock"),
			"restore:",
		),
	}
}

func TestWakeLockIsSharedAcrossStores(t *testing.T) {
	t.Cleanup(func() { resetWakeLock(t) })

	acquireWakeLock("backup:job-a")
	acquireWakeLock("restore:job-b")
	releaseWakeLock("backup:job-a")
	if held := wakeLockHeld(); held != 1 {
		t.Fatalf("held after ending backup = %d, want 1", held)
	}
	releaseWakeLock("restore:job-b")
	if held := wakeLockHeld(); held != 0 {
		t.Fatalf("held after ending restore = %d, want 0", held)
	}
}

func TestWakeLockKeyIsReleasedOnce(t *testing.T) {
	t.Cleanup(func() { resetWakeLock(t) })

	acquireWakeLock("backup:job")
	acquireWakeLock("backup:job")
	if held := wakeLockHeld(); held != 1 {
		t.Fatalf("held after repeated start = %d, want 1", held)
	}
	releaseWakeLock("backup:job")
	if held := wakeLockHeld(); held != 0 {
		t.Fatalf("held after end = %d, want 0", held)
	}
	releaseWakeLock("backup:job")
	if held := wakeLockHeld(); held != 0 {
		t.Fatalf("held after repeated end = %d, want 0", held)
	}
}

func TestWakeLockPrefixReleaseKeepsOtherKeys(t *testing.T) {
	t.Cleanup(func() { resetWakeLock(t) })

	acquireWakeLock("backup:job-a")
	acquireWakeLock("restore:job-b")
	releaseWakeLockPrefix("backup:")
	if held := wakeLockHeld(); held != 1 {
		t.Fatalf("held after clearing backups = %d, want 1", held)
	}
	releaseWakeLockPrefix("backup:")
	if held := wakeLockHeld(); held != 1 {
		t.Fatalf("held after repeated clear = %d, want 1", held)
	}
	releaseWakeLock("restore:job-b")
	if held := wakeLockHeld(); held != 0 {
		t.Fatalf("held after ending restore = %d, want 0", held)
	}
}

func TestStoresShareWakeLockUntilLastSessionEnds(t *testing.T) {
	t.Cleanup(func() { resetWakeLock(t) })

	dir := t.TempDir()
	backups := newTestBackupStore(dir)
	restores := newTestRestoreStore(dir)

	if err := backups.StartBackup("job"); err != nil {
		t.Fatal(err)
	}
	if err := restores.StartRestore("job"); err != nil {
		t.Fatal(err)
	}
	if err := backups.EndBackup("job"); err != nil {
		t.Fatal(err)
	}
	if held := wakeLockHeld(); held != 1 {
		t.Fatalf("held after last backup ended = %d, want 1", held)
	}
	if err := restores.EndRestore("job"); err != nil {
		t.Fatal(err)
	}
	if held := wakeLockHeld(); held != 0 {
		t.Fatalf("held after last restore ended = %d, want 0", held)
	}

	if err := backups.StartBackup("job"); err != nil {
		t.Fatal(err)
	}
	if err := backups.ClearAll(); err != nil {
		t.Fatal(err)
	}
	if held := wakeLockHeld(); held != 0 {
		t.Fatalf("held after ClearAll = %d, want 0", held)
	}
}

func TestStoresDoNotHoldWakeLockWhenStartFails(t *testing.T) {
	t.Cleanup(func() { resetWakeLock(t) })

	dir := filepath.Join(t.TempDir(), "missing")
	backups := newTestBackupStore(dir)
	restores := newTestRestoreStore(dir)

	if err := backups.StartBackup("job"); err == nil {
		t.Fatal("StartBackup succeeded with an unwritable store")
	}
	if err := restores.StartRestore("job"); err == nil {
		t.Fatal("StartRestore succeeded with an unwritable store")
	}
	if held := wakeLockHeld(); held != 0 {
		t.Fatalf("held after failed starts = %d, want 0", held)
	}

	if err := backups.EndBackup("job"); err == nil {
		t.Fatal("EndBackup succeeded with an unwritable store")
	}
	if err := restores.EndRestore("job"); err == nil {
		t.Fatal("EndRestore succeeded with an unwritable store")
	}
	if held := wakeLockHeld(); held != 0 {
		t.Fatalf("held after failed ends = %d, want 0", held)
	}
}

func TestSessionStorePreservesJSONFieldNames(t *testing.T) {
	t.Cleanup(func() { resetWakeLock(t) })

	dir := t.TempDir()
	backups := newTestBackupStore(dir)
	if err := backups.StartBackup("job-json"); err != nil {
		t.Fatal(err)
	}

	raw, err := os.ReadFile(filepath.Join(dir, "backup_sessions.json"))
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]map[string]json.RawMessage
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal session json: %v", err)
	}
	rec, ok := decoded["job-json"]
	if !ok {
		t.Fatalf("missing job-json entry in %s", raw)
	}
	var jobID string
	if err := json.Unmarshal(rec["job_id"], &jobID); err != nil || jobID != "job-json" {
		t.Fatalf("job_id = %s (err=%v), want job-json", rec["job_id"], err)
	}
	if _, ok := rec["start_time"]; !ok {
		t.Fatalf("missing start_time field in %s", raw)
	}
}
