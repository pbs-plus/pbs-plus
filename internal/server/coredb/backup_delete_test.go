//go:build linux

package coredb

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/conf"
)

func TestDeleteBackupRemovesLogsOnlyAfterCommit(t *testing.T) {
	db, err := Initialize(context.Background(), filepath.Join(t.TempDir(), "backup-delete.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	target := Target{
		Name:   "local",
		Type:   TargetTypeFilesystem,
		Access: FilesystemAccessLocal,
		Path:   t.TempDir(),
	}
	if err := db.CreateTarget(nil, target); err != nil {
		t.Fatal(err)
	}
	backup := Backup{ID: "job", Store: "store", Target: target}
	if err := db.CreateBackup(nil, backup); err != nil {
		t.Fatal(err)
	}

	logsDir := filepath.Join(conf.BackupLogsBasePath, backup.ID)
	if err := os.MkdirAll(logsDir, 0o755); err != nil {
		t.Skipf("backup log path not writable: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(logsDir) })

	if err := db.DeleteBackup(nil, "missing"); !errors.Is(err, ErrBackupNotFound) {
		t.Fatalf("expected ErrBackupNotFound, got %v", err)
	}
	if _, err := os.Stat(logsDir); err != nil {
		t.Fatalf("logs removed although the delete did not commit: %v", err)
	}

	if err := db.DeleteBackup(nil, backup.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(logsDir); !os.IsNotExist(err) {
		t.Fatalf("logs still present after delete: %v", err)
	}
}
