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

func newDeleteBackupTestStore(t *testing.T) (*Store, Backup) {
	t.Helper()

	oldLogsPath := conf.BackupLogsBasePath
	conf.BackupLogsBasePath = filepath.Join(t.TempDir(), "backups")
	t.Cleanup(func() { conf.BackupLogsBasePath = oldLogsPath })

	db, err := Initialize(context.Background(), filepath.Join(t.TempDir(), "backup-delete.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})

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
		t.Fatal(err)
	}

	return db, backup
}

func TestDeleteBackupRemovesLogsOnlyAfterCommit(t *testing.T) {
	db, backup := newDeleteBackupTestStore(t)
	logsDir := filepath.Join(conf.BackupLogsBasePath, backup.ID)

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
	if _, err := db.GetBackup(backup.ID); !errors.Is(err, ErrBackupNotFound) {
		t.Fatalf("backup still present after delete: %v", err)
	}
}

func TestDeleteBackupRemovesLogsWithCallerTransaction(t *testing.T) {
	db, backup := newDeleteBackupTestStore(t)
	logsDir := filepath.Join(conf.BackupLogsBasePath, backup.ID)

	tx, err := db.NewTransaction()
	if err != nil {
		t.Fatal(err)
	}

	if err := db.DeleteBackup(tx, backup.ID); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if _, err := os.Stat(logsDir); !os.IsNotExist(err) {
		_ = tx.Rollback()
		t.Fatalf("logs still present after delete with caller transaction: %v", err)
	}
	if _, err := db.GetBackup(backup.ID); err != nil {
		_ = tx.Rollback()
		t.Fatalf("caller transaction committed by store: %v", err)
	}

	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.GetBackup(backup.ID); !errors.Is(err, ErrBackupNotFound) {
		t.Fatalf("backup still present after caller commit: %v", err)
	}
}
