//go:build windows

package agent

import (
	"fmt"
	"os"
	"path/filepath"
)

func NewBackupStore() (*BackupStore, error) {
	execPath, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("NewBackupStore: %w", err)
	}
	dir := filepath.Dir(execPath)
	return &BackupStore{
		store: newSessionStore(
			filepath.Join(dir, "backup_sessions.json"),
			filepath.Join(dir, "backup_sessions.lock"),
			"backup:",
		),
	}, nil
}
