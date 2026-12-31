//go:build unix

package agent

import "path/filepath"

func NewBackupStore() (*BackupStore, error) {
	dir := "/etc/pbs-plus-agent"
	return &BackupStore{
		store: newSessionStore(
			filepath.Join(dir, "backup_sessions.json"),
			filepath.Join(dir, "backup_sessions.lock"),
			"backup:",
		),
	}, nil
}
