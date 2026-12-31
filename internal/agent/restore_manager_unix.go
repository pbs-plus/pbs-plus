//go:build unix

package agent

import "path/filepath"

func NewRestoreStore() (*RestoreStore, error) {
	dir := "/etc/pbs-plus-agent"
	return &RestoreStore{
		store: newSessionStore(
			filepath.Join(dir, "restore_sessions.json"),
			filepath.Join(dir, "restore_sessions.lock"),
			"restore:",
		),
	}, nil
}
