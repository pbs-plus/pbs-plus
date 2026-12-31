//go:build windows

package agent

import (
	"fmt"
	"os"
	"path/filepath"
)

func NewRestoreStore() (*RestoreStore, error) {
	execPath, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("NewRestoreStore: %w", err)
	}
	dir := filepath.Dir(execPath)
	return &RestoreStore{
		store: newSessionStore(
			filepath.Join(dir, "restore_sessions.json"),
			filepath.Join(dir, "restore_sessions.lock"),
			"restore:",
		),
	}, nil
}
