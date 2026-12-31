//go:build linux

package sqldb

import (
	"embed"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestOpenClosesHandlesOnMigrationFailure(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")

	_, err := Open(t.Context(), dbPath, embed.FS{}, "missing")
	if err == nil {
		t.Fatal("Open with missing migration dir succeeded, want error")
	}

	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatalf("read /proc/self/fd: %v", err)
	}
	for _, entry := range entries {
		target, err := os.Readlink(filepath.Join("/proc/self/fd", entry.Name()))
		if err != nil {
			continue
		}
		if strings.HasPrefix(target, dbPath) {
			t.Fatalf("Open leaked open file descriptor %s -> %s after migration failure", entry.Name(), target)
		}
	}
}
