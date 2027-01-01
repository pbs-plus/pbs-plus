//go:build !windows

package jobsync

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCheckDriveStatusStatErrorIsUnreachable(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	st, err := CheckDriveStatus(dir, filepath.Join("file", "child"))

	if err == nil {
		t.Fatal("expected a stat error for a path through a regular file")
	}
	if st.IsReachable {
		t.Fatalf("stat error reported as reachable: %#v", st)
	}
}
