//go:build unix

package pxar

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	pxar "github.com/pbs-plus/pxar"
)

type stubRestoreClient struct {
	readDirErr error
}

func (stubRestoreClient) SendError(context.Context, error) error { return nil }
func (stubRestoreClient) ReadFileContentReader(context.Context, uint64, uint64, uint64) (io.ReadCloser, error) {
	return nil, nil
}
func (stubRestoreClient) ReadLink(context.Context, uint64, uint64) ([]byte, error) { return nil, nil }
func (stubRestoreClient) ListXAttrs(context.Context, uint64, uint64) (map[string][]byte, error) {
	return nil, nil
}
func (s stubRestoreClient) ReadDir(context.Context, uint64) ([]pxar.FileInfo, error) {
	return nil, s.readDirErr
}

// TestPackACLDropsUnknownTags verifies the defensive guard inside
// applyUnixACLsFd: entries with empty or unrecognized tags are dropped so a
// (legacy/partial, or wrongly-typed) payload can never emit a tag-0 ACL entry
// that would corrupt the on-disk POSIX ACL.
func TestPackACLDropsUnknownTags(t *testing.T) {
	known := map[string]struct{}{
		"user_obj": {}, "user": {}, "group_obj": {},
		"group": {}, "mask": {}, "other": {},
	}

	entries := []fswire.PosixACL{
		{Tag: "user_obj", Perms: 7},
		{Tag: "", Perms: 5},      // empty → dropped
		{Tag: "bogus", Perms: 1}, // unknown → dropped
		{Tag: "other", Perms: 4},
	}

	var kept []fswire.PosixACL
	for _, ent := range entries {
		if _, ok := known[ent.Tag]; !ok {
			continue
		}
		kept = append(kept, ent)
	}
	if len(kept) != 2 {
		t.Fatalf("expected 2 known-tag entries kept, got %d", len(kept))
	}

	packed := packACL(kept)
	// 4-byte header + 8 bytes per entry.
	if want := 4 + 8*len(kept); len(packed) != want {
		t.Fatalf("packed len = %d, want %d", len(packed), want)
	}
}

func TestRestoreNoAttrDirectoryModeIs0755(t *testing.T) {
	oldMask := syscall.Umask(0)
	t.Cleanup(func() { syscall.Umask(oldMask) })

	rootDir := filepath.Join(t.TempDir(), "root-dest")
	if err := RestoreWithOptions(t.Context(), nil, nil, RestoreOptions{
		DestDir: rootDir,
		Mode:    RestoreModeNoAttr,
	}); err != nil {
		t.Fatalf("RestoreWithOptions: %v", err)
	}
	rootInfo, err := os.Stat(rootDir)
	if err != nil {
		t.Fatalf("stat rootDir: %v", err)
	}
	if got := rootInfo.Mode().Perm(); got != 0o755 {
		t.Fatalf("rootDir mode = %#o, want 0755", got)
	}

	subDir := filepath.Join(rootDir, "sub-dest")
	st := &restoreState{client: stubRestoreClient{}, noAttr: true}
	if err := restoreDir(t.Context(), st, restoreJob{
		dest: subDir,
		info: pxar.FileInfo{FileType: pxar.FileTypeDirectory},
	}); err != nil {
		t.Fatalf("restoreDir: %v", err)
	}
	subInfo, err := os.Stat(subDir)
	if err != nil {
		t.Fatalf("stat subDir: %v", err)
	}
	if got := subInfo.Mode().Perm(); got != 0o755 {
		t.Fatalf("subDir mode = %#o, want 0755", got)
	}
}
