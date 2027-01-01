package jobsync

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/fxamacker/cbor/v2"
	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/agent/allowedroots"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
)

func useAllowedRoots(t *testing.T, roots string) {
	t.Helper()
	restore := allowedroots.SetConfigSource(func() (string, bool, error) { return roots, true, nil })
	parsed, err := allowedroots.Parse(roots)
	if err != nil {
		t.Fatal(err)
	}
	allowedroots.Activate(parsed)
	t.Cleanup(func() {
		restore()
		allowedroots.Activate(nil)
	})
}

func fileTree(t *testing.T, hostPath, subPath string) error {
	payload, err := cbor.Marshal(fswire.FileTreeReq{HostPath: hostPath, SubPath: subPath})
	if err != nil {
		t.Fatal(err)
	}
	_, err = FileTreeHandler(&arpc.Request{Payload: payload}, nil)
	return err
}

func TestFileTreeHandlerRespectsAllowedRoots(t *testing.T) {
	base := t.TempDir()
	allowed := filepath.Join(base, "allowed")
	outside := filepath.Join(base, "outside")
	for _, dir := range []string{allowed, outside, filepath.Join(outside, "sub")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	useAllowedRoots(t, "")
	if err := fileTree(t, outside, "sub"); err != nil {
		t.Fatalf("unrestricted browsing failed: %v", err)
	}
	useAllowedRoots(t, allowed)
	if err := fileTree(t, allowed, ""); err != nil {
		t.Fatalf("browsing inside the root failed: %v", err)
	}
	for _, tc := range []struct{ hostPath, subPath string }{
		{outside, ""},
		{filepath.Join(outside, "sub"), ""},
		{outside, "sub"},
		{allowed, filepath.Join("..", "outside")},
	} {
		err := fileTree(t, tc.hostPath, tc.subPath)
		if err == nil || !strings.Contains(err.Error(), allowedroots.ErrOutsideRoots.Error()) {
			t.Fatalf("browsing %s/%q err = %v, want an allowed-roots rejection", tc.hostPath, tc.subPath, err)
		}
	}
}

func TestBackupStartRejectsDriveOutsideAllowedRoots(t *testing.T) {
	base := t.TempDir()
	allowed := filepath.Join(base, "allowed")
	outside := filepath.Join(base, "outside")
	if err := os.Mkdir(allowed, 0o755); err != nil {
		t.Fatal(err)
	}
	useAllowedRoots(t, allowed)
	payload, err := cbor.Marshal(fswire.BackupReq{BackupID: "job-1", SourceMode: "direct", ReadMode: "standard", Drive: "Root", Subpath: outside})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := BackupStartHandler(&arpc.Request{Payload: payload}, nil); err == nil || !strings.Contains(err.Error(), allowedroots.ErrOutsideRoots.Error()) {
		t.Fatalf("BackupStartHandler() err = %v, want ErrOutsideRoots", err)
	}
	if _, ok := activePids.Get("job-1"); ok {
		t.Fatal("a rejected backup forked a process")
	}
	if runtime.GOOS != "windows" {
		if got := backupSource("Root", filepath.Join(allowed, "sub")); got != filepath.Join(allowed, "sub") {
			t.Fatalf("backupSource(Root, <allowed>/sub) = %q", got)
		}
		if err := allowedroots.Check(backupSource("Root", filepath.Join(allowed, "sub"))); err != nil {
			t.Fatalf("backup inside the allowed root rejected: %v", err)
		}
	}
}

func TestDriveRoot(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix drive naming")
	}
	if got := driveRoot("Root"); got != "/" {
		t.Fatalf("driveRoot(Root) = %q, want /", got)
	}
	if got := driveRoot(filepath.Join(string(filepath.Separator), "data")); got != filepath.Join(string(filepath.Separator), "data") {
		t.Fatalf("driveRoot(path) = %q", got)
	}
}
