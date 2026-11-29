package agentfs

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/fxamacker/cbor/v2"
	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/agent/allowedroots"
	"github.com/pbs-plus/pbs-plus/internal/agent/snapshots"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
)

func TestAgentfsDeniesPathsOutsideAllowedRoots(t *testing.T) {
	base := t.TempDir()
	allowed := filepath.Join(base, "allowed")
	if err := os.Mkdir(allowed, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, "secret.txt"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	server := NewServer("job", "standard", snapshots.Snapshot{Path: base})
	allowedroots.Activate(nil)
	if _, _, denied := server.deniedOutsideRoots(filepath.Join("allowed", "file.txt")); denied {
		t.Fatal("unrestricted agent denied a path")
	}
	allowedroots.Activate([]string{allowed})
	t.Cleanup(func() { allowedroots.Activate(nil) })

	if _, _, denied := server.deniedOutsideRoots(filepath.Join("allowed", "file.txt")); denied {
		t.Fatal("path inside the allowed root denied")
	}
	for _, denied := range []func() (arpc.Response, error, bool){
		func() (arpc.Response, error, bool) { return server.deniedOutsideRoots("secret.txt") },
		func() (arpc.Response, error, bool) {
			return server.deniedOutsideRoots(filepath.Join("allowed", "..", "secret.txt"))
		},
	} {
		resp, err, isDenied := denied()
		if err != nil || !isDenied || resp.Status != 403 {
			t.Fatalf("denial = %+v, %v, %v; want a 403", resp, err, isDenied)
		}
	}

	payload, err := cbor.Marshal(fswire.StatReq{Path: "secret.txt"})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := server.handleAttr(&arpc.Request{Payload: payload})
	if err != nil || resp.Status != 403 {
		t.Fatalf("handleAttr() = %+v, %v; want 403", resp, err)
	}
}
