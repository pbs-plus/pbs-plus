//go:build linux

package targetapi

import (
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/crypto"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
)

func TestD2DTargetAgentHandlerUpdatesAgentIP(t *testing.T) {
	dir := t.TempDir()
	crypto.SetSealKeyPath(filepath.Join(dir, "seal.key"))
	db, err := coredb.Initialize(t.Context(), filepath.Join(dir, "targets.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})

	hosts := application.NewAgentHostService(db)
	if err := hosts.CreateAgentHost(nil, coredb.AgentHost{
		Name: "agent-1", IP: "10.0.0.1", Auth: "cert", TokenUsed: "tok", OperatingSystem: "linux",
	}); err != nil {
		t.Fatal(err)
	}
	app := &application.Runtime{Target: application.NewTargetService(db, arpc.NewAgentsManager()), AgentHost: hosts}

	post := func(authenticated string) {
		t.Helper()
		req := httptest.NewRequestWithContext(t.Context(), "POST", "/", strings.NewReader(`{"hostname":"agent-1","os":"linux","drives":[]}`))
		req.RemoteAddr = "10.0.0.2:51234"
		if authenticated != "" {
			req.Header.Set("X-PBS-Authenticated-Agent", authenticated)
		}
		rec := httptest.NewRecorder()
		D2DTargetAgentHandler(app).ServeHTTP(rec, req)
		if rec.Code != 200 {
			t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
		}
	}

	post("")
	if h, _ := hosts.GetAgentHost("agent-1"); h.IP != "10.0.0.1" {
		t.Fatalf("unauthenticated request changed IP to %q", h.IP)
	}

	post("agent-1")
	h, err := hosts.GetAgentHost("agent-1")
	if err != nil {
		t.Fatal(err)
	}
	if h.IP != "10.0.0.2" {
		t.Fatalf("IP = %q, want 10.0.0.2", h.IP)
	}
	if h.Auth != "cert" || h.TokenUsed != "tok" || h.OperatingSystem != "linux" {
		t.Fatalf("other host fields changed: %+v", h)
	}
}
