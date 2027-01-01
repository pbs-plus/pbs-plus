//go:build linux

package agentdist

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/mtls"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
)

func TestAgentInstallScriptHandlerRendersTemplateFields(t *testing.T) {
	app := &application.Runtime{
		CertManager: mtls.NewCertManager(),
	}
	handler := AgentInstallScriptHandler(app, "v1.0.0")

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "https://pbs.example.com/api2/json/plus/agent-install-script?t=tok-123", nil)
	req.Host = "pbs.example.com:8007"
	req.Header.Set("X-Forwarded-Proto", "https")

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusOK, rec.Body.String())
	}

	body := rec.Body.String()
	wantServerURL := "https://pbs.example.com" + conf.AgentAPIPort
	if !strings.Contains(body, `$serverUrl = "`+wantServerURL+`"`) {
		t.Fatalf("rendered script missing ServerURL %q", wantServerURL)
	}
	if !strings.Contains(body, `$msiUrl = "`+wantServerURL+`/api2/json/plus/msi"`) {
		t.Fatalf("rendered script missing msiUrl with ServerURL %q", wantServerURL)
	}
	if !strings.Contains(body, `$bootstrapToken = "tok-123"`) {
		t.Fatalf("rendered script missing BootstrapToken")
	}
	rawScript, err := scriptFS.ReadFile("install-agent.ps1")
	if err != nil {
		t.Fatalf("read install-agent.ps1: %v", err)
	}
	scriptLines := strings.Split(strings.TrimSpace(string(rawScript)), "\n")
	lastLine := strings.TrimSpace(scriptLines[len(scriptLines)-1])
	if !strings.HasSuffix(strings.TrimSpace(body), lastLine) || !strings.Contains(body, "Remove-Item -Path $msiPath") {
		t.Fatalf("rendered script did not reach end of install-agent.ps1 (expected trailing %q)", lastLine)
	}
}
