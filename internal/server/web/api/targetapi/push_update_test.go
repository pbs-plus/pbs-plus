//go:build linux

package targetapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
)

func TestExtJsPushUpdateHandlerAcceptsEmptyBody(t *testing.T) {
	db, err := coredb.Initialize(t.Context(), filepath.Join(t.TempDir(), "push.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})

	app := &application.Runtime{
		Target: application.NewTargetService(db, arpc.NewAgentsManager()),
	}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api2/extjs/d2d/target/push-update", strings.NewReader(""))
	rec := httptest.NewRecorder()

	ExtJsPushUpdateHandler(app)(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, http.StatusOK, rec.Body.String())
	}
	var got pushUpdateResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("invalid JSON response %q: %v", rec.Body.String(), err)
	}
	if !got.Success {
		t.Fatalf("success = false, want true")
	}
}

func TestExtJsPushUpdateHandlerRejectsTruncatedJSON(t *testing.T) {
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api2/extjs/d2d/target/push-update", strings.NewReader(`{"hostnames":["a"`))
	rec := httptest.NewRecorder()

	ExtJsPushUpdateHandler(&application.Runtime{})(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
	var got respond.ErrorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("invalid error JSON %q: %v", rec.Body.String(), err)
	}
	if got.Success || got.Status != http.StatusBadRequest {
		t.Fatalf("envelope = %+v, want success=false status=%d", got, http.StatusBadRequest)
	}
}
