//go:build linux

package tokenapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/crypto"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
)

func TestExtJsTokenHandlerRejectsInvalidDuration(t *testing.T) {
	handler := ExtJsTokenHandler(&application.Runtime{})
	cases := []struct {
		name     string
		duration string
	}{
		{"negative duration", "-5m"},
		{"unparsable duration", "not-a-duration"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			form := url.Values{"duration": {tc.duration}}
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api2/extjs/config/d2d-token", strings.NewReader(form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			rec := httptest.NewRecorder()

			handler(rec, req)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d (body: %s)", rec.Code, http.StatusBadRequest, rec.Body.String())
			}
			var got respond.ErrorResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
				t.Fatalf("expected single JSON error response, got %q: %v", rec.Body.String(), err)
			}
			if got.Success || got.Status != http.StatusBadRequest {
				t.Fatalf("envelope = %+v, want success=false status=%d", got, http.StatusBadRequest)
			}
		})
	}
}

func TestExtJsTokenHandlerAcceptsZeroDuration(t *testing.T) {
	dir := t.TempDir()
	crypto.SetSealKeyPath(filepath.Join(dir, "seal.key"))
	db, err := coredb.Initialize(t.Context(), filepath.Join(dir, "tokens.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	db.TokenManager, err = crypto.NewTokenManager(crypto.TokenConfig{})
	if err != nil {
		t.Fatal(err)
	}

	app := &application.Runtime{
		Token: application.NewTokenService(db),
	}

	form := url.Values{"duration": {"0"}, "comment": {"never-expires"}}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api2/extjs/config/d2d-token", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()

	ExtJsTokenHandler(app)(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, http.StatusOK, rec.Body.String())
	}
	all, err := app.Token.GetAllTokens()
	if err != nil {
		t.Fatalf("GetAllTokens: %v", err)
	}
	if len(all) != 1 || all[0].Comment != "never-expires" {
		t.Fatalf("tokens = %+v, want 1 token with comment never-expires", all)
	}
}
