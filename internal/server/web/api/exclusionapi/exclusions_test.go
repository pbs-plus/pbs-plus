//go:build linux

package exclusionapi

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
)

func TestExtJsExclusionHandlerReturns400OnValidationErrors(t *testing.T) {
	handler := ExtJsExclusionHandler(&application.Runtime{})

	cases := []struct {
		name string
		form url.Values
	}{
		{"empty path", url.Values{"path": {""}}},
		{"comment exceeds max length", url.Values{"path": {"/tmp/cache"}, "comment": {strings.Repeat("a", 1025)}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api2/extjs/config/d2d-exclusion", strings.NewReader(tc.form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			rec := httptest.NewRecorder()

			handler(rec, req)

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
		})
	}
}

func TestExtJsExclusionSingleHandlerReturns400OnInvalidPath(t *testing.T) {
	handler := ExtJsExclusionSingleHandler(&application.Runtime{})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api2/extjs/config/d2d-exclusion/", nil)
	req.SetPathValue("exclusion", "")
	rec := httptest.NewRecorder()

	handler(rec, req)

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

func TestExtJsExclusionSingleHandlerPutReturns400OnValidationErrors(t *testing.T) {
	db, err := coredb.Initialize(t.Context(), filepath.Join(t.TempDir(), "exclusions.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})

	app := &application.Runtime{
		Exclusion: application.NewExclusionService(db),
	}
	const seedPath = "/tmp/cache"
	if err := app.Exclusion.CreateExclusion(coredb.Exclusion{
		Path:    seedPath,
		Comment: "initial",
	}); err != nil {
		t.Fatalf("seed exclusion: %v", err)
	}

	encodedPath := base64.RawURLEncoding.EncodeToString([]byte(seedPath))
	handler := ExtJsExclusionSingleHandler(app)

	cases := []struct {
		name string
		body string
	}{
		{"malformed form body", "%zz"},
		{"invalid new path", url.Values{"path": {"../escape"}}.Encode()},
		{"comment exceeds max length", url.Values{"comment": {strings.Repeat("a", 1025)}}.Encode()},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/api2/extjs/config/d2d-exclusion/"+encodedPath, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			req.SetPathValue("exclusion", encodedPath)
			rec := httptest.NewRecorder()

			handler(rec, req)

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
		})
	}
}
