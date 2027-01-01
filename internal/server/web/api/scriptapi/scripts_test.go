//go:build linux

package scriptapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
)

func TestExtJsScriptSingleHandlerPutRejectsEmptyPath(t *testing.T) {
	handler := ExtJsScriptSingleHandler(&application.Runtime{})
	form := url.Values{"script": {"#!/bin/sh\necho ok\n"}}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/api2/extjs/config/d2d-script/", strings.NewReader(form.Encode()))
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
}

func TestExtJsScriptHandlersRejectMissingShebang(t *testing.T) {
	app := &application.Runtime{}
	form := url.Values{"script": {"echo missing-shebang"}}

	cases := []struct {
		name      string
		handler   http.HandlerFunc
		method    string
		target    string
		pathValue string
	}{
		{
			name:    "create post missing shebang",
			handler: ExtJsScriptHandler(app),
			method:  http.MethodPost,
			target:  "/api2/extjs/config/d2d-script",
		},
		{
			name:      "update put missing shebang",
			handler:   ExtJsScriptSingleHandler(app),
			method:    http.MethodPut,
			target:    "/api2/extjs/config/d2d-script/test.sh",
			pathValue: "/tmp/test.sh",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.target, strings.NewReader(form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			if tc.pathValue != "" {
				req.SetPathValue("path", tc.pathValue)
			}
			rec := httptest.NewRecorder()

			tc.handler(rec, req)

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

func newScriptTestApp(t *testing.T) *application.Runtime {
	t.Helper()

	ctx := context.Background()
	cdb, err := coredb.Initialize(ctx, filepath.Join(t.TempDir(), "core.db"))
	if err != nil {
		t.Fatalf("initialize coredb: %v", err)
	}
	t.Cleanup(func() { _ = cdb.Close() })

	return &application.Runtime{
		Ctx:    ctx,
		CoreDB: cdb,
		Script: application.NewScriptService(cdb),
	}
}

func TestExtJsScriptSingleDeleteRemovesFileOnSuccess(t *testing.T) {
	app := newScriptTestApp(t)
	scriptPath := filepath.Join(t.TempDir(), "cleanup.sh")
	if err := os.WriteFile(scriptPath, []byte("#!/bin/sh\necho ok\n"), 0o600); err != nil {
		t.Fatalf("write temp script: %v", err)
	}
	if err := app.CoreDB.CreateScript(nil, coredb.Script{Path: scriptPath, Description: "temp"}); err != nil {
		t.Fatalf("create script record: %v", err)
	}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/api2/extjs/config/d2d-script/cleanup", nil)
	req.SetPathValue("path", base64.RawURLEncoding.EncodeToString([]byte(scriptPath)))
	rec := httptest.NewRecorder()

	ExtJsScriptSingleHandler(app)(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, http.StatusOK, rec.Body.String())
	}
	if _, err := os.Stat(scriptPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("os.Stat(%q) err = %v, want os.ErrNotExist after successful delete", scriptPath, err)
	}
	if _, err := app.Script.GetScript(scriptPath); !errors.Is(err, coredb.ErrNotFound) {
		t.Fatalf("GetScript(%q) err = %v, want ErrNotFound", scriptPath, err)
	}
}

func TestExtJsScriptSingleDeleteRetainsFileOnFailure(t *testing.T) {
	app := newScriptTestApp(t)
	scriptPath := filepath.Join(t.TempDir(), "unregistered.sh")
	if err := os.WriteFile(scriptPath, []byte("#!/bin/sh\necho keep\n"), 0o600); err != nil {
		t.Fatalf("write temp script: %v", err)
	}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/api2/extjs/config/d2d-script/unregistered", nil)
	req.SetPathValue("path", base64.RawURLEncoding.EncodeToString([]byte(scriptPath)))
	rec := httptest.NewRecorder()

	ExtJsScriptSingleHandler(app)(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, http.StatusNotFound, rec.Body.String())
	}
	if _, err := os.Stat(scriptPath); err != nil {
		t.Fatalf("os.Stat(%q) err = %v, want script file retained when delete fails", scriptPath, err)
	}
}
