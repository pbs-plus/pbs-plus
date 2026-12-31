//go:build linux

package scriptapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/server/application"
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
