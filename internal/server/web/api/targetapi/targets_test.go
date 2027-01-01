//go:build linux

package targetapi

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

func TestApplyTargetFormDatabase(t *testing.T) {
	form := url.Values{
		"name":                           {"reports-db"},
		"kind":                           {"postgresql"},
		"database_host":                  {"db.internal"},
		"database_port":                  {"5544"},
		"database_username":              {"backup"},
		"database_tls_mode":              {"verify-full"},
		"database_ca_certificate":        {"/etc/pbs-plus/db-ca.pem"},
		"database_default_client_dir":    {"/usr/lib/postgresql/17/bin"},
		"database_default_client_family": {"postgresql"},
	}
	req := httptest.NewRequestWithContext(t.Context(), "POST", "/", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if err := req.ParseForm(); err != nil {
		t.Fatal(err)
	}

	var target coredb.Target
	if err := applyTargetForm(&target, req, true); err != nil {
		t.Fatal(err)
	}
	if target.Type != coredb.TargetTypePostgreSQL || target.DatabasePort != 5544 || target.DatabaseHost != "db.internal" || target.DatabaseDefaultClientDir != "/usr/lib/postgresql/17/bin" {
		t.Fatalf("target = %#v", target)
	}
}

func TestApplyTargetFormDovecot(t *testing.T) {
	form := url.Values{
		"name":                        {"mail-main"},
		"kind":                        {"dovecot"},
		"database_host":               {"mail.internal"},
		"database_port":               {"24245"},
		"database_ca_certificate":     {"/etc/pbs-plus/dovecot-ca.pem"},
		"database_default_client_dir": {"/usr/bin"},
	}
	req := httptest.NewRequestWithContext(t.Context(), "POST", "/", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if err := req.ParseForm(); err != nil {
		t.Fatal(err)
	}

	var target coredb.Target
	if err := applyTargetForm(&target, req, true); err != nil {
		t.Fatal(err)
	}
	if !target.IsDovecot() || target.IsDatabase() || target.DatabaseHost != "mail.internal" || target.DatabasePort != 24245 || target.DatabaseCACertificate != "/etc/pbs-plus/dovecot-ca.pem" || target.DatabaseDefaultClientDir != "/usr/bin" {
		t.Fatalf("target = %#v", target)
	}
}

func TestApplyTargetFormS3(t *testing.T) {
	form := url.Values{
		"name":          {"archive"},
		"kind":          {"s3"},
		"s3_endpoint":   {"s3.us-east-2.amazonaws.com"},
		"s3_region":     {"us-east-2"},
		"s3_access_key": {"backup-user"},
		"s3_bucket":     {"pbs-archive"},
		"s3_use_ssl":    {"true"},
		"s3_path_style": {"true"},
		"s3_secret_key": {"not-persisted-by-form-parser"},
	}
	req := httptest.NewRequestWithContext(t.Context(), "POST", "/", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if err := req.ParseForm(); err != nil {
		t.Fatal(err)
	}

	var target coredb.Target
	if err := applyTargetForm(&target, req, true); err != nil {
		t.Fatal(err)
	}
	parsed, err := coredb.ParseS3Url(target.Path)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Endpoint != "s3.us-east-2.amazonaws.com" || parsed.Region != "us-east-2" || parsed.AccessKey != "backup-user" || parsed.Bucket != "pbs-archive" || !parsed.UseSSL || !parsed.IsPathStyle {
		t.Fatalf("parsed S3 target = %#v", parsed)
	}
}

func TestTargetResponseS3Fields(t *testing.T) {
	response := newTargetResponse(coredb.Target{
		Type: coredb.TargetTypeS3,
		S3Info: &coredb.S3Url{
			Endpoint: "minio.example.com:9000", Region: "us-east-1", AccessKey: "backup", Bucket: "archive", UseSSL: true, IsPathStyle: true,
		},
	})
	if response.S3Endpoint != "minio.example.com:9000" || response.S3Region != "us-east-1" || response.S3AccessKey != "backup" || response.S3Bucket != "archive" || !response.S3UseSSL || !response.S3PathStyle {
		t.Fatalf("S3 target response = %#v", response)
	}
}

func TestTargetResponsePreservesLegacyType(t *testing.T) {
	encoded, err := json.Marshal(newTargetResponse(coredb.Target{
		Name:   "remote-root",
		Type:   coredb.TargetTypeFilesystem,
		Access: coredb.FilesystemAccessAgent,
	}))
	if err != nil {
		t.Fatal(err)
	}

	var got map[string]any
	if err := json.Unmarshal(encoded, &got); err != nil {
		t.Fatal(err)
	}
	if got["target_type"] != "agent" || got["kind"] != "filesystem" || got["access"] != "agent" {
		t.Fatalf("target response = %s", encoded)
	}
}

func TestExtJsTargetHandlerReturns400OnValidationErrors(t *testing.T) {
	handler := ExtJsTargetHandler(&application.Runtime{})

	cases := []struct {
		name string
		form url.Values
	}{
		{
			"invalid database port",
			url.Values{"name": {"db1"}, "kind": {"postgresql"}, "database_port": {"not-a-port"}},
		},
		{
			"missing database password",
			url.Values{"name": {"db1"}, "kind": {"postgresql"}, "database_host": {"db.internal"}},
		},
		{
			"missing s3 secret key",
			url.Values{
				"name":          {"archive"},
				"kind":          {"s3"},
				"s3_endpoint":   {"s3.example.com"},
				"s3_bucket":     {"bucket"},
				"s3_use_ssl":    {"true"},
				"s3_path_style": {"true"},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api2/extjs/config/d2d-target", strings.NewReader(tc.form.Encode()))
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

func TestD2DTargetAgentHandlerReturns400OnInvalidRequest(t *testing.T) {
	handler := D2DTargetAgentHandler(&application.Runtime{})

	cases := []struct {
		name string
		body string
	}{
		{"invalid json", `{not-json`},
		{"empty hostname", `{"hostname":""}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api2/json/d2d/target/agent", strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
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

func TestExtJsTargetSingleAndSecretHandlersReturn400OnValidationErrors(t *testing.T) {
	db, err := coredb.Initialize(t.Context(), filepath.Join(t.TempDir(), "targets.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})

	app := &application.Runtime{
		Target: application.NewTargetService(db, nil),
	}
	if err := app.Target.CreateTarget(nil, coredb.Target{
		Name:             "db1",
		Type:             coredb.TargetTypePostgreSQL,
		Path:             "postgresql://db.internal:5432/postgres",
		DatabaseHost:     "db.internal",
		DatabasePort:     5432,
		DatabaseUsername: "backup",
	}); err != nil {
		t.Fatalf("seed target: %v", err)
	}

	cases := []struct {
		name    string
		handler http.HandlerFunc
		method  string
		target  string
		form    url.Values
	}{
		{
			name:    "single put invalid database port",
			handler: ExtJsTargetSingleHandler(app),
			method:  http.MethodPut,
			target:  "/api2/extjs/config/d2d-target/db1",
			form:    url.Values{"database_port": {"not-a-port"}},
		},
		{
			name:    "s3 secret empty",
			handler: ExtJsTargetS3SecretHandler(app),
			method:  http.MethodPost,
			target:  "/api2/extjs/config/d2d-target/db1/s3-secret",
			form:    url.Values{"secret": {""}},
		},
		{
			name:    "database password empty",
			handler: ExtJsTargetDatabasePasswordHandler(app),
			method:  http.MethodPost,
			target:  "/api2/extjs/config/d2d-target/db1/database-password",
			form:    url.Values{"password": {""}},
		},
	}

	encodedTarget := base64.RawURLEncoding.EncodeToString([]byte("db1"))
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.target, strings.NewReader(tc.form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			req.SetPathValue("target", encodedTarget)
			rec := httptest.NewRecorder()

			tc.handler(rec, req)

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
