//go:build linux

package s3repoapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/server/s3repo"
)

const testConfig = `{"region":"us-east-1","tls":false,"buckets":[{"name":"ops","datastore":"backup","backup_type":"host","backup_id":"it"}],"credentials":[{"access_key":"operator","secret_key":"operator-secret","auth_id":"backup@pbs!s3","grants":[{"bucket":"ops","read":true,"write":true,"delete":true}]}]}`

const testToken = "console@pam!provision=abc"

type envelope struct {
	Status  int             `json:"status"`
	Success bool            `json:"success"`
	Data    json.RawMessage `json:"data"`
}

func jsonRequest(t *testing.T, method, path, token, body string) (*http.Request, *httptest.ResponseRecorder) {
	t.Helper()
	r := httptest.NewRequestWithContext(t.Context(), method, path, bytes.NewReader([]byte(body)))
	r.Header.Set("Content-Type", "application/json")
	switch token {
	case "user":
		r.Header.Set(tokenUserHeader, "root")
	case "":
	default:
		r.Header.Set(tokenAuthIDHeader, token)
	}
	return r, httptest.NewRecorder()
}

func decode(t *testing.T, w *httptest.ResponseRecorder, status int) envelope {
	t.Helper()
	if w.Code != status {
		t.Fatalf("status = %d, want %d; body = %s", w.Code, status, w.Body.String())
	}
	var env envelope
	if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode %s: %v", w.Body.String(), err)
	}
	if status < http.StatusBadRequest && (!env.Success || env.Status != status) {
		t.Fatalf("envelope = %+v", env)
	}
	return env
}

func createRepository(t *testing.T) {
	t.Helper()
	old := conf.StatePrefix
	conf.StatePrefix = t.TempDir()
	t.Cleanup(func() { s3repo.StopAll(); conf.StatePrefix = old })
	r, w := request(http.MethodPost, "/api2/extjs/config/d2d-s3-repositories", nil)
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r.Form = map[string][]string{"name": {"edge-s3"}, "listen-addr": {"127.0.0.1:0"}, "config": {testConfig}}
	ListHandler()(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("create repository status = %d body=%s", w.Code, w.Body.String())
	}
	if _, err := s3repo.SetEnvironments(t.Context(), "edge-s3", []s3repo.Environment{{Name: "prod", Datastore: "backup"}, {Name: "staging", Datastore: "backup"}}, "test"); err != nil {
		t.Fatal(err)
	}
}

func TestScopeHandlersEnforceProvisionerBinding(t *testing.T) {
	createRepository(t)
	create := `{"database":"orders","environment":"prod"}`

	r, w := jsonRequest(t, http.MethodPost, "/api2/json/d2d-s3-repositories/edge-s3/scopes", testToken, create)
	r.SetPathValue("name", "edge-s3")
	ScopeCollectionHandler()(w, r)
	decode(t, w, http.StatusForbidden)

	r, w = jsonRequest(t, http.MethodPost, "/api2/extjs/config/d2d-s3-repositories/edge-s3/provisioners", "user", `{"auth_id":"`+testToken+`","environments":"prod, staging"}`)
	r.SetPathValue("name", "edge-s3")
	ProvisionerCollectionHandler()(w, r)
	env := decode(t, w, http.StatusOK)
	var provisioners []s3repo.Provisioner
	if err := json.Unmarshal(env.Data, &provisioners); err != nil || len(provisioners) != 1 || len(provisioners[0].Environments) != 2 {
		t.Fatalf("provisioners = %s (%v)", env.Data, err)
	}

	r, w = jsonRequest(t, http.MethodPost, "/api2/json/d2d-s3-repositories/edge-s3/scopes", testToken, create)
	r.SetPathValue("name", "edge-s3")
	ScopeCollectionHandler()(w, r)
	env = decode(t, w, http.StatusCreated)
	var created struct {
		scopeView
		SecretKey string `json:"secret_key"`
	}
	if err := json.Unmarshal(env.Data, &created); err != nil || created.SecretKey == "" || created.Bucket != "db-orders" {
		t.Fatalf("created = %s (%v)", env.Data, err)
	}
	if strings.Contains(w.Body.String(), `"presign`) {
		t.Fatal("scope response leaks repository secrets")
	}

	r, w = jsonRequest(t, http.MethodPost, "/api2/json/d2d-s3-repositories/edge-s3/scopes", testToken, create)
	r.SetPathValue("name", "edge-s3")
	ScopeCollectionHandler()(w, r)
	env = decode(t, w, http.StatusOK)
	var existing scopeView
	if err := json.Unmarshal(env.Data, &existing); err != nil || strings.Contains(w.Body.String(), "secret_key") || existing.AccessKey != created.AccessKey {
		t.Fatalf("idempotent create = %s (%v)", w.Body.String(), err)
	}

	r, w = jsonRequest(t, http.MethodPost, "/api2/json/d2d-s3-repositories/edge-s3/scopes", testToken, strings.Replace(create, `"prod"`, `"dev"`, 1))
	r.SetPathValue("name", "edge-s3")
	ScopeCollectionHandler()(w, r)
	decode(t, w, http.StatusForbidden)

	for _, bad := range []string{`{"database":"Bad","environment":"prod"}`, `{"database":"orders","environment":"prod","datastore":"backup"}`, `{"database":"orders","environment":"prod","extra":1}`, `{"database":"newdb","environment":"dev"}`} {
		r, w = jsonRequest(t, http.MethodPost, "/api2/json/d2d-s3-repositories/edge-s3/scopes", "", bad)
		r.SetPathValue("name", "edge-s3")
		ScopeCollectionHandler()(w, r)
		decode(t, w, http.StatusBadRequest)
	}
	r, w = jsonRequest(t, http.MethodPost, "/api2/json/d2d-s3-repositories/missing/scopes", "", create)
	r.SetPathValue("name", "missing")
	ScopeCollectionHandler()(w, r)
	decode(t, w, http.StatusNotFound)

	if _, _, _, err := s3repo.CreateScope(t.Context(), "edge-s3", s3repo.ScopeRequest{Database: "billing", Environment: "staging"}, "localhost"); err != nil {
		t.Fatal(err)
	}
	r, w = jsonRequest(t, http.MethodGet, "/api2/json/d2d-s3-repositories/edge-s3/scopes", testToken, "")
	r.SetPathValue("name", "edge-s3")
	ScopeCollectionHandler()(w, r)
	env = decode(t, w, http.StatusOK)
	var listed []scopeView
	if err := json.Unmarshal(env.Data, &listed); err != nil || len(listed) != 2 {
		t.Fatalf("token list = %s (%v)", env.Data, err)
	}
	r, w = jsonRequest(t, http.MethodGet, "/api2/json/d2d-s3-repositories/edge-s3/scopes", testToken, "")
	r.SetPathValue("name", "edge-s3")
	if _, err := s3repo.UpsertProvisioner(t.Context(), "edge-s3", s3repo.Provisioner{AuthID: testToken, Environments: []string{"prod"}}, "test"); err != nil {
		t.Fatal(err)
	}
	ScopeCollectionHandler()(w, r)
	env = decode(t, w, http.StatusOK)
	if err := json.Unmarshal(env.Data, &listed); err != nil || len(listed) != 1 || listed[0].Database != "orders" {
		t.Fatalf("token list filtered to prod = %s (%v)", env.Data, err)
	}
	r, w = jsonRequest(t, http.MethodGet, "/api2/json/d2d-s3-repositories/edge-s3/scopes", "", "")
	r.SetPathValue("name", "edge-s3")
	ScopeCollectionHandler()(w, r)
	env = decode(t, w, http.StatusOK)
	if err := json.Unmarshal(env.Data, &listed); err != nil || len(listed) != 2 {
		t.Fatalf("localhost list = %s (%v)", env.Data, err)
	}

	r, w = jsonRequest(t, http.MethodGet, "/api2/json/d2d-s3-repositories/edge-s3/scopes/billing", testToken, "")
	r.SetPathValue("name", "edge-s3")
	r.SetPathValue("database", "billing")
	ScopeHandler()(w, r)
	decode(t, w, http.StatusForbidden)
	r, w = jsonRequest(t, http.MethodDelete, "/api2/json/d2d-s3-repositories/edge-s3/scopes/billing", testToken, "")
	r.SetPathValue("name", "edge-s3")
	r.SetPathValue("database", "billing")
	ScopeHandler()(w, r)
	decode(t, w, http.StatusForbidden)
	r, w = jsonRequest(t, http.MethodGet, "/api2/json/d2d-s3-repositories/edge-s3/scopes/missing", "", "")
	r.SetPathValue("name", "edge-s3")
	r.SetPathValue("database", "missing")
	ScopeHandler()(w, r)
	decode(t, w, http.StatusNotFound)

	r, w = jsonRequest(t, http.MethodPost, "/api2/json/d2d-s3-repositories/edge-s3/scopes/orders/rotate", testToken, `{"grace_seconds":60}`)
	r.SetPathValue("name", "edge-s3")
	r.SetPathValue("database", "orders")
	ScopeRotateHandler()(w, r)
	env = decode(t, w, http.StatusOK)
	var rotated struct {
		scopeView
		SecretKey string `json:"secret_key"`
	}
	if err := json.Unmarshal(env.Data, &rotated); err != nil || rotated.SecretKey == "" || rotated.Previous == nil || rotated.Previous.AccessKey != created.AccessKey {
		t.Fatalf("rotated = %s (%v)", env.Data, err)
	}
	if time.Until(time.Unix(rotated.Previous.RetireAt, 0)) > time.Minute {
		t.Fatalf("previous key retires at %s, want about a minute", time.Unix(rotated.Previous.RetireAt, 0))
	}
	for _, grace := range []string{`{"grace_seconds":-1}`, `{"grace_seconds":99999999}`} {
		r, w = jsonRequest(t, http.MethodPost, "/api2/json/d2d-s3-repositories/edge-s3/scopes/orders/rotate", testToken, grace)
		r.SetPathValue("name", "edge-s3")
		r.SetPathValue("database", "orders")
		ScopeRotateHandler()(w, r)
		decode(t, w, http.StatusBadRequest)
	}

	r, w = jsonRequest(t, http.MethodPost, "/api2/json/d2d-s3-repositories/edge-s3/scopes/orders/restore-url", testToken, `{"key":"../etc/passwd"}`)
	r.SetPathValue("name", "edge-s3")
	r.SetPathValue("database", "orders")
	ScopeRestoreURLHandler()(w, r)
	decode(t, w, http.StatusBadRequest)
	r, w = jsonRequest(t, http.MethodPost, "/api2/json/d2d-s3-repositories/edge-s3/scopes/orders/restore-url", testToken, `{"key":"dumps/a.sql.gz","expires_seconds":7200}`)
	r.SetPathValue("name", "edge-s3")
	r.SetPathValue("database", "orders")
	ScopeRestoreURLHandler()(w, r)
	decode(t, w, http.StatusBadRequest)
	r, w = jsonRequest(t, http.MethodPost, "/api2/json/d2d-s3-repositories/edge-s3/scopes/missing/restore-url", "", `{"key":"dumps/a.sql.gz"}`)
	r.SetPathValue("name", "edge-s3")
	r.SetPathValue("database", "missing")
	ScopeRestoreURLHandler()(w, r)
	decode(t, w, http.StatusNotFound)

	r, w = jsonRequest(t, http.MethodDelete, "/api2/json/d2d-s3-repositories/edge-s3/provisioners/"+testToken, "user", "")
	r.SetPathValue("name", "edge-s3")
	r.SetPathValue("auth_id", testToken)
	ProvisionerHandler()(w, r)
	decode(t, w, http.StatusOK)
	r, w = jsonRequest(t, http.MethodDelete, "/api2/json/d2d-s3-repositories/edge-s3/scopes/orders", testToken, "")
	r.SetPathValue("name", "edge-s3")
	r.SetPathValue("database", "orders")
	ScopeHandler()(w, r)
	decode(t, w, http.StatusForbidden)
	r, w = jsonRequest(t, http.MethodDelete, "/api2/json/d2d-s3-repositories/edge-s3/scopes/orders", "", "")
	r.SetPathValue("name", "edge-s3")
	r.SetPathValue("database", "orders")
	ScopeHandler()(w, r)
	decode(t, w, http.StatusOK)
	if _, err := s3repo.GetScope("edge-s3", "orders"); err == nil {
		t.Fatal("scope survived revoke")
	}
}

func TestProvisionerHandlersRejectBadInput(t *testing.T) {
	createRepository(t)
	r, w := jsonRequest(t, http.MethodPost, "/api2/extjs/config/d2d-s3-repositories/edge-s3/provisioners", "user", `{"auth_id":"a b","environments":""}`)
	r.SetPathValue("name", "edge-s3")
	ProvisionerCollectionHandler()(w, r)
	decode(t, w, http.StatusBadRequest)
	r, w = jsonRequest(t, http.MethodPost, "/api2/extjs/config/d2d-s3-repositories/edge-s3/provisioners", "user", `{"auth_id":"console@pam!t","environments":"Prod"}`)
	r.SetPathValue("name", "edge-s3")
	ProvisionerCollectionHandler()(w, r)
	decode(t, w, http.StatusBadRequest)
	r, w = request(http.MethodPost, "/api2/extjs/config/d2d-s3-repositories/edge-s3/provisioners", map[string][]string{"auth_id": {"console@pam!t"}, "environments": {"prod\ndev"}})
	r.SetPathValue("name", "edge-s3")
	ProvisionerCollectionHandler()(w, r)
	env := decode(t, w, http.StatusOK)
	var provisioners []s3repo.Provisioner
	if err := json.Unmarshal(env.Data, &provisioners); err != nil || len(provisioners) != 1 || strings.Join(provisioners[0].Environments, ",") != "dev,prod" {
		t.Fatalf("form upsert = %s (%v)", env.Data, err)
	}
	r, w = jsonRequest(t, http.MethodGet, "/api2/extjs/config/d2d-s3-repositories/edge-s3/provisioners", "user", "")
	r.SetPathValue("name", "edge-s3")
	ProvisionerCollectionHandler()(w, r)
	decode(t, w, http.StatusOK)
	r, w = jsonRequest(t, http.MethodGet, "/api2/extjs/config/d2d-s3-repositories/missing/provisioners", "user", "")
	r.SetPathValue("name", "missing")
	ProvisionerCollectionHandler()(w, r)
	decode(t, w, http.StatusNotFound)
}

func TestEnvironmentHandlers(t *testing.T) {
	createRepository(t)
	r, w := jsonRequest(t, http.MethodGet, "/api2/extjs/config/d2d-s3-repositories/edge-s3/environments", "user", "")
	r.SetPathValue("name", "edge-s3")
	EnvironmentCollectionHandler()(w, r)
	env := decode(t, w, http.StatusOK)
	var environments []s3repo.Environment
	if err := json.Unmarshal(env.Data, &environments); err != nil || len(environments) != 2 {
		t.Fatalf("environments = %s (%v)", env.Data, err)
	}
	r, w = jsonRequest(t, http.MethodPut, "/api2/extjs/config/d2d-s3-repositories/edge-s3/environments", "user", `[{"name":"prod","datastore":"phoenix","namespace":"dbs"},{"name":"prod"}]`)
	r.SetPathValue("name", "edge-s3")
	EnvironmentCollectionHandler()(w, r)
	decode(t, w, http.StatusBadRequest)
	r, w = jsonRequest(t, http.MethodPut, "/api2/extjs/config/d2d-s3-repositories/edge-s3/environments", "user", `[{"name":"prod","datastore":"phoenix","namespace":"dbs","backup_type":"ct"}]`)
	r.SetPathValue("name", "edge-s3")
	EnvironmentCollectionHandler()(w, r)
	env = decode(t, w, http.StatusOK)
	if err := json.Unmarshal(env.Data, &environments); err != nil || len(environments) != 1 || environments[0].Namespace != "dbs" {
		t.Fatalf("put environments = %s (%v)", env.Data, err)
	}
	if _, _, _, err := s3repo.CreateScope(t.Context(), "edge-s3", s3repo.ScopeRequest{Database: "orders", Environment: "prod"}, "localhost"); err != nil {
		t.Fatal(err)
	}
	stored, _, _ := s3repo.Load("edge-s3")
	for _, b := range stored.Config.Buckets {
		if b.Name == "db-orders" && (b.Datastore != "phoenix" || b.Namespace != "dbs" || b.BackupType != "ct") {
			t.Fatalf("scope bucket = %+v, want the environment's storage", b)
		}
	}
	r, w = jsonRequest(t, http.MethodGet, "/api2/extjs/config/d2d-s3-repositories/missing/environments", "user", "")
	r.SetPathValue("name", "missing")
	EnvironmentCollectionHandler()(w, r)
	decode(t, w, http.StatusNotFound)
}

func TestRepositoryPutPreservesProvisioningState(t *testing.T) {
	createRepository(t)
	if _, _, _, err := s3repo.CreateScope(t.Context(), "edge-s3", s3repo.ScopeRequest{Database: "orders", Environment: "prod"}, "localhost"); err != nil {
		t.Fatal(err)
	}
	if _, err := s3repo.UpsertProvisioner(t.Context(), "edge-s3", s3repo.Provisioner{AuthID: "console@pam!t"}, "test"); err != nil {
		t.Fatal(err)
	}
	r, w := singleRequest(http.MethodGet, "edge-s3", nil)
	SingleHandler()(w, r)
	var current struct {
		Data repositoryView `json:"data"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &current); err != nil {
		t.Fatal(err)
	}
	if len(current.Data.Config.Buckets) != 2 {
		t.Fatalf("view buckets = %+v", current.Data.Config.Buckets)
	}
	redacted, _ := json.Marshal(current.Data.Config)
	r, w = singleRequest(http.MethodPut, "edge-s3", url.Values{"listen-addr": {"127.0.0.1:0"}, "public-url": {"https://phoenix-pbs.sgl.com:6443/"}, "config": {string(redacted)}})
	SingleHandler()(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("put status = %d body=%s", w.Code, w.Body.String())
	}
	stored, _, _ := s3repo.Load("edge-s3")
	if len(stored.Scopes) != 1 || len(stored.Environments) != 2 || len(stored.Provisioners) != 1 {
		t.Fatalf("put dropped provisioning state: %+v", stored)
	}
	if stored.PublicURL != "https://phoenix-pbs.sgl.com:6443" || len(stored.Config.Credentials) != 2 {
		t.Fatalf("put public_url = %q or credentials changed: %+v", stored.PublicURL, stored.Config.Credentials)
	}
	for _, credential := range stored.Config.Credentials {
		if credential.SecretKey == "" {
			t.Fatalf("put lost the secret of %s", credential.AccessKey)
		}
	}
	var view struct {
		Data repositoryView `json:"data"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &view); err != nil || view.Data.PublicURL != "https://phoenix-pbs.sgl.com:6443" || len(view.Data.Environments) != 2 {
		t.Fatalf("view = %+v (%v)", view.Data, err)
	}
	broken := strings.ReplaceAll(string(redacted), `"name":"ops"`, `"name":"other"`)
	r, w = singleRequest(http.MethodPut, "edge-s3", url.Values{"listen-addr": {"127.0.0.1:0"}, "config": {broken}})
	SingleHandler()(w, r)
	if w.Code != http.StatusBadRequest && w.Code != http.StatusInternalServerError {
		t.Fatalf("put that orphans a scope status = %d body=%s", w.Code, w.Body.String())
	}
	stored, _, _ = s3repo.Load("edge-s3")
	if len(stored.Scopes) != 1 {
		t.Fatal("rejected put changed persisted state")
	}
}

func TestScopeHandlerHeadersMatchWebPackage(t *testing.T) {
	if tokenAuthIDHeader != "X-PBS-Authenticated-Token" || tokenUserHeader != "X-PBS-Authenticated-User" {
		t.Fatal("provisioning header names drifted from web.ProvisionerOnly")
	}
}

func TestProvisionerHandlerRejectsInvalidRepositoryName(t *testing.T) {
	createRepository(t)
	r, w := jsonRequest(t, http.MethodPost, "/api2/extjs/config/d2d-s3-repositories/Bad_Name/provisioners", "user", `{"auth_id":"`+testToken+`","environments":"prod"}`)
	r.SetPathValue("name", "Bad_Name")
	ProvisionerCollectionHandler()(w, r)
	decode(t, w, http.StatusBadRequest)
}
