//go:build linux

package web

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/proxmox/pbsapi"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/v1api"
)

func TestParsePBSAPIToken(t *testing.T) {
	tests := []struct {
		header string
		want   PBSAPIToken
		ok     bool
	}{
		{header: "PBSAPIToken=console@pam!provision=abc:secret", want: PBSAPIToken{AuthID: "console@pam!provision=abc", Secret: "secret"}, ok: true},
		{header: "PBSAPIToken console@pam!t:s", want: PBSAPIToken{AuthID: "console@pam!t", Secret: "s"}, ok: true},
		{header: "PBSAPIToken=with:colon:in:secret", want: PBSAPIToken{AuthID: "with", Secret: "colon:in:secret"}, ok: true},
		{header: "PBSAPIToken=nosecret"},
		{header: "PBSAPIToken=:secret"},
		{header: "PBSAPIToken=id:"},
		{header: "PBSAPIToken=id:bad secret"},
		{header: "Bearer console@pam!t:s"},
		{header: ""},
	}
	for _, test := range tests {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
		request.Header.Set("Authorization", test.header)
		got, ok := parsePBSAPIToken(request)
		if ok != test.ok || got != test.want {
			t.Errorf("parsePBSAPIToken(%q) = %+v, %v; want %+v, %v", test.header, got, ok, test.want, test.ok)
		}
	}
}

func TestProvisionerOnly(t *testing.T) {
	var calls atomic.Int32
	restore := setPBSAPITokenVerifier(func(_ context.Context, token PBSAPIToken) error {
		calls.Add(1)
		switch token.Secret {
		case "good":
			return nil
		case "down":
			return &PBSUnavailable{Err: errors.New("connection refused")}
		default:
			return errors.New("pbs rejected the token")
		}
	})
	defer restore()

	var seen http.Header
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = r.Header.Clone()
		w.WriteHeader(http.StatusNoContent)
	})
	handler := ProvisionerOnly(nil, next)

	tests := []struct {
		name       string
		remoteAddr string
		header     string
		want       int
		wantToken  string
	}{
		{name: "valid token", remoteAddr: "192.0.2.1:1000", header: "PBSAPIToken=console@pam!t=1:good", want: http.StatusNoContent, wantToken: "console@pam!t=1"},
		{name: "rejected token", remoteAddr: "192.0.2.1:1000", header: "PBSAPIToken=console@pam!t=1:bad", want: http.StatusUnauthorized},
		{name: "malformed token", remoteAddr: "192.0.2.1:1000", header: "PBSAPIToken=nocolon", want: http.StatusUnauthorized},
		{name: "no credentials", remoteAddr: "192.0.2.1:1000", want: http.StatusUnauthorized},
		{name: "localhost without credentials", remoteAddr: "127.0.0.1:1000", want: http.StatusNoContent},
		{name: "other scheme", remoteAddr: "192.0.2.1:1000", header: "Bearer abc", want: http.StatusUnauthorized},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
			request.RemoteAddr = test.remoteAddr
			request.Header.Set("Authorization", test.header)
			request.Header.Set(TokenAuthIDHeader, "spoofed")
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)
			if recorder.Code != test.want {
				t.Fatalf("status = %d, want %d", recorder.Code, test.want)
			}
			if recorder.Code == http.StatusNoContent && seen.Get(TokenAuthIDHeader) != test.wantToken {
				t.Fatalf("downstream token header = %q, want %q", seen.Get(TokenAuthIDHeader), test.wantToken)
			}
		})
	}

	down := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	down.RemoteAddr = "192.0.2.1:1000"
	down.Header.Set("Authorization", "PBSAPIToken=console@pam!t=1:down")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, down)
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status with PBS down = %d, want 503", recorder.Code)
	}

	before := calls.Load()
	for range 3 {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
		request.RemoteAddr = "192.0.2.1:1000"
		request.Header.Set("Authorization", "PBSAPIToken=console@pam!t=1:good")
		handler.ServeHTTP(httptest.NewRecorder(), request)
	}
	if got := calls.Load() - before; got != 0 {
		t.Fatalf("verifier called %d times for a cached token, want 0", got)
	}
	for range 2 {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
		request.RemoteAddr = "192.0.2.1:1000"
		request.Header.Set("Authorization", "PBSAPIToken=console@pam!t=1:bad")
		handler.ServeHTTP(httptest.NewRecorder(), request)
	}
	if got := calls.Load() - before; got != 2 {
		t.Fatalf("verifier called %d times for rejected tokens, want 2 (failures must not be cached)", got)
	}
}

func TestVerifyPBSAPITokenWith(t *testing.T) {
	tests := []struct {
		name        string
		status      int
		unavailable bool
		wantOK      bool
	}{
		{name: "accepted", status: http.StatusOK, wantOK: true},
		{name: "rejected", status: http.StatusUnauthorized},
		{name: "forbidden", status: http.StatusForbidden},
		{name: "server error", status: http.StatusInternalServerError, unavailable: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var forwarded string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				forwarded = r.Header.Get("Authorization")
				if r.URL.Path != "/api2/json/access/permissions" {
					t.Errorf("path = %s", r.URL.Path)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(test.status)
				_, _ = w.Write([]byte(`{"data":{}}`))
			}))
			defer server.Close()
			err := verifyPBSAPITokenWith(t.Context(), pbsapi.New(server.URL, nil), PBSAPIToken{AuthID: "console@pam!t=1", Secret: "s"})
			if forwarded != "PBSAPIToken=console@pam!t=1:s" {
				t.Errorf("forwarded header = %q", forwarded)
			}
			if test.wantOK && err != nil {
				t.Fatalf("err = %v, want nil", err)
			}
			var unavailable *PBSUnavailable
			if errors.As(err, &unavailable) != test.unavailable {
				t.Fatalf("err = %v, unavailable = %v", err, !test.unavailable)
			}
			if !test.wantOK && !test.unavailable && (err == nil || strings.Contains(err.Error(), "unavailable")) {
				t.Fatalf("err = %v, want a plain rejection", err)
			}
		})
	}
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
	var unavailable *PBSUnavailable
	if err := verifyPBSAPITokenWith(t.Context(), pbsapi.New(closed.URL, nil), PBSAPIToken{AuthID: "a", Secret: "b"}); !errors.As(err, &unavailable) {
		t.Fatalf("err with PBS unreachable = %v, want PBSUnavailable", err)
	}
}

// signTicket installs an ed25519 PBS auth key and returns a ticket signer for any user plus a cookie signed by a foreign key.
func signTicket(t *testing.T) (sign func(user string) string, tampered string) {
	t.Helper()
	_, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	_, other, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pbsAuthMu.Lock()
	previousAuth := cachedPBSAuth
	cachedPBSAuth = &PBSAuth{privateKey: private, keyType: "ed25519"}
	pbsAuthMu.Unlock()
	t.Cleanup(func() {
		pbsAuthMu.Lock()
		cachedPBSAuth = previousAuth
		pbsAuthMu.Unlock()
	})
	left := func(user string) string { return user + ":Root:User:4102444800" }
	sign = func(user string) string {
		return "PBSAuthCookie=" + left(user) + "::" + base64.RawURLEncoding.EncodeToString(ed25519.Sign(private, []byte(left(user))))
	}
	tampered = "PBSAuthCookie=" + left("root@pam") + "::" + base64.RawURLEncoding.EncodeToString(ed25519.Sign(other, []byte(left("root@pam"))))
	return sign, tampered
}

func TestVerifyTicketAdminWith(t *testing.T) {
	tests := []struct {
		name        string
		status      int
		body        string
		wantOK      bool
		unavailable bool
	}{
		{name: "holds Permissions.Modify on /access", status: http.StatusOK, body: `{"data":{"/":{"Permissions.Modify":true},"/access":{"Permissions.Modify":false,"Sys.Audit":true}}}`, wantOK: true},
		{name: "ordinary user sees only own audit", status: http.StatusOK, body: `{"data":{"/access":{"Sys.Audit":false}}}`},
		{name: "no privileges at all", status: http.StatusOK, body: `{"data":{}}`},
		{name: "privilege only at root without propagation", status: http.StatusOK, body: `{"data":{"/":{"Permissions.Modify":false}}}`},
		{name: "rejected ticket", status: http.StatusUnauthorized},
		{name: "server error", status: http.StatusInternalServerError, unavailable: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var forwarded, query string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				forwarded, query = r.Header.Get("Cookie"), r.URL.Path+"?"+r.URL.RawQuery
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(test.status)
				_, _ = w.Write([]byte(test.body))
			}))
			defer server.Close()
			err := verifyTicketAdminWith(t.Context(), pbsapi.New(server.URL, nil), "PBSAuthCookie=abc")
			if forwarded != "PBSAuthCookie=abc" || query != "/api2/json/access/permissions?path=%2Faccess" {
				t.Errorf("forwarded cookie %q query %q", forwarded, query)
			}
			if test.wantOK && err != nil {
				t.Fatalf("err = %v, want nil", err)
			}
			var unavailable *PBSUnavailable
			if errors.As(err, &unavailable) != test.unavailable {
				t.Fatalf("err = %v, unavailable = %v", err, !test.unavailable)
			}
			if !test.wantOK && !test.unavailable && (err == nil || strings.Contains(err.Error(), "unavailable")) {
				t.Fatalf("err = %v, want a plain rejection", err)
			}
		})
	}
}

func TestAdminGate(t *testing.T) {
	sign, tampered := signTicket(t)
	valid, auditor, down := sign("root@pam"), sign("auditor@pam"), sign("down@pam")
	var probes atomic.Int32
	restoreProbe := setTicketAdminProbe(func(_ context.Context, cookie string) error {
		probes.Add(1)
		switch {
		case strings.HasPrefix(cookie, "PBSAuthCookie=auditor@pam"):
			return errors.New("pbs rejected the credential")
		case strings.HasPrefix(cookie, "PBSAuthCookie=down@pam"):
			return &PBSUnavailable{Err: errors.New("connection refused")}
		}
		return nil
	})
	defer restoreProbe()
	restoreToken := setPBSAPITokenVerifier(func(context.Context, PBSAPIToken) error { return nil })
	defer restoreToken()

	var seen http.Header
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = r.Header.Clone()
		w.WriteHeader(http.StatusNoContent)
	})

	tests := []struct {
		name       string
		handler    http.HandlerFunc
		remoteAddr string
		cookie     string
		token      bool
		want       int
		wantUser   string
	}{
		{name: "admin ticket", handler: ProvisionerOnly(nil, next), remoteAddr: "192.0.2.1:1", cookie: valid, want: http.StatusNoContent, wantUser: "root@pam"},
		{name: "admin ticket on AdminOnly", handler: AdminOnly(nil, next), remoteAddr: "192.0.2.1:1", cookie: valid, want: http.StatusNoContent, wantUser: "root@pam"},
		{name: "non-admin ticket", handler: ProvisionerOnly(nil, next), remoteAddr: "192.0.2.1:1", cookie: auditor, want: http.StatusForbidden},
		{name: "non-admin ticket on AdminOnly", handler: AdminOnly(nil, next), remoteAddr: "192.0.2.1:1", cookie: auditor, want: http.StatusForbidden},
		{name: "tampered ticket", handler: ProvisionerOnly(nil, next), remoteAddr: "192.0.2.1:1", cookie: tampered, want: http.StatusUnauthorized},
		{name: "pbs down", handler: ProvisionerOnly(nil, next), remoteAddr: "192.0.2.1:1", cookie: down, want: http.StatusServiceUnavailable},
		{name: "no credentials", handler: ProvisionerOnly(nil, next), remoteAddr: "192.0.2.1:1", want: http.StatusUnauthorized},
		{name: "localhost", handler: AdminOnly(nil, next), remoteAddr: "127.0.0.1:1", want: http.StatusNoContent},
		{name: "api token on AdminOnly", handler: AdminOnly(nil, next), remoteAddr: "192.0.2.1:1", token: true, want: http.StatusForbidden},
		{name: "api token on ProvisionerOnly", handler: ProvisionerOnly(nil, next), remoteAddr: "192.0.2.1:1", token: true, want: http.StatusNoContent},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
			request.RemoteAddr = test.remoteAddr
			if test.cookie != "" {
				request.Header.Set("Cookie", test.cookie)
			}
			if test.token {
				request.Header.Set("Authorization", "PBSAPIToken=console@pam!t:good")
			}
			recorder := httptest.NewRecorder()
			seen = nil
			test.handler(recorder, request)
			if recorder.Code != test.want {
				t.Fatalf("status = %d, want %d", recorder.Code, test.want)
			}
			if seen.Get(TokenUserHeader) != test.wantUser {
				t.Fatalf("user header = %q, want %q", seen.Get(TokenUserHeader), test.wantUser)
			}
		})
	}
	before := probes.Load()
	for _, handler := range []http.HandlerFunc{ProvisionerOnly(nil, next), AdminOnly(nil, next)} {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
		request.RemoteAddr = "192.0.2.1:1"
		request.Header.Set("Cookie", valid)
		handler(httptest.NewRecorder(), request)
	}
	if got := probes.Load() - before; got != 0 {
		t.Fatalf("admin probe ran %d times for a cached ticket, want 0", got)
	}
}

func TestExternalAPIAuth(t *testing.T) {
	sign, _ := signTicket(t)
	validCookie, auditorCookie := sign("root@pam"), sign("auditor@pam")
	restoreProbe := setTicketAdminProbe(func(_ context.Context, cookie string) error {
		if strings.HasPrefix(cookie, "PBSAuthCookie=auditor@pam") {
			return errors.New("pbs rejected the credential")
		}
		return nil
	})
	defer restoreProbe()

	var permCalls atomic.Int32
	restorePerm := setPBSAPITokenPermissionsVerifier(func(_ context.Context, token PBSAPIToken) (map[string]map[string]bool, error) {
		permCalls.Add(1)
		switch token.Secret {
		case "admin":
			return map[string]map[string]bool{
				"/access": {"Permissions.Modify": false},
			}, nil
		case "backup-store1":
			return map[string]map[string]bool{
				"/datastore/store1": {"Datastore.Backup": false},
			}, nil
		case "noperm":
			return map[string]map[string]bool{}, nil
		case "down":
			return nil, &PBSUnavailable{Err: errors.New("connection refused")}
		default:
			return nil, errors.New("pbs rejected the token")
		}
	})
	defer restorePerm()

	var gotCaller v1api.Caller
	var gotHeader string
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, ok := v1api.CallerFromContext(r.Context())
		if !ok {
			t.Fatal("missing caller in context")
		}
		gotCaller = c
		gotHeader = r.Header.Get(TokenAuthIDHeader)
		w.WriteHeader(http.StatusNoContent)
	})

	handler := ExternalAPIAuth(nil, next)

	tests := []struct {
		name       string
		remoteAddr string
		auth       string
		cookie     string
		want       int
		wantAdmin  bool
		wantID     string
	}{
		{name: "admin token", remoteAddr: "192.0.2.1:1000", auth: "PBSAPIToken=root@pam!ci:admin", want: http.StatusNoContent, wantAdmin: true, wantID: "root@pam!ci"},
		{name: "scoped token", remoteAddr: "192.0.2.1:1000", auth: "PBSAPIToken=bot@pbs!ci:backup-store1", want: http.StatusNoContent, wantAdmin: false, wantID: "bot@pbs!ci"},
		{name: "zero perm token", remoteAddr: "192.0.2.1:1000", auth: "PBSAPIToken=bot@pbs!none:noperm", want: http.StatusForbidden},
		{name: "invalid token", remoteAddr: "192.0.2.1:1000", auth: "PBSAPIToken=bot@pbs!bad:bad", want: http.StatusUnauthorized},
		{name: "pbs unavailable", remoteAddr: "192.0.2.1:1000", auth: "PBSAPIToken=bot@pbs!down:down", want: http.StatusServiceUnavailable},
		{name: "localhost", remoteAddr: "127.0.0.1:1000", want: http.StatusNoContent, wantAdmin: true, wantID: "localhost"},
		{name: "admin ticket", remoteAddr: "192.0.2.1:1000", cookie: validCookie, want: http.StatusNoContent, wantAdmin: true, wantID: "ticket:root@pam"},
		{name: "non-admin ticket", remoteAddr: "192.0.2.1:1000", cookie: auditorCookie, want: http.StatusForbidden},
		{name: "unauthenticated", remoteAddr: "192.0.2.1:1000", want: http.StatusUnauthorized},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/backups", nil)
			req.RemoteAddr = tc.remoteAddr
			if tc.auth != "" {
				req.Header.Set("Authorization", tc.auth)
			}
			if tc.cookie != "" {
				req.Header.Set("Cookie", tc.cookie)
			}
			req.Header.Set(TokenAuthIDHeader, "spoofed")
			req.Header.Set(TokenUserHeader, "spoofed")

			rec := httptest.NewRecorder()
			gotCaller = v1api.Caller{}
			gotHeader = ""
			handler(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d (%s)", rec.Code, tc.want, rec.Body.String())
			}
			if tc.want == http.StatusNoContent {
				if gotCaller.IsAdmin() != tc.wantAdmin || gotCaller.Identity != tc.wantID {
					t.Fatalf("caller = %+v, want admin=%v id=%q", gotCaller, tc.wantAdmin, tc.wantID)
				}
				if tc.auth != "" && gotHeader != tc.wantID {
					t.Fatalf("TokenAuthIDHeader = %q, want %q", gotHeader, tc.wantID)
				}
				if tc.auth == "" && gotHeader != "" {
					t.Fatalf("spoofed TokenAuthIDHeader not cleared: %q", gotHeader)
				}
			}
		})
	}

	// Cached token should not re-query PBS.
	before := permCalls.Load()
	for range 3 {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/backups", nil)
		req.RemoteAddr = "192.0.2.1:1000"
		req.Header.Set("Authorization", "PBSAPIToken=bot@pbs!ci:backup-store1")
		handler(httptest.NewRecorder(), req)
	}
	if got := permCalls.Load() - before; got != 0 {
		t.Fatalf("verifier called %d times for cached token, want 0", got)
	}
	if !gotCaller.CanTriggerBackup("store1") || gotCaller.CanTriggerBackup("store2") || gotCaller.CanTriggerRestore("store1") {
		t.Fatalf("unexpected scoped permissions on %+v", gotCaller)
	}
}
