//go:build linux

package web

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/proxmox/pbsapi"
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
		request := httptest.NewRequest(http.MethodGet, "/", nil)
		request.Header.Set("Authorization", test.header)
		got, ok := parsePBSAPIToken(request)
		if ok != test.ok || got != test.want {
			t.Errorf("parsePBSAPIToken(%q) = %+v, %v; want %+v, %v", test.header, got, ok, test.want, test.ok)
		}
	}
}

func TestProvisionerOnly(t *testing.T) {
	var calls atomic.Int32
	restore := SetPBSAPITokenVerifier(func(_ context.Context, token PBSAPIToken) error {
		calls.Add(1)
		switch token.Secret {
		case "good":
			return nil
		case "down":
			return &TokenVerifierUnavailable{Err: errors.New("connection refused")}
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
			request := httptest.NewRequest(http.MethodGet, "/", nil)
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

	down := httptest.NewRequest(http.MethodGet, "/", nil)
	down.RemoteAddr = "192.0.2.1:1000"
	down.Header.Set("Authorization", "PBSAPIToken=console@pam!t=1:down")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, down)
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status with PBS down = %d, want 503", recorder.Code)
	}

	before := calls.Load()
	for range 3 {
		request := httptest.NewRequest(http.MethodGet, "/", nil)
		request.RemoteAddr = "192.0.2.1:1000"
		request.Header.Set("Authorization", "PBSAPIToken=console@pam!t=1:good")
		handler.ServeHTTP(httptest.NewRecorder(), request)
	}
	if got := calls.Load() - before; got != 0 {
		t.Fatalf("verifier called %d times for a cached token, want 0", got)
	}
	for range 2 {
		request := httptest.NewRequest(http.MethodGet, "/", nil)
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
				if r.URL.Path != "/access/permissions" {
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
			var unavailable *TokenVerifierUnavailable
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
	var unavailable *TokenVerifierUnavailable
	if err := verifyPBSAPITokenWith(t.Context(), pbsapi.New(closed.URL, nil), PBSAPIToken{AuthID: "a", Secret: "b"}); !errors.As(err, &unavailable) {
		t.Fatalf("err with PBS unreachable = %v, want TokenVerifierUnavailable", err)
	}
}
