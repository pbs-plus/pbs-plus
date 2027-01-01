//go:build linux

package targetapi

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	ctls "crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/crypto"
	"github.com/pbs-plus/pbs-plus/internal/mtls"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
)

func testAgentCert(t *testing.T, cn string) (string, *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	tpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})), cert
}

func TestSelectPrevAuth(t *testing.T) {
	currentValue, current := testAgentCert(t, "agent-1")
	prevValue, prev := testAgentCert(t, "agent-1")

	cases := []struct {
		name     string
		peer     *x509.Certificate
		prevAuth string
		want     string
	}{
		{"peer is current cert", current, prevValue, currentValue},
		{"peer is prev cert", prev, prevValue, prevValue},
		{"no peer", nil, prevValue, currentValue},
		{"no prev auth", current, "", currentValue},
		{"unparsable prev auth", prev, "not base64!", currentValue},
		{"prev auth not a certificate", prev, base64.StdEncoding.EncodeToString([]byte("garbage")), currentValue},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := selectPrevAuth(tc.peer, currentValue, tc.prevAuth); got != tc.want {
				t.Fatalf("selectPrevAuth() = %q, want %q", got, tc.want)
			}
		})
	}
}

func signTestLeaf(t *testing.T, caPEM, caKeyPEM []byte, cn string) (string, *x509.Certificate) {
	t.Helper()
	csrPEM, _, err := mtls.GenerateCSR(cn, 2048)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := mtls.SignCSR(caPEM, caKeyPEM, csrPEM, 30, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
	if err != nil {
		t.Fatal(err)
	}
	return parseAuth(t, base64.StdEncoding.EncodeToString(signed))
}

func parseAuth(t *testing.T, value string) (string, *x509.Certificate) {
	t.Helper()
	cert, err := coredb.ParseAgentAuthCert(value)
	if err != nil {
		t.Fatal(err)
	}
	return value, cert
}

func TestAgentRenewHandlerKeepsPrevAuthUntilReceived(t *testing.T) {
	dir := t.TempDir()
	crypto.SetSealKeyPath(filepath.Join(dir, "seal.key"))
	db, err := coredb.Initialize(t.Context(), filepath.Join(dir, "renew.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})

	caCertPath, caKeyPath, err := mtls.EnsureLocalCA(filepath.Join(dir, "ca"), "PBS Test", "PBS Test CA", 2048, 365)
	if err != nil {
		t.Fatal(err)
	}
	caPEM, err := os.ReadFile(caCertPath)
	if err != nil {
		t.Fatal(err)
	}
	caKeyPEM, err := os.ReadFile(caKeyPath)
	if err != nil {
		t.Fatal(err)
	}

	initialAuth, initialCert := signTestLeaf(t, caPEM, caKeyPEM, "agent-1")
	hosts := application.NewAgentHostService(db)
	if err := hosts.CreateAgentHost(nil, coredb.AgentHost{Name: "agent-1", IP: "10.0.0.1", Auth: initialAuth, OperatingSystem: "kubernetes"}); err != nil {
		t.Fatal(err)
	}

	db.TokenManager, err = crypto.NewTokenManager(crypto.TokenConfig{})
	if err != nil {
		t.Fatal(err)
	}
	tokens := application.NewTokenService(db)
	if err := tokens.CreateToken(time.Hour, "test"); err != nil {
		t.Fatal(err)
	}
	all, err := tokens.GetAllTokens()
	if err != nil || len(all) != 1 {
		t.Fatalf("tokens: %v (%d)", err, len(all))
	}

	app := &application.Runtime{
		Target:      application.NewTargetService(db, arpc.NewAgentsManager()),
		AgentHost:   hosts,
		Token:       tokens,
		CertManager: &mtls.CertManager{CACertPEM: caPEM, CAKeyPEM: caKeyPEM},
	}

	post := func(handler func(*application.Runtime) http.HandlerFunc, path string, body BootstrapRequest, peer *x509.Certificate, headers map[string]string) string {
		t.Helper()
		payload, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, bytes.NewReader(payload))
		req.RemoteAddr = "10.0.0.2:51234"
		if peer != nil {
			req.TLS = &ctls.ConnectionState{PeerCertificates: []*x509.Certificate{peer}}
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		handler(app).ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: status %d: %s", path, rec.Code, rec.Body.String())
		}
		var resp struct {
			Cert string `json:"cert"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		if _, err := coredb.ParseAgentAuthCert(resp.Cert); err != nil {
			t.Fatalf("%s: response cert: %v", path, err)
		}
		return resp.Cert
	}

	renew := func(peer *x509.Certificate) string {
		t.Helper()
		csrPEM, _, err := mtls.GenerateCSR("agent-1", 2048)
		if err != nil {
			t.Fatal(err)
		}
		return post(AgentRenewHandler, "/plus/agent/renew", BootstrapRequest{Hostname: "agent-1", CSR: base64.StdEncoding.EncodeToString(csrPEM), OperatingSystem: "kubernetes"}, peer, nil)
	}

	expectAuths := func(step, wantAuth, wantPrev string) {
		t.Helper()
		auth, prev, err := hosts.GetAgentHostAuths("agent-1")
		if err != nil {
			t.Fatal(err)
		}
		if auth != wantAuth || prev != wantPrev {
			t.Fatalf("%s: auths = (%q, %q), want (%q, %q)", step, auth, prev, wantAuth, wantPrev)
		}
		certs, err := db.LoadAgentHostCerts("agent-1")
		want := 1
		if wantPrev != "" {
			want = 2
		}
		if err != nil || len(certs) != want {
			t.Fatalf("%s: trusted certs = %d (%v), want %d", step, len(certs), err, want)
		}
	}

	certB := renew(initialCert)
	expectAuths("first renewal", certB, initialAuth)

	certC := renew(initialCert)
	expectAuths("renewal response lost", certC, initialAuth)

	_, certCParsed := parseAuth(t, certC)
	certD := renew(certCParsed)
	expectAuths("renewal received", certD, certC)

	csrPEM, _, err := mtls.GenerateCSR("agent-1", 2048)
	if err != nil {
		t.Fatal(err)
	}
	_, certDParsed := parseAuth(t, certD)
	certE := post(AgentBootstrapHandler, "/plus/agent/bootstrap", BootstrapRequest{Hostname: "agent-1", CSR: base64.StdEncoding.EncodeToString(csrPEM), OperatingSystem: "kubernetes"}, certDParsed, map[string]string{"Authorization": "Bearer " + all[0].Token})
	expectAuths("after bootstrap", certE, "")
}

func TestAgentHandlersReturn400EnvelopeOnValidationError(t *testing.T) {
	dir := t.TempDir()
	crypto.SetSealKeyPath(filepath.Join(dir, "seal.key"))
	db, err := coredb.Initialize(t.Context(), filepath.Join(dir, "agents-err.db"))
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
	tokens := application.NewTokenService(db)
	if err := tokens.CreateToken(time.Hour, "test"); err != nil {
		t.Fatal(err)
	}
	all, err := tokens.GetAllTokens()
	if err != nil || len(all) != 1 {
		t.Fatalf("tokens: %v (%d)", err, len(all))
	}

	app := &application.Runtime{Token: tokens}
	payload, err := json.Marshal(BootstrapRequest{Hostname: "agent-1", OperatingSystem: "linux", CSR: "not-base64"})
	if err != nil {
		t.Fatal(err)
	}

	bootstrapReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/plus/agent/bootstrap", bytes.NewReader(payload))
	bootstrapReq.Header.Set("Authorization", "Bearer "+all[0].Token)
	bootstrapRec := httptest.NewRecorder()
	AgentBootstrapHandler(app)(bootstrapRec, bootstrapReq)

	if bootstrapRec.Code != http.StatusBadRequest {
		t.Fatalf("bootstrap status = %d, want 400 (body: %s)", bootstrapRec.Code, bootstrapRec.Body.String())
	}
	var bootErr respond.ErrorResponse
	if err := json.Unmarshal(bootstrapRec.Body.Bytes(), &bootErr); err != nil {
		t.Fatalf("bootstrap error JSON: %v", err)
	}
	if bootErr.Success || bootErr.Status != http.StatusBadRequest {
		t.Fatalf("bootstrap envelope = %+v, want success=false status=400", bootErr)
	}

	renewReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/plus/agent/renew", bytes.NewReader(payload))
	renewRec := httptest.NewRecorder()
	AgentRenewHandler(app)(renewRec, renewReq)

	if renewRec.Code != http.StatusBadRequest {
		t.Fatalf("renew status = %d, want 400 (body: %s)", renewRec.Code, renewRec.Body.String())
	}
	var renewErr respond.ErrorResponse
	if err := json.Unmarshal(renewRec.Body.Bytes(), &renewErr); err != nil {
		t.Fatalf("renew error JSON: %v", err)
	}
	if renewErr.Success || renewErr.Status != http.StatusBadRequest {
		t.Fatalf("renew envelope = %+v, want success=false status=400", renewErr)
	}
}
