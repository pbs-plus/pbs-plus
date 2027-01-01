//go:build linux

package coredb

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"math/big"
	"path/filepath"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/pbs-plus/pbs-plus/internal/crypto"
)

func testAuthCert(t *testing.T, cn string, notAfter time.Time) (string, *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    notAfter.Add(-24 * time.Hour),
		NotAfter:     notAfter,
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

func TestPrevAuthMigrationAddsAndDropsColumn(t *testing.T) {
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "legacy.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()

	exec := func(stmt string) {
		t.Helper()
		if _, err := db.ExecContext(t.Context(), stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	migration := func(name string) string {
		t.Helper()
		b, err := migrations.ReadFile("migrations/" + name)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}

	exec(`CREATE TABLE agent_hosts (name TEXT PRIMARY KEY, ip TEXT NOT NULL, auth TEXT, token_used TEXT, os TEXT NOT NULL DEFAULT '')`)
	exec(`INSERT INTO agent_hosts (name, ip, auth, os) VALUES ('agent-1', '10.0.0.1', 'auth', 'linux')`)
	exec(migration("000053_add_agent_host_prev_auth.up.sql"))

	var prev sql.NullString
	if err := db.QueryRowContext(t.Context(), `SELECT prev_auth FROM agent_hosts WHERE name = 'agent-1'`).Scan(&prev); err != nil {
		t.Fatal(err)
	}
	if prev.Valid {
		t.Fatalf("existing host got prev_auth %q, want NULL", prev.String)
	}

	exec(migration("000053_add_agent_host_prev_auth.down.sql"))
	if rows, err := db.QueryContext(t.Context(), `SELECT prev_auth FROM agent_hosts`); err == nil {
		defer func() {
			if err := rows.Close(); err != nil {
				t.Error(err)
			}
		}()
		t.Fatal("down migration left prev_auth in place")
	}
}

func TestParseAgentAuthCert(t *testing.T) {
	pemValue, want := testAuthCert(t, "agent-1", time.Now().Add(24*time.Hour))
	derValue := base64.StdEncoding.EncodeToString(want.Raw)

	cases := []struct {
		name    string
		value   string
		wantErr bool
	}{
		{"pem", pemValue, false},
		{"der", derValue, false},
		{"garbage", base64.StdEncoding.EncodeToString([]byte("not a certificate")), true},
		{"bad base64", "not base64!", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cert, err := ParseAgentAuthCert(tc.value)
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected error")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !cert.Equal(want) {
				t.Fatal("parsed certificate differs from the issued one")
			}
		})
	}
}

func TestAgentHostPrevAuthRoundTrip(t *testing.T) {
	dir := t.TempDir()
	crypto.SetSealKeyPath(filepath.Join(dir, "seal.key"))
	db, err := Initialize(t.Context(), filepath.Join(dir, "agent-hosts.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})

	currentValue, current := testAuthCert(t, "agent-1", time.Now().Add(24*time.Hour))
	prevValue, prev := testAuthCert(t, "agent-1", time.Now().Add(24*time.Hour))
	expiredValue, _ := testAuthCert(t, "agent-1", time.Now().Add(-time.Minute))

	host := AgentHost{Name: "agent-1", IP: "10.0.0.1", Auth: prevValue, TokenUsed: "tok", OperatingSystem: "linux"}
	if err := db.CreateAgentHost(nil, host); err != nil {
		t.Fatal(err)
	}

	host.Auth = currentValue
	if err := db.RotateAgentHostAuth(nil, host, prevValue); err != nil {
		t.Fatal(err)
	}

	expectCerts := func(step string, want ...*x509.Certificate) {
		t.Helper()
		certs, err := db.LoadAgentHostCerts("agent-1")
		if err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		if len(certs) != len(want) {
			t.Fatalf("%s: got %d trusted certs, want %d", step, len(certs), len(want))
		}
		for i, w := range want {
			if !certs[i].Equal(w) {
				t.Fatalf("%s: cert %d is not the expected one", step, i)
			}
		}
	}

	expectCerts("rotated", current, prev)

	auth, prevAuth, err := db.GetAgentHostAuths("agent-1")
	if err != nil {
		t.Fatal(err)
	}
	if auth != currentValue || prevAuth != prevValue {
		t.Fatalf("auths after rotate = (%q, %q), want (current, prev)", auth, prevAuth)
	}

	stored, err := db.GetAgentHost("agent-1")
	if err != nil {
		t.Fatal(err)
	}
	if stored.IP != "10.0.0.1" || stored.Auth != currentValue || stored.TokenUsed != "tok" || stored.OperatingSystem != "linux" {
		t.Fatalf("rotate stored %+v", stored)
	}

	tx, err := db.NewTransaction()
	if err != nil {
		t.Fatal(err)
	}
	rolledBack := host
	rolledBack.Auth = "rolled-back"
	if err := db.RotateAgentHostAuth(tx, rolledBack, ""); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if auth, _, err = db.GetAgentHostAuths("agent-1"); err != nil || auth != currentValue {
		t.Fatalf("rolled-back rotate changed auth to %q (%v)", auth, err)
	}

	if err := db.ClearAgentHostPrevAuth(nil, "agent-1"); err != nil {
		t.Fatal(err)
	}
	expectCerts("cleared", current)
	if _, prevAuth, err = db.GetAgentHostAuths("agent-1"); err != nil || prevAuth != "" {
		t.Fatalf("prev auth after clear = %q (%v), want empty", prevAuth, err)
	}

	if err := db.RotateAgentHostAuth(nil, host, expiredValue); err != nil {
		t.Fatal(err)
	}
	expectCerts("expired prev", current)

	if err := db.RotateAgentHostAuth(nil, host, "not base64!"); err != nil {
		t.Fatal(err)
	}
	expectCerts("unparsable prev", current)

	if _, _, err := db.GetAgentHostAuths("missing"); !errors.Is(err, ErrAgentHostNotFound) {
		t.Fatalf("GetAgentHostAuths(missing) = %v, want ErrAgentHostNotFound", err)
	}
	if _, err := db.LoadAgentHostCerts("missing"); err == nil {
		t.Fatal("LoadAgentHostCerts(missing) succeeded")
	}
}

func TestLoadAgentHostCertsRejectsExpiredOnlyCert(t *testing.T) {
	dir := t.TempDir()
	crypto.SetSealKeyPath(filepath.Join(dir, "seal.key"))
	db, err := Initialize(t.Context(), filepath.Join(dir, "agent-hosts.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})

	expiredValue, _ := testAuthCert(t, "agent-expired", time.Now().Add(-time.Minute))
	host := AgentHost{
		Name:            "agent-expired",
		IP:              "10.0.0.2",
		Auth:            expiredValue,
		TokenUsed:       "tok",
		OperatingSystem: "linux",
	}
	if err := db.CreateAgentHost(nil, host); err != nil {
		t.Fatal(err)
	}

	certs, err := db.LoadAgentHostCerts("agent-expired")
	if err == nil {
		t.Fatalf("LoadAgentHostCerts returned %d certs for host with only an expired certificate, want error", len(certs))
	}
}
