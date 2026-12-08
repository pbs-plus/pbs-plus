package crypto

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/fips140"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"slices"
	"testing"
	"time"
)

var hybridCurveIDs = map[tls.CurveID]bool{
	tls.X25519MLKEM768:     true,
	tls.SecP256r1MLKEM768:  true,
	tls.SecP384r1MLKEM1024: true,
}

var legacyCurvePreferences = []tls.CurveID{tls.X25519, tls.CurveP256, tls.CurveP384}

func isHybridCurve(id tls.CurveID) bool {
	return hybridCurveIDs[id]
}

func TestFIPSCurvePreferencesPQFirst(t *testing.T) {
	configs := []struct {
		name string
		cfg  *tls.Config
	}{
		{"server", FIPSServerTLSConfig()},
		{"client", FIPSClientTLSConfig(tls.VersionTLS12)},
	}

	if fips140.Enabled() {
		for _, c := range configs {
			if c.cfg.CurvePreferences != nil {
				t.Errorf("%s: expected nil CurvePreferences in FIPS mode, got %v", c.name, c.cfg.CurvePreferences)
			}
		}
		return
	}

	for _, c := range configs {
		curves := c.cfg.CurvePreferences
		if len(curves) == 0 || curves[0] != tls.X25519MLKEM768 {
			t.Errorf("%s: expected X25519MLKEM768 first, got %v", c.name, curves)
			continue
		}
		for _, want := range legacyCurvePreferences {
			if !slices.Contains(curves, want) {
				t.Errorf("%s: missing fallback curve %v in %v", c.name, want, curves)
			}
		}
		lastHybrid := -1
		firstClassical := len(curves)
		for i, id := range curves {
			if isHybridCurve(id) {
				lastHybrid = i
			} else if i < firstClassical {
				firstClassical = i
			}
		}
		if lastHybrid < 0 {
			t.Errorf("%s: no hybrid curve in %v", c.name, curves)
		}
		if lastHybrid >= firstClassical {
			t.Errorf("%s: hybrid curve at %d ranked after classical curve at %d: %v", c.name, lastHybrid, firstClassical, curves)
		}
	}
}

func newPQTestCert(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		DNSNames:     []string{"localhost"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func newPQTestRoots(t *testing.T, cert tls.Certificate) *x509.CertPool {
	t.Helper()
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	return roots
}

func newPQServerConfig(cert tls.Certificate) *tls.Config {
	cfg := FIPSServerTLSConfig().Clone()
	cfg.Certificates = []tls.Certificate{cert}
	return cfg
}

func newPQClientConfig(roots *x509.CertPool) *tls.Config {
	cfg := FIPSClientTLSConfig(tls.VersionTLS12).Clone()
	cfg.RootCAs = roots
	cfg.ServerName = "localhost"
	return cfg
}

type pqHandshakeResult struct {
	side  string
	state tls.ConnectionState
	err   error
}

func runPQHandshake(t *testing.T, serverCfg, clientCfg *tls.Config) (serverState, clientState tls.ConnectionState) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	acceptCh := make(chan net.Conn, 1)
	acceptErr := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			acceptErr <- err
			return
		}
		acceptCh <- conn
	}()

	clientRaw, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer clientRaw.Close()

	var serverRaw net.Conn
	select {
	case serverRaw = <-acceptCh:
	case err := <-acceptErr:
		t.Fatalf("accept: %v", err)
	case <-ctx.Done():
		t.Fatalf("accept timed out: %v", ctx.Err())
	}
	defer serverRaw.Close()

	resCh := make(chan pqHandshakeResult, 2)
	go func() {
		c := tls.Server(serverRaw, serverCfg)
		err := c.HandshakeContext(ctx)
		resCh <- pqHandshakeResult{"server", c.ConnectionState(), err}
	}()
	go func() {
		c := tls.Client(clientRaw, clientCfg)
		err := c.HandshakeContext(ctx)
		resCh <- pqHandshakeResult{"client", c.ConnectionState(), err}
	}()

	var serverRes, clientRes pqHandshakeResult
	for i := 0; i < 2; i++ {
		select {
		case r := <-resCh:
			if r.side == "server" {
				serverRes = r
			} else {
				clientRes = r
			}
		case <-ctx.Done():
			t.Fatalf("handshake timed out: %v", ctx.Err())
		}
	}
	if serverRes.err != nil || clientRes.err != nil {
		t.Fatalf("handshake failed: server=%v client=%v", serverRes.err, clientRes.err)
	}
	return serverRes.state, clientRes.state
}

func TestTLSHybridHandshakeCompat(t *testing.T) {
	cert := newPQTestCert(t)
	roots := newPQTestRoots(t, cert)

	legacyServer := func() *tls.Config {
		cfg := newPQServerConfig(cert)
		cfg.CurvePreferences = slices.Clone(legacyCurvePreferences)
		return cfg
	}
	legacyClient := func() *tls.Config {
		cfg := newPQClientConfig(roots)
		cfg.CurvePreferences = slices.Clone(legacyCurvePreferences)
		return cfg
	}
	tls12Client := func() *tls.Config {
		cfg := newPQClientConfig(roots)
		cfg.MaxVersion = tls.VersionTLS12
		return cfg
	}
	p256OnlyServer := func() *tls.Config {
		cfg := newPQServerConfig(cert)
		cfg.CurvePreferences = []tls.CurveID{tls.CurveP256}
		return cfg
	}

	cases := []struct {
		name         string
		server       func() *tls.Config
		client       func() *tls.Config
		wantCurve    tls.CurveID
		forbidHybrid bool
		wantVersion  uint16
	}{
		{
			name:        "new server / new client",
			server:      func() *tls.Config { return newPQServerConfig(cert) },
			client:      func() *tls.Config { return newPQClientConfig(roots) },
			wantCurve:   tls.X25519MLKEM768,
			wantVersion: tls.VersionTLS13,
		},
		{
			name:         "new server / legacy client",
			server:       func() *tls.Config { return newPQServerConfig(cert) },
			client:       legacyClient,
			forbidHybrid: true,
			wantVersion:  tls.VersionTLS13,
		},
		{
			name:         "legacy server / new client",
			server:       legacyServer,
			client:       func() *tls.Config { return newPQClientConfig(roots) },
			forbidHybrid: true,
			wantVersion:  tls.VersionTLS13,
		},
		{
			name:         "p-256 only server / new client",
			server:       p256OnlyServer,
			client:       func() *tls.Config { return newPQClientConfig(roots) },
			forbidHybrid: true,
			wantVersion:  tls.VersionTLS13,
		},
		{
			name:         "new server / tls 1.2 client",
			server:       func() *tls.Config { return newPQServerConfig(cert) },
			client:       tls12Client,
			forbidHybrid: true,
			wantVersion:  tls.VersionTLS12,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			serverState, clientState := runPQHandshake(t, tc.server(), tc.client())
			t.Logf("server: version=0x%04x curve=%v; client: version=0x%04x curve=%v",
				serverState.Version, serverState.CurveID, clientState.Version, clientState.CurveID)

			if serverState.CurveID != clientState.CurveID {
				t.Errorf("curve mismatch: server %v, client %v", serverState.CurveID, clientState.CurveID)
			}
			if serverState.Version != clientState.Version {
				t.Errorf("version mismatch: server 0x%04x, client 0x%04x", serverState.Version, clientState.Version)
			}
			if tc.wantVersion != 0 && clientState.Version != tc.wantVersion {
				t.Errorf("version = 0x%04x, want 0x%04x", clientState.Version, tc.wantVersion)
			}
			if tc.forbidHybrid && isHybridCurve(clientState.CurveID) {
				t.Errorf("negotiated hybrid curve %v, want classical", clientState.CurveID)
			}
			if tc.wantCurve != 0 && !fips140.Enabled() && clientState.CurveID != tc.wantCurve {
				t.Errorf("curve = %v, want %v", clientState.CurveID, tc.wantCurve)
			}
		})
	}
}
