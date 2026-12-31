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
	"os"
	"os/exec"
	"slices"
	"strings"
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

func TestTLSConfigsUseDefaultCurves(t *testing.T) {
	configs := []struct {
		name string
		cfg  *tls.Config
	}{
		{"server", FIPSServerTLSConfig()},
		{"client tls 1.2", FIPSClientTLSConfig(tls.VersionTLS12)},
		{"client tls 1.3", FIPSClientTLSConfig(tls.VersionTLS13)},
	}

	for _, c := range configs {
		if c.cfg.CurvePreferences != nil {
			t.Errorf("%s: CurvePreferences = %v, want nil so the go defaults and their GODEBUG gates apply", c.name, c.cfg.CurvePreferences)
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
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()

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

	var dialer net.Dialer
	clientRaw, err := dialer.DialContext(ctx, "tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = clientRaw.Close() }()

	var serverRaw net.Conn
	select {
	case serverRaw = <-acceptCh:
	case err := <-acceptErr:
		t.Fatalf("accept: %v", err)
	case <-ctx.Done():
		t.Fatalf("accept timed out: %v", ctx.Err())
	}
	defer func() { _ = serverRaw.Close() }()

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
	for range 2 {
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

type pqGodebugCase struct {
	name    string
	godebug string
	check   func(t *testing.T, curve tls.CurveID)
}

var pqGodebugCases = []pqGodebugCase{
	{
		name:    "a",
		godebug: "tlsmlkem=0",
		check: func(t *testing.T, curve tls.CurveID) {
			if curve == tls.X25519MLKEM768 {
				t.Fatalf("curve = X25519MLKEM768, want tlsmlkem=0 to disable it")
			}
		},
	},
	{
		name:    "b",
		godebug: "tlsmlkem=0,tlssecpmlkem=0",
		check: func(t *testing.T, curve tls.CurveID) {
			if isHybridCurve(curve) {
				t.Fatalf("curve = %v, want a classical curve with tlsmlkem=0,tlssecpmlkem=0", curve)
			}
		},
	},
}

func TestTLSHybridGodebugOptOut(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns child test processes to apply GODEBUG")
	}

	if child := os.Getenv("PBS_PLUS_PQ_GODEBUG_CHILD"); child != "" {
		idx := slices.IndexFunc(pqGodebugCases, func(c pqGodebugCase) bool { return c.name == child })
		if idx < 0 {
			t.Fatalf("unknown child case %q", child)
		}
		match := pqGodebugCases[idx]
		cert := newPQTestCert(t)
		roots := newPQTestRoots(t, cert)
		serverState, clientState := runPQHandshake(t, newPQServerConfig(cert), newPQClientConfig(roots))
		t.Logf("godebug %q: server version=0x%04x curve=%v; client version=0x%04x curve=%v",
			match.godebug, serverState.Version, serverState.CurveID, clientState.Version, clientState.CurveID)
		if clientState.Version != tls.VersionTLS13 {
			t.Fatalf("version = 0x%04x, want TLS 1.3", clientState.Version)
		}
		if serverState.CurveID != clientState.CurveID {
			t.Fatalf("curve mismatch: server %v, client %v", serverState.CurveID, clientState.CurveID)
		}
		match.check(t, clientState.CurveID)
		return
	}

	for _, tc := range pqGodebugCases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestTLSHybridGodebugOptOut$", "-test.count=1", "-test.v")
			godebug := tc.godebug
			if cur := os.Getenv("GODEBUG"); cur != "" {
				godebug = cur + "," + tc.godebug
			}
			cmd.Env = append(os.Environ(), "PBS_PLUS_PQ_GODEBUG_CHILD="+tc.name, "GODEBUG="+godebug)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("child case %s failed: %v\n%s", tc.name, err, out)
			}
			var curveLine string
			for line := range strings.SplitSeq(string(out), "\n") {
				if strings.Contains(line, "curve=") {
					curveLine = strings.TrimSpace(line)
					break
				}
			}
			if curveLine == "" {
				t.Fatalf("child case %s ran no handshake (no curve= line in output):\n%s", tc.name, out)
			}
			t.Logf("child case %s: %s", tc.name, curveLine)
		})
	}
}
