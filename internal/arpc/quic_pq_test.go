package arpc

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

	"github.com/pbs-plus/pbs-plus/internal/crypto"
	"github.com/quic-go/quic-go"
)

func newQuicPQTestCert(t *testing.T) tls.Certificate {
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
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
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

var quicHybridCurveIDs = map[tls.CurveID]bool{
	tls.X25519MLKEM768:     true,
	tls.SecP256r1MLKEM768:  true,
	tls.SecP384r1MLKEM1024: true,
}

var quicLegacyCurves = []tls.CurveID{tls.X25519, tls.CurveP256, tls.CurveP384}

func isQuicHybridCurve(id tls.CurveID) bool {
	return quicHybridCurveIDs[id]
}

func runQuicPQHandshake(t *testing.T, serverTLS, clientTLS *tls.Config) (serverState, clientState tls.ConnectionState) {
	t.Helper()

	serverTLS = serverTLS.Clone()
	serverTLS.MinVersion = tls.VersionTLS13
	serverTLS.NextProtos = quicNextProtos
	clientTLS = clientTLS.Clone()
	clientTLS.MinVersion = tls.VersionTLS13
	clientTLS.NextProtos = quicNextProtos

	transport, err := newTestQuicTransport("127.0.0.1:0", []byte("quic pq handshake test reset secret"))
	if err != nil {
		t.Fatalf("bind transport: %v", err)
	}
	defer func() { _ = CloseQuicTransport(transport) }()

	listener, err := ListenQuic(transport, serverTLS)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = listener.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	accepted := make(chan *quic.Conn, 1)
	acceptErr := make(chan error, 1)
	go func() {
		conn, err := listener.Accept(ctx)
		if err != nil {
			acceptErr <- err
			return
		}
		accepted <- conn
	}()

	clientConn, err := quic.DialAddr(ctx, transport.Conn.LocalAddr().String(), clientTLS, quicConfig())
	if err != nil {
		t.Fatalf("QUIC dial: %v", err)
	}
	defer func() { _ = clientConn.CloseWithError(0, "") }()

	var serverConn *quic.Conn
	select {
	case serverConn = <-accepted:
	case err := <-acceptErr:
		t.Fatalf("QUIC accept: %v", err)
	case <-ctx.Done():
		t.Fatalf("QUIC accept timed out: %v", ctx.Err())
	}
	defer func() { _ = serverConn.CloseWithError(0, "") }()

	return serverConn.ConnectionState().TLS, clientConn.ConnectionState().TLS
}

func TestQuicHybridPQHandshake(t *testing.T) {
	if testing.Short() {
		t.Skip("binds UDP sockets and runs QUIC handshakes")
	}

	cert := newQuicPQTestCert(t)
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)

	serverTLS := func(curves []tls.CurveID) *tls.Config {
		cfg := crypto.FIPSServerTLSConfig().Clone()
		cfg.Certificates = []tls.Certificate{cert}
		cfg.CurvePreferences = slices.Clone(curves)
		return cfg
	}
	clientTLS := func(curves []tls.CurveID) *tls.Config {
		cfg := crypto.FIPSClientTLSConfig(tls.VersionTLS13).Clone()
		cfg.RootCAs = roots
		cfg.ServerName = "localhost"
		cfg.CurvePreferences = slices.Clone(curves)
		return cfg
	}

	cases := []struct {
		name         string
		server       *tls.Config
		client       *tls.Config
		wantCurve    tls.CurveID
		forbidHybrid bool
	}{
		{
			name:      "new server / new client",
			server:    serverTLS(nil),
			client:    clientTLS(nil),
			wantCurve: tls.X25519MLKEM768,
		},
		{
			name:         "new server / legacy client",
			server:       serverTLS(nil),
			client:       clientTLS(quicLegacyCurves),
			forbidHybrid: true,
		},
		{
			name:         "legacy server / new client",
			server:       serverTLS(quicLegacyCurves),
			client:       clientTLS(nil),
			forbidHybrid: true,
		},
		{
			name:         "p-256 only server / new client (hrr)",
			server:       serverTLS([]tls.CurveID{tls.CurveP256}),
			client:       clientTLS(nil),
			wantCurve:    tls.CurveP256,
			forbidHybrid: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			serverState, clientState := runQuicPQHandshake(t, tc.server, tc.client)
			t.Logf("quic handshake: client version=0x%04x curve=%v; server version=0x%04x curve=%v",
				clientState.Version, clientState.CurveID, serverState.Version, serverState.CurveID)

			if clientState.Version != tls.VersionTLS13 {
				t.Errorf("client version = 0x%04x, want TLS 1.3", clientState.Version)
			}
			if serverState.Version != tls.VersionTLS13 {
				t.Errorf("server version = 0x%04x, want TLS 1.3", serverState.Version)
			}
			if clientState.CurveID != serverState.CurveID {
				t.Errorf("curve mismatch: client %v, server %v", clientState.CurveID, serverState.CurveID)
			}
			if tc.forbidHybrid && isQuicHybridCurve(clientState.CurveID) {
				t.Errorf("negotiated hybrid curve %v, want classical", clientState.CurveID)
			}
			if tc.wantCurve != 0 && (!fips140.Enabled() || !isQuicHybridCurve(tc.wantCurve)) && clientState.CurveID != tc.wantCurve {
				t.Errorf("curve = %v, want %v", clientState.CurveID, tc.wantCurve)
			}
		})
	}
}
