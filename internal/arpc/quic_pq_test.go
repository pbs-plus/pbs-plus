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

func TestQuicHybridPQHandshake(t *testing.T) {
	if testing.Short() {
		t.Skip("binds UDP sockets and runs a QUIC handshake")
	}

	cert := newQuicPQTestCert(t)
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)

	serverTLS := crypto.FIPSServerTLSConfig()
	serverTLS.MinVersion = tls.VersionTLS13
	serverTLS.Certificates = []tls.Certificate{cert}
	serverTLS.NextProtos = quicNextProtos

	clientTLS := crypto.FIPSClientTLSConfig(tls.VersionTLS13)
	clientTLS.RootCAs = roots
	clientTLS.ServerName = "localhost"
	clientTLS.NextProtos = quicNextProtos

	transport, err := NewQuicTransport("127.0.0.1:0", []byte("quic pq handshake test reset secret"))
	if err != nil {
		t.Fatalf("bind transport: %v", err)
	}
	defer func() { _ = CloseQuicTransport(transport) }()

	listener, err := ListenQuic(transport, serverTLS)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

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
	defer clientConn.CloseWithError(0, "")

	var serverConn *quic.Conn
	select {
	case serverConn = <-accepted:
	case err := <-acceptErr:
		t.Fatalf("QUIC accept: %v", err)
	case <-ctx.Done():
		t.Fatalf("QUIC accept timed out: %v", ctx.Err())
	}
	defer serverConn.CloseWithError(0, "")

	clientState := clientConn.ConnectionState().TLS
	serverState := serverConn.ConnectionState().TLS
	t.Logf("quic handshake: client version=0x%04x curve=%v; server version=0x%04x curve=%v",
		clientState.Version, clientState.CurveID, serverState.Version, serverState.CurveID)

	if clientState.Version != tls.VersionTLS13 {
		t.Errorf("client version = 0x%04x, want TLS 1.3", clientState.Version)
	}
	if clientState.CurveID != serverState.CurveID {
		t.Errorf("curve mismatch: client %v, server %v", clientState.CurveID, serverState.CurveID)
	}
	if !fips140.Enabled() && clientState.CurveID != tls.X25519MLKEM768 {
		t.Errorf("curve = %v, want X25519MLKEM768", clientState.CurveID)
	}

	if err := listener.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
}
