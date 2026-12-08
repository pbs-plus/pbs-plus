//go:build pqinterop

package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/quic-go/quic-go"
)

const probeALPN = "pbs-pq-probe"

type probeResult struct {
	Side    string `json:"side"`
	Proto   string `json:"proto"`
	Version string `json:"version"`
	Curve   string `json:"curve"`
	Err     string `json:"err"`
}

func main() {
	mode := flag.String("mode", "", "gencert, server or client")
	proto := flag.String("proto", "tcp", "tcp or quic")
	addr := flag.String("addr", "127.0.0.1:0", "listen or dial address")
	dir := flag.String("dir", "", "certificate directory")
	timeout := flag.Duration("timeout", 15*time.Second, "handshake timeout")
	flag.Parse()

	var res probeResult
	switch *mode {
	case "gencert":
		if err := genCerts(*dir); err != nil {
			fmt.Fprintln(os.Stderr, "gencert:", err)
			os.Exit(1)
		}
		return
	case "server":
		res = runServer(*proto, *addr, *dir, *timeout)
	case "client":
		res = runClient(*proto, *addr, *dir, *timeout)
	default:
		res = probeResult{Side: *mode, Proto: *proto, Err: fmt.Sprintf("unknown -mode %q", *mode)}
	}
	if err := json.NewEncoder(os.Stdout).Encode(res); err != nil {
		fmt.Fprintln(os.Stderr, "encode result:", err)
		os.Exit(1)
	}
	if res.Err != "" {
		os.Exit(1)
	}
}

func genCerts(dir string) error {
	if dir == "" {
		return errors.New("-dir is required")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	now := time.Now()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "pbs-pq-probe-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		return err
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		return err
	}
	if err := writePEM(filepath.Join(dir, "ca.pem"), "CERTIFICATE", caDER); err != nil {
		return err
	}

	leaf := func(cn string, serial int64, ext x509.ExtKeyUsage, dns []string, ips []net.IP) ([]byte, *ecdsa.PrivateKey, error) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			return nil, nil, err
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: cn},
			DNSNames:     dns,
			IPAddresses:  ips,
			NotBefore:    now.Add(-time.Hour),
			NotAfter:     now.Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{ext},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
		if err != nil {
			return nil, nil, err
		}
		return der, key, nil
	}

	serverDER, serverKey, err := leaf("localhost", 2, x509.ExtKeyUsageServerAuth, []string{"localhost"}, []net.IP{net.ParseIP("127.0.0.1")})
	if err != nil {
		return err
	}
	clientDER, clientKey, err := leaf("pbs-pq-probe-client", 3, x509.ExtKeyUsageClientAuth, nil, nil)
	if err != nil {
		return err
	}
	if err := writePEM(filepath.Join(dir, "server.pem"), "CERTIFICATE", serverDER); err != nil {
		return err
	}
	if err := writePEM(filepath.Join(dir, "server-key.pem"), "EC PRIVATE KEY", keyBytes(serverKey)); err != nil {
		return err
	}
	if err := writePEM(filepath.Join(dir, "client.pem"), "CERTIFICATE", clientDER); err != nil {
		return err
	}
	return writePEM(filepath.Join(dir, "client-key.pem"), "EC PRIVATE KEY", keyBytes(clientKey))
}

func keyBytes(key *ecdsa.PrivateKey) []byte {
	der, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil
	}
	return der
}

func writePEM(path, blockType string, der []byte) error {
	if len(der) == 0 {
		return fmt.Errorf("empty %s", blockType)
	}
	return os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der}), 0o600)
}

func serverTLS(dir string, quic bool) (*tls.Config, error) {
	cfg, err := baseServerTLS(dir, quic)
	if err != nil {
		return nil, err
	}
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "server.pem"), filepath.Join(dir, "server-key.pem"))
	if err != nil {
		return nil, err
	}
	cfg.Certificates = []tls.Certificate{cert}
	cfg.ClientCAs, err = loadPool(filepath.Join(dir, "ca.pem"))
	if err != nil {
		return nil, err
	}
	cfg.ClientAuth = tls.RequireAndVerifyClientCert
	cfg.NextProtos = []string{probeALPN}
	return cfg, nil
}

func clientTLS(dir string, quic bool) (*tls.Config, error) {
	cfg, err := baseClientTLS(dir, quic)
	if err != nil {
		return nil, err
	}
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "client.pem"), filepath.Join(dir, "client-key.pem"))
	if err != nil {
		return nil, err
	}
	cfg.Certificates = []tls.Certificate{cert}
	cfg.RootCAs, err = loadPool(filepath.Join(dir, "ca.pem"))
	if err != nil {
		return nil, err
	}
	cfg.ServerName = "localhost"
	cfg.NextProtos = []string{probeALPN}
	return cfg, nil
}

func loadPool(path string) (*x509.CertPool, error) {
	pemBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		return nil, fmt.Errorf("no certificates in %s", path)
	}
	return pool, nil
}

func runServer(proto, addr, dir string, timeout time.Duration) probeResult {
	res := probeResult{Side: "server", Proto: proto}
	if proto != "tcp" && proto != "quic" {
		res.Err = fmt.Sprintf("unknown proto %q", proto)
		return res
	}
	cfg, err := serverTLS(dir, proto == "quic")
	if err != nil {
		res.Err = err.Error()
		return res
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	switch proto {
	case "tcp":
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			res.Err = err.Error()
			return res
		}
		defer ln.Close()
		if tcpLn, ok := ln.(*net.TCPListener); ok {
			_ = tcpLn.SetDeadline(time.Now().Add(timeout))
		}
		fmt.Fprintln(os.Stderr, "READY")
		raw, err := ln.Accept()
		if err != nil {
			res.Err = err.Error()
			return res
		}
		defer raw.Close()
		conn := tls.Server(raw, cfg)
		if err := conn.HandshakeContext(ctx); err != nil {
			res.Err = err.Error()
			return res
		}
		fillResult(&res, conn.ConnectionState())
	default:
		ln, err := quic.ListenAddr(addr, cfg, nil)
		if err != nil {
			res.Err = err.Error()
			return res
		}
		defer ln.Close()
		fmt.Fprintln(os.Stderr, "READY")
		conn, err := ln.Accept(ctx)
		if err != nil {
			res.Err = err.Error()
			return res
		}
		defer conn.CloseWithError(0, "")
		fillResult(&res, conn.ConnectionState().TLS)
	}
	return res
}

func runClient(proto, addr, dir string, timeout time.Duration) probeResult {
	res := probeResult{Side: "client", Proto: proto}
	if proto != "tcp" && proto != "quic" {
		res.Err = fmt.Sprintf("unknown proto %q", proto)
		return res
	}
	cfg, err := clientTLS(dir, proto == "quic")
	if err != nil {
		res.Err = err.Error()
		return res
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	switch proto {
	case "tcp":
		raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
		if err != nil {
			res.Err = err.Error()
			return res
		}
		defer raw.Close()
		conn := tls.Client(raw, cfg)
		if err := conn.HandshakeContext(ctx); err != nil {
			res.Err = err.Error()
			return res
		}
		fillResult(&res, conn.ConnectionState())
	default:
		conn, err := quic.DialAddr(ctx, addr, cfg, nil)
		if err != nil {
			res.Err = err.Error()
			return res
		}
		defer conn.CloseWithError(0, "")
		fillResult(&res, conn.ConnectionState().TLS)
	}
	return res
}

func fillResult(res *probeResult, state tls.ConnectionState) {
	res.Version = tls.VersionName(state.Version)
	res.Curve = state.CurveID.String()
}
