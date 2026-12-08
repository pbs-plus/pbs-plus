//go:build pqinterop && pqlegacycfg

package main

import (
	"crypto/tls"
	"os"
	"path/filepath"

	"github.com/pbs-plus/pbs-plus/internal/mtls"
)

func baseServerTLS(dir string, quic bool) (*tls.Config, error) {
	return mtls.BuildServerTLS(
		filepath.Join(dir, "server.pem"),
		filepath.Join(dir, "server-key.pem"),
		filepath.Join(dir, "ca.pem"),
		"",
		[]string{probeALPN},
		tls.RequireAndVerifyClientCert,
		quic,
	)
}

func baseClientTLS(dir string, _ bool) (*tls.Config, error) {
	certPEM, err := os.ReadFile(filepath.Join(dir, "client.pem"))
	if err != nil {
		return nil, err
	}
	keyPEM, err := os.ReadFile(filepath.Join(dir, "client-key.pem"))
	if err != nil {
		return nil, err
	}
	caPEM, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil {
		return nil, err
	}
	return mtls.BuildClientTLS(certPEM, keyPEM, caPEM, nil)
}
