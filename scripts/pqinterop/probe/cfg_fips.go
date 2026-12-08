//go:build pqinterop && !pqlegacycfg

package main

import (
	"crypto/tls"

	"github.com/pbs-plus/pbs-plus/internal/crypto"
)

func baseServerTLS(_ string, quic bool) (*tls.Config, error) {
	cfg := crypto.FIPSServerTLSConfig()
	if quic {
		cfg.MinVersion = tls.VersionTLS13
	}
	return cfg, nil
}

func baseClientTLS(_ string, quic bool) (*tls.Config, error) {
	minVersion := uint16(tls.VersionTLS12)
	if quic {
		minVersion = tls.VersionTLS13
	}
	return crypto.FIPSClientTLSConfig(minVersion), nil
}
