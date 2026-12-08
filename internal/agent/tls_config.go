package agent

import (
	"bytes"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"runtime"
	"sync"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/agent/registry"
	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/host"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/mtls"
)

var (
	tlsConfigCache *tls.Config
	tlsConfigMutex sync.RWMutex
	cacheExpiry    time.Time
	cacheTTL       = 30 * time.Minute
)

var authEntryKeys = [...]string{"LegacyServerCA", "ServerCA", "Priv", "Cert"}

func GetTLSConfig() (*tls.Config, error) {
	tlsConfigMutex.RLock()
	if tlsConfigCache != nil && time.Now().Before(cacheExpiry) {
		defer tlsConfigMutex.RUnlock()
		return tlsConfigCache, nil
	}
	tlsConfigMutex.RUnlock()

	tlsConfigMutex.Lock()
	defer tlsConfigMutex.Unlock()

	if tlsConfigCache != nil && time.Now().Before(cacheExpiry) {
		return tlsConfigCache, nil
	}

	serverCertReg, err := registry.GetEntry(registry.AUTH, "ServerCA", true)
	if err != nil {
		return nil, fmt.Errorf("GetTLSConfig: server cert not found -> %w", err)
	}

	var legacyCertPEM []byte
	legacyServerCertReg, err := registry.GetEntry(registry.AUTH, "LegacyServerCA", true)
	if err == nil {
		legacyCertPEM = []byte(legacyServerCertReg.Value)
	}

	certReg, err := registry.GetEntry(registry.AUTH, "Cert", true)
	if err != nil {
		return nil, fmt.Errorf("GetTLSConfig: cert not found -> %w", err)
	}

	keyReg, err := registry.GetEntry(registry.AUTH, "Priv", true)
	if err != nil {
		return nil, fmt.Errorf("GetTLSConfig: key not found -> %w", err)
	}

	certPEM := []byte(certReg.Value)
	keyPEM := []byte(keyReg.Value)

	if len(certPEM) == 0 {
		return nil, fmt.Errorf("GetTLSConfig: cert entry is empty after decryption")
	}
	if len(keyPEM) == 0 {
		return nil, fmt.Errorf("GetTLSConfig: key entry is empty after decryption")
	}

	if !bytes.Contains(certPEM, []byte("-----BEGIN")) {
		log.Error(nil, "GetTLSConfig: cert data missing PEM header",
			"certLen", len(certPEM),
			"certHex", fmt.Sprintf("%x", certPEM[:min(len(certPEM), 80)]),
			"keyLen", len(keyPEM),
			"keyHasBegin", bytes.Contains(keyPEM, []byte("-----BEGIN")))
		return nil, fmt.Errorf("GetTLSConfig: cert data missing PEM header (len=%d, prefix=%q)", len(certPEM), certPEM[:min(len(certPEM), 40)])
	}

	tlsConfig, err := mtls.BuildClientTLS(certPEM, keyPEM, []byte(serverCertReg.Value), legacyCertPEM)
	if err != nil {
		return nil, fmt.Errorf("GetTLSConfig: buildclienttls error -> %w", err)
	}

	tlsConfigCache = tlsConfig
	cacheExpiry = time.Now().Add(cacheTTL)

	return tlsConfig, nil
}

func InvalidateTLSConfigCache() {
	tlsConfigMutex.Lock()
	defer tlsConfigMutex.Unlock()
	tlsConfigCache = nil
	cacheExpiry = time.Time{}
}

func RenewCertificateIfExpiring() error {
	const renewalWindow = max(conf.TLSCARotationGraceDays-1, 1) * 24 * time.Hour

	certReg, err := registry.GetEntry(registry.AUTH, "Cert", true)
	if err != nil {
		return fmt.Errorf("RenewCertificateIfExpiring: failed to retrieve certificate - %w", err)
	}

	privReg, err := registry.GetEntry(registry.AUTH, "Priv", true)
	if err != nil {
		return fmt.Errorf("RenewCertificateIfExpiring: failed to retrieve private key - %w", err)
	}

	serverCAReg, err := registry.GetEntry(registry.AUTH, "ServerCA", true)
	if err != nil {
		return fmt.Errorf("RenewCertificateIfExpiring: failed to retrieve server CA - %w", err)
	}

	cert, err := mtls.ParseCertInfo([]byte(certReg.Value))
	if err != nil {
		log.Error(err, "RenewCertificateIfExpiring: corrupt certificate entry, clearing for re-bootstrap")
		clearAuthEntries()
		return fmt.Errorf("RenewCertificateIfExpiring: corrupt certificate entry, cleared for re-bootstrap - %w", err)
	}

	serverCA, err := mtls.ParseCertInfo([]byte(serverCAReg.Value))
	if err != nil {
		log.Error(err, "RenewCertificateIfExpiring: corrupt server CA entry, clearing for re-bootstrap")
		clearAuthEntries()
		return fmt.Errorf("RenewCertificateIfExpiring: corrupt server CA entry, cleared for re-bootstrap - %w", err)
	}

	now := time.Now()
	timeUntilExpiry := time.Until(cert.NotAfter)
	caTimeUntilExpiry := time.Until(serverCA.NotAfter)

	if cert.NotAfter.Before(now) || serverCA.NotAfter.Before(now) {
		clearAuthEntries()
		return fmt.Errorf("certificate has expired, agent needs to be bootstrapped again")
	}

	var legacyPEM []byte
	if legacyReg, lErr := registry.GetEntry(registry.AUTH, "LegacyServerCA", true); lErr == nil && legacyReg != nil {
		if _, pErr := mtls.ParseCertInfo([]byte(legacyReg.Value)); pErr == nil {
			legacyPEM = []byte(legacyReg.Value)
		} else {
			log.Error(pErr, "RenewCertificateIfExpiring: ignoring unparsable legacy server CA entry")
		}
	}

	if err := mtls.ValidateClientCredentials([]byte(certReg.Value), []byte(privReg.Value), []byte(serverCAReg.Value), legacyPEM); err != nil {
		if errors.Is(err, mtls.ErrKeyPairMismatch) {
			log.Error(err, "RenewCertificateIfExpiring: stored certificate and key do not match, clearing for re-bootstrap")
			clearAuthEntries()
			return fmt.Errorf("RenewCertificateIfExpiring: stored certificate and key do not match, cleared for re-bootstrap - %w", err)
		}
		log.Error(err, "RenewCertificateIfExpiring: stored credentials are invalid, renewing")
		return renewCertificate()
	}

	if timeUntilExpiry < renewalWindow || caTimeUntilExpiry < renewalWindow {
		log.Info("certificate expires soon, renewing", "hours_left", timeUntilExpiry.Hours())
		return renewCertificate()
	}

	log.Info("certificate valid, no renewal needed", "days_left", timeUntilExpiry.Hours()/24)
	return nil
}
func clearAuthEntries() {
	if err := registry.DeleteEntry(registry.AUTH, "Cert"); err != nil {
		log.Error(err, "")
	}
	if err := registry.DeleteEntry(registry.AUTH, "Priv"); err != nil {
		log.Error(err, "")
	}
	if err := registry.DeleteEntry(registry.AUTH, "ServerCA"); err != nil {
		log.Error(err, "")
	}
	InvalidateTLSConfigCache()
}

func renewCertificate() error {
	hostname, err := host.AgentHostname()
	if err != nil {
		return fmt.Errorf("renewCertificate: failed to get hostname - %w", err)
	}

	csr, privKey, err := mtls.GenerateCSR(hostname, 2048)
	if err != nil {
		return fmt.Errorf("renewCertificate: generating csr failed -> %w", err)
	}

	encodedCSR := base64.StdEncoding.EncodeToString(csr)

	drives, err := GetLocalDrives()
	if err != nil {
		return fmt.Errorf("renewCertificate: failed to get local drives list: %w", err)
	}

	reqBody, err := json.Marshal(&BootstrapRequest{
		Hostname:        hostname,
		Drives:          drives,
		CSR:             encodedCSR,
		OperatingSystem: runtime.GOOS,
	})
	if err != nil {
		return fmt.Errorf("renewCertificate: failed to marshal bootstrap request: %w", err)
	}

	renewResp := &BootstrapResponse{}

	_, err = AgentHTTPRequest(http.MethodPost, "/plus/agent/renew", bytes.NewBuffer(reqBody), renewResp)
	if err != nil {
		return fmt.Errorf("renewCertificate: failed to fetch renewed certificate: %w", err)
	}

	decodedCA, err := base64.StdEncoding.DecodeString(renewResp.CA)
	if err != nil {
		return fmt.Errorf("renewCertificate: error decoding ca content -> %w", err)
	}

	decodedCert, err := base64.StdEncoding.DecodeString(renewResp.Cert)
	if err != nil {
		return fmt.Errorf("renewCertificate: error decoding cert content -> %w", err)
	}

	if err := mtls.ValidateClientCredentials(decodedCert, privKey, decodedCA); err != nil {
		return fmt.Errorf("renewCertificate: renewed credentials are invalid -> %w", err)
	}

	snapshot := snapshotAuthEntries()

	var writes []*registry.RegistryEntry

	if oldCA := snapshot["ServerCA"]; oldCA != nil && !sameCertificate([]byte(oldCA.Value), decodedCA) {
		legacy := *oldCA
		legacy.Key = "LegacyServerCA"
		writes = append(writes, &legacy)
	}

	writes = append(writes,
		&registry.RegistryEntry{
			Key:      "ServerCA",
			Value:    string(decodedCA),
			Path:     registry.AUTH,
			IsSecret: true,
		},
		&registry.RegistryEntry{
			Key:      "Priv",
			Value:    string(privKey),
			Path:     registry.AUTH,
			IsSecret: true,
		},
		&registry.RegistryEntry{
			Key:      "Cert",
			Value:    string(decodedCert),
			Path:     registry.AUTH,
			IsSecret: true,
		},
	)

	for i, entry := range writes {
		if err := registry.UpsertEntry(entry); err != nil {
			err = fmt.Errorf("renewCertificate: error storing %s to registry -> %w", entry.Key, err)
			restoreAuthEntries(writes[:i], snapshot)
			return err
		}
	}

	InvalidateTLSConfigCache()

	return nil
}

func snapshotAuthEntries() map[string]*registry.RegistryEntry {
	snapshot := make(map[string]*registry.RegistryEntry, len(authEntryKeys))
	for _, key := range authEntryKeys {
		entry, err := registry.GetEntry(registry.AUTH, key, true)
		if err == nil && entry != nil {
			snapshot[key] = entry
		}
	}
	return snapshot
}

func restoreAuthEntries(written []*registry.RegistryEntry, snapshot map[string]*registry.RegistryEntry) {
	for i := len(written) - 1; i >= 0; i-- {
		key := written[i].Key
		if previous := snapshot[key]; previous != nil {
			if err := registry.UpsertEntry(previous); err != nil {
				log.Error(err, "renewCertificate: rollback failed to restore auth entry", "key", key)
			}
			continue
		}
		if err := registry.DeleteEntry(registry.AUTH, key); err != nil {
			log.Error(err, "renewCertificate: rollback failed to remove auth entry", "key", key)
		}
	}
	InvalidateTLSConfigCache()
}

func sameCertificate(a, b []byte) bool {
	aCert, aErr := mtls.ParseCertInfo(a)
	bCert, bErr := mtls.ParseCertInfo(b)
	if aErr != nil || bErr != nil {
		return bytes.Equal(a, b)
	}
	return bytes.Equal(aCert.Raw, bCert.Raw)
}
