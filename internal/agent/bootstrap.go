package agent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/agent/registry"
	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/host"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/mtls"
)

const csrKeyBits = 2048

type BootstrapRequest struct {
	Hostname        string             `json:"hostname"`
	CSR             string             `json:"csr"`
	Drives          []fswire.DriveInfo `json:"drives"`
	OperatingSystem string             `json:"os"`
}

type BootstrapResponse struct {
	Cert string `json:"cert"`
	CA   string `json:"ca"`
}

func prepareCSRRequest(op string) ([]byte, []byte, error) {
	hostname, err := host.AgentHostname()
	if err != nil {
		return nil, nil, fmt.Errorf("%s: failed to get hostname -> %w", op, err)
	}

	csr, privKey, err := mtls.GenerateCSR(hostname, csrKeyBits)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: generating csr failed -> %w", op, err)
	}

	drives, err := GetLocalDrives()
	if err != nil {
		return nil, nil, fmt.Errorf("%s: failed to get local drives list: %w", op, err)
	}

	reqBody, err := json.Marshal(&BootstrapRequest{
		Hostname:        hostname,
		Drives:          drives,
		CSR:             base64.StdEncoding.EncodeToString(csr),
		OperatingSystem: runtime.GOOS,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("%s: failed to marshal request: %w", op, err)
	}

	return reqBody, privKey, nil
}

func decodeBootstrapCredentials(op string, resp *BootstrapResponse) ([]byte, []byte, error) {
	decodedCA, err := base64.StdEncoding.DecodeString(resp.CA)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: error decoding ca content -> %w", op, err)
	}

	decodedCert, err := base64.StdEncoding.DecodeString(resp.Cert)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: error decoding cert content -> %w", op, err)
	}

	return decodedCA, decodedCert, nil
}

func buildAuthEntries(ca, privKey, cert []byte) []*registry.RegistryEntry {
	return []*registry.RegistryEntry{
		{Key: "ServerCA", Value: string(ca), Path: registry.AUTH, IsSecret: true},
		{Key: "Priv", Value: string(privKey), Path: registry.AUTH, IsSecret: true},
		{Key: "Cert", Value: string(cert), Path: registry.AUTH, IsSecret: true},
	}
}

func Bootstrap() error {
	token, err := registry.GetEntry(registry.CONFIG, "BootstrapToken", false)
	if err != nil || token == nil {
		return fmt.Errorf("Bootstrap: token not found -> %w", err)
	}

	serverURL, err := registry.GetEntry(registry.CONFIG, "ServerURL", false)
	if err != nil || serverURL == nil {
		return fmt.Errorf("Bootstrap: server url not found -> %w", err)
	}

	reqBody, privKey, err := prepareCSRRequest("Bootstrap")
	if err != nil {
		return err
	}

	parsedServerURL, err := ParseURI(serverURL.Value)
	if err != nil {
		return fmt.Errorf("Bootstrap: server url is invalid -> %w", err)
	}

	req, err := http.NewRequestWithContext(
		context.Background(),
		http.MethodPost,
		fmt.Sprintf(
			"https://%s%s%s",
			strings.TrimSuffix(parsedServerURL.Hostname(), ":"),
			conf.AgentAPIPort,
			"/plus/agent/bootstrap",
		),
		bytes.NewBuffer(reqBody),
	)
	if err != nil {
		return fmt.Errorf("Bootstrap: error creating http request -> %w", err)
	}

	req.Header.Add("Content-Type", "application/json")
	req.Header.Add("Authorization", fmt.Sprintf("Bearer %s", strings.TrimSpace(token.Value)))

	bootstrapClient := &http.Client{
		Timeout: time.Second * 30,
		Transport: &http.Transport{
			TLSClientConfig: bootstrapTLSConfig(),
		},
	}
	defer bootstrapClient.CloseIdleConnections()

	resp, err := bootstrapClient.Do(req)
	if err != nil {
		return fmt.Errorf("Bootstrap: error executing http request -> %w", err)
	}

	defer func() {
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			log.Error(err, "")
		}
		if err := resp.Body.Close(); err != nil {
			log.Error(err, "")
		}
	}()

	if resp.StatusCode != http.StatusOK {
		rawBody, err := io.ReadAll(resp.Body)
		if err != nil {
			log.Error(err, "")
		}
		return fmt.Errorf("Bootstrap: server returned status %d: %s", resp.StatusCode, string(rawBody))
	}

	rawBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("Bootstrap: error getting body content -> %w", err)
	}

	bootstrapResp := &BootstrapResponse{}
	err = json.Unmarshal(rawBody, bootstrapResp)
	if err != nil {
		return fmt.Errorf("Bootstrap: error json unmarshal body content (%s) -> %w", string(rawBody), err)
	}

	decodedCA, decodedCert, err := decodeBootstrapCredentials("Bootstrap", bootstrapResp)
	if err != nil {
		return err
	}

	for _, entry := range buildAuthEntries(decodedCA, privKey, decodedCert) {
		if err := registry.CreateEntry(entry); err != nil {
			return fmt.Errorf("Bootstrap: error storing %s to registry -> %w", entry.Key, err)
		}
	}

	InvalidateTLSConfigCache()

	return nil
}
func bootstrapTLSConfig() *tls.Config {
	pin, err := registry.GetEntry(registry.CONFIG, "ServerCAFingerprint", false)
	if err != nil {
		log.Error(err, "bootstrap: failed to read ServerCAFingerprint")
	}

	if pin != nil && pin.Value != "" {
		expectedFingerprint := strings.ToLower(strings.TrimSpace(pin.Value))

		return &tls.Config{
			InsecureSkipVerify: true, //nolint:gosec
			VerifyConnection: func(cs tls.ConnectionState) error {
				for _, cert := range cs.PeerCertificates {
					fingerprint := sha256.Sum256(cert.Raw)
					hexFP := hex.EncodeToString(fingerprint[:])
					if strings.EqualFold(hexFP, expectedFingerprint) {
						return nil
					}
				}
				return fmt.Errorf("bootstrap: server certificate fingerprint does not match pinned fingerprint")
			},
		}
	}
	log.Warn("bootstrap: no CA fingerprint pinned, TLS verification disabled (set ServerCAFingerprint to secure bootstrap)")

	return &tls.Config{
		InsecureSkipVerify: true, //nolint:gosec
	}
}
