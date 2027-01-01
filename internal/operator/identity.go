package operator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/crypto"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/mtls"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const (
	operatorOS = "kubernetes"

	secretKeyServerURL     = "server-url"
	secretKeyBootstrapTok  = "bootstrap-token"
	secretKeyCAFingerprint = "ca-fingerprint"

	certKeyCA       = "ca.crt"
	certKeyLegacyCA = "legacy-ca.crt"
	certKeyCert     = "tls.crt"
	certKeyPrivate  = "tls.key"
)

type bootstrapRequest struct {
	Hostname        string             `json:"hostname"`
	CSR             string             `json:"csr"`
	Drives          []fswire.DriveInfo `json:"drives"`
	OperatingSystem string             `json:"os"`
}

type bootstrapResponse struct {
	Cert string `json:"cert"`
	CA   string `json:"ca"`
}

type targetSyncRequest struct {
	Hostname        string             `json:"hostname"`
	Drives          []fswire.DriveInfo `json:"drives"`
	OperatingSystem string             `json:"os"`
}

// IdentityConfig configures how the operator bootstraps and persists its PBS Plus mTLS identity.
type IdentityConfig struct {
	Clientset         kubernetes.Interface
	OperatorNamespace string
	ClusterName       string
	ServerURL         string
	BootstrapSecret   string
	CertSecret        string
	Version           string
	AgentAPIPort      string
	ARPCPort          string
}

// IdentityManager owns the cluster agent's mTLS certificate lifecycle, persisted in a namespace-scoped Secret.
type IdentityManager struct {
	cfg IdentityConfig

	mu            sync.RWMutex
	serverHost    string
	caPEM         []byte
	legacyCAPEM   []byte
	certPEM       []byte
	keyPEM        []byte
	tlsConfig     *tls.Config
	httpClient    *http.Client
	httpTransport *http.Transport
}

func NewIdentityManager(cfg IdentityConfig) *IdentityManager {
	if cfg.AgentAPIPort == "" {
		cfg.AgentAPIPort = conf.AgentAPIPort
	}
	if cfg.ARPCPort == "" {
		cfg.ARPCPort = conf.ARPCServerPort
	}
	if cfg.BootstrapSecret == "" {
		cfg.BootstrapSecret = "pbs-plus-bootstrap"
	}
	if cfg.CertSecret == "" {
		cfg.CertSecret = "pbs-plus-operator-certs"
	}
	return &IdentityManager{cfg: cfg}
}

func (m *IdentityManager) ClusterName() string {
	return m.cfg.ClusterName
}

func (m *IdentityManager) Version() string {
	return m.cfg.Version
}

// ARPCAddress returns the host:port of the PBS Plus aRPC endpoint.
func (m *IdentityManager) ARPCAddress() string {
	m.mu.RLock()
	host := m.serverHost
	m.mu.RUnlock()
	return joinHostPort(host, m.cfg.ARPCPort)
}

// TLSConfig returns a clone of the active mTLS client configuration.
func (m *IdentityManager) TLSConfig() (*tls.Config, error) {
	m.mu.RLock()
	cfg := m.tlsConfig
	m.mu.RUnlock()
	if cfg == nil {
		return nil, errors.New("TLS identity not initialized")
	}
	return cfg.Clone(), nil
}

// Close closes any idle HTTP keep-alive connections held by IdentityManager.
func (m *IdentityManager) Close() {
	m.mu.RLock()
	tr := m.httpTransport
	m.mu.RUnlock()
	if tr != nil {
		tr.CloseIdleConnections()
	}
}

func (m *IdentityManager) setTLSConfigLocked(tlsCfg *tls.Config) {
	if m.httpTransport != nil {
		m.httpTransport.CloseIdleConnections()
	}
	m.tlsConfig = tlsCfg
	if tlsCfg == nil {
		m.httpTransport = nil
		m.httpClient = nil
		return
	}
	tr := &http.Transport{
		TLSClientConfig: tlsCfg.Clone(),
		MaxIdleConns:    10,
		IdleConnTimeout: 60 * time.Second,
	}
	m.httpTransport = tr
	m.httpClient = &http.Client{
		Timeout:   30 * time.Second,
		Transport: tr,
	}
}

// EnsureReady loads an existing mTLS identity from the cert Secret or bootstraps a new one.
func (m *IdentityManager) EnsureReady(ctx context.Context) error {
	loaded, err := m.loadCertSecret(ctx)
	if err != nil {
		return err
	}
	if err := m.resolveServerHost(ctx); err != nil {
		return err
	}
	if loaded {
		if err := m.RenewIfNeeded(ctx, nil); err != nil {
			log.Warn("certificate renewal check failed; continuing if still valid", "error", err.Error())
		}
		if _, err := m.TLSConfig(); err == nil {
			return nil
		}
	}

	return m.Bootstrap(ctx)
}

// Bootstrap exchanges the bootstrap token for a signed client certificate and persists it in the cert Secret.
func (m *IdentityManager) Bootstrap(ctx context.Context) error {
	secret, err := m.cfg.Clientset.CoreV1().Secrets(m.cfg.OperatorNamespace).Get(ctx, m.cfg.BootstrapSecret, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("read bootstrap secret %s/%s: %w", m.cfg.OperatorNamespace, m.cfg.BootstrapSecret, err)
	}

	serverURL := strings.TrimSpace(m.cfg.ServerURL)
	if serverURL == "" {
		serverURL = strings.TrimSpace(string(secret.Data[secretKeyServerURL]))
	}
	if serverURL == "" {
		return fmt.Errorf("server-url not set via flag or secret %s/%s", m.cfg.OperatorNamespace, m.cfg.BootstrapSecret)
	}
	host, err := parseServerHost(serverURL)
	if err != nil {
		return fmt.Errorf("parse server URL %q: %w", serverURL, err)
	}

	token := strings.TrimSpace(string(secret.Data[secretKeyBootstrapTok]))
	if token == "" {
		return fmt.Errorf("bootstrap-token missing from secret %s/%s", m.cfg.OperatorNamespace, m.cfg.BootstrapSecret)
	}
	caFingerprint := strings.TrimSpace(string(secret.Data[secretKeyCAFingerprint]))

	csrPEM, keyPEM, err := mtls.GenerateCSR(m.cfg.ClusterName, 2048)
	if err != nil {
		return fmt.Errorf("generate CSR: %w", err)
	}

	reqBody, err := json.Marshal(&bootstrapRequest{
		Hostname:        m.cfg.ClusterName,
		CSR:             base64.StdEncoding.EncodeToString(csrPEM),
		Drives:          []fswire.DriveInfo{},
		OperatingSystem: operatorOS,
	})
	if err != nil {
		return fmt.Errorf("marshal bootstrap request: %w", err)
	}

	endpoint := fmt.Sprintf("https://%s/plus/agent/bootstrap", joinHostPort(host, m.cfg.AgentAPIPort))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(reqBody))
	if err != nil {
		return fmt.Errorf("create bootstrap request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)

	tr := &http.Transport{
		TLSClientConfig: bootstrapTLSConfig(caFingerprint),
	}
	defer tr.CloseIdleConnections()
	httpClient := &http.Client{
		Timeout:   30 * time.Second,
		Transport: tr,
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("execute bootstrap request: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return fmt.Errorf("read bootstrap response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("bootstrap returned status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var parsed bootstrapResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return fmt.Errorf("decode bootstrap response: %w", err)
	}
	caPEM, err := base64.StdEncoding.DecodeString(parsed.CA)
	if err != nil {
		return fmt.Errorf("decode CA certificate: %w", err)
	}
	certPEM, err := base64.StdEncoding.DecodeString(parsed.Cert)
	if err != nil {
		return fmt.Errorf("decode client certificate: %w", err)
	}

	tlsCfg, err := mtls.BuildClientTLS(certPEM, keyPEM, caPEM, nil)
	if err != nil {
		return fmt.Errorf("build client TLS config: %w", err)
	}

	if err := m.saveCertSecret(ctx, host, certPEM, keyPEM, caPEM, nil); err != nil {
		return err
	}

	m.mu.Lock()
	m.serverHost = host
	m.caPEM = caPEM
	m.legacyCAPEM = nil
	m.certPEM = certPEM
	m.keyPEM = keyPEM
	m.setTLSConfigLocked(tlsCfg)
	m.mu.Unlock()

	log.Info("operator bootstrapped with PBS Plus", "cluster", m.cfg.ClusterName, "server", host)
	return nil
}

// ClearAndRebootstrap deletes the cached cert Secret and re-bootstraps from the bootstrap Secret.
func (m *IdentityManager) ClearAndRebootstrap(ctx context.Context) error {
	m.mu.Lock()
	m.setTLSConfigLocked(nil)
	m.certPEM = nil
	m.keyPEM = nil
	m.caPEM = nil
	m.legacyCAPEM = nil
	m.mu.Unlock()

	err := m.cfg.Clientset.CoreV1().Secrets(m.cfg.OperatorNamespace).Delete(ctx, m.cfg.CertSecret, metav1.DeleteOptions{})
	if err != nil && !k8serrors.IsNotFound(err) {
		return fmt.Errorf("delete expired cert secret: %w", err)
	}
	return m.Bootstrap(ctx)
}

// RenewIfNeeded checks leaf and CA expiry and renews via /plus/agent/renew when inside the renewal window.
func (m *IdentityManager) RenewIfNeeded(ctx context.Context, drives []fswire.DriveInfo) error {
	const renewalWindow = max(conf.TLSCARotationGraceDays-1, 1) * 24 * time.Hour

	m.mu.RLock()
	certPEM := m.certPEM
	caPEM := m.caPEM
	m.mu.RUnlock()

	if len(certPEM) == 0 || len(caPEM) == 0 {
		return errors.New("no certificate loaded")
	}

	leaf, err := mtls.ParseCertInfo(certPEM)
	if err != nil {
		return fmt.Errorf("parse client certificate: %w", err)
	}
	caCert, err := mtls.ParseCertInfo(caPEM)
	if err != nil {
		return fmt.Errorf("parse CA certificate: %w", err)
	}

	now := time.Now()
	if leaf.NotAfter.Before(now) || caCert.NotAfter.Before(now) {
		log.Warn("operator certificate expired, attempting re-bootstrap")
		return m.ClearAndRebootstrap(ctx)
	}
	if time.Until(leaf.NotAfter) >= renewalWindow && time.Until(caCert.NotAfter) >= renewalWindow {
		return nil
	}

	log.Info("operator certificate expiring soon, renewing", "hoursLeft", time.Until(leaf.NotAfter).Hours())
	return m.renew(ctx, drives)
}

func (m *IdentityManager) renew(ctx context.Context, drives []fswire.DriveInfo) error {
	csrPEM, keyPEM, err := mtls.GenerateCSR(m.cfg.ClusterName, 2048)
	if err != nil {
		return fmt.Errorf("generate renewal CSR: %w", err)
	}

	if drives == nil {
		drives = []fswire.DriveInfo{}
	}
	reqBody, err := json.Marshal(&bootstrapRequest{
		Hostname:        m.cfg.ClusterName,
		CSR:             base64.StdEncoding.EncodeToString(csrPEM),
		Drives:          drives,
		OperatingSystem: operatorOS,
	})
	if err != nil {
		return fmt.Errorf("marshal renewal request: %w", err)
	}

	var parsed bootstrapResponse
	if err := m.doAgentHTTP(ctx, http.MethodPost, "/plus/agent/renew", reqBody, &parsed); err != nil {
		return fmt.Errorf("renew certificate: %w", err)
	}

	caPEM, err := base64.StdEncoding.DecodeString(parsed.CA)
	if err != nil {
		return fmt.Errorf("decode renewed CA: %w", err)
	}
	certPEM, err := base64.StdEncoding.DecodeString(parsed.Cert)
	if err != nil {
		return fmt.Errorf("decode renewed cert: %w", err)
	}

	if err := mtls.ValidateClientCredentials(certPEM, keyPEM, caPEM); err != nil {
		return fmt.Errorf("validate renewed credentials: %w", err)
	}

	m.mu.RLock()
	prevCA := m.caPEM
	legacyCA := m.legacyCAPEM
	host := m.serverHost
	m.mu.RUnlock()

	if len(prevCA) > 0 && !bytes.Equal(prevCA, caPEM) {
		legacyCA = prevCA
	}

	tlsCfg, err := mtls.BuildClientTLS(certPEM, keyPEM, caPEM, legacyCA)
	if err != nil {
		return fmt.Errorf("build renewed TLS config: %w", err)
	}

	if err := m.saveCertSecret(ctx, host, certPEM, keyPEM, caPEM, legacyCA); err != nil {
		return err
	}

	m.mu.Lock()
	m.caPEM = caPEM
	m.legacyCAPEM = legacyCA
	m.certPEM = certPEM
	m.keyPEM = keyPEM
	m.setTLSConfigLocked(tlsCfg)
	m.mu.Unlock()

	log.Info("operator certificate renewed successfully")
	return nil
}

// SyncTargets reports the current list of annotated PVCs to PBS Plus as drives on the cluster agent.
func (m *IdentityManager) SyncTargets(ctx context.Context, drives []fswire.DriveInfo) error {
	if drives == nil {
		drives = []fswire.DriveInfo{}
	}
	body, err := json.Marshal(&targetSyncRequest{
		Hostname:        m.cfg.ClusterName,
		Drives:          drives,
		OperatingSystem: operatorOS,
	})
	if err != nil {
		return fmt.Errorf("marshal target sync request: %w", err)
	}
	return m.doAgentHTTP(ctx, http.MethodPost, "/api2/json/d2d/target/agent", body, nil)
}

// AgentRestoreRequest asks PBS Plus to create and start a one-shot restore job for a Kubernetes target.
type AgentRestoreRequest struct {
	ID                   string   `json:"id"`
	Store                string   `json:"store"`
	Namespace            string   `json:"namespace,omitempty"`
	DestTarget           string   `json:"dest_target"`
	SourceTarget         string   `json:"source_target,omitempty"`
	BackupJob            string   `json:"backup_job,omitempty"`
	Snapshot             string   `json:"snapshot,omitempty"`
	AllowedSourceTargets []string `json:"allowed_source_targets,omitempty"`
	SrcPath              string   `json:"src_path,omitempty"`
	DestSubpath          string   `json:"dest_subpath,omitempty"`
	Mode                 int      `json:"mode,omitempty"`
	SourceDatabase       string   `json:"source_database,omitempty"`
	DestinationDatabase  string   `json:"destination_database,omitempty"`
	ReplaceExisting      bool     `json:"replace_existing,omitempty"`
	Comment              string   `json:"comment,omitempty"`
}

// AgentRestoreResponse represents the state of an agent-triggered restore job on PBS Plus.
type AgentRestoreResponse struct {
	ID        string `json:"id"`
	Snapshot  string `json:"snapshot"`
	UPID      string `json:"upid,omitempty"`
	State     string `json:"state,omitempty"`
	JobStatus string `json:"job_status,omitempty"`
}

// TriggerAgentRestore submits a restore request to PBS Plus via the operator's authenticated mTLS channel.
func (m *IdentityManager) TriggerAgentRestore(ctx context.Context, req AgentRestoreRequest) (AgentRestoreResponse, error) {
	body, err := json.Marshal(&req)
	if err != nil {
		return AgentRestoreResponse{}, fmt.Errorf("marshal agent restore request: %w", err)
	}
	var resp AgentRestoreResponse
	if err := m.doAgentHTTP(ctx, http.MethodPost, "/plus/agent/restore", body, &resp); err != nil {
		return AgentRestoreResponse{}, err
	}
	return resp, nil
}

// GetAgentRestoreStatus fetches the current status of a restore job from PBS Plus.
func (m *IdentityManager) GetAgentRestoreStatus(ctx context.Context, restoreID string) (AgentRestoreResponse, error) {
	var resp AgentRestoreResponse
	path := "/plus/agent/restore/" + url.PathEscape(restoreID)
	if err := m.doAgentHTTP(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return AgentRestoreResponse{}, err
	}
	return resp, nil
}

// DeleteAgentRestore deletes a finished operator-managed restore job on PBS Plus.
func (m *IdentityManager) DeleteAgentRestore(ctx context.Context, restoreID string) error {
	path := "/plus/agent/restore/" + url.PathEscape(restoreID)
	return m.doAgentHTTP(ctx, http.MethodDelete, path, nil, nil)
}

type HTTPStatusError struct {
	StatusCode int
	Path       string
	Body       string
}

func (e *HTTPStatusError) Error() string {
	return fmt.Sprintf("server returned status %d for %s: %s", e.StatusCode, e.Path, e.Body)
}

func isHTTPStatus(err error, code int) bool {
	statusErr, ok := errors.AsType[*HTTPStatusError](err)
	return ok && statusErr.StatusCode == code
}

func (m *IdentityManager) doAgentHTTP(ctx context.Context, method, path string, body []byte, out any) error {
	m.mu.RLock()
	client := m.httpClient
	host := m.serverHost
	m.mu.RUnlock()
	if client == nil {
		return errors.New("TLS identity not initialized")
	}

	endpoint := fmt.Sprintf("https://%s%s", joinHostPort(host, m.cfg.AgentAPIPort), path)
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create request %s: %w", path, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-PBS-Agent", m.cfg.ClusterName)
	req.Header.Set("X-PBS-Plus-Version", m.cfg.Version)

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("request %s: %w", path, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return fmt.Errorf("read response %s: %w", path, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &HTTPStatusError{
			StatusCode: resp.StatusCode,
			Path:       path,
			Body:       strings.TrimSpace(string(raw)),
		}
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("decode response %s: %w", path, err)
		}
	}
	return nil
}

func (m *IdentityManager) resolveServerHost(ctx context.Context) error {
	serverURL := strings.TrimSpace(m.cfg.ServerURL)
	if serverURL == "" {
		m.mu.RLock()
		existingHost := m.serverHost
		m.mu.RUnlock()
		if existingHost != "" {
			return nil
		}

		secret, err := m.cfg.Clientset.CoreV1().Secrets(m.cfg.OperatorNamespace).Get(ctx, m.cfg.BootstrapSecret, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("read bootstrap secret %s/%s for server-url: %w", m.cfg.OperatorNamespace, m.cfg.BootstrapSecret, err)
		}
		serverURL = strings.TrimSpace(string(secret.Data[secretKeyServerURL]))
	}
	if serverURL == "" {
		return errors.New("server-url is required via --server-url or bootstrap secret")
	}
	host, err := parseServerHost(serverURL)
	if err != nil {
		return fmt.Errorf("parse server URL %q: %w", serverURL, err)
	}
	m.mu.Lock()
	m.serverHost = host
	m.mu.Unlock()
	return nil
}

func (m *IdentityManager) loadCertSecret(ctx context.Context) (bool, error) {
	secret, err := m.cfg.Clientset.CoreV1().Secrets(m.cfg.OperatorNamespace).Get(ctx, m.cfg.CertSecret, metav1.GetOptions{})
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("read cert secret %s/%s: %w", m.cfg.OperatorNamespace, m.cfg.CertSecret, err)
	}

	caPEM := secret.Data[certKeyCA]
	certPEM := secret.Data[certKeyCert]
	keyPEM := secret.Data[certKeyPrivate]
	legacyCA := secret.Data[certKeyLegacyCA]
	if len(caPEM) == 0 || len(certPEM) == 0 || len(keyPEM) == 0 {
		return false, nil
	}

	tlsCfg, err := mtls.BuildClientTLS(certPEM, keyPEM, caPEM, legacyCA)
	if err != nil {
		log.Warn("stored operator cert secret is invalid; will re-bootstrap", "error", err.Error())
		return false, nil
	}

	if leaf, err := mtls.ParseCertInfo(certPEM); err != nil || leaf.Subject.CommonName != m.cfg.ClusterName {
		storedName := ""
		if err == nil {
			storedName = leaf.Subject.CommonName
		}
		log.Warn("stored operator cert belongs to another cluster name; will re-bootstrap", "stored", storedName, "cluster", m.cfg.ClusterName)
		return false, nil
	}

	var storedHost string
	if storedServer := strings.TrimSpace(string(secret.Data[secretKeyServerURL])); storedServer != "" {
		if parsedHost, err := parseServerHost(storedServer); err == nil {
			storedHost = parsedHost
		}
	}

	m.mu.Lock()
	if m.serverHost == "" && storedHost != "" {
		m.serverHost = storedHost
	}
	m.caPEM = caPEM
	m.legacyCAPEM = legacyCA
	m.certPEM = certPEM
	m.keyPEM = keyPEM
	m.setTLSConfigLocked(tlsCfg)
	m.mu.Unlock()

	return true, nil
}

func (m *IdentityManager) saveCertSecret(ctx context.Context, serverHost string, certPEM, keyPEM, caPEM, legacyCAPEM []byte) error {
	data := map[string][]byte{
		certKeyCA:      caPEM,
		certKeyCert:    certPEM,
		certKeyPrivate: keyPEM,
	}
	if serverHost != "" {
		data[secretKeyServerURL] = []byte(serverHost)
	}
	if len(legacyCAPEM) > 0 {
		data[certKeyLegacyCA] = legacyCAPEM
	}

	secretsClient := m.cfg.Clientset.CoreV1().Secrets(m.cfg.OperatorNamespace)
	existing, err := secretsClient.Get(ctx, m.cfg.CertSecret, metav1.GetOptions{})
	if err != nil {
		if !k8serrors.IsNotFound(err) {
			return fmt.Errorf("get cert secret %s/%s: %w", m.cfg.OperatorNamespace, m.cfg.CertSecret, err)
		}
		secret := &corev1.Secret{
			Name:      m.cfg.CertSecret,
			Namespace: m.cfg.OperatorNamespace,
			Labels: map[string]string{
				ManagedByLabel: ManagedByValue,
				ComponentLabel: "operator-identity",
			},
			Type: corev1.SecretTypeOpaque,
			Data: data,
		}
		if _, err := secretsClient.Create(ctx, secret, metav1.CreateOptions{}); err != nil {
			return fmt.Errorf("create cert secret %s/%s: %w", m.cfg.OperatorNamespace, m.cfg.CertSecret, err)
		}
		return nil
	}

	updated := existing.DeepCopy()
	updated.Data = data
	if _, err := secretsClient.Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("update cert secret %s/%s: %w", m.cfg.OperatorNamespace, m.cfg.CertSecret, err)
	}
	return nil
}

func bootstrapTLSConfig(expectedFingerprint string) *tls.Config {
	cfg := crypto.FIPSClientTLSConfig(tls.VersionTLS12)
	cfg.InsecureSkipVerify = true //nolint:gosec
	fp := normalizeFingerprint(expectedFingerprint)
	if fp == "" {
		log.Warn("bootstrap: no CA fingerprint pinned, TLS verification disabled")
		return cfg
	}
	cfg.VerifyConnection = func(cs tls.ConnectionState) error {
		for _, cert := range cs.PeerCertificates {
			sum := sha256.Sum256(cert.Raw)
			if strings.EqualFold(hex.EncodeToString(sum[:]), fp) {
				return nil
			}
		}
		return errors.New("bootstrap: server certificate fingerprint does not match pinned fingerprint")
	}
	return cfg
}

func normalizeFingerprint(raw string) string {
	cleaned := strings.ReplaceAll(strings.TrimSpace(raw), ":", "")
	return strings.ToLower(cleaned)
}

func parseServerHost(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", errors.New("empty server URL")
	}
	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	host := u.Hostname()
	if host == "" {
		return "", fmt.Errorf("missing host in %q", raw)
	}
	return host, nil
}

func joinHostPort(host, port string) string {
	return net.JoinHostPort(host, strings.TrimPrefix(port, ":"))
}
