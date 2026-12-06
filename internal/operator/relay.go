package operator

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/crypto"
	"github.com/pbs-plus/pbs-plus/internal/log"
	authv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const (
	WorkerTokenAudience = "pbs-plus-operator"
	relayAuthLineLimit  = 64 * 1024
)

type relayAuthRequest struct {
	BackupID  string `json:"backup_id,omitempty"`
	RestoreID string `json:"restore_id,omitempty"`
	Kind      string `json:"kind,omitempty"`
	Token     string `json:"token"`
}

func (r relayAuthRequest) sessionKey() (string, string) {
	if strings.EqualFold(r.Kind, "restore") || r.RestoreID != "" {
		id := r.RestoreID
		if id == "" {
			id = r.BackupID
		}
		if id == "" {
			return "", ""
		}
		return restoreSessionKey(id), id
	}
	return r.BackupID, r.BackupID
}

type relayAuthResponse struct {
	OK    bool   `json:"ok"`
	Error string `json:"error,omitempty"`
}

// VerifiedWorkerIdentity is the Kubernetes pod identity proven by TokenReview.
type VerifiedWorkerIdentity struct {
	Namespace string
	PodName   string
	PodUID    string
}

// TokenVerifier validates a worker's projected Kubernetes ServiceAccount token.
type TokenVerifier interface {
	VerifyWorkerToken(ctx context.Context, token string) (VerifiedWorkerIdentity, error)
}

type kubeTokenVerifier struct {
	clientset kubernetes.Interface
}

func NewKubeTokenVerifier(clientset kubernetes.Interface) TokenVerifier {
	return &kubeTokenVerifier{clientset: clientset}
}

func (v *kubeTokenVerifier) VerifyWorkerToken(ctx context.Context, token string) (VerifiedWorkerIdentity, error) {
	if strings.TrimSpace(token) == "" {
		return VerifiedWorkerIdentity{}, errors.New("empty worker token")
	}

	tr := &authv1.TokenReview{
		Spec: authv1.TokenReviewSpec{
			Token:     token,
			Audiences: []string{WorkerTokenAudience},
		},
	}

	res, err := v.clientset.AuthenticationV1().TokenReviews().Create(ctx, tr, metav1.CreateOptions{})
	if err != nil {
		return VerifiedWorkerIdentity{}, fmt.Errorf("create TokenReview: %w", err)
	}
	if !res.Status.Authenticated {
		msg := res.Status.Error
		if msg == "" {
			msg = "token not authenticated"
		}
		return VerifiedWorkerIdentity{}, fmt.Errorf("worker token rejected: %s", msg)
	}

	ns, err := parseServiceAccountNamespace(res.Status.User.Username)
	if err != nil {
		return VerifiedWorkerIdentity{}, err
	}

	podName := firstExtra(res.Status.User.Extra, "authentication.kubernetes.io/pod-name")
	podUID := firstExtra(res.Status.User.Extra, "authentication.kubernetes.io/pod-uid")
	if podName == "" || podUID == "" {
		return VerifiedWorkerIdentity{}, errors.New("worker token missing bound pod identity claims")
	}

	return VerifiedWorkerIdentity{
		Namespace: ns,
		PodName:   podName,
		PodUID:    podUID,
	}, nil
}

func parseServiceAccountNamespace(username string) (string, error) {
	const prefix = "system:serviceaccount:"
	if !strings.HasPrefix(username, prefix) {
		return "", fmt.Errorf("unexpected token username %q", username)
	}
	rest := strings.TrimPrefix(username, prefix)
	ns, _, ok := strings.Cut(rest, ":")
	if !ok || ns == "" {
		return "", fmt.Errorf("invalid serviceaccount username %q", username)
	}
	return ns, nil
}

func firstExtra(extra map[string]authv1.ExtraValue, key string) string {
	vals := extra[key]
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
}

// RelaySessionLookup validates an incoming worker against active sessions and registers the bridge closer.
type RelaySessionLookup interface {
	AuthorizeWorker(ctx context.Context, sessionKey string, id VerifiedWorkerIdentity) error
	MarkStreamConnected(sessionKey string, closeFn func())
}

// RelayStreamCloseNotifier is an optional hook notified when a bridged stream finishes.
type RelayStreamCloseNotifier interface {
	OnStreamClosed(sessionKey string)
}

// Relay terminates internal TLS connections from ephemeral worker pods, authenticates them via TokenReview,
// dials PBS Plus :8008 using the operator's mTLS certificate, and bridges the two streams.
type Relay struct {
	addr         string
	verifier     TokenVerifier
	sessions     RelaySessionLookup
	dialUpstream func(ctx context.Context) (net.Conn, error)

	tlsCert     tls.Certificate
	fingerprint string

	mu       sync.Mutex
	listener net.Listener
}

func NewRelay(
	addr string,
	verifier TokenVerifier,
	sessions RelaySessionLookup,
	dialUpstream func(ctx context.Context) (net.Conn, error),
) (*Relay, error) {
	if addr == "" {
		addr = ":9443"
	}
	cert, fp, err := generateEphemeralRelayCert()
	if err != nil {
		return nil, fmt.Errorf("generate relay TLS cert: %w", err)
	}
	return &Relay{
		addr:         addr,
		verifier:     verifier,
		sessions:     sessions,
		dialUpstream: dialUpstream,
		tlsCert:      cert,
		fingerprint:  fp,
	}, nil
}

// CAFingerprint returns the hex SHA-256 fingerprint of the relay's ephemeral TLS certificate for worker pinning.
func (r *Relay) CAFingerprint() string {
	return r.fingerprint
}

// Addr returns the bound listener address once Start has bound the socket.
func (r *Relay) Addr() string {
	r.mu.Lock()
	ln := r.listener
	r.mu.Unlock()
	if ln == nil {
		return r.addr
	}
	return ln.Addr().String()
}

// Start binds the TLS listener and serves incoming worker connections until ctx is canceled.
func (r *Relay) Start(ctx context.Context) error {
	tlsCfg := crypto.FIPSServerTLSConfig()
	tlsCfg.MinVersion = tls.VersionTLS13
	tlsCfg.Certificates = []tls.Certificate{r.tlsCert}

	ln, err := tls.Listen("tcp", r.addr, tlsCfg)
	if err != nil {
		return fmt.Errorf("listen relay %s: %w", r.addr, err)
	}

	r.mu.Lock()
	r.listener = ln
	r.mu.Unlock()

	log.Info("operator worker relay listening", "addr", ln.Addr().String())

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	go r.acceptLoop(ctx, ln)
	return nil
}

// Close closes the relay listener.
func (r *Relay) Close() error {
	r.mu.Lock()
	ln := r.listener
	r.mu.Unlock()
	if ln != nil {
		return ln.Close()
	}
	return nil
}

func (r *Relay) acceptLoop(ctx context.Context, ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			log.Warn("relay accept error", "error", err.Error())
			continue
		}
		go r.handleConn(ctx, conn)
	}
}

func (r *Relay) handleConn(ctx context.Context, workerConn net.Conn) {
	defer func() { _ = workerConn.Close() }()

	if err := workerConn.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
		return
	}

	br := bufio.NewReaderSize(workerConn, relayAuthLineLimit)
	line, err := br.ReadBytes('\n')
	if err != nil {
		log.Warn("relay failed reading worker auth line", "error", err.Error())
		return
	}

	var authReq relayAuthRequest
	if err := json.Unmarshal(bytesTrimSpace(line), &authReq); err != nil {
		writeRelayAuthResp(workerConn, relayAuthResponse{OK: false, Error: "invalid auth payload"})
		return
	}
	sessionKey, jobID := authReq.sessionKey()
	if sessionKey == "" {
		writeRelayAuthResp(workerConn, relayAuthResponse{OK: false, Error: "missing session identifier"})
		return
	}

	verifyCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	id, err := r.verifier.VerifyWorkerToken(verifyCtx, authReq.Token)
	cancel()
	if err != nil {
		log.Warn("relay worker authentication failed", "session", sessionKey, "error", err.Error())
		writeRelayAuthResp(workerConn, relayAuthResponse{OK: false, Error: "authentication failed"})
		return
	}

	authzCtx, authzCancel := context.WithTimeout(ctx, 10*time.Second)
	err = r.sessions.AuthorizeWorker(authzCtx, sessionKey, id)
	authzCancel()
	if err != nil {
		log.Warn("relay worker authorization failed", "session", sessionKey, "pod", id.Namespace+"/"+id.PodName, "error", err.Error())
		writeRelayAuthResp(workerConn, relayAuthResponse{OK: false, Error: err.Error()})
		return
	}

	dialCtx, dialCancel := context.WithTimeout(ctx, 30*time.Second)
	upstreamConn, err := r.dialUpstream(dialCtx)
	dialCancel()
	if err != nil {
		log.Error(err, "relay failed dialing PBS Plus upstream", "session", sessionKey)
		writeRelayAuthResp(workerConn, relayAuthResponse{OK: false, Error: "upstream connection failed"})
		return
	}
	defer func() { _ = upstreamConn.Close() }()

	if !writeRelayAuthResp(workerConn, relayAuthResponse{OK: true}) {
		return
	}

	// Clear handshake deadline before entering streaming relay mode.
	if err := workerConn.SetDeadline(time.Time{}); err != nil {
		return
	}

	var closeOnce sync.Once
	closeBoth := func() {
		closeOnce.Do(func() {
			_ = workerConn.Close()
			_ = upstreamConn.Close()
		})
	}
	r.sessions.MarkStreamConnected(sessionKey, closeBoth)
	if notifier, ok := r.sessions.(RelayStreamCloseNotifier); ok {
		defer notifier.OnStreamClosed(sessionKey)
	}

	log.Info("relay bridging worker stream to PBS Plus", "jobID", jobID, "pod", id.Namespace+"/"+id.PodName)

	// Wrap workerConn so any bytes already buffered in br are drained first.
	workerReader := &bufferedConn{Conn: workerConn, r: br}

	var wg sync.WaitGroup
	wg.Go(func() {
		_, _ = io.Copy(upstreamConn, workerReader)
		closeBoth()
	})
	wg.Go(func() {
		_, _ = io.Copy(workerConn, upstreamConn)
		closeBoth()
	})

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-ctx.Done():
		closeBoth()
		<-done
	case <-done:
	}

	log.Info("relay stream closed", "jobID", jobID, "pod", id.Namespace+"/"+id.PodName)
}

func writeRelayAuthResp(w io.Writer, resp relayAuthResponse) bool {
	b, err := json.Marshal(resp)
	if err != nil {
		return false
	}
	b = append(b, '\n')
	_, err = w.Write(b)
	return err == nil
}

func bytesTrimSpace(b []byte) []byte {
	return []byte(strings.TrimSpace(string(b)))
}

type bufferedConn struct {
	net.Conn
	r io.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) {
	return c.r.Read(p)
}

func generateEphemeralRelayCert() (tls.Certificate, string, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, "", err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	if err != nil {
		return tls.Certificate{}, "", err
	}
	now := time.Now()
	tpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			Organization: []string{"PBS Plus Operator"},
			CommonName:   "pbs-plus-operator-relay",
		},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		DNSNames:              []string{"pbs-plus-operator", "localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, "", err
	}
	sum := sha256.Sum256(der)
	fp := hex.EncodeToString(sum[:])

	cert := tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  key,
	}
	return cert, fp, nil
}
