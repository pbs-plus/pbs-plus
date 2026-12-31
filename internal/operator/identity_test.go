package operator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/mtls"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestIdentityManagerBootstrapPersistReloadAndSync(t *testing.T) {
	certDir := t.TempDir()
	srvCertPath, srvKeyPath, caCertPath, caKeyPath, err := mtls.EnsureLocalCAAndServerCert(certDir, "PBS Test", "PBS Test CA", 2048, 30)
	if err != nil {
		t.Fatalf("generate test CA/server cert: %v", err)
	}
	caCertPEM, err := os.ReadFile(caCertPath)
	if err != nil {
		t.Fatal(err)
	}
	caKeyPEM, err := os.ReadFile(caKeyPath)
	if err != nil {
		t.Fatal(err)
	}

	var syncedDrives []fswire.DriveInfo
	var bootstrapCalls int

	mux := http.NewServeMux()
	mux.HandleFunc("/plus/agent/bootstrap", func(w http.ResponseWriter, r *http.Request) {
		bootstrapCalls++
		if r.Header.Get("Authorization") != "Bearer test-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var req bootstrapRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if req.OperatingSystem != "kubernetes" || (req.Hostname != "prod-k8s" && req.Hostname != "renamed-k8s") {
			http.Error(w, "unexpected host/os", http.StatusBadRequest)
			return
		}
		csrPEM, err := base64.StdEncoding.DecodeString(req.CSR)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		signed, err := mtls.SignCSR(caCertPEM, caKeyPEM, csrPEM, 30, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(bootstrapResponse{
			Cert: base64.StdEncoding.EncodeToString(signed),
			CA:   base64.StdEncoding.EncodeToString(caCertPEM),
		})
	})
	mux.HandleFunc("/api2/json/d2d/target/agent", func(w http.ResponseWriter, r *http.Request) {
		var req targetSyncRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		syncedDrives = req.Drives
		_ = json.NewEncoder(w).Encode(map[string]bool{"success": true})
	})

	serverTLS, err := mtls.BuildServerTLS(srvCertPath, srvKeyPath, caCertPath, "", nil, 0, false)
	if err != nil {
		t.Fatalf("build server TLS: %v", err)
	}
	srv := httptest.NewUnstartedServer(mux)
	srv.TLS = serverTLS
	srv.StartTLS()
	defer srv.Close()

	srvCertParsed, err := mtls.ParseCertInfo(mustReadFile(t, srvCertPath))
	if err != nil {
		t.Fatal(err)
	}
	fpBytes := sha256.Sum256(srvCertParsed.Raw)
	fpHex := hex.EncodeToString(fpBytes[:])

	host, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}

	cs := fake.NewSimpleClientset(&corev1.Secret{
		Name:      "pbs-plus-bootstrap",
		Namespace: "pbs-plus-operator",
		Data: map[string][]byte{
			secretKeyServerURL:     []byte("https://" + host + ":8008"),
			secretKeyBootstrapTok:  []byte("test-token"),
			secretKeyCAFingerprint: []byte(fpHex),
		},
	})

	idMgr := NewIdentityManager(IdentityConfig{
		Clientset:         cs,
		OperatorNamespace: "pbs-plus-operator",
		ClusterName:       "prod-k8s",
		AgentAPIPort:      ":" + port,
		Version:           "v1.0.0-test",
	})

	ctx := context.Background()
	if err := idMgr.EnsureReady(ctx); err != nil {
		t.Fatalf("EnsureReady bootstrap failed: %v", err)
	}
	if bootstrapCalls != 1 {
		t.Fatalf("bootstrapCalls = %d, want 1", bootstrapCalls)
	}

	// Cert secret must be persisted in operator namespace.
	certSec, err := cs.CoreV1().Secrets("pbs-plus-operator").Get(ctx, "pbs-plus-operator-certs", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("cert secret not created: %v", err)
	}
	if len(certSec.Data[certKeyCert]) == 0 || len(certSec.Data[certKeyPrivate]) == 0 || len(certSec.Data[certKeyCA]) == 0 {
		t.Fatal("cert secret missing PEM keys")
	}
	if string(certSec.Data[secretKeyServerURL]) != host {
		t.Fatalf("cert secret server-url = %q, want %q", string(certSec.Data[secretKeyServerURL]), host)
	}

	// A fresh IdentityManager should reload from Secret without re-bootstrapping (even if bootstrap token is deleted and ServerURL flag is omitted).
	if err := cs.CoreV1().Secrets("pbs-plus-operator").Delete(ctx, "pbs-plus-bootstrap", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	idMgr2 := NewIdentityManager(IdentityConfig{
		Clientset:         cs,
		OperatorNamespace: "pbs-plus-operator",
		ClusterName:       "prod-k8s",
		AgentAPIPort:      ":" + port,
		Version:           "v1.0.0-test",
	})
	if err := idMgr2.EnsureReady(ctx); err != nil {
		t.Fatalf("EnsureReady reload failed: %v", err)
	}
	if bootstrapCalls != 1 {
		t.Fatalf("expected reload without bootstrap, bootstrapCalls = %d", bootstrapCalls)
	}

	// Sync targets over mTLS.
	drives := []fswire.DriveInfo{{Letter: "default/data", VolumeName: "data", Type: "Kubernetes PVC"}}
	if err := idMgr2.SyncTargets(ctx, drives); err != nil {
		t.Fatalf("SyncTargets failed: %v", err)
	}
	if len(syncedDrives) != 1 || syncedDrives[0].Letter != "default/data" {
		t.Fatalf("unexpected synced drives: %+v", syncedDrives)
	}

	if _, err := cs.CoreV1().Secrets("pbs-plus-operator").Create(ctx, &corev1.Secret{
		Name: "pbs-plus-bootstrap", Namespace: "pbs-plus-operator",
		Data: map[string][]byte{
			secretKeyServerURL:     []byte("https://" + host + ":8008"),
			secretKeyBootstrapTok:  []byte("test-token"),
			secretKeyCAFingerprint: []byte(fpHex),
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	idMgr3 := NewIdentityManager(IdentityConfig{
		Clientset:         cs,
		OperatorNamespace: "pbs-plus-operator",
		ClusterName:       "renamed-k8s",
		AgentAPIPort:      ":" + port,
		Version:           "v1.0.0-test",
	})
	if err := idMgr3.EnsureReady(ctx); err != nil {
		t.Fatalf("EnsureReady after cluster rename failed: %v", err)
	}
	if bootstrapCalls != 2 {
		t.Fatalf("a stored cert for another cluster name must re-bootstrap, bootstrapCalls = %d", bootstrapCalls)
	}
	renamed, err := cs.CoreV1().Secrets("pbs-plus-operator").Get(ctx, "pbs-plus-operator-certs", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := mtls.ParseCertInfo(renamed.Data[certKeyCert])
	if err != nil {
		t.Fatal(err)
	}
	if leaf.Subject.CommonName != "renamed-k8s" {
		t.Fatalf("stored cert CN = %q, want renamed-k8s", leaf.Subject.CommonName)
	}
}

func generateTestCA(t *testing.T, commonName string) (certPEM, keyPEM []byte) {
	t.Helper()
	certPath, keyPath, err := mtls.EnsureLocalCA(t.TempDir(), "PBS Test", commonName, 2048, 365)
	if err != nil {
		t.Fatalf("generate CA %q: %v", commonName, err)
	}
	return mustReadFile(t, certPath), mustReadFile(t, keyPath)
}

func TestIdentityManagerRenewValidatesCredentialsAndKeepsLegacyCA(t *testing.T) {
	legacyCAPEM, legacyKeyPEM := generateTestCA(t, "Legacy CA")
	newCAPEM, newKeyPEM := generateTestCA(t, "New CA")

	caDir := t.TempDir()
	currentCertPath, currentKeyPath, err := mtls.EnsureLocalCA(caDir, "PBS Test", "Current CA", 2048, 365)
	if err != nil {
		t.Fatal(err)
	}
	currentCAPEM := mustReadFile(t, currentCertPath)
	currentKeyPEM := mustReadFile(t, currentKeyPath)
	srvCertPath, srvKeyPath, err := mtls.EnsureServerCertUsingExistingCA(caDir, "PBS Test", 2048, 365, currentCertPath, currentKeyPath)
	if err != nil {
		t.Fatal(err)
	}
	prevCAPath := filepath.Join(caDir, "prev-ca.crt")
	if err := os.WriteFile(prevCAPath, bytes.Join([][]byte{legacyCAPEM, newCAPEM}, nil), 0o644); err != nil {
		t.Fatal(err)
	}
	serverTLS, err := mtls.BuildServerTLS(srvCertPath, srvKeyPath, currentCertPath, prevCAPath, nil, tls.VerifyClientCertIfGiven, false)
	if err != nil {
		t.Fatalf("build server TLS: %v", err)
	}

	clientAuth := []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	var signerMu sync.Mutex
	signerCAPEM, signerKeyPEM := currentCAPEM, currentKeyPEM
	renewDefect := ""
	setSigner := func(caPEM, keyPEM []byte) {
		signerMu.Lock()
		signerCAPEM, signerKeyPEM = caPEM, keyPEM
		signerMu.Unlock()
	}
	setRenewDefect := func(defect string) {
		signerMu.Lock()
		renewDefect = defect
		signerMu.Unlock()
	}

	sign := func(w http.ResponseWriter, r *http.Request) {
		var req bootstrapRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		csrPEM, err := base64.StdEncoding.DecodeString(req.CSR)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		signerMu.Lock()
		caPEM, keyPEM, defect := signerCAPEM, signerKeyPEM, renewDefect
		signerMu.Unlock()
		returnedCAPEM := caPEM

		isRenew := r.URL.Path == "/plus/agent/renew"
		if isRenew && defect == "mismatch" {
			if csrPEM, _, err = mtls.GenerateCSR(req.Hostname, 2048); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
		}
		if isRenew && defect == "foreign" {
			caPEM, keyPEM = legacyCAPEM, legacyKeyPEM
		}

		signed, err := mtls.SignCSR(caPEM, keyPEM, csrPEM, 365, clientAuth)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		certPEM := signed
		if isRenew && defect == "garbage" {
			certPEM = []byte("not a certificate")
		}
		_ = json.NewEncoder(w).Encode(bootstrapResponse{
			Cert: base64.StdEncoding.EncodeToString(certPEM),
			CA:   base64.StdEncoding.EncodeToString(returnedCAPEM),
		})
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/plus/agent/bootstrap", sign)
	mux.HandleFunc("/plus/agent/renew", sign)
	mux.HandleFunc("/api2/json/d2d/target/agent", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"success":true}`))
	})

	srv := httptest.NewUnstartedServer(mux)
	srv.TLS = serverTLS
	srv.StartTLS()
	defer srv.Close()

	host, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	cs := fake.NewSimpleClientset(&corev1.Secret{
		Name:      "pbs-plus-bootstrap",
		Namespace: "pbs-plus-operator",
		Data: map[string][]byte{
			secretKeyServerURL:    []byte("https://" + host + ":8008"),
			secretKeyBootstrapTok: []byte("test-token"),
		},
	})
	idMgr := NewIdentityManager(IdentityConfig{
		Clientset:         cs,
		OperatorNamespace: "pbs-plus-operator",
		ClusterName:       "prod-k8s",
		AgentAPIPort:      ":" + port,
		Version:           "v1.0.0-test",
	})

	ctx := context.Background()
	if err := idMgr.EnsureReady(ctx); err != nil {
		t.Fatalf("EnsureReady bootstrap failed: %v", err)
	}
	idMgr.mu.Lock()
	idMgr.legacyCAPEM = legacyCAPEM
	idMgr.mu.Unlock()

	checkIdentity := func(step string, wantCAPEM, wantLegacyCAPEM []byte) {
		t.Helper()
		idMgr.mu.RLock()
		certPEM, keyPEM, caPEM, legacyPEM := idMgr.certPEM, idMgr.keyPEM, idMgr.caPEM, idMgr.legacyCAPEM
		idMgr.mu.RUnlock()
		if !bytes.Equal(caPEM, wantCAPEM) {
			t.Fatalf("%s: active CA does not match the expected one", step)
		}
		if !bytes.Equal(legacyPEM, wantLegacyCAPEM) {
			t.Fatalf("%s: legacy CA does not match the expected one", step)
		}
		if err := mtls.ValidateClientCredentials(certPEM, keyPEM, caPEM); err != nil {
			t.Fatalf("%s: stored credentials invalid: %v", step, err)
		}
		secret, err := cs.CoreV1().Secrets("pbs-plus-operator").Get(ctx, "pbs-plus-operator-certs", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("%s: read cert secret: %v", step, err)
		}
		if !bytes.Equal(secret.Data[certKeyCA], caPEM) || !bytes.Equal(secret.Data[certKeyLegacyCA], legacyPEM) ||
			!bytes.Equal(secret.Data[certKeyCert], certPEM) || !bytes.Equal(secret.Data[certKeyPrivate], keyPEM) {
			t.Fatalf("%s: persisted secret does not match in-memory identity", step)
		}
	}

	bootstrappedCert := bytes.Clone(idMgr.certPEM)
	if err := idMgr.renew(ctx, nil); err != nil {
		t.Fatalf("leaf-only renewal failed: %v", err)
	}
	if bytes.Equal(idMgr.certPEM, bootstrappedCert) {
		t.Fatal("leaf-only renewal must issue a new leaf certificate")
	}
	checkIdentity("leaf-only renewal", currentCAPEM, legacyCAPEM)

	setSigner(newCAPEM, newKeyPEM)
	if err := idMgr.renew(ctx, nil); err != nil {
		t.Fatalf("CA rotation renewal failed: %v", err)
	}
	checkIdentity("CA rotation", newCAPEM, currentCAPEM)
	if err := idMgr.SyncTargets(ctx, nil); err != nil {
		t.Fatalf("SyncTargets after CA rotation failed: %v", err)
	}

	idMgr.mu.RLock()
	certPEM, keyPEM := idMgr.certPEM, idMgr.keyPEM
	idMgr.mu.RUnlock()
	for _, defect := range []string{"mismatch", "garbage", "foreign"} {
		setRenewDefect(defect)
		err := idMgr.renew(ctx, nil)
		if err == nil {
			t.Fatalf("%s: renew must reject credentials with a %s defect", defect, defect)
		}
		if defect == "foreign" == errors.Is(err, mtls.ErrKeyPairMismatch) {
			t.Fatalf("%s: unexpected renew error: %v", defect, err)
		}
		checkIdentity(defect, newCAPEM, currentCAPEM)
		idMgr.mu.RLock()
		sameLeaf := bytes.Equal(idMgr.certPEM, certPEM) && bytes.Equal(idMgr.keyPEM, keyPEM)
		idMgr.mu.RUnlock()
		if !sameLeaf {
			t.Fatalf("%s: rejected renewal must not replace the stored leaf or key", defect)
		}
	}
	setRenewDefect("")
	if err := idMgr.SyncTargets(ctx, nil); err != nil {
		t.Fatalf("previous identity must remain usable after rejected renewals: %v", err)
	}
}

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestDoAgentHTTPReturnsTypedHTTPStatusError(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "restore job missing", http.StatusNotFound)
	}))
	defer srv.Close()

	host, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}

	idMgr := &IdentityManager{
		cfg: IdentityConfig{
			ClusterName:  "test-cluster",
			AgentAPIPort: ":" + port,
			Version:      "v1.0.0",
		},
		httpClient: srv.Client(),
		serverHost: host,
	}

	_, err = idMgr.GetAgentRestoreStatus(context.Background(), "rr-missing")
	if err == nil {
		t.Fatal("expected error for 404 response, got nil")
	}
	if !isHTTPStatus(err, http.StatusNotFound) {
		t.Fatalf("expected 404 HTTPStatusError, got %T: %v", err, err)
	}
	statusErr, ok := errors.AsType[*HTTPStatusError](err)
	if !ok {
		t.Fatalf("expected *HTTPStatusError, got %T", err)
	}
	if statusErr.StatusCode != http.StatusNotFound || statusErr.Body != "restore job missing" {
		t.Fatalf("unexpected HTTPStatusError: %+v", statusErr)
	}
}
