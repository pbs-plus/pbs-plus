package operator

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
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
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pbs-plus-bootstrap",
			Namespace: "pbs-plus-operator",
		},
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
		ObjectMeta: metav1.ObjectMeta{Name: "pbs-plus-bootstrap", Namespace: "pbs-plus-operator"},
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

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
