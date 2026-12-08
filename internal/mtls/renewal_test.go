package mtls

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"path/filepath"
	"testing"
	"time"
)

func writeCAWithWindow(t *testing.T, dir string, notBefore, notAfter time.Time) (*x509.Certificate, *rsa.PrivateKey) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject: pkix.Name{
			Organization: []string{"PBS Plus"},
			CommonName:   "PBS Plus CA",
		},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		MaxPathLen:            1,
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	if err := writePEM(filepath.Join(dir, "ca.crt"), "CERTIFICATE", der, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writePEM(filepath.Join(dir, "ca.key"), "RSA PRIVATE KEY", x509.MarshalPKCS1PrivateKey(key), 0o600); err != nil {
		t.Fatal(err)
	}
	return ca, key
}

func readCertPEM(t *testing.T, path string) *x509.Certificate {
	t.Helper()
	cert, err := ParseCertInfo(mustReadFile(t, path))
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	return cert
}

func TestSignCSRClampsLeafExpiryToCA(t *testing.T) {
	dir := t.TempDir()
	ca, _ := writeCAWithWindow(t, dir, time.Now().Add(-time.Hour), time.Now().Add(10*24*time.Hour))
	caCertPEM := mustReadFile(t, filepath.Join(dir, "ca.crt"))
	caKeyPEM := mustReadFile(t, filepath.Join(dir, "ca.key"))

	csrPEM, _, err := GenerateCSR("agent", 2048)
	if err != nil {
		t.Fatalf("GenerateCSR: %v", err)
	}
	leafPEM, err := SignCSR(caCertPEM, caKeyPEM, csrPEM, 365, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
	if err != nil {
		t.Fatalf("SignCSR: %v", err)
	}
	leaf, err := ParseCertInfo(leafPEM)
	if err != nil {
		t.Fatalf("ParseCertInfo: %v", err)
	}
	if !leaf.NotAfter.Equal(ca.NotAfter) {
		t.Fatalf("leaf NotAfter %s must equal CA NotAfter %s", leaf.NotAfter, ca.NotAfter)
	}
	if err := leaf.CheckSignatureFrom(ca); err != nil {
		t.Fatalf("leaf is not signed by the CA: %v", err)
	}
}

func TestSignLeafClampsLeafExpiryToCA(t *testing.T) {
	dir := t.TempDir()
	ca, caKey := writeCAWithWindow(t, dir, time.Now().Add(-time.Hour), time.Now().Add(10*24*time.Hour))
	leafKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate leaf key: %v", err)
	}
	der, err := signLeaf(ca, caKey, &leafKey.PublicKey, pkix.Name{CommonName: "server"}, 365,
		[]string{"localhost"}, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	if err != nil {
		t.Fatalf("signLeaf: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	if !leaf.NotAfter.Equal(ca.NotAfter) {
		t.Fatalf("leaf NotAfter %s must equal CA NotAfter %s", leaf.NotAfter, ca.NotAfter)
	}
}

func TestSignLeafKeepsShorterLeafExpiry(t *testing.T) {
	dir := t.TempDir()
	ca, caKey := writeCAWithWindow(t, dir, time.Now().Add(-time.Hour), time.Now().Add(365*24*time.Hour))
	leafKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate leaf key: %v", err)
	}
	der, err := signLeaf(ca, caKey, &leafKey.PublicKey, pkix.Name{CommonName: "server"}, 10,
		[]string{"localhost"}, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	if err != nil {
		t.Fatalf("signLeaf: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	if leaf.NotAfter.After(ca.NotAfter) {
		t.Fatalf("leaf NotAfter %s must not exceed CA NotAfter %s", leaf.NotAfter, ca.NotAfter)
	}
	if days := time.Until(leaf.NotAfter); days > 11*24*time.Hour || days < 9*24*time.Hour {
		t.Fatalf("leaf must keep its own 10-day validity, got %s", days)
	}
}

func TestEnsureLocalCASkipsExpiredCAAsSigner(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	expired, _ := writeCAWithWindow(t, dir, now.Add(-48*time.Hour), now.Add(-time.Hour))
	if err := writePEM(CrossCAPath(filepath.Join(dir, "ca.crt")), "CERTIFICATE", expired.Raw, 0o644); err != nil {
		t.Fatal(err)
	}

	caCertPath, caKeyPath, err := EnsureLocalCA(dir, "PBS Plus", "PBS Plus CA", 2048, 365)
	if err != nil {
		t.Fatalf("EnsureLocalCA: %v", err)
	}

	newCA := readCertPEM(t, caCertPath)
	if newCA.Equal(expired) {
		t.Fatal("expired CA was kept as the active CA")
	}
	if now := time.Now(); now.Before(newCA.NotBefore) || !now.Before(newCA.NotAfter) {
		t.Fatalf("new CA is not valid now: %s to %s", newCA.NotBefore, newCA.NotAfter)
	}
	if _, _, err := loadCAPair(caCertPath, caKeyPath); err != nil {
		t.Fatalf("new CA pair unusable: %v", err)
	}
	if fileExists(CrossCAPath(caCertPath)) {
		t.Fatal("stale cross-signed CA was not removed")
	}
	prevPath := filepath.Join(dir, "ca-prev.crt")
	if fileExists(prevPath) && readCertPEM(t, prevPath).Equal(expired) {
		t.Fatal("expired CA was stored as the previous CA")
	}

	serverCert, serverKey, _, _, err := EnsureLocalCAAndServerCert(dir, "PBS Plus", "PBS Plus CA", 2048, 365)
	if err != nil {
		t.Fatalf("EnsureLocalCAAndServerCert: %v", err)
	}
	chain, pool, err := loadServerCerts(serverCert, serverKey, caCertPath, filepath.Join(dir, "ca-prev.crt"))
	if err != nil {
		t.Fatalf("loadServerCerts: %v", err)
	}
	if len(chain.Certificate) != 2 {
		t.Fatalf("server chain must hold only the leaf and the new CA, got %d certs", len(chain.Certificate))
	}
	leaf, err := x509.ParseCertificate(chain.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots:     pool,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}); err != nil {
		t.Fatalf("server leaf does not verify against the new CA: %v", err)
	}
	if time.Now().Before(expired.NotAfter) {
		t.Fatal("test CA did not expire as expected")
	}
}
