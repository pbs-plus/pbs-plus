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
