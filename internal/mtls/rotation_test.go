package mtls

import (
	"crypto/sha256"
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"testing"
)

func writeTestCA(t *testing.T, dir string, validDays int) *x509.Certificate {
	t.Helper()
	der, key, ca, err := genCA("PBS Plus", "PBS Plus CA", validDays, 2048)
	if err != nil {
		t.Fatalf("genCA: %v", err)
	}
	if err := writePEM(filepath.Join(dir, "ca.crt"), "CERTIFICATE", der, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writePEM(filepath.Join(dir, "ca.key"), "RSA PRIVATE KEY", x509.MarshalPKCS1PrivateKey(key), 0o600); err != nil {
		t.Fatal(err)
	}
	return ca
}

func readCert(t *testing.T, path string) *x509.Certificate {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	block, _ := pem.Decode(data)
	if block == nil {
		t.Fatalf("%s: no PEM block", path)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	return cert
}

func verifyServerChain(t *testing.T, dir string, root *x509.Certificate) error {
	t.Helper()
	cert, _, err := loadServerCerts(
		filepath.Join(dir, "server.crt"),
		filepath.Join(dir, "server.key"),
		filepath.Join(dir, "ca.crt"),
		filepath.Join(dir, "ca-prev.crt"),
	)
	if err != nil {
		t.Fatalf("loadServerCerts: %v", err)
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	intermediates := x509.NewCertPool()
	for _, der := range cert.Certificate[1:] {
		c, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		intermediates.AddCert(c)
	}
	roots := x509.NewCertPool()
	roots.AddCert(root)
	_, err = leaf.Verify(x509.VerifyOptions{
		Roots:         roots,
		Intermediates: intermediates,
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	return err
}

func chainHasFingerprint(t *testing.T, dir string, want *x509.Certificate) bool {
	t.Helper()
	cert, _, err := loadServerCerts(
		filepath.Join(dir, "server.crt"),
		filepath.Join(dir, "server.key"),
		filepath.Join(dir, "ca.crt"),
		filepath.Join(dir, "ca-prev.crt"),
	)
	if err != nil {
		t.Fatalf("loadServerCerts: %v", err)
	}
	target := sha256.Sum256(want.Raw)
	for _, der := range cert.Certificate {
		if sha256.Sum256(der) == target {
			return true
		}
	}
	return false
}

func TestEnsureLocalCARotatesWithCrossSign(t *testing.T) {
	dir := t.TempDir()
	oldCA := writeTestCA(t, dir, 10)

	if _, _, _, _, err := EnsureLocalCAAndServerCert(dir, "PBS Plus", "PBS Plus CA", 2048, 365); err != nil {
		t.Fatalf("rotation failed: %v", err)
	}

	newCA := readCert(t, filepath.Join(dir, "ca.crt"))
	if newCA.Equal(oldCA) {
		t.Fatal("active CA was not rotated")
	}
	if !readCert(t, filepath.Join(dir, "ca-prev.crt")).Equal(oldCA) {
		t.Fatal("ca-prev.crt does not hold the previous CA")
	}
	if _, _, err := loadCAPair(filepath.Join(dir, "ca-prev.crt"), filepath.Join(dir, "ca-prev.key")); err != nil {
		t.Fatalf("previous CA pair unusable: %v", err)
	}

	if err := verifyServerChain(t, dir, oldCA); err != nil {
		t.Fatalf("agent trusting only the previous CA rejects the server: %v", err)
	}
	if err := verifyServerChain(t, dir, newCA); err != nil {
		t.Fatalf("agent trusting the new CA rejects the server: %v", err)
	}
	if !chainHasFingerprint(t, dir, oldCA) || !chainHasFingerprint(t, dir, newCA) {
		t.Fatal("server chain must carry both CA certs for fingerprint-pinned bootstrap")
	}

	if _, _, _, _, err := EnsureLocalCAAndServerCert(dir, "PBS Plus", "PBS Plus CA", 2048, 365); err != nil {
		t.Fatalf("second start failed: %v", err)
	}
	if !readCert(t, filepath.Join(dir, "ca.crt")).Equal(newCA) {
		t.Fatal("fresh CA rotated again on the next start")
	}
}

func TestEnsureLocalCAKeepsValidCA(t *testing.T) {
	dir := t.TempDir()
	ca := writeTestCA(t, dir, 365)
	if _, _, _, _, err := EnsureLocalCAAndServerCert(dir, "PBS Plus", "PBS Plus CA", 2048, 365); err != nil {
		t.Fatal(err)
	}
	if !readCert(t, filepath.Join(dir, "ca.crt")).Equal(ca) {
		t.Fatal("valid CA was replaced")
	}
	if fileExists(filepath.Join(dir, "ca-cross.crt")) || fileExists(filepath.Join(dir, "ca-prev.crt")) {
		t.Fatal("rotation artifacts written for a valid CA")
	}
}

func TestEnsureLocalCAResumesInterruptedRotation(t *testing.T) {
	dir := t.TempDir()
	oldCA := writeTestCA(t, dir, 10)
	for _, pair := range [][2]string{{"ca.crt", "ca-prev.crt"}, {"ca.key", "ca-prev.key"}} {
		if err := os.Rename(filepath.Join(dir, pair[0]), filepath.Join(dir, pair[1])); err != nil {
			t.Fatal(err)
		}
	}

	if _, _, _, _, err := EnsureLocalCAAndServerCert(dir, "PBS Plus", "PBS Plus CA", 2048, 365); err != nil {
		t.Fatalf("startup with only the previous CA failed: %v", err)
	}
	if err := verifyServerChain(t, dir, oldCA); err != nil {
		t.Fatalf("agent trusting the previous CA rejects the server: %v", err)
	}
}

func TestEnsureLocalCAMigratesMisnamedPrevCA(t *testing.T) {
	dir := t.TempDir()
	lostCA := writeTestCA(t, dir, 10)
	if err := os.Rename(filepath.Join(dir, "ca.crt"), filepath.Join(dir, "ca-prev.key")); err != nil {
		t.Fatal(err)
	}
	writeTestCA(t, dir, 365)

	if _, _, _, _, err := EnsureLocalCAAndServerCert(dir, "PBS Plus", "PBS Plus CA", 2048, 365); err != nil {
		t.Fatal(err)
	}
	if fileExists(filepath.Join(dir, "ca-prev.key")) {
		t.Fatal("misnamed ca-prev.key left in place")
	}
	if !readCert(t, filepath.Join(dir, "ca-prev.crt")).Equal(lostCA) {
		t.Fatal("previous CA cert not migrated to ca-prev.crt")
	}
	if !chainHasFingerprint(t, dir, lostCA) {
		t.Fatal("agents pinned to the previous CA cannot re-bootstrap")
	}
}

func TestEnsureLocalCACrossSignsRestoredPrevKey(t *testing.T) {
	dir := t.TempDir()
	oldCA := writeTestCA(t, dir, 10)
	for _, pair := range [][2]string{{"ca.crt", "ca-prev.crt"}, {"ca.key", "ca-prev.key"}} {
		if err := os.Rename(filepath.Join(dir, pair[0]), filepath.Join(dir, pair[1])); err != nil {
			t.Fatal(err)
		}
	}
	writeTestCA(t, dir, 365)

	if _, _, _, _, err := EnsureLocalCAAndServerCert(dir, "PBS Plus", "PBS Plus CA", 2048, 365); err != nil {
		t.Fatal(err)
	}
	if err := verifyServerChain(t, dir, oldCA); err != nil {
		t.Fatalf("agent trusting the restored previous CA rejects the server: %v", err)
	}
}

func TestRotationChainSkipsMissingFiles(t *testing.T) {
	dir := t.TempDir()
	der, _, _, err := genCA("PBS Plus", "PBS Plus CA", 1, 2048)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "ca-prev.crt")
	if err := writePEM(path, "CERTIFICATE", der, 0o644); err != nil {
		t.Fatal(err)
	}
	if got := rotationChain(filepath.Join(dir, "missing.crt"), path); len(got) != 1 {
		t.Fatalf("expected the valid previous CA in the chain, got %d certs", len(got))
	}
}
