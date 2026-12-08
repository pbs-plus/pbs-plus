package mtls

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/conf"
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

func readKeyPEM(t *testing.T, path string) *rsa.PrivateKey {
	t.Helper()
	block, _ := pem.Decode(mustReadFile(t, path))
	if block == nil || block.Type != "RSA PRIVATE KEY" {
		t.Fatalf("%s: no RSA private key PEM block", path)
	}
	key, err := x509.ParsePKCS1PrivateKey(block.Bytes)
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	return key
}

func leafHasHostname(leaf *x509.Certificate, hostname string) bool {
	return slices.ContainsFunc(leaf.DNSNames, func(name string) bool { return strings.EqualFold(name, hostname) })
}

func replaceServerLeaf(t *testing.T, dir, serverCertPath, serverKeyPath string, validDays int, dns []string, ips []net.IP) *x509.Certificate {
	t.Helper()
	ca := readCertPEM(t, filepath.Join(dir, "ca.crt"))
	caKey := readKeyPEM(t, filepath.Join(dir, "ca.key"))
	leafKey := readKeyPEM(t, serverKeyPath)
	der, err := signLeaf(ca, caKey, &leafKey.PublicKey, pkix.Name{
		Organization: []string{"PBS Plus"},
		CommonName:   "server",
	}, validDays, dns, ips, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	if err != nil {
		t.Fatalf("signLeaf: %v", err)
	}
	if err := writePEM(serverCertPath, "CERTIFICATE", der, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := ValidateExistingCert(mustReadFile(t, serverCertPath), mustReadFile(t, serverKeyPath), mustReadFile(t, filepath.Join(dir, "ca.crt")), ""); err != nil {
		t.Fatalf("replacement leaf must pass the existing validation: %v", err)
	}
	return readCertPEM(t, serverCertPath)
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

func TestEnsureServerCertRenewsLeafBeforeExpiry(t *testing.T) {
	dir := t.TempDir()
	serverCert, serverKey, _, _, err := EnsureLocalCAAndServerCert(dir, "PBS Plus", "PBS Plus CA", 2048, 365)
	if err != nil {
		t.Fatalf("EnsureLocalCAAndServerCert: %v", err)
	}
	existing := readCertPEM(t, serverCert)
	short := replaceServerLeaf(t, dir, serverCert, serverKey, 20, existing.DNSNames, existing.IPAddresses)
	if until := time.Until(short.NotAfter); until > 21*24*time.Hour {
		t.Fatalf("test leaf must expire within 20 days, got %s", until)
	}

	if _, _, _, _, err := EnsureLocalCAAndServerCert(dir, "PBS Plus", "PBS Plus CA", 2048, 365); err != nil {
		t.Fatalf("EnsureLocalCAAndServerCert: %v", err)
	}
	renewed := readCertPEM(t, serverCert)
	if renewed.Equal(short) {
		t.Fatal("leaf inside the renewal window was kept")
	}
	if until := time.Until(renewed.NotAfter); until < 300*24*time.Hour {
		t.Fatalf("renewed leaf expires too soon: %s", until)
	}
	for _, name := range short.DNSNames {
		if !leafHasHostname(renewed, name) {
			t.Fatalf("renewed leaf lost host name %q", name)
		}
	}
	for _, ip := range short.IPAddresses {
		if !slices.ContainsFunc(renewed.IPAddresses, ip.Equal) {
			t.Fatalf("renewed leaf lost IP %s", ip)
		}
	}
	if err := ValidateExistingCert(mustReadFile(t, serverCert), mustReadFile(t, serverKey), mustReadFile(t, filepath.Join(dir, "ca.crt")), ""); err != nil {
		t.Fatalf("renewed leaf does not match the server key: %v", err)
	}
}

func TestEnsureServerCertRenewsLeafOnSANChange(t *testing.T) {
	hostname, err := os.Hostname()
	if err != nil || strings.EqualFold(hostname, "localhost") {
		t.Skip("requires a host name other than localhost")
	}
	t.Setenv("PBS_PLUS_HOSTNAME", "")
	dir := t.TempDir()
	serverCert, serverKey, _, _, err := EnsureLocalCAAndServerCert(dir, "PBS Plus", "PBS Plus CA", 2048, 365)
	if err != nil {
		t.Fatalf("EnsureLocalCAAndServerCert: %v", err)
	}
	narrow := replaceServerLeaf(t, dir, serverCert, serverKey, 365, []string{"localhost"}, []net.IP{net.ParseIP("127.0.0.1")})
	if leafHasHostname(narrow, hostname) {
		t.Fatal("test leaf unexpectedly carries the host name")
	}

	if _, _, _, _, err := EnsureLocalCAAndServerCert(dir, "PBS Plus", "PBS Plus CA", 2048, 365); err != nil {
		t.Fatalf("EnsureLocalCAAndServerCert: %v", err)
	}
	renewed := readCertPEM(t, serverCert)
	if renewed.Equal(narrow) {
		t.Fatal("leaf with stale SANs was kept")
	}
	if !leafHasHostname(renewed, hostname) {
		t.Fatalf("renewed leaf lacks the host name %q", hostname)
	}
	if !slices.ContainsFunc(renewed.IPAddresses, net.ParseIP("127.0.0.1").Equal) {
		t.Fatal("renewed leaf lacks 127.0.0.1")
	}
}

func TestEnsureServerCertKeepsHealthyLeaf(t *testing.T) {
	dir := t.TempDir()
	serverCert, serverKey, _, _, err := EnsureLocalCAAndServerCert(dir, "PBS Plus", "PBS Plus CA", 2048, 365)
	if err != nil {
		t.Fatalf("EnsureLocalCAAndServerCert: %v", err)
	}
	before := readCertPEM(t, serverCert)
	keyBefore := mustReadFile(t, serverKey)

	if _, _, _, _, err := EnsureLocalCAAndServerCert(dir, "PBS Plus", "PBS Plus CA", 2048, 365); err != nil {
		t.Fatalf("second EnsureLocalCAAndServerCert: %v", err)
	}
	after := readCertPEM(t, serverCert)
	if after.SerialNumber.Cmp(before.SerialNumber) != 0 {
		t.Fatalf("healthy leaf was reissued: serial %s became %s", before.SerialNumber, after.SerialNumber)
	}
	if !bytes.Equal(mustReadFile(t, serverKey), keyBefore) {
		t.Fatal("server key was rewritten for a healthy leaf")
	}
}

func TestServerLeafNeedsRenewal(t *testing.T) {
	grace := time.Duration(conf.TLSCARotationGraceDays) * 24 * time.Hour
	hostnames := []string{"localhost", "host.example"}
	ips := []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("192.168.1.5")}
	farFuture := time.Now().Add(grace + 72*time.Hour)
	healthy := &x509.Certificate{
		NotAfter:    farFuture,
		DNSNames:    []string{"localhost", "HOST.example"},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1").To4(), net.ParseIP("192.168.1.5").To4()},
	}

	if serverLeafNeedsRenewal(healthy, hostnames, ips) {
		t.Fatal("healthy leaf flagged for renewal")
	}
	if serverLeafNeedsRenewal(healthy, nil, nil) {
		t.Fatal("leaf flagged for renewal without any SAN requirement")
	}
	wideIPs := &x509.Certificate{NotAfter: farFuture, IPAddresses: []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("192.168.1.5")}}
	if serverLeafNeedsRenewal(wideIPs, nil, []net.IP{net.ParseIP("127.0.0.1").To4(), net.ParseIP("192.168.1.5").To4()}) {
		t.Fatal("16-byte SAN IPs must match 4-byte requirements")
	}

	cases := []struct {
		name      string
		leaf      *x509.Certificate
		hostnames []string
		ips       []net.IP
	}{
		{"expires inside the grace window", &x509.Certificate{NotAfter: time.Now().Add(grace - time.Minute), DNSNames: healthy.DNSNames, IPAddresses: healthy.IPAddresses}, hostnames, ips},
		{"expires exactly at the grace boundary", &x509.Certificate{NotAfter: time.Now().Add(grace), DNSNames: healthy.DNSNames, IPAddresses: healthy.IPAddresses}, hostnames, ips},
		{"expired", &x509.Certificate{NotAfter: time.Now().Add(-time.Minute), DNSNames: healthy.DNSNames, IPAddresses: healthy.IPAddresses}, hostnames, ips},
		{"missing host name", healthy, []string{"localhost", "host.example", "new.example"}, ips},
		{"without SANs", &x509.Certificate{NotAfter: farFuture}, hostnames, ips},
		{"missing IP", healthy, hostnames, []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("10.0.0.1")}},
		{"IP removed from SANs", healthy, nil, []net.IP{net.ParseIP("10.0.0.1")}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if !serverLeafNeedsRenewal(tc.leaf, tc.hostnames, tc.ips) {
				t.Fatal("expected renewal")
			}
		})
	}
}
