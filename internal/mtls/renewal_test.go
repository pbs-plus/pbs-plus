package mtls

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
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

func resetServerCertCache(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		currentTLSCert.Store(nil)
		currentTLSCAs.Store(nil)
		lastTLSTimestamp.Store(0)
	})
	currentTLSCert.Store(nil)
	currentTLSCAs.Store(nil)
	lastTLSTimestamp.Store(0)
}

func serverLeafDER(cert *tls.Certificate) []byte {
	if cert == nil || len(cert.Certificate) == 0 {
		return nil
	}
	return cert.Certificate[0]
}

func signClientLeaf(t *testing.T, caCertPath, caKeyPath string) *x509.Certificate {
	t.Helper()
	csrPEM, _, err := GenerateCSR("agent", 2048)
	if err != nil {
		t.Fatalf("GenerateCSR: %v", err)
	}
	leafPEM, err := SignCSR(mustReadFile(t, caCertPath), mustReadFile(t, caKeyPath), csrPEM, 365, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
	if err != nil {
		t.Fatalf("SignCSR: %v", err)
	}
	leaf, err := ParseCertInfo(leafPEM)
	if err != nil {
		t.Fatalf("ParseCertInfo: %v", err)
	}
	return leaf
}

func clientLeafVerifies(leaf *x509.Certificate, roots *x509.CertPool) bool {
	if roots == nil {
		return false
	}
	_, err := leaf.Verify(x509.VerifyOptions{
		Roots:     roots,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	return err == nil
}

func moveFiles(t *testing.T, paths ...string) (restore func()) {
	t.Helper()
	restore = func() {
		for _, p := range paths {
			if fileExists(p + ".moved") {
				if err := os.Rename(p+".moved", p); err != nil {
					t.Error(err)
				}
			}
		}
	}
	for _, p := range paths {
		if err := os.Rename(p, p+".moved"); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(restore)
	return restore
}

func TestServerTLSCertsAreCachedUntilInvalidated(t *testing.T) {
	resetServerCertCache(t)
	dir := t.TempDir()
	serverCert, serverKey, caCert, _, err := EnsureLocalCAAndServerCert(dir, "PBS Plus", "PBS Plus CA", 2048, 365)
	if err != nil {
		t.Fatalf("EnsureLocalCAAndServerCert: %v", err)
	}
	prevCa := filepath.Join(dir, "ca-prev.crt")
	if _, err := BuildServerTLS(serverCert, serverKey, caCert, prevCa, nil, tls.RequireAndVerifyClientCert, true); err != nil {
		t.Fatalf("BuildServerTLS: %v", err)
	}
	if lastTLSTimestamp.Load() == 0 {
		t.Fatal("BuildServerTLS did not stamp the server cert cache")
	}
	cached, pool := getCurrentServerTLSCerts(serverCert, serverKey, caCert, prevCa)
	if cached == nil || pool == nil {
		t.Fatal("server certs not cached after BuildServerTLS")
	}
	leafDER := serverLeafDER(cached)
	if !bytes.Equal(leafDER, readCertPEM(t, serverCert).Raw) {
		t.Fatal("cached leaf differs from the leaf on disk")
	}
	stamp := lastTLSTimestamp.Load()

	restore := moveFiles(t, serverCert, serverKey, caCert)
	cached, pool = getCurrentServerTLSCerts(serverCert, serverKey, caCert, prevCa)
	if serverLeafDER(cached) == nil || !bytes.Equal(serverLeafDER(cached), leafDER) || pool == nil {
		t.Fatal("cached server certs were not served while the files are unavailable")
	}
	if lastTLSTimestamp.Load() != stamp {
		t.Fatal("cache was reloaded although it is fresh")
	}
	restore()
	if !fileExists(serverCert) {
		t.Fatal("test files were not restored")
	}

	replaced := replaceServerLeaf(t, dir, serverCert, serverKey, 365, []string{"localhost"}, nil)
	if bytes.Equal(replaced.Raw, leafDER) {
		t.Fatal("test setup: replacement leaf is identical to the cached leaf")
	}
	cached, _ = getCurrentServerTLSCerts(serverCert, serverKey, caCert, prevCa)
	if !bytes.Equal(serverLeafDER(cached), leafDER) {
		t.Fatal("fresh cache picked up a new leaf without invalidation")
	}

	invalidateServerCertCache()
	cached, pool = getCurrentServerTLSCerts(serverCert, serverKey, caCert, prevCa)
	if cached == nil || !bytes.Equal(serverLeafDER(cached), replaced.Raw) {
		t.Fatal("invalidated cache did not reload the new leaf")
	}
	if pool == nil || lastTLSTimestamp.Load() == 0 {
		t.Fatal("reload did not refresh the pool and the timestamp")
	}
}

func TestServerTLSCertsKeepLastGoodCopyWhenReloadFails(t *testing.T) {
	resetServerCertCache(t)
	dir := t.TempDir()
	serverCert, serverKey, caCert, _, err := EnsureLocalCAAndServerCert(dir, "PBS Plus", "PBS Plus CA", 2048, 365)
	if err != nil {
		t.Fatalf("EnsureLocalCAAndServerCert: %v", err)
	}
	prevCa := filepath.Join(dir, "ca-prev.crt")
	if _, err := BuildServerTLS(serverCert, serverKey, caCert, prevCa, nil, tls.RequireAndVerifyClientCert, true); err != nil {
		t.Fatalf("BuildServerTLS: %v", err)
	}
	leafDER := serverLeafDER(currentTLSCert.Load())
	pool := currentTLSCAs.Load()

	moveFiles(t, serverCert, serverKey, caCert)
	invalidateServerCertCache()
	cached, reloaded := getCurrentServerTLSCerts(serverCert, serverKey, caCert, prevCa)
	if !bytes.Equal(serverLeafDER(cached), leafDER) || reloaded != pool {
		t.Fatal("failed reload must keep serving the last good server certs")
	}
	if lastTLSTimestamp.Load() != 0 {
		t.Fatal("failed reload must leave the cache invalidated for the next handshake")
	}
}

func TestServerTLSCertsReloadAfterCARotation(t *testing.T) {
	resetServerCertCache(t)
	dir := t.TempDir()
	serverCert, serverKey, caCert, _, err := EnsureLocalCAAndServerCert(dir, "PBS Plus", "PBS Plus CA", 2048, 365)
	if err != nil {
		t.Fatalf("EnsureLocalCAAndServerCert: %v", err)
	}
	prevCa := filepath.Join(dir, "ca-prev.crt")
	if _, err := BuildServerTLS(serverCert, serverKey, caCert, prevCa, nil, tls.RequireAndVerifyClientCert, true); err != nil {
		t.Fatalf("BuildServerTLS: %v", err)
	}
	oldCA := readCertPEM(t, caCert)
	_, pool := getCurrentServerTLSCerts(serverCert, serverKey, caCert, prevCa)
	if !clientLeafVerifies(signClientLeaf(t, caCert, filepath.Join(dir, "ca.key")), pool) {
		t.Fatal("pool must trust client leaves signed by the active CA")
	}

	now := time.Now()
	expiringDir := t.TempDir()
	expiring, expiringKey := writeCAWithWindow(t, expiringDir, now.Add(-time.Hour), now.Add(10*24*time.Hour))
	if err := writePEM(caCert, "CERTIFICATE", expiring.Raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writePEM(filepath.Join(dir, "ca.key"), "RSA PRIVATE KEY", x509.MarshalPKCS1PrivateKey(expiringKey), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, err := EnsureLocalCAAndServerCert(dir, "PBS Plus", "PBS Plus CA", 2048, 365); err != nil {
		t.Fatalf("CA rotation failed: %v", err)
	}
	newCA := readCertPEM(t, caCert)
	if newCA.Equal(expiring) || newCA.Equal(oldCA) {
		t.Fatal("CA was not rotated")
	}
	if !readCertPEM(t, prevCa).Equal(expiring) {
		t.Fatal("ca-prev.crt does not hold the CA that was active before the rotation")
	}
	newLeaf := signClientLeaf(t, caCert, filepath.Join(dir, "ca.key"))
	prevLeaf := signClientLeaf(t, prevCa, filepath.Join(dir, "ca-prev.key"))

	_, stale := getCurrentServerTLSCerts(serverCert, serverKey, caCert, prevCa)
	if clientLeafVerifies(newLeaf, stale) {
		t.Fatal("client leaf signed by the new CA must not verify against the stale pool")
	}

	invalidateServerCertCache()
	cached, reloaded := getCurrentServerTLSCerts(serverCert, serverKey, caCert, prevCa)
	if cached == nil || reloaded == nil {
		t.Fatal("server certs not reloaded after invalidation")
	}
	if !clientLeafVerifies(newLeaf, reloaded) {
		t.Fatal("reloaded pool does not trust client leaves signed by the new CA")
	}
	if !clientLeafVerifies(prevLeaf, reloaded) {
		t.Fatal("reloaded pool does not trust client leaves signed by the previous CA")
	}
	served, err := x509.ParseCertificate(serverLeafDER(cached))
	if err != nil {
		t.Fatal(err)
	}
	if err := served.CheckSignatureFrom(newCA); err != nil {
		t.Fatalf("reloaded server leaf is not signed by the new CA: %v", err)
	}
}

func TestGetConfigForClientRejectsMissingCerts(t *testing.T) {
	resetServerCertCache(t)
	dir := t.TempDir()
	serverCert, serverKey, caCert, _, err := EnsureLocalCAAndServerCert(dir, "PBS Plus", "PBS Plus CA", 2048, 365)
	if err != nil {
		t.Fatalf("EnsureLocalCAAndServerCert: %v", err)
	}
	tlsCfg, err := BuildServerTLS(serverCert, serverKey, caCert, "", nil, tls.RequireAndVerifyClientCert, true)
	if err != nil {
		t.Fatalf("BuildServerTLS: %v", err)
	}
	cfg, err := tlsCfg.GetConfigForClient(&tls.ClientHelloInfo{})
	if err != nil {
		t.Fatalf("GetConfigForClient: %v", err)
	}
	if cfg == nil || len(cfg.Certificates) != 1 || cfg.ClientCAs == nil || cfg.ClientAuth != tls.RequireAndVerifyClientCert {
		t.Fatal("GetConfigForClient returned an incomplete config")
	}
	if !bytes.Equal(serverLeafDER(&cfg.Certificates[0]), readCertPEM(t, serverCert).Raw) {
		t.Fatal("GetConfigForClient served a different leaf")
	}

	moveFiles(t, serverCert, serverKey, caCert)
	invalidateServerCertCache()
	currentTLSCert.Store(nil)
	currentTLSCAs.Store(nil)
	cfg, err = tlsCfg.GetConfigForClient(&tls.ClientHelloInfo{})
	if err == nil {
		t.Fatal("GetConfigForClient must fail when no server certs could be loaded")
	}
	if cfg != nil {
		t.Fatal("GetConfigForClient returned a config despite the error")
	}
	if !strings.Contains(err.Error(), "not loaded") {
		t.Fatalf("unexpected error: %v", err)
	}

	currentTLSCert.Store(nil)
	lastTLSTimestamp.Store(time.Now().Unix())
	cfg, err = tlsCfg.GetConfigForClient(&tls.ClientHelloInfo{})
	if err == nil || cfg != nil {
		t.Fatal("a nil cached cert must fail GetConfigForClient instead of panicking")
	}
}

func issueClientCredentials(t *testing.T, caDir string) (certPEM, keyPEM, caPEM []byte) {
	t.Helper()
	csrPEM, keyPEM, err := GenerateCSR("agent", 2048)
	if err != nil {
		t.Fatalf("GenerateCSR: %v", err)
	}
	certPEM, err = SignCSR(mustReadFile(t, filepath.Join(caDir, "ca.crt")), mustReadFile(t, filepath.Join(caDir, "ca.key")), csrPEM, 365, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
	if err != nil {
		t.Fatalf("SignCSR: %v", err)
	}
	return certPEM, keyPEM, mustReadFile(t, filepath.Join(caDir, "ca.crt"))
}

func TestValidateClientCredentials(t *testing.T) {
	now := time.Now()
	caDir := t.TempDir()
	writeCAWithWindow(t, caDir, now.Add(-time.Hour), now.Add(365*24*time.Hour))
	certPEM, keyPEM, caPEM := issueClientCredentials(t, caDir)

	foreignDir := t.TempDir()
	writeCAWithWindow(t, foreignDir, now.Add(-time.Hour), now.Add(365*24*time.Hour))
	foreignPEM := mustReadFile(t, filepath.Join(foreignDir, "ca.crt"))

	_, otherKeyPEM, err := GenerateCSR("agent", 2048)
	if err != nil {
		t.Fatalf("GenerateCSR: %v", err)
	}

	t.Run("valid", func(t *testing.T) {
		if err := ValidateClientCredentials(certPEM, keyPEM, caPEM); err != nil {
			t.Fatalf("valid credentials rejected: %v", err)
		}
	})
	t.Run("valid with empty legacy CA", func(t *testing.T) {
		if err := ValidateClientCredentials(certPEM, keyPEM, caPEM, nil, []byte(" \n")); err != nil {
			t.Fatalf("valid credentials rejected: %v", err)
		}
	})
	t.Run("chains only to the second CA", func(t *testing.T) {
		if err := ValidateClientCredentials(certPEM, keyPEM, foreignPEM, caPEM); err != nil {
			t.Fatalf("credentials chaining to the second CA rejected: %v", err)
		}
	})
	t.Run("wrong key", func(t *testing.T) {
		err := ValidateClientCredentials(certPEM, otherKeyPEM, caPEM)
		if !errors.Is(err, ErrKeyPairMismatch) {
			t.Fatalf("expected ErrKeyPairMismatch, got %v", err)
		}
	})
	t.Run("missing key", func(t *testing.T) {
		if err := ValidateClientCredentials(certPEM, nil, caPEM); !errors.Is(err, ErrKeyPairMismatch) {
			t.Fatalf("expected ErrKeyPairMismatch, got %v", err)
		}
	})
	t.Run("empty cert", func(t *testing.T) {
		if err := ValidateClientCredentials(nil, keyPEM, caPEM); err == nil {
			t.Fatal("empty certificate accepted")
		}
	})
	t.Run("garbage cert", func(t *testing.T) {
		if err := ValidateClientCredentials([]byte("not a pem"), keyPEM, caPEM); err == nil {
			t.Fatal("garbage certificate accepted")
		}
	})
	t.Run("no CA", func(t *testing.T) {
		if err := ValidateClientCredentials(certPEM, keyPEM); err == nil {
			t.Fatal("credentials without a CA accepted")
		}
		if err := ValidateClientCredentials(certPEM, keyPEM, nil, []byte("")); err == nil {
			t.Fatal("credentials with only empty CAs accepted")
		}
	})
	t.Run("garbage CA", func(t *testing.T) {
		if err := ValidateClientCredentials(certPEM, keyPEM, []byte("garbage")); err == nil {
			t.Fatal("credentials with a garbage CA accepted")
		}
	})
	t.Run("foreign CA", func(t *testing.T) {
		err := ValidateClientCredentials(certPEM, keyPEM, foreignPEM)
		if err == nil {
			t.Fatal("credentials signed by a foreign CA accepted")
		}
		if errors.Is(err, ErrKeyPairMismatch) {
			t.Fatalf("foreign CA must not be reported as a key mismatch: %v", err)
		}
	})
	t.Run("server auth leaf", func(t *testing.T) {
		csrPEM, leafKeyPEM, err := GenerateCSR("agent", 2048)
		if err != nil {
			t.Fatal(err)
		}
		serverPEM, err := SignCSR(caPEM, mustReadFile(t, filepath.Join(caDir, "ca.key")), csrPEM, 365, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
		if err != nil {
			t.Fatal(err)
		}
		if err := ValidateClientCredentials(serverPEM, leafKeyPEM, caPEM); err == nil {
			t.Fatal("server auth leaf accepted as client credentials")
		}
	})
	t.Run("expired leaf", func(t *testing.T) {
		expiredDir := t.TempDir()
		writeCAWithWindow(t, expiredDir, now.Add(-48*time.Hour), now.Add(-time.Hour))
		expiredCertPEM, expiredKeyPEM, expiredCAPEM := issueClientCredentials(t, expiredDir)
		err := ValidateClientCredentials(expiredCertPEM, expiredKeyPEM, expiredCAPEM)
		if err == nil {
			t.Fatal("expired leaf accepted")
		}
		if errors.Is(err, ErrKeyPairMismatch) {
			t.Fatalf("expired leaf must not be reported as a key mismatch: %v", err)
		}
	})
	t.Run("not yet valid leaf", func(t *testing.T) {
		futureDir := t.TempDir()
		writeCAWithWindow(t, futureDir, now.Add(time.Hour), now.Add(365*24*time.Hour))
		futureCertPEM, futureKeyPEM, futureCAPEM := issueClientCredentials(t, futureDir)
		if err := ValidateClientCredentials(futureCertPEM, futureKeyPEM, futureCAPEM); err == nil {
			t.Fatal("leaf that is not valid yet accepted")
		}
	})
}
