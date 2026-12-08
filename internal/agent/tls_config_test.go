package agent

import (
	"os"
	"strings"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/mtls"
)

func readTestCA(t *testing.T, commonName string) []byte {
	t.Helper()
	certPath, _, err := mtls.EnsureLocalCA(t.TempDir(), "PBS Test", commonName, 2048, 365)
	if err != nil {
		t.Fatalf("generate CA %q: %v", commonName, err)
	}
	pemBytes, err := os.ReadFile(certPath)
	if err != nil {
		t.Fatal(err)
	}
	return pemBytes
}

func TestSameCertificateComparesDER(t *testing.T) {
	caA := readTestCA(t, "Test CA A")
	caB := readTestCA(t, "Test CA B")

	if !sameCertificate(caA, caA) {
		t.Fatal("identical PEM input must match")
	}
	reencoded := []byte(strings.ReplaceAll(string(caA), "\n", "\r\n"))
	if !sameCertificate(caA, reencoded) {
		t.Fatal("same certificate with different PEM line endings must match")
	}
	if sameCertificate(caA, caB) {
		t.Fatal("different CA certificates must not match")
	}
	if !sameCertificate([]byte("garbage"), []byte("garbage")) {
		t.Fatal("equal unparsable input must match")
	}
	if sameCertificate(caA, []byte("garbage")) {
		t.Fatal("unparsable input must not match a certificate")
	}
	if sameCertificate(nil, caA) {
		t.Fatal("missing certificate must not match")
	}
}
