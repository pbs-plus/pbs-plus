package main

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/crypto"
)

func TestCmdEd25519SignWritesReadableSignature(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix file mode bits")
	}

	seed := make([]byte, ed25519.SeedSize)
	for i := range seed {
		seed[i] = byte(i + 1)
	}
	t.Setenv("ED25519_SEED_B64", base64.StdEncoding.EncodeToString(seed))

	dir := t.TempDir()
	artifact := filepath.Join(dir, "artifact.bin")
	sigOut := filepath.Join(dir, "artifact.sig")
	payload := []byte("release-artifact-payload")
	if err := os.WriteFile(artifact, payload, 0o600); err != nil {
		t.Fatalf("write artifact: %v", err)
	}

	cmdEd25519Sign(artifact, sigOut)

	info, err := os.Stat(sigOut)
	if err != nil {
		t.Fatalf("stat signature: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o644 {
		t.Fatalf("signature mode = %#o, want 0o644 so published signatures remain world-readable", got)
	}

	sig, err := os.ReadFile(sigOut)
	if err != nil {
		t.Fatalf("read signature: %v", err)
	}
	pub, ok := ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey)
	if !ok {
		t.Fatalf("unexpected public key type")
	}
	if !ed25519.Verify(pub, payload, sig) {
		t.Fatalf("ed25519 signature did not verify against payload")
	}
}

func TestCmdECDSASignWritesReadableSignature(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix file mode bits")
	}

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ecdsa key: %v", err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("marshal pkcs8 key: %v", err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	t.Setenv("ECDSA_PRIVATE_KEY", string(pemBytes))

	dir := t.TempDir()
	artifact := filepath.Join(dir, "artifact.bin")
	sigOut := filepath.Join(dir, "artifact.sig")
	payload := []byte("release-artifact-payload")
	if err := os.WriteFile(artifact, payload, 0o600); err != nil {
		t.Fatalf("write artifact: %v", err)
	}

	cmdECDSASign(artifact, sigOut)

	info, err := os.Stat(sigOut)
	if err != nil {
		t.Fatalf("stat signature: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o644 {
		t.Fatalf("signature mode = %#o, want 0o644 so published signatures remain world-readable", got)
	}

	encoded, err := os.ReadFile(sigOut)
	if err != nil {
		t.Fatalf("read signature: %v", err)
	}
	rawSig, err := base64.StdEncoding.DecodeString(string(encoded))
	if err != nil {
		t.Fatalf("decode base64 signature: %v", err)
	}
	hash := crypto.SHA256(payload)
	if !ecdsa.VerifyASN1(&key.PublicKey, hash[:], rawSig) {
		t.Fatalf("ecdsa signature did not verify against payload")
	}
}
