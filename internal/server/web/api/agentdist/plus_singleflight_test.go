//go:build linux

package agentdist

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDownloadAndVerifyCoalescesConcurrentRequests(t *testing.T) {
	var hitCount atomic.Int64
	payload := bytes.Repeat([]byte("a"), 4<<10)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hitCount.Add(1)
		time.Sleep(100 * time.Millisecond)
		_, _ = w.Write(payload)
	}))
	defer srv.Close()

	filename := "test-singleflight-coalesce.bin"
	cachePath := filepath.Join(getCacheDir(), filename)
	defer func() { _ = os.Remove(cachePath) }()

	targetURL := srv.URL + "/" + filename
	expectedSum := sha256.Sum256(payload)
	expectedChecksum := hex.EncodeToString(expectedSum[:])

	const numCallers = 50
	var wg sync.WaitGroup
	errs := make([]error, numCallers)
	start := make(chan struct{})

	wg.Add(numCallers)
	for i := range numCallers {
		go func(idx int) {
			defer wg.Done()
			<-start
			_, err, _ := downloadFlight.Do(filename, func() (any, error) {
				return nil, downloadAndVerify(t.Context(), targetURL, cachePath, filename, expectedChecksum)
			})
			errs[idx] = err
		}(i)
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("caller %d got error: %v", i, err)
		}
	}

	if got := hitCount.Load(); got != 1 {
		t.Errorf("upstream hit %d times, want exactly 1 (coalesced)", got)
	}

	got, err := os.ReadFile(cachePath)
	if err != nil {
		t.Fatalf("read cache file: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Errorf("cached content mismatch: got %d bytes, want %d", len(got), len(payload))
	}
}

func TestDownloadAndVerifyErrorPropagatesToAllCallers(t *testing.T) {
	var hitCount atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hitCount.Add(1)
		time.Sleep(100 * time.Millisecond)
		http.Error(w, "not found", http.StatusNotFound)
	}))
	defer srv.Close()

	filename := "test-singleflight-error.bin"
	cachePath := filepath.Join(getCacheDir(), filename)
	defer func() { _ = os.Remove(cachePath) }()

	targetURL := srv.URL + "/" + filename

	const numCallers = 20
	var wg sync.WaitGroup
	errs := make([]error, numCallers)
	start := make(chan struct{})

	wg.Add(numCallers)
	for i := range numCallers {
		go func(idx int) {
			defer wg.Done()
			<-start
			_, err, _ := downloadFlight.Do(filename, func() (any, error) {
				return nil, downloadAndVerify(t.Context(), targetURL, cachePath, filename, "")
			})
			errs[idx] = err
		}(i)
	}
	close(start)
	wg.Wait()

	if got := hitCount.Load(); got != 1 {
		t.Errorf("upstream hit %d times, want exactly 1", got)
	}

	for i, err := range errs {
		if err == nil {
			t.Fatalf("caller %d: expected error, got nil", i)
		}
		var fe *fetchError
		if !errors.As(err, &fe) {
			t.Fatalf("caller %d: expected *fetchError, got %T (%v)", i, err, err)
		}
		if fe.status != http.StatusNotFound {
			t.Errorf("caller %d: status = %d, want %d", i, fe.status, http.StatusNotFound)
		}
	}
}

func TestDownloadAndVerifyChecksumMismatchDeletesTempFile(t *testing.T) {
	payload := []byte("tampered content")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(payload)
	}))
	defer srv.Close()

	filename := "test-checksum-mismatch.bin"
	cachePath := filepath.Join(getCacheDir(), filename)
	defer func() { _ = os.Remove(cachePath) }()

	wrongChecksum := "0000000000000000000000000000000000000000000000000000000000000000"

	err := downloadAndVerify(t.Context(), srv.URL+"/"+filename, cachePath, filename, wrongChecksum)
	if err == nil {
		t.Fatal("expected checksum mismatch error, got nil")
	}

	// Cache file must NOT exist (temp file cleaned up, never renamed).
	if _, err := os.Stat(cachePath); !os.IsNotExist(err) {
		t.Errorf("cache file should not exist after checksum failure; stat err = %v", err)
	}

	// Verify no leftover temp files.
	entries, _ := os.ReadDir(getCacheDir())
	for _, e := range entries {
		if filepath.Base(e.Name()) != filepath.Base(filename) {
			if e.Name() != filepath.Base(cachePath) {
				t.Errorf("leftover temp file in cache dir: %s", e.Name())
			}
		}
	}
}

func TestDownloadArtifactFilenames(t *testing.T) {
	linuxPlatform := PlatformInfo{OS: "linux", Arch: "amd64"}
	winPlatform := PlatformInfo{OS: "windows", Arch: "amd64", Ext: ".exe"}

	cases := []struct {
		name     string
		fn       func(string, PlatformInfo) string
		platform PlatformInfo
		want     string
	}{
		{"msi", msiFilename, winPlatform, "pbs-plus-agent-1.2.3-windows-amd64.msi"},
		{"binary linux", binaryFilename, linuxPlatform, "pbs-plus-agent-1.2.3-linux-amd64"},
		{"binary windows", binaryFilename, winPlatform, "pbs-plus-agent-1.2.3-windows-amd64.exe"},
		{"sig", sigFilename, linuxPlatform, "pbs-plus-agent-1.2.3-linux-amd64.sig"},
		{"ecdsa sig", ecdsaSigFilename, linuxPlatform, "pbs-plus-agent-1.2.3-linux-amd64.ecdsa-sig"},
		{"checksum linux", checksumFilename, linuxPlatform, "pbs-plus-agent-1.2.3-linux-amd64.sha256"},
		{"checksum windows", checksumFilename, winPlatform, "pbs-plus-agent-1.2.3-windows-amd64.exe.sha256"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.fn("1.2.3", tc.platform); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}
