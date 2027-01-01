//go:build unix

package registry

import (
	"errors"
	"path/filepath"
	"testing"
)

func TestGetEntryReturnsErrNotFoundForMissingPathAndKey(t *testing.T) {
	dir := t.TempDir()
	origReg := registryFilePath
	origLock := lockFilePath
	registryFilePath = filepath.Join(dir, "registry.toml")
	lockFilePath = filepath.Join(dir, "registry.lock")
	t.Cleanup(func() {
		registryFilePath = origReg
		lockFilePath = origLock
	})

	if _, err := GetEntry(CONFIG, "MissingKey", false); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing section: got err %v, want ErrNotFound", err)
	}

	if err := CreateEntry(&RegistryEntry{Path: CONFIG, Key: "ExistingKey", Value: "hello"}); err != nil {
		t.Fatalf("CreateEntry failed: %v", err)
	}

	if _, err := GetEntry(CONFIG, "MissingKey", false); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing key in existing section: got err %v, want ErrNotFound", err)
	}

	entry, err := GetEntry(CONFIG, "ExistingKey", false)
	if err != nil {
		t.Fatalf("GetEntry existing key failed: %v", err)
	}
	if entry.Value != "hello" {
		t.Fatalf("got value %q, want %q", entry.Value, "hello")
	}
}
