//go:build unix

package proxmox

import (
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
)

func TestEnsureNamespacePathChownsAndSetsModeOnIntermediateNSAndLeaf(t *testing.T) {
	base := t.TempDir()
	oldMask := syscall.Umask(0)
	t.Cleanup(func() { syscall.Umask(oldMask) })

	var chowned []string
	origChown := chownBackupUser
	chownBackupUser = func(path string) error {
		chowned = append(chowned, path)
		return nil
	}
	t.Cleanup(func() { chownBackupUser = origChown })

	if err := EnsureNamespacePath(base, "a/b"); err != nil {
		t.Fatalf("EnsureNamespacePath: %v", err)
	}

	wantDirs := []string{
		filepath.Join(base, "ns"),
		filepath.Join(base, "ns", "a"),
		filepath.Join(base, "ns", "a", "ns"),
		filepath.Join(base, "ns", "a", "ns", "b"),
	}
	if !slices.Equal(chowned, wantDirs) {
		t.Fatalf("chowned dirs = %v, want %v", chowned, wantDirs)
	}

	for _, dir := range wantDirs {
		info, err := os.Stat(dir)
		if err != nil {
			t.Fatalf("stat %s: %v", dir, err)
		}
		if got := info.Mode().Perm(); got != 0o755 {
			t.Fatalf("mode(%s) = %04o, want 0755", dir, got)
		}
	}
}

func TestEnsureGroupPathCreatesFullChain(t *testing.T) {
	base := t.TempDir()

	if err := EnsureGroupPath(base, "test", "host", "my-host"); err != nil {
		t.Fatalf("EnsureGroupPath: %v", err)
	}

	for _, dir := range []string{
		filepath.Join(base, "ns"),
		filepath.Join(base, "ns", "test"),
		filepath.Join(base, "ns", "test", "host"),
		filepath.Join(base, "ns", "test", "host", "my-host"),
	} {
		if err := checkDir(dir); err != nil {
			t.Fatalf("chain dir %s: %v", dir, err)
		}
	}
}

func TestEnsureGroupPathNestedNamespace(t *testing.T) {
	base := t.TempDir()

	if err := EnsureGroupPath(base, "a/b", "host", ""); err != nil {
		t.Fatalf("EnsureGroupPath: %v", err)
	}

	for _, dir := range []string{
		filepath.Join(base, "ns", "a"),
		filepath.Join(base, "ns", "a", "ns", "b"),
		filepath.Join(base, "ns", "a", "ns", "b", "host"),
	} {
		if err := checkDir(dir); err != nil {
			t.Fatalf("chain dir %s: %v", dir, err)
		}
	}
}

func TestEnsureGroupPathRequiresTypeForID(t *testing.T) {
	if err := EnsureGroupPath(t.TempDir(), "test", "", "some-id"); err == nil {
		t.Fatal("expected error when backup id is set without backup type")
	}
}

func checkDir(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return os.ErrInvalid
	}
	return nil
}
