//go:build linux

package pxarmount

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestCopyRegularFilePreservesSourceMode(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src")
	dst := filepath.Join(dir, "dst")
	if err := os.WriteFile(src, []byte("payload"), 0o600); err != nil {
		t.Fatalf("write src: %v", err)
	}
	if err := os.Chmod(src, 0o755); err != nil {
		t.Fatalf("chmod src: %v", err)
	}

	if err := copyRegularFile(src, dst); err != nil {
		t.Fatalf("copyRegularFile: %v", err)
	}

	info, err := os.Stat(dst)
	if err != nil {
		t.Fatalf("stat dst: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o755 {
		t.Fatalf("dst mode = %04o, want 0755", got)
	}
	gotData, err := os.ReadFile(dst)
	if err != nil {
		t.Fatalf("read dst: %v", err)
	}
	if string(gotData) != "payload" {
		t.Fatalf("dst content = %q, want %q", gotData, "payload")
	}
}

const specialModeBits = os.ModeSetuid | os.ModeSetgid | os.ModeSticky

func writeSpecialModeSource(t *testing.T) (src, dst string) {
	t.Helper()
	dir := t.TempDir()
	src = filepath.Join(dir, "src")
	if err := os.WriteFile(src, []byte("payload"), 0o600); err != nil {
		t.Fatalf("write src: %v", err)
	}
	if err := os.Chmod(src, 0o755|specialModeBits); err != nil {
		t.Fatalf("chmod src: %v", err)
	}
	info, err := os.Stat(src)
	if err != nil {
		t.Fatalf("stat src: %v", err)
	}
	if got := info.Mode() & specialModeBits; got != specialModeBits {
		t.Fatalf("precondition: src special bits = %v, want %v", got, specialModeBits)
	}
	return src, filepath.Join(dir, "dst")
}

func stubChownCopy(t *testing.T, stub func(*os.File, int, int) error) {
	t.Helper()
	orig := chownCopy
	chownCopy = stub
	t.Cleanup(func() { chownCopy = orig })
}

func TestCopyRegularFilePreservesSpecialModeBits(t *testing.T) {
	src, dst := writeSpecialModeSource(t)

	if err := copyRegularFile(src, dst); err != nil {
		t.Fatalf("copyRegularFile: %v", err)
	}

	info, err := os.Stat(dst)
	if err != nil {
		t.Fatalf("stat dst: %v", err)
	}
	if got, want := info.Mode(), 0o755|specialModeBits; got != want {
		t.Fatalf("dst mode = %v, want %v as on the source", got, want)
	}
}

func TestCopyRegularFileGivesCopyTheSourceOwner(t *testing.T) {
	src, dst := writeSpecialModeSource(t)
	info, err := os.Stat(src)
	if err != nil {
		t.Fatalf("stat src: %v", err)
	}
	owner, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("precondition: src stat is %T, want *syscall.Stat_t", info.Sys())
	}
	gotUID, gotGID := -1, -1
	stubChownCopy(t, func(_ *os.File, uid, gid int) error {
		gotUID, gotGID = uid, gid
		return nil
	})

	if err := copyRegularFile(src, dst); err != nil {
		t.Fatalf("copyRegularFile: %v", err)
	}

	if gotUID != int(owner.Uid) || gotGID != int(owner.Gid) {
		t.Fatalf("copy owner = %d:%d, want source owner %d:%d", gotUID, gotGID, owner.Uid, owner.Gid)
	}
}

func TestCopyRegularFileDropsSetIDBitsWhenOwnerCannotBeKept(t *testing.T) {
	src, dst := writeSpecialModeSource(t)
	stubChownCopy(t, func(*os.File, int, int) error { return syscall.EPERM })

	if err := copyRegularFile(src, dst); !errors.Is(err, syscall.EPERM) {
		t.Fatalf("copyRegularFile error = %v, want the chown failure %v", err, syscall.EPERM)
	}

	info, err := os.Stat(dst)
	if err != nil {
		t.Fatalf("stat dst: %v", err)
	}
	if got, want := info.Mode(), 0o755|os.ModeSticky; got != want {
		t.Fatalf("dst mode = %v, want %v so no set-ID file gets another owner", got, want)
	}
}

func TestBuildStackInitWithoutReader(t *testing.T) {
	stack, err := BuildStack(MountConfig{
		InitMode:   true,
		MountPoint: filepath.Join(t.TempDir(), "mount"),
	})
	if err != nil {
		t.Fatalf("BuildStack() error = %v", err)
	}
	if stack.MFS == nil {
		t.Fatal("BuildStack() did not create a mutable filesystem")
	}
	stack.Close()
}
