//go:build (agent && unix) || windows

package main

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
)

func TestInitBootChecksPendingBeforeFIPSOnFailure(t *testing.T) {
	var order []string
	wantErr := errors.New("fips disabled")

	pending, err := initBoot(
		func() bool {
			order = append(order, "checkPending")
			return true
		},
		func() error {
			order = append(order, "assertFIPS")
			return wantErr
		},
	)

	wantOrder := []string{"checkPending", "assertFIPS"}
	if !slices.Equal(order, wantOrder) {
		t.Fatalf("boot call order = %v, want %v so failed FIPS boots still count toward rollback", order, wantOrder)
	}
	if !pending {
		t.Fatalf("pending = false, want true from checkPending")
	}
	if !errors.Is(err, wantErr) {
		t.Fatalf("err = %v, want %v", err, wantErr)
	}
}

func TestInitBootReturnsPendingOnSuccess(t *testing.T) {
	var order []string

	pending, err := initBoot(
		func() bool {
			order = append(order, "checkPending")
			return true
		},
		func() error {
			order = append(order, "assertFIPS")
			return nil
		},
	)

	wantOrder := []string{"checkPending", "assertFIPS"}
	if !slices.Equal(order, wantOrder) {
		t.Fatalf("boot call order = %v, want %v", order, wantOrder)
	}
	if !pending {
		t.Fatalf("pending = false, want true")
	}
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
}

func TestWritePanicLogUsesReadableMode(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix file mode bits")
	}

	path := filepath.Join(t.TempDir(), "panic.log")
	writePanicLog(path, "boom", []byte("stack-trace"))

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat panic log: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o644 {
		t.Fatalf("panic.log mode = %#o, want 0o644 so crash logs remain readable by other users", got)
	}

	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read panic log: %v", err)
	}
	want := "Panic: boom\nstack-trace"
	if string(body) != want {
		t.Fatalf("panic.log body = %q, want %q", string(body), want)
	}
}
