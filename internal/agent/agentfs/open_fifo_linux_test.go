//go:build linux

package agentfs

import (
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestPlatformOpenFIFODoesNotBlock(t *testing.T) {
	p := filepath.Join(t.TempDir(), "trigger")
	if err := unix.Mkfifo(p, 0o622); err != nil {
		t.Fatal(err)
	}
	s := &Server{}
	done := make(chan error, 1)
	go func() {
		fh, err := s.platformOpen(p)
		if err == nil {
			err = fh.file.Close()
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("open fifo: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("opening a FIFO with no writer blocked")
	}
}
