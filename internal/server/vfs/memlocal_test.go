//go:build linux

package vfs

import (
	"context"
	"net"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/sockettest"
)

func TestSocketIsLiveWithCanceledContext(t *testing.T) {
	sockPath := sockettest.Path(t, "memcached.sock")
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix socket %q: %v", sockPath, err)
	}
	t.Cleanup(func() {
		if err := ln.Close(); err != nil {
			t.Errorf("close unix listener %q: %v", sockPath, err)
		}
	})

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if !socketIsLive(ctx, sockPath) {
		t.Fatalf("socketIsLive(%q) with canceled context = false, want true for live socket", sockPath)
	}
}
