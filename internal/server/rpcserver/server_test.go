//go:build linux

package rpcserver

import (
	"context"
	"net/rpc"
	"os"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/sockettest"
)

type testEchoService struct {
	Tag string
}

func (s *testEchoService) Ping(_ int, reply *string) error {
	*reply = s.Tag
	return nil
}

func waitSocketReady(t *testing.T, sock string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		c, err := rpc.Dial("unix", sock)
		if err == nil {
			_ = c.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("socket %s did not become ready", sock)
}

func TestRunInodeSafeCleanup(t *testing.T) {
	sock := sockettest.Path(t, "r.sock")

	ctx1, cancel1 := context.WithCancel(context.Background())
	done1 := make(chan error, 1)
	go func() {
		done1 <- Run(ctx1, sock, "TestSvc", &testEchoService{Tag: "p1"})
	}()
	waitSocketReady(t, sock)

	// Start a second server taking over the same socket path (uses atomic swap or replace).
	// Wait: use a different PID-like temp? In same process os.Getpid() is identical,
	// so rename replaces sock cleanly once tmpPath is listened.
	ctx2, cancel2 := context.WithCancel(context.Background())
	done2 := make(chan error, 1)
	go func() {
		done2 <- Run(ctx2, sock, "TestSvc", &testEchoService{Tag: "p2"})
	}()

	deadline := time.Now().Add(3 * time.Second)
	for {
		c, err := rpc.Dial("unix", sock)
		if err == nil {
			var tag string
			callErr := c.Call("TestSvc.Ping", 0, &tag)
			_ = c.Close()
			if callErr == nil && tag == "p2" {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("second server did not take over socket")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Shut down first server; it must NOT unlink second server's socket.
	cancel1()
	if err := <-done1; err != nil {
		t.Fatalf("first server returned error: %v", err)
	}

	c, err := rpc.Dial("unix", sock)
	if err != nil {
		t.Fatalf("dial after first server shutdown failed: %v", err)
	}
	var tag string
	if err := c.Call("TestSvc.Ping", 0, &tag); err != nil {
		_ = c.Close()
		t.Fatalf("call after first server shutdown failed: %v", err)
	}
	_ = c.Close()
	if tag != "p2" {
		t.Fatalf("got tag %q, want p2", tag)
	}

	// Shut down second server; now socket should be removed.
	cancel2()
	if err := <-done2; err != nil {
		t.Fatalf("second server returned error: %v", err)
	}
	if _, err := os.Stat(sock); !os.IsNotExist(err) {
		t.Fatalf("expected socket %s to be removed after owning server shutdown, got err=%v", sock, err)
	}
}
