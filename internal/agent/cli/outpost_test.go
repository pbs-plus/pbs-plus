package cli

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/xtaci/smux"
)

func TestBridgeCopiesBothWaysAndClosesBoth(t *testing.T) {
	client, agentClientSide := net.Pipe()
	agentTunnelSide, server := net.Pipe()
	done := make(chan error, 1)
	go func() {
		done <- bridge(agentClientSide, agentTunnelSide)
	}()

	go func() { _, _ = client.Write([]byte("request")) }()
	buf := make([]byte, 7)
	if _, err := io.ReadFull(server, buf); err != nil || string(buf) != "request" {
		t.Fatalf("server read %q, %v", buf, err)
	}
	go func() { _, _ = server.Write([]byte("reply")) }()
	buf = buf[:5]
	if _, err := io.ReadFull(client, buf); err != nil || string(buf) != "reply" {
		t.Fatalf("client read %q, %v", buf, err)
	}

	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("bridge returned error on clean EOF: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("bridge did not finish after the client closed")
	}
	if _, err := server.Read(buf); err == nil {
		t.Fatal("tunnel side left open after the client closed")
	}
}

func TestEntryExitsAfterCommandMode(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	cases := []struct {
		name     string
		mode     string
		outpost  string
		wantExit int
	}{
		{name: "backup", mode: "backup", wantExit: 0},
		{name: "restore", mode: "restore", wantExit: 0},
		{name: "verify", mode: "verify", wantExit: 0},
		{name: "outpost_ok", mode: "outpost", outpost: "0", wantExit: 0},
		{name: "outpost_timeout", mode: "outpost", outpost: "1", wantExit: 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestEntryExitsAfterCommandModeHelper$")
			cmd.Env = append(os.Environ(),
				"PBS_TEST_CLI_ENTRY_MODE="+tc.mode,
				"PBS_TEST_CLI_OUTPOST_EXIT="+tc.outpost,
			)
			out, runErr := cmd.CombinedOutput()
			gotExit := 0
			if runErr != nil {
				var exitErr *exec.ExitError
				if !errors.As(runErr, &exitErr) {
					t.Fatalf("exec failed: %v\n%s", runErr, out)
				}
				gotExit = exitErr.ExitCode()
			}
			if gotExit != tc.wantExit {
				t.Fatalf("exit code = %d, want %d\n%s", gotExit, tc.wantExit, out)
			}
		})
	}
}

func TestEntryExitsAfterCommandModeHelper(t *testing.T) {
	mode := os.Getenv("PBS_TEST_CLI_ENTRY_MODE")
	if mode == "" {
		return
	}

	id := fmt.Sprintf("test-%d", os.Getpid())
	token := "test-token"
	tokenFile := filepath.Join(os.TempDir(), fmt.Sprintf(".pbs-plus-token-%s-%s", mode, id))
	if err := os.WriteFile(tokenFile, []byte(token), 0o600); err != nil {
		t.Fatalf("write token file: %v", err)
	}

	runBackup = func(*string, *string, *string, *string, *string) {}
	runRestore = func(*string, *string, *string, *int) {}
	runVerify = func(*string) {}
	runOutpost = func(*string, *string) int {
		if os.Getenv("PBS_TEST_CLI_OUTPOST_EXIT") == "1" {
			return 1
		}
		return 0
	}

	os.Args = []string{
		os.Args[0],
		"--cmdMode=" + mode,
		"--id=" + id,
		"--token=" + token,
	}
	Entry()
	os.Exit(99)
}

func TestWaitForOutpostReadyReturns1OnTimeout(t *testing.T) {
	ready := make(chan struct{})
	code, ok := waitForOutpostReady(t.Context(), ready, time.Millisecond, "test-outpost")
	if ok || code != 1 {
		t.Fatalf("waitForOutpostReady timeout = (%d, %v), want (1, false)", code, ok)
	}
}

func TestWaitForOutpostReadyReturns0OnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	ready := make(chan struct{})
	code, ok := waitForOutpostReady(ctx, ready, time.Minute, "test-outpost")
	if ok || code != 0 {
		t.Fatalf("waitForOutpostReady cancel = (%d, %v), want (0, false)", code, ok)
	}
}

func TestWaitForOutpostReadyProceedsWhenReady(t *testing.T) {
	ready := make(chan struct{})
	close(ready)
	code, ok := waitForOutpostReady(t.Context(), ready, time.Minute, "test-outpost")
	if !ok || code != 0 {
		t.Fatalf("waitForOutpostReady ready = (%d, %v), want (0, true)", code, ok)
	}
}

func TestCmdOutpostReturns1OnReadyTimeout(t *testing.T) {
	var lc net.ListenConfig
	probe, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen probe: %v", err)
	}
	listenAddr := probe.Addr().String()
	_ = probe.Close()

	origTimeout := outpostReadyTimeout
	origLoad := outpostLoadARPCConfig
	origConnect := outpostConnectToServer
	t.Cleanup(func() {
		outpostReadyTimeout = origTimeout
		outpostLoadARPCConfig = origLoad
		outpostConnectToServer = origConnect
	})

	outpostReadyTimeout = 10 * time.Millisecond
	outpostLoadARPCConfig = func(string) (string, *tls.Config, error) {
		return "127.0.0.1:1", &tls.Config{}, nil
	}
	outpostConnectToServer = func(ctx context.Context, _ string, _ http.Header, _ *tls.Config) (*arpc.StreamPipe, error) {
		clientConn, serverConn := net.Pipe()
		t.Cleanup(func() {
			_ = clientConn.Close()
			_ = serverConn.Close()
		})
		clientSess, err := smux.Client(clientConn, nil)
		if err != nil {
			return nil, err
		}
		t.Cleanup(func() { _ = clientSess.Close() })
		serverSess, err := smux.Server(serverConn, nil)
		if err != nil {
			return nil, err
		}
		t.Cleanup(func() { _ = serverSess.Close() })
		return arpc.AcceptConnection(ctx, clientSess, clientConn)
	}

	name := "test-outpost"
	if code := cmdOutpost(&name, &listenAddr); code != 1 {
		t.Fatalf("cmdOutpost timeout exit code = %d, want 1", code)
	}
}
