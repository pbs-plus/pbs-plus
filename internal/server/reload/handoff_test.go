//go:build linux

package reload

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/sockettest"
	"golang.org/x/sys/unix"
)

func init() {
	if os.Getenv("PBS_PLUS_RELOAD_TEST_HELPER") == "1" {
		os.Exit(runReloadHelper())
	}
}

func runReloadHelper() int {
	mode := os.Getenv("PBS_PLUS_RELOAD_HELPER_MODE")
	switch mode {
	case "fail":
		return 42
	case "adopt":
		inh, err := AdoptFromEnv()
		if err != nil {
			fmt.Fprintf(os.Stderr, "helper AdoptFromEnv: %v\n", err)
			return 2
		}
		if !inh.IsReload() {
			fmt.Fprintln(os.Stderr, "helper expected IsReload=true")
			return 3
		}
		if os.Getenv(envReloadFDs) != "" || os.Getenv(envReloadReadyFD) != "" || os.Getenv(envReloadParentPID) != "" {
			fmt.Fprintln(os.Stderr, "helper expected reload env vars to be cleared")
			return 4
		}

		tcpLn := inh.TakeTCP(ListenerAPI)
		if tcpLn == nil {
			fmt.Fprintln(os.Stderr, "helper missing ListenerAPI")
			return 5
		}
		udpPC := inh.TakePacketConn(ListenerARPCQUIC)
		if udpPC == nil {
			fmt.Fprintln(os.Stderr, "helper missing ListenerARPCQUIC")
			return 6
		}

		// Verify quic-go accepts the adopted UDP PacketConn cleanly.
		tr, err := arpc.NewQuicTransportFromPacketConn(udpPC, []byte("test-secret-key-for-quic-reset"))
		if err != nil {
			fmt.Fprintf(os.Stderr, "helper NewQuicTransportFromPacketConn: %v\n", err)
			return 7
		}
		defer func() { _ = arpc.CloseQuicTransport(tr) }()

		inh.CloseUnused()

		errCh := make(chan error, 1)
		go func() {
			for {
				conn, err := tcpLn.Accept()
				if err != nil {
					errCh <- err
					return
				}
				go func(c net.Conn) {
					defer func() { _ = c.Close() }()
					_, _ = c.Write([]byte("P2\n"))
					buf := make([]byte, 64)
					for {
						n, rerr := c.Read(buf)
						if n > 0 {
							_, _ = c.Write(buf[:n])
						}
						if rerr != nil {
							return
						}
					}
				}(conn)
			}
		}()

		if err := inh.NotifyReady(); err != nil {
			fmt.Fprintf(os.Stderr, "helper NotifyReady: %v\n", err)
			return 8
		}

		// Serve briefly until parent signals or timeout, then exit cleanly.
		time.Sleep(1500 * time.Millisecond)
		_ = tcpLn.Close()
		return 0
	case "nop_ready":
		inh, err := AdoptFromEnv()
		if err != nil {
			fmt.Fprintf(os.Stderr, "helper AdoptFromEnv: %v\n", err)
			return 2
		}
		inh.CloseUnused()
		if err := inh.NotifyReady(); err != nil {
			fmt.Fprintf(os.Stderr, "helper NotifyReady: %v\n", err)
			return 8
		}
		return 0
	default:
		fmt.Fprintf(os.Stderr, "unknown helper mode %q\n", mode)
		return 9
	}
}

func TestSpawnReplacementAndAdoptLiveTCPAndUDP(t *testing.T) {
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tcpLn, ok := ln.(*net.TCPListener)
	if !ok {
		t.Fatalf("expected *net.TCPListener, got %T", ln)
	}
	addr := tcpLn.Addr().String()

	udpAddr, err := net.ResolveUDPAddr("udp", "127.0.0.1:0")
	if err != nil {
		_ = tcpLn.Close()
		t.Fatal(err)
	}
	udpConn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		_ = tcpLn.Close()
		t.Fatal(err)
	}

	// Accept a long-lived client connection in P1 before handoff.
	p1Accepted := make(chan net.Conn, 1)
	p1AcceptStop := make(chan struct{})
	go func() {
		defer close(p1AcceptStop)
		for {
			c, aerr := tcpLn.Accept()
			if aerr != nil {
				return
			}
			select {
			case p1Accepted <- c:
			default:
				_ = c.Close()
			}
		}
	}()

	var dialer net.Dialer
	longClient, err := dialer.DialContext(t.Context(), "tcp", addr)
	if err != nil {
		_ = tcpLn.Close()
		_ = udpConn.Close()
		t.Fatal(err)
	}
	defer func() { _ = longClient.Close() }()

	p1Conn := <-p1Accepted
	defer func() { _ = p1Conn.Close() }()

	// Dup TCP and UDP FDs just like web.Server will.
	tcpFD, err := tcpLn.File()
	if err != nil {
		_ = tcpLn.Close()
		_ = udpConn.Close()
		t.Fatal(err)
	}
	defer func() { _ = tcpFD.Close() }()

	udpFD, err := udpConn.File()
	if err != nil {
		_ = tcpLn.Close()
		_ = udpConn.Close()
		t.Fatal(err)
	}
	defer func() { _ = udpFD.Close() }()
	// Simulate SuspendARPCQuic closing parent UDP transport before spawning P2.
	_ = udpConn.Close()

	exe, err := os.Executable()
	if err != nil {
		_ = tcpLn.Close()
		t.Fatal(err)
	}

	t.Setenv("PBS_PLUS_RELOAD_TEST_HELPER", "1")
	t.Setenv("PBS_PLUS_RELOAD_HELPER_MODE", "adopt")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	newPID, err := SpawnReplacement(
		ctx,
		exe,
		nil,
		map[string]*os.File{ListenerAPI: tcpFD},
		map[string]*os.File{ListenerARPCQUIC: udpFD},
		5*time.Second,
	)
	if err != nil {
		_ = tcpLn.Close()
		t.Fatalf("SpawnReplacement: %v", err)
	}
	if newPID <= 0 {
		_ = tcpLn.Close()
		t.Fatalf("invalid newPID %d", newPID)
	}

	// P1 closes its listening socket copy cleanly now that P2 is ready.
	_ = tcpLn.Close()
	<-p1AcceptStop

	// Existing P1 client connection must continue working uninterrupted!
	if _, err := p1Conn.Write([]byte("still-alive\n")); err != nil {
		t.Fatalf("p1Conn write failed after handoff: %v", err)
	}
	line, err := bufio.NewReader(longClient).ReadString('\n')
	if err != nil {
		t.Fatalf("longClient read failed after handoff: %v", err)
	}
	if strings.TrimSpace(line) != "still-alive" {
		t.Fatalf("got %q, want still-alive", line)
	}

	// New connections to addr must now be served by P2.
	newClient, err := dialer.DialContext(t.Context(), "tcp", addr)
	if err != nil {
		t.Fatalf("dial P2 on handed-off address %s failed: %v", addr, err)
	}
	defer func() { _ = newClient.Close() }()
	banner, err := bufio.NewReader(newClient).ReadString('\n')
	if err != nil {
		t.Fatalf("read P2 banner: %v", err)
	}
	if strings.TrimSpace(banner) != "P2" {
		t.Fatalf("got banner %q, want P2", banner)
	}
}

func TestSpawnReplacementRollbackOnEarlyExit(t *testing.T) {
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tcpLn, ok := ln.(*net.TCPListener)
	if !ok {
		t.Fatalf("expected *net.TCPListener, got %T", ln)
	}
	defer func() { _ = tcpLn.Close() }()

	tcpFD, err := tcpLn.File()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tcpFD.Close() }()

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	t.Setenv("PBS_PLUS_RELOAD_TEST_HELPER", "1")
	t.Setenv("PBS_PLUS_RELOAD_HELPER_MODE", "fail")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err = SpawnReplacement(
		ctx,
		exe,
		nil,
		map[string]*os.File{ListenerAPI: tcpFD},
		nil,
		5*time.Second,
	)
	if err == nil {
		t.Fatal("expected SpawnReplacement to fail when child exits non-zero before READY")
	}
}

func waitReload(t *testing.T, sock string, wantPID int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		pid, err := RequestReload(context.Background(), sock)
		if err == nil && pid == wantPID {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("RequestReload: pid=%d err=%v, want pid=%d from the listening server", pid, err, wantPID)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestControlServerRequestReloadAndInodeSafeCleanup(t *testing.T) {
	sock := sockettest.Path(t, "r.sock")

	ctx1, cancel1 := context.WithCancel(context.Background())
	done1 := make(chan error, 1)
	go func() {
		done1 <- RunControlServer(ctx1, sock, func(ctx context.Context) (int, error) {
			cancel1()
			return 43210, nil
		})
	}()

	waitReload(t, sock, 43210)
	if err := <-done1; err != nil {
		t.Fatalf("RunControlServer 1 error: %v", err)
	}

	// Now verify server1 does not unlink server2's socket when both overlap.
	ctxA, cancelA := context.WithCancel(context.Background())
	doneA := make(chan error, 1)
	go func() {
		doneA <- RunControlServer(ctxA, sock, func(context.Context) (int, error) {
			return 1, nil
		})
	}()
	waitReload(t, sock, 1)

	ctxB, cancelB := context.WithCancel(context.Background())
	doneB := make(chan error, 1)
	go func() {
		doneB <- RunControlServer(ctxB, sock, func(context.Context) (int, error) {
			return 2, nil
		})
	}()
	waitReload(t, sock, 2)

	cancelA()
	if err := <-doneA; err != nil {
		t.Fatalf("RunControlServer A error: %v", err)
	}

	got, err := RequestReload(context.Background(), sock)
	if err != nil || got != 2 {
		t.Fatalf("RequestReload after A shutdown: pid=%d err=%v, want pid=2 nil", got, err)
	}

	cancelB()
	if err := <-doneB; err != nil {
		t.Fatalf("RunControlServer B error: %v", err)
	}
	if _, err := os.Stat(sock); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected socket %s removed, got err=%v", sock, err)
	}
}

func TestCleanExecutablePathStripsDeletedSuffix(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "pbs-plus")
	if err := os.WriteFile(bin, []byte("bin"), 0o755); err != nil {
		t.Fatal(err)
	}

	got, err := cleanExecutablePath(bin + " (deleted)")
	if err != nil {
		t.Fatalf("cleanExecutablePath: %v", err)
	}
	if got != bin {
		t.Fatalf("got %q, want %q", got, bin)
	}
}

func TestDupNonBlockPreservesNonBlockingAcceptAcrossSpawn(t *testing.T) {
	var lc net.ListenConfig
	rawLn, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tcpLn, ok := rawLn.(*net.TCPListener)
	if !ok {
		t.Fatalf("expected *net.TCPListener, got %T", rawLn)
	}

	stopAccept := make(chan struct{})
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		for {
			select {
			case <-stopAccept:
				return
			default:
			}
			_ = tcpLn.SetDeadline(time.Now().Add(50 * time.Millisecond))
			c, aerr := tcpLn.Accept()
			if aerr == nil {
				_ = c.Close()
				continue
			}
			var ne net.Error
			if errors.As(aerr, &ne) && ne.Timeout() {
				continue
			}
			return
		}
	}()

	dupFile, err := DupNonBlock(tcpLn, ListenerARPCTCP)
	if err != nil {
		close(stopAccept)
		_ = tcpLn.Close()
		<-acceptDone
		t.Fatalf("DupNonBlock: %v", err)
	}
	defer func() { _ = dupFile.Close() }()

	t.Setenv("PBS_PLUS_RELOAD_TEST_HELPER", "1")
	t.Setenv("PBS_PLUS_RELOAD_HELPER_MODE", "nop_ready")

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if _, err := SpawnReplacement(
		ctx,
		exe,
		[]string{"-test.run=^$"},
		map[string]*os.File{ListenerARPCTCP: dupFile},
		nil,
		5*time.Second,
	); err != nil {
		close(stopAccept)
		_ = tcpLn.Close()
		<-acceptDone
		t.Fatalf("SpawnReplacement: %v", err)
	}

	rc, err := tcpLn.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var (
		flags   int
		flagErr error
	)
	if cerr := rc.Control(func(fd uintptr) {
		flags, flagErr = unix.FcntlInt(fd, unix.F_GETFL, 0)
	}); cerr != nil {
		t.Fatal(cerr)
	}
	if flagErr != nil {
		t.Fatal(flagErr)
	}
	if flags&unix.O_NONBLOCK == 0 {
		t.Fatalf("expected O_NONBLOCK to remain set after SpawnReplacement, got flags=%#x", flags)
	}

	close(stopAccept)
	_ = tcpLn.Close()

	select {
	case <-acceptDone:
	case <-time.After(1 * time.Second):
		t.Fatal("Accept goroutine remained blocked after Close; O_NONBLOCK was cleared")
	}
}
