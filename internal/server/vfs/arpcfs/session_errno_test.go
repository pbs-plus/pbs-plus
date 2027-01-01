//go:build linux

package arpcfs

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs"
	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/agent/snapshots"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/vfs"
)

func newTestFS() *ARPCFS {
	return &ARPCFS{VFSBase: vfs.InjectBase(vfs.VFSBase{})}
}

func TestErrnoForMapsSessionLossToEIO(t *testing.T) {
	cases := []struct {
		name     string
		err      error
		fallback syscall.Errno
		want     syscall.Errno
	}{
		{
			name:     "lookup miss keeps ENOENT",
			err:      errors.New("agent reported no such entry"),
			fallback: syscall.ENOENT,
			want:     syscall.ENOENT,
		},
		{
			name:     "session loss overrides ENOENT",
			err:      fmt.Errorf("%w: %w", ErrSessionLost, context.DeadlineExceeded),
			fallback: syscall.ENOENT,
			want:     syscall.EIO,
		},
		{
			name:     "session loss overrides ESTALE",
			err:      fmt.Errorf("%w: severed", ErrSessionLost),
			fallback: syscall.ESTALE,
			want:     syscall.EIO,
		},
		{
			name:     "session loss overrides a success fallback",
			err:      fmt.Errorf("open: %w", ErrSessionLost),
			fallback: 0,
			want:     syscall.EIO,
		},
		{
			name:     "unrelated error keeps success fallback",
			err:      errors.New("short read"),
			fallback: 0,
			want:     0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := errnoFor(tc.err, tc.fallback); got != tc.want {
				t.Fatalf("errnoFor(%v, %v) = %v, want %v", tc.err, tc.fallback, got, tc.want)
			}
		})
	}
}

func TestSessionLostWrapsAndLatches(t *testing.T) {
	fs := newTestFS()

	first := fs.sessionLost(context.DeadlineExceeded)
	if !errors.Is(first, ErrSessionLost) {
		t.Fatalf("sessionLost did not tag the error with ErrSessionLost: %v", first)
	}
	if !errors.Is(first, context.DeadlineExceeded) {
		t.Fatalf("sessionLost dropped the cause: %v", first)
	}
	if !fs.sessionDown.Load() {
		t.Fatal("sessionLost did not latch the outage")
	}

	fs.sessionRestored()
	if fs.sessionDown.Load() {
		t.Fatal("sessionRestored did not clear the latch")
	}
}

func TestSessionLostDoesNotDoubleWrap(t *testing.T) {
	fs := newTestFS()

	already := fmt.Errorf("%w: severed", ErrSessionLost)
	if got := fs.sessionLost(already); reflect.ValueOf(got).Pointer() != reflect.ValueOf(already).Pointer() {
		t.Fatalf("sessionLost rewrapped an already tagged error: %v", got)
	}
}

func TestLogOnceStopsAtCap(t *testing.T) {
	fs := newTestFS()
	fs.errLog = log.NewDiscard()

	for i := range maxLoggedPaths + 10 {
		fs.logOnce(fmt.Sprintf("/path/%d", i), errors.New("boom"), "Open")
	}

	if got := fs.loggedPathCount.Load(); got != maxLoggedPaths {
		t.Fatalf("loggedPathCount = %d, want %d", got, maxLoggedPaths)
	}
}

func TestARPCFileClosePropagatesRemoteError(t *testing.T) {
	wantErr := errors.New("remote close io error")
	fs := newTestFS()
	fs.remoteClose = func(context.Context, fswire.FileHandleID) error {
		return wantErr
	}
	f := &ARPCFile{fs: fs, name: "/file", handleID: 1}
	err := f.Close(context.Background())
	if !errors.Is(err, wantErr) {
		t.Fatalf("Close() err = %v, want %v", err, wantErr)
	}
	if f.isClosed.Load() {
		t.Fatal("Close() marked file closed after remote error")
	}

	fs.remoteClose = func(context.Context, fswire.FileHandleID) error {
		return os.ErrNotExist
	}
	if err := f.Close(context.Background()); err != nil {
		t.Fatalf("Close() on os.ErrNotExist = %v, want nil", err)
	}
	if !f.isClosed.Load() {
		t.Fatal("Close() did not mark file closed after os.ErrNotExist")
	}
}

func TestReadRemoteCanceledCallerCtxDoesNotLatchSessionDown(t *testing.T) {
	dir := t.TempDir()
	const payload = "hello world"
	if err := os.WriteFile(filepath.Join(dir, "hello.txt"), []byte(payload), 0o600); err != nil {
		t.Fatalf("write test file: %v", err)
	}

	agentFS := agentfs.NewServer("job", "standard", snapshots.Snapshot{Path: dir})
	router := arpc.NewRouter()
	agentFS.RegisterHandlers(&router)
	s := newE2ESession(t, router)
	defer s.close()

	f, err := s.fs.OpenFile(t.Context(), "/hello.txt", os.O_RDONLY, 0)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	defer func() {
		_ = f.Close(context.Background())
	}()

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	buf := make([]byte, len(payload))
	n, err := s.fs.readRemote(canceledCtx, f.handleID, buf, 0)
	if err != nil {
		t.Fatalf("readRemote with canceled caller ctx returned err = %v, want nil", err)
	}
	if string(buf[:n]) != payload {
		t.Fatalf("readRemote with canceled caller ctx read %q, want %q", string(buf[:n]), payload)
	}
	if s.fs.sessionDown.Load() {
		t.Fatal("readRemote latched sessionDown on canceled caller ctx")
	}

	buf2 := make([]byte, len(payload))
	n2, err := s.fs.readRemote(context.Background(), f.handleID, buf2, 0)
	if err != nil {
		t.Fatalf("subsequent readRemote on healthy pipe returned err = %v, want nil", err)
	}
	if string(buf2[:n2]) != payload {
		t.Fatalf("subsequent readRemote read %q, want %q", string(buf2[:n2]), payload)
	}
}

func TestReadRemoteCanceledCallerCtxWaitsForPipeViaFSCtx(t *testing.T) {
	dir := t.TempDir()
	const payload = "hello world"
	if err := os.WriteFile(filepath.Join(dir, "hello.txt"), []byte(payload), 0o600); err != nil {
		t.Fatalf("write test file: %v", err)
	}

	fsCtx := t.Context()

	serverCA, clientCA := newE2ECA(t, "server-ca"), newE2ECA(t, "client-ca")
	listener, err := arpc.Listen(fsCtx, "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{serverCA.issue(t, "localhost", false)},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    clientCA.pool,
		MinVersion:   tls.VersionTLS13,
	})
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = listener.Close() }()

	agents := arpc.NewAgentsManager()
	agents.SetExtraExpectFunc(func(string, []*x509.Certificate) bool { return true })
	go func() { _ = arpc.Serve(fsCtx, agents, listener, arpc.NewRouter()) }()

	agentFS := agentfs.NewServer("job", "standard", snapshots.Snapshot{Path: dir})
	router := arpc.NewRouter()
	agentFS.RegisterHandlers(&router)

	clientTLS := &tls.Config{
		Certificates: []tls.Certificate{clientCA.issue(t, "agent", true)},
		RootCAs:      serverCA.pool,
		ServerName:   "localhost",
		MinVersion:   tls.VersionTLS13,
	}

	connectAgent := func() (*arpc.StreamPipe, error) {
		pipe, err := arpc.ConnectToServer(fsCtx, listener.Addr().String(), nil, clientTLS)
		if err != nil {
			return nil, err
		}
		pipe.SetRouter(router)
		go func() { _ = pipe.Serve() }()
		return pipe, nil
	}

	firstAgent, err := connectAgent()
	if err != nil {
		t.Fatalf("initial agent connect: %v", err)
	}
	waitFor(t, func() bool { return agents.IsOnline("agent") }, "initial agent session never registered")

	fs := &ARPCFS{
		VFSBase:      vfs.InjectBase(vfs.VFSBase{Ctx: fsCtx}),
		agentManager: agents,
		sessionID:    "agent",
		Hostname:     "agent",
	}

	f, err := fs.OpenFile(t.Context(), "/hello.txt", os.O_RDONLY, 0)
	if err != nil {
		firstAgent.Close()
		t.Fatalf("OpenFile: %v", err)
	}
	defer func() { _ = f.Close(context.Background()) }()

	firstAgent.Close()
	waitFor(t, func() bool { return !agents.IsOnline("agent") }, "initial agent session never disconnected")

	reconnected := make(chan *arpc.StreamPipe, 1)
	reconnectErr := make(chan error, 1)
	go func() {
		timer := time.NewTimer(20 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-fsCtx.Done():
			return
		}
		pipe, err := connectAgent()
		if err != nil {
			reconnectErr <- err
			return
		}
		reconnected <- pipe
	}()
	defer func() {
		select {
		case pipe := <-reconnected:
			pipe.Close()
		default:
		}
	}()

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	buf := make([]byte, len(payload))
	n, err := fs.readRemote(canceledCtx, f.handleID, buf, 0)
	if err != nil {
		select {
		case rerr := <-reconnectErr:
			t.Fatalf("reconnect agent failed: %v (readRemote err: %v)", rerr, err)
		default:
		}
		t.Fatalf("readRemote with canceled caller ctx while pipe absent returned err = %v, want nil", err)
	}
	if string(buf[:n]) != payload {
		t.Fatalf("readRemote read %q, want %q", string(buf[:n]), payload)
	}
	if fs.sessionDown.Load() {
		t.Fatal("readRemote latched sessionDown while waiting for pipe with canceled caller ctx")
	}
}
