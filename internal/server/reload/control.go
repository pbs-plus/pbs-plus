//go:build linux

package reload

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

const controlSocketNetwork = "unix"

var controlSocketSeq atomic.Uint64

// RunControlServer listens on a root-only Unix domain socket and handles
// "RELOAD\n" control requests until ctx is canceled.
func RunControlServer(ctx context.Context, socketPath string, onReload func(context.Context) (int, error)) error {
	var listener net.Listener
	var err error

	var lc net.ListenConfig
	tmpPath := fmt.Sprintf("%s.tmp.%d.%d", socketPath, os.Getpid(), controlSocketSeq.Add(1))
	if len(tmpPath) < 104 {
		_ = os.RemoveAll(tmpPath)
		listener, err = lc.Listen(ctx, controlSocketNetwork, tmpPath)
		if err == nil {
			if ul, ok := listener.(*net.UnixListener); ok {
				ul.SetUnlinkOnClose(false)
			}
			if cerr := os.Chmod(tmpPath, 0o600); cerr != nil {
				_ = listener.Close()
				_ = os.Remove(tmpPath)
				return fmt.Errorf("chmod reload socket %s: %w", tmpPath, cerr)
			}
			if rerr := os.Rename(tmpPath, socketPath); rerr != nil {
				_ = listener.Close()
				_ = os.Remove(tmpPath)
				return fmt.Errorf("rename reload socket %s: %w", socketPath, rerr)
			}
		}
	}
	if listener == nil {
		if err := os.RemoveAll(socketPath); err != nil {
			return fmt.Errorf("remove reload socket %s: %w", socketPath, err)
		}
		listener, err = lc.Listen(ctx, controlSocketNetwork, socketPath)
		if err != nil {
			return fmt.Errorf("listen reload socket %s: %w", socketPath, err)
		}
		if ul, ok := listener.(*net.UnixListener); ok {
			ul.SetUnlinkOnClose(false)
		}
		if cerr := os.Chmod(socketPath, 0o600); cerr != nil {
			_ = listener.Close()
			_ = os.Remove(socketPath)
			return fmt.Errorf("chmod reload socket %s: %w", socketPath, cerr)
		}
	}

	createdInfo, _ := os.Stat(socketPath)

	var connWg sync.WaitGroup
	acceptErr := make(chan error, 1)
	go func() {
		for {
			conn, aerr := listener.Accept()
			if aerr != nil {
				acceptErr <- aerr
				return
			}
			connWg.Add(1)
			go func(c net.Conn) {
				defer connWg.Done()
				handleControlConn(ctx, c, onReload)
			}(conn)
		}
	}()

	var stopErr error
	select {
	case <-ctx.Done():
		_ = listener.Close()
		<-acceptErr //nolint:errcheck
	case aerr := <-acceptErr:
		if ctx.Err() == nil {
			stopErr = fmt.Errorf("reload control server stopped: %w", aerr)
		}
	}

	waitDone := make(chan struct{})
	go func() {
		connWg.Wait()
		close(waitDone)
	}()
	select {
	case <-waitDone:
	case <-time.After(45 * time.Second):
	}

	if err := removeSocketIfSame(socketPath, createdInfo); err != nil && stopErr == nil {
		return err
	}
	return stopErr
}

func handleControlConn(ctx context.Context, conn net.Conn, onReload func(context.Context) (int, error)) {
	defer func() { _ = conn.Close() }()

	if !peerAllowed(conn) {
		_, _ = fmt.Fprintln(conn, "ERR permission denied")
		return
	}

	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		_, _ = fmt.Fprintf(conn, "ERR read command: %v\n", err)
		return
	}
	_ = conn.SetReadDeadline(time.Time{})

	cmd := strings.TrimSpace(line)
	if cmd != "RELOAD" {
		_, _ = fmt.Fprintf(conn, "ERR unknown command %q\n", cmd)
		return
	}
	if onReload == nil {
		_, _ = fmt.Fprintln(conn, "ERR reload handler not configured")
		return
	}

	newPID, err := onReload(ctx)
	if err != nil {
		_, _ = fmt.Fprintf(conn, "ERR %v\n", err)
		return
	}
	_, _ = fmt.Fprintf(conn, "OK %d\n", newPID)
}

func peerAllowed(conn net.Conn) bool {
	uc, ok := conn.(*net.UnixConn)
	if !ok {
		return false
	}
	rc, err := uc.SyscallConn()
	if err != nil {
		return false
	}
	var allowed bool
	rcErr := rc.Control(func(fd uintptr) {
		cred, err := unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
		if err != nil {
			return
		}
		allowed = cred.Uid == 0 || cred.Uid == uint32(os.Geteuid())
	})
	return rcErr == nil && allowed
}

func removeSocketIfSame(socketPath string, createdInfo os.FileInfo) error {
	if createdInfo == nil {
		return nil
	}
	curInfo, curErr := os.Stat(socketPath)
	if curErr != nil {
		if os.IsNotExist(curErr) {
			return nil
		}
		return fmt.Errorf("stat reload socket %s: %w", socketPath, curErr)
	}
	if !os.SameFile(createdInfo, curInfo) {
		return nil
	}
	if err := os.Remove(socketPath); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove reload socket %s: %w", socketPath, err)
	}
	return nil
}

// RequestReload sends a RELOAD command to a running daemon over socketPath and
// waits for the replacement PID confirmation.
func RequestReload(ctx context.Context, socketPath string) (int, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", socketPath)
	if err != nil {
		return 0, fmt.Errorf("connect reload socket %s: %w", socketPath, err)
	}
	defer func() { _ = conn.Close() }()

	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}

	if _, err := fmt.Fprintln(conn, "RELOAD"); err != nil {
		return 0, fmt.Errorf("send reload request: %w", err)
	}

	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		return 0, fmt.Errorf("read reload response: %w", err)
	}
	resp := strings.TrimSpace(line)
	if after, ok := strings.CutPrefix(resp, "OK "); ok {
		pid, err := strconv.Atoi(strings.TrimSpace(after))
		if err != nil || pid <= 0 {
			return 0, fmt.Errorf("invalid replacement pid %q in reload response", after)
		}
		return pid, nil
	}
	if after, ok := strings.CutPrefix(resp, "ERR "); ok {
		return 0, errors.New(strings.TrimSpace(after))
	}
	return 0, fmt.Errorf("unexpected reload response %q", resp)
}
