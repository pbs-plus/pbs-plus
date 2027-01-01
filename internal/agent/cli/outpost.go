package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/outpostwire"
)

const (
	outpostAcceptRetryDelay = 100 * time.Millisecond
	outpostLogKey           = "outpost"
)

var (
	outpostReadyTimeout    = time.Minute
	outpostLoadARPCConfig  = loadARPCConfig
	outpostConnectToServer = arpc.ConnectToServer
)

func cmdOutpost(name, listenAddr *string) int {
	if err := outpostwire.ValidateName(*name); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := outpostwire.ValidateListenAddr(*listenAddr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", *listenAddr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "outpost: listen:", err)
		os.Exit(outpostwire.ExitListenFailed)
	}

	address, tlsConfig, err := outpostLoadARPCConfig(cmdModeOutpost)
	if err != nil {
		_ = ln.Close()
		log.Error(err, "outpost: config load failed")
		os.Exit(1)
	}
	headers := http.Header{}
	headers.Add(outpostwire.Header, *name)

	ctx, cancel := signalContext(cmdModeOutpost)

	session, err := outpostConnectToServer(ctx, address, headers, tlsConfig)
	if err != nil {
		cancel()
		_ = ln.Close()
		log.Error(err, "outpost: connection to server failed")
		os.Exit(1)
	}
	defer func() { _ = ln.Close() }()
	defer cancel()
	defer session.Close()

	ready := make(chan struct{})
	var readyOnce sync.Once
	router := arpc.NewRouter()
	router.Handle(outpostwire.MethodReady, func(req *arpc.Request) (arpc.Response, error) {
		readyOnce.Do(func() { close(ready) })
		return arpc.Response{Status: 200, Message: "ready"}, nil
	})
	session.SetRouter(router)
	go func() {
		if err := session.Serve(); err != nil {
			log.Warn("outpost: session ended", outpostLogKey, *name, "error", err.Error())
		}
		cancel()
	}()

	if code, ok := waitForOutpostReady(ctx, ready, outpostReadyTimeout, *name); !ok {
		return code
	}
	log.Info("outpost: forwarding", outpostLogKey, *name, "listen", *listenAddr)

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()
	var wg sync.WaitGroup
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			log.Warn("outpost: accept failed", "error", err.Error())
			time.Sleep(outpostAcceptRetryDelay)
			continue
		}
		wg.Go(func() { forwardOutpostConn(ctx, session, conn) })
	}
	wg.Wait()
	log.Info("outpost: finished", outpostLogKey, *name)
	return 0
}

func waitForOutpostReady(ctx context.Context, ready <-chan struct{}, timeout time.Duration, name string) (int, bool) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ready:
		return 0, true
	case <-ctx.Done():
		return 0, false
	case <-timer.C:
		log.Error(errors.New("server never routed the outpost tunnel"), "outpost: giving up", outpostLogKey, name)
		return 1, false
	}
}

func forwardOutpostConn(ctx context.Context, session *arpc.StreamPipe, conn net.Conn) {
	defer func() { _ = conn.Close() }()
	err := session.Call(ctx, outpostwire.MethodConn, &outpostwire.ConnReq{Remote: conn.RemoteAddr().String()},
		arpc.RawStreamHandler(func(stream arpc.ARPCStream) error { return bridge(conn, stream) }))
	if err != nil && ctx.Err() == nil {
		log.Warn("outpost: forwarding connection failed", "remote", conn.RemoteAddr().String(), "error", err.Error())
	}
}

func bridge(a, b io.ReadWriteCloser) error {
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Go(func() {
		_, err := io.Copy(b, a)
		errs <- err
	})
	wg.Go(func() {
		_, err := io.Copy(a, b)
		errs <- err
	})
	err := <-errs
	_ = a.Close()
	_ = b.Close()
	wg.Wait()
	return err
}

func ExecOutpost(name, listenAddr string) (*exec.Cmd, error) {
	if err := outpostwire.ValidateName(name); err != nil {
		return nil, err
	}
	if err := outpostwire.ValidateListenAddr(listenAddr); err != nil {
		return nil, err
	}

	child, err := forkChild(cmdModeOutpost, name, "--listenAddr="+listenAddr)
	if err != nil {
		return nil, err
	}

	startChildLogRelay(cmdModeOutpost, child.stdout, child.stderr, nil, outpostLogKey, name)
	return child.cmd, nil
}
