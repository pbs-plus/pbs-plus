package rpcserver

import (
	"context"
	"fmt"
	"net"
	"net/rpc"
	"os"
	"sync/atomic"
)

var socketSeq atomic.Uint64

func Run(ctx context.Context, socketPath, serviceName string, receiver any) error {
	var listener net.Listener
	var err error

	tmpPath := fmt.Sprintf("%s.tmp.%d.%d", socketPath, os.Getpid(), socketSeq.Add(1))
	if len(tmpPath) < 104 {
		_ = os.RemoveAll(tmpPath)
		listener, err = net.Listen("unix", tmpPath)
		if err == nil {
			if ul, ok := listener.(*net.UnixListener); ok {
				// Prevent stdlib Close() from unlinking either tmpPath or a replacement socket.
				ul.SetUnlinkOnClose(false)
			}
			if rerr := os.Rename(tmpPath, socketPath); rerr != nil {
				_ = listener.Close()
				_ = os.Remove(tmpPath)
				return fmt.Errorf("rename RPC socket %s: %w", socketPath, rerr)
			}
		}
	}
	if listener == nil {
		if err := os.RemoveAll(socketPath); err != nil {
			return fmt.Errorf("remove RPC socket %s: %w", socketPath, err)
		}
		listener, err = net.Listen("unix", socketPath)
		if err != nil {
			return fmt.Errorf("listen on RPC socket %s: %w", socketPath, err)
		}
		if ul, ok := listener.(*net.UnixListener); ok {
			ul.SetUnlinkOnClose(false)
		}
	}

	createdInfo, createdErr := os.Stat(socketPath)

	server := rpc.NewServer()
	if err := server.RegisterName(serviceName, receiver); err != nil {
		_ = listener.Close()
		removeSocketIfSame(socketPath, createdInfo, createdErr)
		return fmt.Errorf("register RPC service %s: %w", serviceName, err)
	}

	acceptErr := make(chan error, 1)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				acceptErr <- err
				return
			}
			go server.ServeConn(conn)
		}
	}()

	select {
	case <-ctx.Done():
		if err := listener.Close(); err != nil {
			return fmt.Errorf("close RPC socket %s: %w", socketPath, err)
		}
		<-acceptErr
	case err := <-acceptErr:
		if ctx.Err() == nil {
			return fmt.Errorf("RPC server stopped: %w", err)
		}
	}

	if err := removeSocketIfSame(socketPath, createdInfo, createdErr); err != nil {
		return err
	}

	return nil
}

func removeSocketIfSame(socketPath string, createdInfo os.FileInfo, createdErr error) error {
	if createdErr != nil {
		return nil
	}
	curInfo, curErr := os.Stat(socketPath)
	if curErr != nil {
		if os.IsNotExist(curErr) {
			return nil
		}
		return fmt.Errorf("stat RPC socket %s: %w", socketPath, curErr)
	}
	if !os.SameFile(createdInfo, curInfo) {
		return nil
	}
	if err := os.Remove(socketPath); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove RPC socket %s: %w", socketPath, err)
	}
	return nil
}
