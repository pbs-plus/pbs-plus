//go:build linux

package cleanuprpc

import (
	"context"
	"net"
	"net/rpc"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/sockettest"
)

type fakeCleanupService struct {
	calls atomic.Int32
}

func (f *fakeCleanupService) AgentCleanupBackup(_ *BackupArgs, reply *Reply) error {
	n := f.calls.Add(1)
	if n < 3 {
		reply.Status = 404
		reply.Message = "agent not connected yet"
		return nil
	}
	reply.Status = 200
	return nil
}

func TestCleanupBackupRetriesTransient404(t *testing.T) {
	origSock := conf.JobMutateSocketPath
	sock := sockettest.Path(t, "j.sock")
	conf.JobMutateSocketPath = sock
	t.Cleanup(func() { conf.JobMutateSocketPath = origSock })

	origInterval, origWindow := cleanupRetryInterval, cleanupRetryWindow
	cleanupRetryInterval = 20 * time.Millisecond
	cleanupRetryWindow = 2 * time.Second
	t.Cleanup(func() {
		cleanupRetryInterval = origInterval
		cleanupRetryWindow = origWindow
	})

	svc := &fakeCleanupService{}
	srv := rpc.NewServer()
	if err := srv.RegisterName(ServiceName, svc); err != nil {
		t.Fatal(err)
	}

	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go srv.ServeConn(conn)
		}
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	if err := CleanupBackup(ctx, "host-a", "C", "bkp-1"); err != nil {
		t.Fatalf("CleanupBackup failed after retries: %v", err)
	}
	if got := svc.calls.Load(); got != 3 {
		t.Fatalf("calls = %d, want 3", got)
	}
}
