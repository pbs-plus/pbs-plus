//go:build linux

package cleanuprpc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/rpc"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/conf"
)

const ServiceName = "JobRPCService"

type BackupArgs struct {
	TargetHostname string
	Drive          string
	BackupID       string
}

type RestoreArgs struct {
	TargetHostname string
	Req            fswire.RestoreCloseReq
}

type Reply struct {
	Status  int
	Message string
}

var (
	cleanupRetryInterval = 250 * time.Millisecond
	cleanupRetryWindow   = 10 * time.Second
)

func callCleanupOnce(ctx context.Context, method string, args any) (int, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", conf.JobMutateSocketPath)
	if err != nil {
		return 0, fmt.Errorf("dial jobrpc cleanup %s: %w", method, err)
	}
	client := rpc.NewClient(conn)
	stop := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stop()
	defer func() { _ = client.Close() }()

	var reply Reply
	if err := client.Call(ServiceName+"."+method, args, &reply); err != nil {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, fmt.Errorf("call jobrpc %s: %w", method, err)
	}
	if reply.Status != 0 && reply.Status != 200 {
		return reply.Status, errors.New(reply.Message)
	}
	return reply.Status, nil
}

func callCleanup(ctx context.Context, method string, args any) error {
	deadline := time.Now().Add(cleanupRetryWindow)
	for {
		status, err := callCleanupOnce(ctx, method, args)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		retryable := status == 404 || status == 503 || status == 0
		if !retryable || !time.Now().Before(deadline) {
			return err
		}
		timer := time.NewTimer(cleanupRetryInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// CleanupBackup asks the active daemon over JobMutateSocketPath to send a
// backup cleanup RPC to the agent when a draining process no longer holds the
// primary agent control connection.
func CleanupBackup(ctx context.Context, hostname, drive, backupID string) error {
	return callCleanup(ctx, "AgentCleanupBackup", &BackupArgs{
		TargetHostname: hostname,
		Drive:          drive,
		BackupID:       backupID,
	})
}

// CleanupRestore asks the active daemon over JobMutateSocketPath to send a
// restore cleanup RPC to the agent when a draining process no longer holds the
// primary agent control connection.
func CleanupRestore(ctx context.Context, hostname string, req fswire.RestoreCloseReq) error {
	return callCleanup(ctx, "AgentCleanupRestore", &RestoreArgs{
		TargetHostname: hostname,
		Req:            req,
	})
}
