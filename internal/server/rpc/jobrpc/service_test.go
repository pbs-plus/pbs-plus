//go:build linux

package jobrpc_test

import (
	"context"
	"net/rpc"
	"strings"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/rpc/cleanuprpc"
	"github.com/pbs-plus/pbs-plus/internal/server/rpc/jobrpc"
	"github.com/pbs-plus/pbs-plus/internal/server/rpc/mountrpc"
	"github.com/pbs-plus/pbs-plus/internal/sockettest"
)

func TestRunServersRegisterDedicatedServices(t *testing.T) {
	tests := []struct {
		name        string
		serviceName string
		run         func(context.Context, string) error
	}{
		{
			name:        "job",
			serviceName: jobrpc.ServiceName,
			run: func(ctx context.Context, socketPath string) error {
				return jobrpc.RunServer(ctx, socketPath, nil, nil)
			},
		},
		{
			name:        "mount",
			serviceName: mountrpc.ServiceName,
			run: func(ctx context.Context, socketPath string) error {
				return mountrpc.RunServer(ctx, socketPath, nil)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			socketPath := sockettest.Path(t, "r.sock")
			errCh := make(chan error, 1)
			go func() { errCh <- tt.run(ctx, socketPath) }()

			var client *rpc.Client
			for deadline := time.After(time.Second); client == nil; {
				connected, err := rpc.Dial("unix", socketPath)
				if err == nil {
					client = connected
					break
				}
				select {
				case <-deadline:
					t.Fatal(err)
				case <-time.After(10 * time.Millisecond):
				}
			}

			err := client.Call(tt.serviceName+".NotRegistered", struct{}{}, new(struct{}))
			if closeErr := client.Close(); closeErr != nil {
				t.Error(closeErr)
			}
			if err == nil || strings.Contains(err.Error(), "can't find service") {
				t.Fatalf("%s is not registered: %v", tt.serviceName, err)
			}

			cancel()
			select {
			case err := <-errCh:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("RPC server did not stop")
			}
		})
	}
}

func TestAgentCleanupProxyDispatch(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	origSock := conf.JobMutateSocketPath
	conf.JobMutateSocketPath = sockettest.Path(t, "j.sock")
	t.Cleanup(func() { conf.JobMutateSocketPath = origSock })

	app := &application.Runtime{
		Agents: arpc.NewAgentsManager(),
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- jobrpc.RunServer(ctx, conf.JobMutateSocketPath, nil, app)
	}()

	var connected bool
	for range 100 {
		c, err := rpc.Dial("unix", conf.JobMutateSocketPath)
		if err == nil {
			_ = c.Close()
			connected = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !connected {
		t.Fatal("jobrpc server did not start")
	}

	err := cleanuprpc.CleanupBackup(ctx, "missing-host", "C", "bkp-1")
	if err == nil || !strings.Contains(err.Error(), "not connected") {
		t.Fatalf("CleanupBackup err = %v, want not connected", err)
	}

	err = cleanuprpc.CleanupRestore(ctx, "missing-host", fswire.RestoreCloseReq{RestoreID: "rst-1"})
	if err == nil || !strings.Contains(err.Error(), "not connected") {
		t.Fatalf("CleanupRestore err = %v, want not connected", err)
	}

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("jobrpc RunServer exit error: %v", err)
	}
}
