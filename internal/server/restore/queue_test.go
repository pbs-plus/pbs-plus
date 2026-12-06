//go:build linux

package restore

import (
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
)

func TestConcurrentSameHostRestoreWorkerIDsAreDistinct(t *testing.T) {
	restoreTask := tasklog.UseTaskDir(t.TempDir())
	t.Cleanup(restoreTask)

	target := coredb.Target{
		Name: "kind-e2e - test-app/target",
		Type: coredb.TargetTypeFilesystem,
		AgentHost: coredb.AgentHost{
			Name: "kind-e2e",
		},
	}

	jobA := coredb.Restore{
		ID:         "k8s-rr-rwx-1",
		Store:      "test",
		DestTarget: target,
	}
	jobB := coredb.Restore{
		ID:         "k8s-rr-pg-2",
		Store:      "test",
		DestTarget: target,
	}
	fallbackJob := coredb.Restore{
		Store:      "test",
		DestTarget: target,
	}

	widA := restoreWorkerID(jobA)
	widB := restoreWorkerID(jobB)
	if widA == widB {
		t.Fatalf("expected distinct worker IDs for concurrent restores on same host, got %q", widA)
	}
	if widFallback := restoreWorkerID(fallbackJob); widFallback != tasklog.FormatWorkerID("test", "host-", "kind-e2e") {
		t.Fatalf("fallback worker ID = %q, want host-based worker ID", widFallback)
	}

	qA, err := tasklog.NewQueuedTask("reader", widA, false)
	if err != nil {
		t.Fatalf("NewQueuedTask(jobA): %v", err)
	}
	qB, err := tasklog.NewQueuedTask("reader", widB, false)
	if err != nil {
		qA.Close()
		t.Fatalf("NewQueuedTask(jobB): %v", err)
	}
	t.Cleanup(qB.Close)

	if qA.UPID() == qB.UPID() {
		qA.Close()
		t.Fatalf("concurrent restores on same host shared queued UPID %q", qA.UPID())
	}

	// Closing qA (simulating jobA transitioning to its worker task or finishing)
	// must leave qB's queued task log intact so UpdateJobHistory can still read it.
	qA.Close()

	gotB, err := tasklog.GetTaskByUPID(qB.UPID())
	if err != nil {
		t.Fatalf("GetTaskByUPID(qB) after qA.Close failed: %v", err)
	}
	if gotB.UPID != qB.UPID() {
		t.Fatalf("GetTaskByUPID returned %q, want %q", gotB.UPID, qB.UPID())
	}
}
