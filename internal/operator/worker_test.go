package operator

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/pxar"
	corev1 "k8s.io/api/core/v1"
)

func TestBuildWorkerPodBoundsLabelsAndHardensSecurityContext(t *testing.T) {
	longPVC := strings.Repeat("very.long.pvc.name-", 10) + "end"
	pod := BuildWorkerPod(WorkerPodConfig{
		Image:              "ghcr.io/pbs-plus/pbs-plus-operator:v1.0.0",
		RelayAdvertiseAddr: "pbs-plus-operator.pbs-plus-operator.svc:9443",
		RelayCAFingerprint: "abcdef0123456789",
	}, WorkerPodOptions{
		Namespace:       "production",
		PVCName:         "pbs-pvc-0123456789abcdef",
		OriginalPVCName: longPVC,
		BackupID:        "backup-job-1",
		SessionHash:     "0123456789abcdef",
		ReadMode:        "mmap",
		SnapshotName:    "pbs-snap-0123456789abcdef",
		UseSnapshot:     true,
	})

	if len(pod.Name) > 63 {
		t.Fatalf("pod name exceeds 63 chars: %q", pod.Name)
	}
	for k, v := range pod.Labels {
		if len(v) > 63 {
			t.Fatalf("label %s exceeds 63 chars: %q", k, v)
		}
	}
	if pod.Annotations[OriginalPVCAnnotation] != "production/"+longPVC {
		t.Fatalf("missing full original PVC annotation: %+v", pod.Annotations)
	}
	if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
		t.Fatal("default serviceaccount token automount must be disabled")
	}
	if pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Fatalf("restart policy = %s, want Never", pod.Spec.RestartPolicy)
	}

	c := pod.Spec.Containers[0]
	if c.SecurityContext == nil || c.SecurityContext.ReadOnlyRootFilesystem == nil || !*c.SecurityContext.ReadOnlyRootFilesystem {
		t.Fatal("worker root filesystem must be read-only")
	}
	if c.SecurityContext.AllowPrivilegeEscalation == nil || *c.SecurityContext.AllowPrivilegeEscalation {
		t.Fatal("privilege escalation must be disabled")
	}
	if len(c.SecurityContext.Capabilities.Add) != 1 || c.SecurityContext.Capabilities.Add[0] != "DAC_OVERRIDE" {
		t.Fatalf("unexpected added capabilities: %+v", c.SecurityContext.Capabilities.Add)
	}

	if !c.VolumeMounts[0].ReadOnly {
		t.Fatal("PVC volume mount must be read-only")
	}
	if !pod.Spec.Volumes[0].PersistentVolumeClaim.ReadOnly {
		t.Fatal("PVC volume source must be read-only")
	}

	// Verify non-root PSS override drops CAP_DAC_OVERRIDE and sets RunAsNonRoot + FSGroup.
	nonRootPod := BuildWorkerPod(WorkerPodConfig{
		Image:              "ghcr.io/pbs-plus/pbs-plus-operator:v1.0.0",
		RelayAdvertiseAddr: "pbs-plus-operator.pbs-plus-operator.svc:9443",
		RelayCAFingerprint: "abcdef0123456789",
		RunAsUser:          new(int64(1999)),
		FSGroup:            new(int64(1999)),
	}, WorkerPodOptions{
		Namespace:       "restricted",
		PVCName:         "app-pvc",
		OriginalPVCName: "app-pvc",
		BackupID:        "backup-job-2",
		SessionHash:     "fedcba9876543210",
	})
	nc := nonRootPod.Spec.Containers[0]
	if nc.SecurityContext.RunAsNonRoot == nil || !*nc.SecurityContext.RunAsNonRoot {
		t.Fatal("non-root worker must set RunAsNonRoot=true")
	}
	if len(nc.SecurityContext.Capabilities.Add) != 0 {
		t.Fatalf("non-root worker must not add capabilities: %+v", nc.SecurityContext.Capabilities.Add)
	}
	if nonRootPod.Spec.SecurityContext == nil || nonRootPod.Spec.SecurityContext.FSGroup == nil || *nonRootPod.Spec.SecurityContext.FSGroup != 1999 {
		t.Fatalf("expected FSGroup=1999, got %+v", nonRootPod.Spec.SecurityContext)
	}
}

func TestRunPVCRestoreWorkerCreatesDestDirWith0755(t *testing.T) {
	oldMask := syscall.Umask(0)
	t.Cleanup(func() { syscall.Umask(oldMask) })

	root := t.TempDir()
	termPath := filepath.Join(t.TempDir(), "termination-log")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := RunPVCRestoreWorker(ctx, PVCRestoreWorkerRuntimeConfig{
		Root:               root,
		DestSubpath:        "sub/target",
		RestoreMode:        int(pxar.RestoreModeNoAttr),
		TerminationLogPath: termPath,
	})
	if err == nil {
		t.Fatal("expected error from cancelled RunPVCRestoreWorker, got nil")
	}

	destDir := filepath.Join(root, "sub", "target")
	info, statErr := os.Stat(destDir)
	if statErr != nil {
		t.Fatalf("stat destDir: %v", statErr)
	}
	if got := info.Mode().Perm(); got != 0o755 {
		t.Fatalf("destDir mode = %#o, want 0755", got)
	}
}
