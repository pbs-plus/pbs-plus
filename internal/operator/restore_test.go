package operator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/database"
	"github.com/pbs-plus/pbs-plus/internal/mtls"
	"github.com/pbs-plus/pbs-plus/internal/pxar"
	pxarpkg "github.com/pbs-plus/pxar"
	"github.com/pbs-plus/pxar/encoder"
	"github.com/pbs-plus/pxar/format"
	"github.com/pbs-plus/pxar/transfer"
	"github.com/pbs-plus/pxar/vfs"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/kubernetes/fake"
)

type testTaskWriter struct{}

func (testTaskWriter) WriteString(string) {}

func TestParseDatabaseTargetRestoreConfig(t *testing.T) {
	defaultCR := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "pbs-plus.io/v1alpha1",
			"kind":       "DatabaseBackupTarget",
			"metadata": map[string]any{
				"name":      "pg-default",
				"namespace": "databases",
			},
			"spec": map[string]any{
				"engine": "postgresql",
				"connection": map[string]any{
					"host": "pg-default.databases.svc",
				},
				"credentials": map[string]any{
					"secretName":  "pg-backup-creds",
					"usernameKey": "user",
					"passwordKey": "pass",
				},
				"backup": map[string]any{
					"timeoutSeconds": int64(7200),
				},
			},
		},
	}

	defInfo := ParseDatabaseTarget(defaultCR)
	if defInfo.ValidationErr != "" {
		t.Fatalf("unexpected validation error: %s", defInfo.ValidationErr)
	}
	if !defInfo.RestoreEnabled {
		t.Fatal("expected RestoreEnabled=true by default")
	}
	if defInfo.RestoreTimeoutSeconds != 7200 {
		t.Fatalf("RestoreTimeoutSeconds = %d, want 7200", defInfo.RestoreTimeoutSeconds)
	}
	sec, user, uKey, pKey := defInfo.EffectiveRestoreCredentials()
	if sec != "pg-backup-creds" || user != "" || uKey != "user" || pKey != "pass" {
		t.Fatalf("unexpected fallback restore credentials: (%q, %q, %q, %q)", sec, user, uKey, pKey)
	}

	customCR := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "pbs-plus.io/v1alpha1",
			"kind":       "DatabaseBackupTarget",
			"metadata": map[string]any{
				"name":      "pg-custom",
				"namespace": "databases",
			},
			"spec": map[string]any{
				"engine": "postgresql",
				"connection": map[string]any{
					"host": "pg-custom.databases.svc",
				},
				"credentials": map[string]any{
					"secretName": "pg-ro-creds",
				},
				"restore": map[string]any{
					"enabled": false,
					"credentials": map[string]any{
						"secretName":  "pg-admin-creds",
						"username":    "postgres",
						"passwordKey": "admin-pw",
					},
					"timeoutSeconds": int64(10800),
				},
			},
		},
	}

	custInfo := ParseDatabaseTarget(customCR)
	if custInfo.ValidationErr != "" {
		t.Fatalf("unexpected validation error: %s", custInfo.ValidationErr)
	}
	if custInfo.RestoreEnabled {
		t.Fatal("expected RestoreEnabled=false")
	}
	if custInfo.RestoreTimeoutSeconds != 10800 {
		t.Fatalf("RestoreTimeoutSeconds = %d, want 10800", custInfo.RestoreTimeoutSeconds)
	}
	sec, user, uKey, pKey = custInfo.EffectiveRestoreCredentials()
	if sec != "pg-admin-creds" || user != "postgres" || uKey != "" || pKey != "admin-pw" {
		t.Fatalf("unexpected override restore credentials: (%q, %q, %q, %q)", sec, user, uKey, pKey)
	}
}

func TestBuildPVCRestoreWorkerPodSecurityAndRWVolume(t *testing.T) {
	cfg := WorkerPodConfig{
		Image:              "ghcr.io/pbs-plus/pbs-plus-operator:v1.0.0",
		RelayAdvertiseAddr: "pbs-plus-operator.pbs-plus-operator.svc:9443",
		RelayCAFingerprint: "abcdef0123456789",
	}

	pod := BuildPVCRestoreWorkerPod(cfg, PVCRestoreWorkerPodOptions{
		Namespace:   "apps",
		PVCName:     "data-pvc",
		RestoreID:   "restore-1",
		SessionHash: "0011223344556677",
		SrcPath:     "/sub",
		DestSubpath: "restored",
		RestoreMode: 2,
	})

	if pod.Labels[ComponentLabel] != "restore-worker" {
		t.Fatalf("component label = %q, want restore-worker", pod.Labels[ComponentLabel])
	}
	if pod.Annotations[RestoreIDAnnotation] != "restore-1" {
		t.Fatalf("restore annotation = %q, want restore-1", pod.Annotations[RestoreIDAnnotation])
	}

	var foundRW bool
	for _, v := range pod.Spec.Volumes {
		if v.Name == "backup-volume" && v.PersistentVolumeClaim != nil {
			if v.PersistentVolumeClaim.ClaimName != "data-pvc" || v.PersistentVolumeClaim.ReadOnly {
				t.Fatalf("expected ReadOnly=false PVC volume for data-pvc, got %+v", v.PersistentVolumeClaim)
			}
			foundRW = true
		}
	}
	if !foundRW {
		t.Fatal("missing backup-volume PVC mount")
	}

	c := pod.Spec.Containers[0]
	var mountedTmp, mountedPVC bool
	for _, m := range c.VolumeMounts {
		if m.Name == "backup-volume" && !m.ReadOnly && m.MountPath == WorkerMountPath {
			mountedPVC = true
		}
		if m.Name == "tmp" && m.MountPath == WorkerTmpPath {
			mountedTmp = true
		}
	}
	if !mountedPVC || !mountedTmp {
		t.Fatalf("missing expected mounts (pvc=%v tmp=%v)", mountedPVC, mountedTmp)
	}
	if !slices.Contains(c.SecurityContext.Capabilities.Add, "CHOWN") ||
		!slices.Contains(c.SecurityContext.Capabilities.Add, "FOWNER") ||
		!slices.Contains(c.SecurityContext.Capabilities.Add, "DAC_OVERRIDE") {
		t.Fatalf("expected UID 0 restore caps, got %+v", c.SecurityContext.Capabilities.Add)
	}
	for _, arg := range []string{
		"--mode=" + WorkerModePVCRestore,
		"--restore-id=restore-1",
		"--src-path=/sub",
		"--dest-subpath=restored",
		"--restore-mode=2",
	} {
		if !slices.Contains(c.Args, arg) {
			t.Fatalf("missing arg %q in %v", arg, c.Args)
		}
	}

	nonRootUID := int64(2000)
	nonRootPod := BuildPVCRestoreWorkerPod(WorkerPodConfig{
		Image:              cfg.Image,
		RelayAdvertiseAddr: cfg.RelayAdvertiseAddr,
		RelayCAFingerprint: cfg.RelayCAFingerprint,
		RunAsUser:          &nonRootUID,
	}, PVCRestoreWorkerPodOptions{
		Namespace:   "apps",
		PVCName:     "data-pvc",
		RestoreID:   "restore-2",
		SessionHash: "1122334455667788",
	})
	nrCtx := nonRootPod.Spec.Containers[0].SecurityContext
	if nrCtx.RunAsNonRoot == nil || !*nrCtx.RunAsNonRoot || nrCtx.RunAsUser == nil || *nrCtx.RunAsUser != 2000 {
		t.Fatalf("expected non-root RunAsUser 2000, got %+v", nrCtx)
	}
	if len(nrCtx.Capabilities.Add) != 0 {
		t.Fatalf("non-root worker must not add capabilities: %+v", nrCtx.Capabilities.Add)
	}
}

func TestBuildDatabaseRestoreWorkerPodSeparateCredentialsAndBinaryInjection(t *testing.T) {
	cfg := WorkerPodConfig{
		Image:              "ghcr.io/pbs-plus/pbs-plus-operator:v1.0.0",
		RelayAdvertiseAddr: "pbs-plus-operator.pbs-plus-operator.svc:9443",
		RelayCAFingerprint: "abcdef0123456789",
	}

	pod := BuildDatabaseRestoreWorkerPod(cfg, DatabaseRestoreWorkerPodOptions{
		Target: DatabaseTargetInfo{
			Namespace:          "databases",
			Name:               "prod-pg",
			Engine:             DBEnginePostgreSQL,
			Host:               "prod-pg-rw",
			Port:               5432,
			TLSMode:            "verify-ca",
			CASecretName:       "prod-pg-ca",
			CASecretKey:        "ca.crt",
			SecretName:         "prod-pg-ro",
			UsernameKey:        "ro-user",
			PasswordKey:        "ro-pass",
			RestoreSecretName:  "prod-pg-admin",
			RestoreUsername:    "postgres",
			RestorePasswordKey: "admin-pass",
			ClientImage:        "postgres:16-alpine",
			VersionPolicy:      "strict",
		},
		RestoreID:           "db-restore-1",
		SessionHash:         "abcdef0123456789",
		SourceDatabase:      "appdb",
		DestinationDatabase: "appdb_copy",
		ReplaceExisting:     true,
		StagingPVCName:      "pbs-rstage-abcdef0123456789",
	})

	if pod.Labels[ComponentLabel] != "restore-worker" {
		t.Fatalf("component = %q, want restore-worker", pod.Labels[ComponentLabel])
	}
	if len(pod.Spec.InitContainers) != 1 || pod.Spec.InitContainers[0].Name != "copy-operator-binary" {
		t.Fatalf("expected copy-operator-binary initContainer, got %+v", pod.Spec.InitContainers)
	}

	var secretName string
	for _, v := range pod.Spec.Volumes {
		if v.Name == "db-secret" && v.Secret != nil {
			secretName = v.Secret.SecretName
		}
	}
	if secretName != "prod-pg-admin" {
		t.Fatalf("db-secret mounted %q, want prod-pg-admin", secretName)
	}

	c := pod.Spec.Containers[0]
	if c.SecurityContext.RunAsNonRoot == nil || !*c.SecurityContext.RunAsNonRoot {
		t.Fatal("DB restore worker must run non-root")
	}
	for _, arg := range []string{
		"--mode=" + WorkerModeDatabaseRestore,
		"--restore-id=db-restore-1",
		"--db-username=postgres",
		"--db-password-key=admin-pass",
		"--db-source-database=appdb",
		"--db-destination-database=appdb_copy",
		"--db-replace-existing=true",
	} {
		if !slices.Contains(c.Args, arg) {
			t.Fatalf("missing arg %q in %v", arg, c.Args)
		}
	}
}

func TestSessionManagerStartRestoreRefusesInUseRWOPVCAndAllowsRWX(t *testing.T) {
	ctx := context.Background()
	rwoPVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "rwo-vol",
			Namespace:   "app",
			Annotations: map[string]string{BackupAnnotation: "true"},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	rwxPVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "rwx-vol",
			Namespace:   "app",
			Annotations: map[string]string{BackupAnnotation: "true"},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany},
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	runningRWOPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "web-0", Namespace: "app"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name:         "data",
				VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "rwo-vol"}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	succeededRWOPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "init-seed", Namespace: "app"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name:         "data",
				VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "rwo-vol"}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodSucceeded},
	}
	runningRWXPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "shared-reader", Namespace: "app"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name:         "data",
				VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "rwx-vol"}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	cs := fake.NewSimpleClientset(rwoPVC, rwxPVC, runningRWOPod, succeededRWOPod, runningRWXPod)
	sm := NewSessionManager(cs, nil, func() WorkerPodConfig {
		return WorkerPodConfig{Image: "operator:test", RelayAdvertiseAddr: "relay:9443", RelayCAFingerprint: "abc"}
	})
	sm.podPollInterval = 10 * time.Millisecond

	err := sm.StartRestore(ctx, fswire.RestoreReq{RestoreID: "rs-inuse", Drive: "app/rwo-vol"})
	if err == nil || !strings.Contains(err.Error(), "web-0") {
		t.Fatalf("expected error naming active pod web-0, got: %v", err)
	}

	// Remove running pod; succeeded pod must NOT block restore.
	if err := cs.CoreV1().Pods("app").Delete(ctx, "web-0", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}

	// Mark worker ready when restore worker pod appears.
	markReadyOnCreate := func(restoreID string) {
		for range 50 {
			sm.mu.Lock()
			sess, ok := sm.sessions[restoreSessionKey(restoreID)]
			sm.mu.Unlock()
			if ok {
				sm.MarkStreamConnected(restoreSessionKey(restoreID), nil)
				_ = sess
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	go markReadyOnCreate("rs-rwo-ok")
	if err := sm.StartRestore(ctx, fswire.RestoreReq{RestoreID: "rs-rwo-ok", Drive: "app/rwo-vol"}); err != nil {
		t.Fatalf("expected completed pod not to block RWO restore: %v", err)
	}
	if err := sm.CleanupRestore(ctx, "rs-rwo-ok"); err != nil {
		t.Fatal(err)
	}

	// RWX restore succeeds even while runningRWXPod mounts rwx-vol.
	go markReadyOnCreate("rs-rwx-ok")
	if err := sm.StartRestore(ctx, fswire.RestoreReq{RestoreID: "rs-rwx-ok", Drive: "app/rwx-vol"}); err != nil {
		t.Fatalf("expected RWX restore allowed while pod running: %v", err)
	}
	if err := sm.CleanupRestore(ctx, "rs-rwx-ok"); err != nil {
		t.Fatal(err)
	}

	// Pending WaitForFirstConsumer RWO PVC is allowed for restore.
	pendingPVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "rwo-fresh",
			Namespace:   "app",
			Annotations: map[string]string{BackupAnnotation: "true"},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
	}
	if _, err := cs.CoreV1().PersistentVolumeClaims("app").Create(ctx, pendingPVC, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	go markReadyOnCreate("rs-rwo-pending")
	if err := sm.StartRestore(ctx, fswire.RestoreReq{RestoreID: "rs-rwo-pending", Drive: "app/rwo-fresh"}); err != nil {
		t.Fatalf("expected Pending PVC restore allowed: %v", err)
	}
	if err := sm.CleanupRestore(ctx, "rs-rwo-pending"); err != nil {
		t.Fatal(err)
	}
}

func TestTargetTrackerCheckRestoreStatus(t *testing.T) {
	tracker := NewTargetTracker(nil, nil)
	tracker.pvcs["app/pending"] = buildPVCInfo(&corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "pending",
			Namespace:   "app",
			Annotations: map[string]string{BackupAnnotation: "true"},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
	})
	tracker.pvcs["app/no-restore"] = buildPVCInfo(&corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "no-restore",
			Namespace: "app",
			Annotations: map[string]string{
				BackupAnnotation:  "true",
				RestoreAnnotation: "false",
			},
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	})
	tracker.dbTargets["db/app/locked-db"] = DatabaseTargetInfo{
		Namespace:      "app",
		Name:           "locked-db",
		Engine:         DBEnginePostgreSQL,
		Host:           "pg",
		Port:           5432,
		SecretName:     "pg-creds",
		RestoreEnabled: false,
	}

	if st := tracker.CheckStatus("app/pending"); st.Reachable == nil || *st.Reachable {
		t.Fatalf("expected backup CheckStatus to reject Pending PVC, got %+v", st)
	}
	if st := tracker.CheckRestoreStatus("app/pending"); st.Reachable == nil || !*st.Reachable {
		t.Fatalf("expected CheckRestoreStatus to allow Pending PVC, got %+v", st)
	}
	if st := tracker.CheckRestoreStatus("app/no-restore"); st.Reachable == nil || *st.Reachable {
		t.Fatalf("expected CheckRestoreStatus to reject opt-out PVC, got %+v", st)
	}
	if st := tracker.CheckRestoreStatus("db/app/locked-db"); st.Reachable == nil || *st.Reachable {
		t.Fatalf("expected CheckRestoreStatus to reject DB target with restore disabled, got %+v", st)
	}
}

func TestSessionManagerStartRestoreRejectsOptOutPVCAndDatabase(t *testing.T) {
	ctx := context.Background()
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "no-restore",
			Namespace: "app",
			Annotations: map[string]string{
				BackupAnnotation:  "true",
				RestoreAnnotation: "false",
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}

	cs := fake.NewSimpleClientset(pvc)
	sm := NewSessionManager(cs, nil, func() WorkerPodConfig { return WorkerPodConfig{Image: "operator:test"} })
	sm.ConfigureDatabase(func(key string) (DatabaseTargetInfo, bool) {
		if key == "db/app/locked-db" {
			return DatabaseTargetInfo{
				Namespace:      "app",
				Name:           "locked-db",
				Engine:         DBEnginePostgreSQL,
				Host:           "pg",
				Port:           5432,
				SecretName:     "pg-secret",
				RestoreEnabled: false,
			}, true
		}
		return DatabaseTargetInfo{}, false
	}, nil)

	if err := sm.StartRestore(ctx, fswire.RestoreReq{RestoreID: "r1", Drive: "app/no-restore"}); err == nil || !strings.Contains(err.Error(), RestoreAnnotation) {
		t.Fatalf("expected PVC restore opt-out error, got: %v", err)
	}
	if err := sm.StartRestore(ctx, fswire.RestoreReq{RestoreID: "r2", Drive: "db/app/locked-db"}); err == nil || !strings.Contains(err.Error(), "disabled") {
		t.Fatalf("expected DB restore opt-out error, got: %v", err)
	}
}

func TestSessionManagerDatabaseRestoreStagingPVCCleanup(t *testing.T) {
	ctx := context.Background()
	cs := fake.NewSimpleClientset()
	sm := NewSessionManager(cs, nil, func() WorkerPodConfig {
		return WorkerPodConfig{Image: "operator:test", RelayAdvertiseAddr: "relay:9443", RelayCAFingerprint: "abc"}
	})
	sm.podPollInterval = 10 * time.Millisecond
	sm.ConfigureDatabase(func(key string) (DatabaseTargetInfo, bool) {
		return DatabaseTargetInfo{
			Namespace:           "databases",
			Name:                "prod-pg",
			Engine:              DBEnginePostgreSQL,
			Host:                "pg",
			Port:                5432,
			TLSMode:             "disable",
			SecretName:          "pg-creds",
			RestoreEnabled:      true,
			StagingStorageClass: "fast-ssd",
			StagingSize:         "10Gi",
		}, key == "db/databases/prod-pg"
	}, nil)

	var (
		gotStatus string
		gotMsg    string
	)
	sm.ConfigureDatabaseRestore(func(_ context.Context, _ DatabaseTargetInfo, status, msg string) {
		gotStatus = status
		gotMsg = msg
	})

	go func() {
		for range 50 {
			pods, err := cs.CoreV1().Pods("databases").List(ctx, metav1.ListOptions{})
			if err == nil && len(pods.Items) == 1 {
				pod := pods.Items[0].DeepCopy()
				pod.Status.Phase = corev1.PodFailed
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name: WorkerContainerName,
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{
							ExitCode: 1,
							Message:  "pg restore failed: role missing",
						},
					},
				}}
				_, _ = cs.CoreV1().Pods("databases").UpdateStatus(ctx, pod, metav1.UpdateOptions{})
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
	}()

	err := sm.StartRestore(ctx, fswire.RestoreReq{RestoreID: "db-rs-fail", Drive: "db/databases/prod-pg"})
	if err == nil || !strings.Contains(err.Error(), "pg restore failed: role missing") {
		t.Fatalf("expected termination message, got: %v", err)
	}
	if gotStatus != "Failed" || !strings.Contains(gotMsg, "role missing") {
		t.Fatalf("expected Failed status callback with error, got (%q, %q)", gotStatus, gotMsg)
	}
	pvcs, _ := cs.CoreV1().PersistentVolumeClaims("databases").List(ctx, metav1.ListOptions{})
	if len(pvcs.Items) != 0 {
		t.Fatalf("expected restore staging PVC cleaned up, found %d", len(pvcs.Items))
	}
}

func TestSweepOrphansIncludesRestoreWorkersAndPVCs(t *testing.T) {
	ctx := context.Background()
	oldTime := metav1.NewTime(time.Now().Add(-15 * time.Minute))

	orphanPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pbs-rs-orphan",
			Namespace:         "app",
			CreationTimestamp: oldTime,
			Labels: map[string]string{
				ManagedByLabel: ManagedByValue,
				ComponentLabel: "restore-worker",
			},
			Annotations: map[string]string{RestoreIDAnnotation: "gone-job"},
		},
	}
	activePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pbs-rs-active",
			Namespace:         "app",
			CreationTimestamp: oldTime,
			Labels: map[string]string{
				ManagedByLabel: ManagedByValue,
				ComponentLabel: "restore-worker",
			},
			Annotations: map[string]string{RestoreIDAnnotation: "active-job"},
		},
	}
	orphanPVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pbs-rstage-orphan",
			Namespace:         "app",
			CreationTimestamp: oldTime,
			Labels: map[string]string{
				ManagedByLabel: ManagedByValue,
				ComponentLabel: "restore-pvc",
			},
			Annotations: map[string]string{RestoreIDAnnotation: "gone-job"},
		},
	}
	activePVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pbs-rstage-active",
			Namespace:         "app",
			CreationTimestamp: oldTime,
			Labels: map[string]string{
				ManagedByLabel: ManagedByValue,
				ComponentLabel: "restore-pvc",
			},
			Annotations: map[string]string{RestoreIDAnnotation: "active-job"},
		},
	}

	cs := fake.NewSimpleClientset(orphanPod, activePod, orphanPVC, activePVC)
	sm := NewSessionManager(cs, nil, func() WorkerPodConfig { return WorkerPodConfig{} })
	sm.mu.Lock()
	sm.sessions[restoreSessionKey("active-job")] = &backupSession{restoreID: "active-job", isRestore: true}
	sm.mu.Unlock()

	sm.SweepOrphans(ctx, metav1.NamespaceAll, 5*time.Minute)

	if _, err := cs.CoreV1().Pods("app").Get(ctx, "pbs-rs-orphan", metav1.GetOptions{}); !k8serrors.IsNotFound(err) {
		t.Fatalf("expected orphan restore pod deleted, err=%v", err)
	}
	if _, err := cs.CoreV1().Pods("app").Get(ctx, "pbs-rs-active", metav1.GetOptions{}); err != nil {
		t.Fatalf("expected active restore pod kept, err=%v", err)
	}
	if _, err := cs.CoreV1().PersistentVolumeClaims("app").Get(ctx, "pbs-rstage-orphan", metav1.GetOptions{}); !k8serrors.IsNotFound(err) {
		t.Fatalf("expected orphan restore PVC deleted, err=%v", err)
	}
	if _, err := cs.CoreV1().PersistentVolumeClaims("app").Get(ctx, "pbs-rstage-active", metav1.GetOptions{}); err != nil {
		t.Fatalf("expected active restore PVC kept, err=%v", err)
	}
}

type restoreTestHarness struct {
	sm        *SessionManager
	agentsMgr *arpc.AgentsManager
	relay     *Relay
	tokenFile string
}

func newRestoreLoopbackHarness(t *testing.T, ctx context.Context, restoreID, ns, podName string) *restoreTestHarness {
	t.Helper()
	certDir := t.TempDir()
	srvCertPath, srvKeyPath, caCertPath, caKeyPath, err := mtls.EnsureLocalCAAndServerCert(certDir, "PBS Test", "PBS Test CA", 2048, 30)
	if err != nil {
		t.Fatal(err)
	}
	caCertPEM := mustReadFile(t, caCertPath)
	caKeyPEM := mustReadFile(t, caKeyPath)
	csrPEM, clientKeyPEM, err := mtls.GenerateCSR("test-cluster", 2048)
	if err != nil {
		t.Fatal(err)
	}
	clientCertPEM, err := mtls.SignCSR(caCertPEM, caKeyPEM, csrPEM, 30, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
	if err != nil {
		t.Fatal(err)
	}
	clientTLS, err := mtls.BuildClientTLS(clientCertPEM, clientKeyPEM, caCertPEM, nil)
	if err != nil {
		t.Fatal(err)
	}
	serverTLS, err := mtls.BuildServerTLS(srvCertPath, srvKeyPath, caCertPath, "", []string{"pbsarpc"}, tls.RequireAndVerifyClientCert, true)
	if err != nil {
		t.Fatal(err)
	}

	agentsMgr := arpc.NewAgentsManager()
	streamID := "test-cluster|" + restoreID + "|restore"
	agentsMgr.Expect(streamID)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	arpcAddr := ln.Addr().String()
	_ = ln.Close()
	go func() {
		_ = arpc.ListenAndServe(ctx, arpcAddr, agentsMgr, serverTLS, arpc.NewRouter())
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		c, dErr := net.DialTimeout("tcp", arpcAddr, 100*time.Millisecond)
		if dErr == nil {
			_ = c.Close()
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	cs := fake.NewSimpleClientset()
	sm := NewSessionManager(cs, nil, func() WorkerPodConfig { return WorkerPodConfig{} })
	sess := &backupSession{
		restoreID:     restoreID,
		isRestore:     true,
		sessionHash:   "0123456789abcdef",
		namespace:     ns,
		workerPodName: podName,
		workerPodUID:  "uid-worker",
		podCreatedCh:  make(chan struct{}),
		readyCh:       make(chan struct{}),
	}
	close(sess.podCreatedCh)
	sm.mu.Lock()
	sm.sessions[restoreSessionKey(restoreID)] = sess
	sm.mu.Unlock()

	verifier := staticTokenVerifier(func(_ string) (VerifiedWorkerIdentity, error) {
		return VerifiedWorkerIdentity{Namespace: ns, PodName: podName, PodUID: "uid-worker"}, nil
	})
	relay, err := NewRelay("127.0.0.1:0", verifier, sm, func(dialCtx context.Context) (net.Conn, error) {
		d := &tls.Dialer{NetDialer: &net.Dialer{Timeout: 5 * time.Second}, Config: clientTLS.Clone()}
		d.Config.NextProtos = []string{"pbsarpc"}
		return d.DialContext(dialCtx, "tcp", arpcAddr)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := relay.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = relay.Close() })

	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("bound-sa-token"), 0o600); err != nil {
		t.Fatal(err)
	}

	return &restoreTestHarness{
		sm:        sm,
		agentsMgr: agentsMgr,
		relay:     relay,
		tokenFile: tokFile,
	}
}

func buildNestedPxarFS(t *testing.T, rootFiles map[string][]byte, subdirs map[string]map[string][]byte) *vfs.LocalFS {
	t.Helper()
	dirMeta := &pxarpkg.Metadata{
		Stat: format.Stat{
			Mode:  format.ModeIFDIR | 0o755,
			Mtime: format.NewStatxTimestampFromDuration(1700000000 * time.Second),
		},
	}
	fileMeta := &pxarpkg.Metadata{
		Stat: format.Stat{
			Mode:  format.ModeIFREG | 0o644,
			Mtime: format.NewStatxTimestampFromDuration(1700000000 * time.Second),
		},
	}

	var buf bytes.Buffer
	enc := encoder.NewEncoder(&buf, nil, dirMeta, nil)

	var rootNames []string
	for k := range rootFiles {
		rootNames = append(rootNames, k)
	}
	slices.Sort(rootNames)
	for _, name := range rootNames {
		if _, err := enc.AddFile(fileMeta, name, rootFiles[name]); err != nil {
			t.Fatalf("AddFile %s: %v", name, err)
		}
	}

	var dirNames []string
	for d := range subdirs {
		dirNames = append(dirNames, d)
	}
	slices.Sort(dirNames)
	for _, d := range dirNames {
		if err := enc.CreateDirectory(d, dirMeta); err != nil {
			t.Fatalf("CreateDirectory %s: %v", d, err)
		}
		var names []string
		for k := range subdirs[d] {
			names = append(names, k)
		}
		slices.Sort(names)
		for _, name := range names {
			if _, err := enc.AddFile(fileMeta, name, subdirs[d][name]); err != nil {
				t.Fatalf("AddFile %s/%s: %v", d, name, err)
			}
		}
		if err := enc.Finish(); err != nil {
			t.Fatalf("Finish %s: %v", d, err)
		}
	}

	if err := enc.Close(); err != nil {
		t.Fatalf("Close encoder: %v", err)
	}
	ar := transfer.NewFileReader(bytes.NewReader(buf.Bytes()))
	return vfs.NewLocalFS(ar)
}

func TestRunPVCRestoreWorkerLoopback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	restoreID := "pvc-rs-loopback"
	h := newRestoreLoopbackHarness(t, ctx, restoreID, "app", "pbs-rs-0123456789abcdef")
	destRoot := t.TempDir()

	fs := buildNestedPxarFS(t, map[string][]byte{
		"hello.txt": []byte("hello from snapshot\n"),
	}, map[string]map[string][]byte{
		"nested": {
			"secret.txt": []byte("nested-secret\n"),
		},
	})
	defer fs.Close()

	workerDone := make(chan error, 1)
	go func() {
		workerDone <- RunPVCRestoreWorker(ctx, PVCRestoreWorkerRuntimeConfig{
			RelayAddr:          h.relay.Addr(),
			RelayCAFingerprint: h.relay.CAFingerprint(),
			RestoreID:          restoreID,
			SrcPath:            "/",
			DestSubpath:        "restored",
			RestoreMode:        int(pxar.RestoreModeNoAttr),
			Root:               destRoot,
			TokenFile:          h.tokenFile,
			TerminationLogPath: filepath.Join(t.TempDir(), "term.log"),
		})
	}()

	pipeCtx, pipeCancel := context.WithTimeout(ctx, 5*time.Second)
	defer pipeCancel()
	pipe, err := h.agentsMgr.WaitStreamPipe(pipeCtx, "test-cluster|"+restoreID+"|restore")
	if err != nil {
		t.Fatalf("WaitStreamPipe: %v", err)
	}
	defer pipe.Close()

	remoteSrv, _ := pxar.NewRemoteServer(pxar.NewPxarReaderFromFS(fs, testTaskWriter{}))
	defer remoteSrv.Close()
	pipe.SetRouter(*remoteSrv.Router())

	if _, err := pipe.CallMessage(ctx, "server_ready", &fswire.RestoreReq{RestoreID: restoreID}); err != nil {
		t.Fatalf("server_ready: %v", err)
	}

	select {
	case <-remoteSrv.DoneCh:
	case <-ctx.Done():
		t.Fatal("timed out waiting for RemoteServer.DoneCh")
	}
	if ferr := remoteSrv.FatalErr(); ferr != nil {
		t.Fatalf("unexpected RemoteServer FatalErr: %v", ferr)
	}
	if wErr := <-workerDone; wErr != nil {
		t.Fatalf("RunPVCRestoreWorker failed: %v", wErr)
	}

	gotHello := string(mustReadFile(t, filepath.Join(destRoot, "restored", "hello.txt")))
	if gotHello != "hello from snapshot\n" {
		t.Fatalf("hello.txt = %q", gotHello)
	}
	gotNested := string(mustReadFile(t, filepath.Join(destRoot, "restored", "nested", "secret.txt")))
	if gotNested != "nested-secret\n" {
		t.Fatalf("nested/secret.txt = %q", gotNested)
	}
}

func TestRunDatabaseRestoreWorkerLoopback(t *testing.T) {
	sqlPayload := []byte("CREATE TABLE restored_items(id INT);\nINSERT INTO restored_items VALUES (42);\n")
	sum := sha256.Sum256(sqlPayload)
	manifestBytes, err := json.Marshal(database.Manifest{
		Version:       database.ManifestVersionV1,
		Engine:        database.EnginePostgreSQL,
		Scope:         "database",
		Database:      "appdb",
		DumpFile:      "dump.sql",
		DumpSHA256:    hex.EncodeToString(sum[:]),
		ClientFamily:  database.FamilyPostgreSQL,
		ClientVersion: "16.4",
		CreatedAt:     time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}

	t.Run("success", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		restoreID := "db-rs-ok"
		h := newRestoreLoopbackHarness(t, ctx, restoreID, "databases", "pbs-dbrs-0123456789abcdef")

		binDir := t.TempDir()
		capturedSQL := filepath.Join(t.TempDir(), "captured.sql")
		script := "#!/bin/sh\ncase \"$*\" in\n  *\"--dbname=template1\"*)\n    cat >/dev/null\n    ;;\n  *)\n    cat > " + capturedSQL + "\n    ;;\nesac\n"
		for _, tool := range []string{"pg_dump", "pg_dumpall", "psql"} {
			if err := os.WriteFile(filepath.Join(binDir, tool), []byte(script), 0o755); err != nil {
				t.Fatal(err)
			}
		}

		secretDir := t.TempDir()
		_ = os.WriteFile(filepath.Join(secretDir, "username"), []byte("postgres\n"), 0o600)
		_ = os.WriteFile(filepath.Join(secretDir, "password"), []byte("pw\n"), 0o600)

		fs := buildNestedPxarFS(t, map[string][]byte{
			"manifest.json": manifestBytes,
			"dump.sql":      sqlPayload,
		}, nil)
		defer fs.Close()

		workerDone := make(chan error, 1)
		go func() {
			workerDone <- RunDatabaseRestoreWorker(ctx, DatabaseRestoreWorkerRuntimeConfig{
				RelayAddr:           h.relay.Addr(),
				RelayCAFingerprint:  h.relay.CAFingerprint(),
				RestoreID:           restoreID,
				TokenFile:           h.tokenFile,
				StagingDir:          t.TempDir(),
				Engine:              DBEnginePostgreSQL,
				Host:                "127.0.0.1",
				Port:                5432,
				TLSMode:             "disable",
				SecretDir:           secretDir,
				UsernameKey:         "username",
				PasswordKey:         "password",
				DestinationDatabase: "appdb_restored",
				TerminationLogPath:  filepath.Join(t.TempDir(), "term.log"),
				selectBundle: func(context.Context, database.Target, string, string, io.Writer) (database.ClientBundle, database.ServerVersion, error) {
					return database.ClientBundle{
						Engine:            database.EnginePostgreSQL,
						Family:            database.FamilyPostgreSQL,
						Directory:         binDir,
						Version:           "16.4",
						DumpProgram:       filepath.Join(binDir, "pg_dump"),
						ServerDumpProgram: filepath.Join(binDir, "pg_dumpall"),
						RestoreProgram:    filepath.Join(binDir, "psql"),
					}, database.ServerVersion{Raw: "16.4", Major: 16, Minor: 4, Family: database.FamilyPostgreSQL}, nil
				},
			})
		}()

		pipeCtx, pipeCancel := context.WithTimeout(ctx, 5*time.Second)
		defer pipeCancel()
		pipe, err := h.agentsMgr.WaitStreamPipe(pipeCtx, "test-cluster|"+restoreID+"|restore")
		if err != nil {
			t.Fatalf("WaitStreamPipe: %v", err)
		}
		defer pipe.Close()

		remoteSrv, _ := pxar.NewRemoteServer(pxar.NewPxarReaderFromFS(fs, testTaskWriter{}))
		defer remoteSrv.Close()
		pipe.SetRouter(*remoteSrv.Router())

		if _, err := pipe.CallMessage(ctx, "server_ready", &fswire.RestoreReq{RestoreID: restoreID}); err != nil {
			t.Fatalf("server_ready: %v", err)
		}

		select {
		case <-remoteSrv.DoneCh:
		case <-ctx.Done():
			t.Fatal("timed out waiting for RemoteServer.DoneCh")
		}
		if ferr := remoteSrv.FatalErr(); ferr != nil {
			t.Fatalf("unexpected RemoteServer FatalErr: %v", ferr)
		}
		if wErr := <-workerDone; wErr != nil {
			t.Fatalf("RunDatabaseRestoreWorker failed: %v", wErr)
		}
		if got := string(mustReadFile(t, capturedSQL)); got != string(sqlPayload) {
			t.Fatalf("psql stdin = %q, want %q", got, string(sqlPayload))
		}
	})

	t.Run("fatal_error_signals_pxar_fail", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		restoreID := "db-rs-err"
		h := newRestoreLoopbackHarness(t, ctx, restoreID, "databases", "pbs-dbrs-fedcba9876543210")

		binDir := t.TempDir()
		termLog := filepath.Join(t.TempDir(), "term.log")
		script := "#!/bin/sh\necho 'relation already exists' >&2\nexit 1\n"
		for _, tool := range []string{"pg_dump", "pg_dumpall", "psql"} {
			if err := os.WriteFile(filepath.Join(binDir, tool), []byte(script), 0o755); err != nil {
				t.Fatal(err)
			}
		}

		secretDir := t.TempDir()
		_ = os.WriteFile(filepath.Join(secretDir, "username"), []byte("postgres\n"), 0o600)
		_ = os.WriteFile(filepath.Join(secretDir, "password"), []byte("pw\n"), 0o600)

		fs := buildNestedPxarFS(t, map[string][]byte{
			"manifest.json": manifestBytes,
			"dump.sql":      sqlPayload,
		}, nil)
		defer fs.Close()

		workerDone := make(chan error, 1)
		go func() {
			workerDone <- RunDatabaseRestoreWorker(ctx, DatabaseRestoreWorkerRuntimeConfig{
				RelayAddr:           h.relay.Addr(),
				RelayCAFingerprint:  h.relay.CAFingerprint(),
				RestoreID:           restoreID,
				TokenFile:           h.tokenFile,
				StagingDir:          t.TempDir(),
				Engine:              DBEnginePostgreSQL,
				Host:                "127.0.0.1",
				Port:                5432,
				TLSMode:             "disable",
				SecretDir:           secretDir,
				UsernameKey:         "username",
				PasswordKey:         "password",
				DestinationDatabase: "appdb_restored",
				TerminationLogPath:  termLog,
				selectBundle: func(context.Context, database.Target, string, string, io.Writer) (database.ClientBundle, database.ServerVersion, error) {
					return database.ClientBundle{
						Engine:            database.EnginePostgreSQL,
						Family:            database.FamilyPostgreSQL,
						Directory:         binDir,
						Version:           "16.4",
						DumpProgram:       filepath.Join(binDir, "pg_dump"),
						ServerDumpProgram: filepath.Join(binDir, "pg_dumpall"),
						RestoreProgram:    filepath.Join(binDir, "psql"),
					}, database.ServerVersion{Raw: "16.4", Major: 16, Minor: 4, Family: database.FamilyPostgreSQL}, nil
				},
			})
		}()

		pipeCtx, pipeCancel := context.WithTimeout(ctx, 5*time.Second)
		defer pipeCancel()
		pipe, err := h.agentsMgr.WaitStreamPipe(pipeCtx, "test-cluster|"+restoreID+"|restore")
		if err != nil {
			t.Fatalf("WaitStreamPipe: %v", err)
		}
		defer pipe.Close()

		remoteSrv, _ := pxar.NewRemoteServer(pxar.NewPxarReaderFromFS(fs, testTaskWriter{}))
		defer remoteSrv.Close()
		pipe.SetRouter(*remoteSrv.Router())

		if _, err := pipe.CallMessage(ctx, "server_ready", &fswire.RestoreReq{RestoreID: restoreID}); err != nil {
			t.Fatalf("server_ready: %v", err)
		}

		select {
		case <-remoteSrv.DoneCh:
		case <-ctx.Done():
			t.Fatal("timed out waiting for RemoteServer.DoneCh")
		}

		ferr := remoteSrv.FatalErr()
		if ferr == nil || !strings.Contains(ferr.Error(), "relation already exists") {
			t.Fatalf("expected RemoteServer.FatalErr with relation error, got: %v", ferr)
		}
		wErr := <-workerDone
		if wErr == nil || errors.Is(wErr, context.Canceled) {
			t.Fatalf("expected non-nil restore worker error, got: %v", wErr)
		}
		termMsg := string(mustReadFile(t, termLog))
		if !strings.Contains(termMsg, "relation already exists") {
			t.Fatalf("expected termination log to capture error, got %q", termMsg)
		}
	})
}

func TestEdgeCasesSeccompCleanupReasonSubpathAndFailFast(t *testing.T) {
	// Fix #2: Both PVC backup and PVC restore pods enforce RuntimeDefault seccomp profile.
	cfg := WorkerPodConfig{
		Image:              "operator:test",
		RelayAdvertiseAddr: "relay:9443",
		RelayCAFingerprint: "abc",
	}
	bkPod := BuildWorkerPod(cfg, WorkerPodOptions{Namespace: "app", PVCName: "data", BackupID: "bk-1", SessionHash: "0011223344556677"})
	if bkPod.Spec.SecurityContext == nil || bkPod.Spec.SecurityContext.SeccompProfile == nil || bkPod.Spec.SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Fatalf("backup worker pod missing RuntimeDefault seccomp profile: %+v", bkPod.Spec.SecurityContext)
	}
	rsPod := BuildPVCRestoreWorkerPod(cfg, PVCRestoreWorkerPodOptions{Namespace: "app", PVCName: "data", RestoreID: "rs-1", SessionHash: "0011223344556677"})
	if rsPod.Spec.SecurityContext == nil || rsPod.Spec.SecurityContext.SeccompProfile == nil || rsPod.Spec.SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Fatalf("restore worker pod missing RuntimeDefault seccomp profile: %+v", rsPod.Spec.SecurityContext)
	}

	// Fix #5: Derive fallback subpath cleanly when Drive is omitted by legacy servers.
	drive, sub := deriveRestoreDriveAndSubpath("", "", "app/my-pvc/sub/dir")
	if drive != "app/my-pvc" || sub != "sub/dir" {
		t.Fatalf("deriveRestoreDriveAndSubpath = (%q, %q), want (app/my-pvc, sub/dir)", drive, sub)
	}

	// Fix #1: CleanupRestoreWithReason preserves explicit failure reason even if pod is not terminated yet.
	ctx := context.Background()
	cs := fake.NewSimpleClientset()
	sm := NewSessionManager(cs, nil, func() WorkerPodConfig { return cfg })
	var (
		gotStatus string
		gotMsg    string
	)
	sm.ConfigureDatabaseRestore(func(_ context.Context, _ DatabaseTargetInfo, status, msg string) {
		gotStatus = status
		gotMsg = msg
	})
	sm.sessions[restoreSessionKey("rs-reason")] = &backupSession{
		restoreID:     "rs-reason",
		isRestore:     true,
		namespace:     "databases",
		workerPodName: "pbs-dbrs-running",
		isDatabase:    true,
		dbTarget:      DatabaseTargetInfo{Namespace: "databases", Name: "pg"},
	}
	if err := sm.CleanupRestoreWithReason(ctx, "rs-reason", "server reported fatal sql error"); err != nil {
		t.Fatal(err)
	}
	if gotStatus != "Failed" || gotMsg != "server reported fatal sql error" {
		t.Fatalf("got status=(%q, %q), want (Failed, server reported fatal sql error)", gotStatus, gotMsg)
	}

	// Fix #4: Unschedulable pod and FailedMount event fail fast in waitForWorkerReady.
	smFast := NewSessionManager(cs, nil, func() WorkerPodConfig { return cfg })
	smFast.podPollInterval = 10 * time.Millisecond
	smFast.unschedulableGrace = 20 * time.Millisecond
	smFast.mountFailGrace = 20 * time.Millisecond

	_, err := cs.CoreV1().Pods("app").Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "unsched-pod", Namespace: "app"},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{{
				Type:    corev1.PodScheduled,
				Status:  corev1.ConditionFalse,
				Reason:  "Unschedulable",
				Message: "0/3 nodes are available: Insufficient cpu",
			}},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	unschedErr := smFast.waitForWorkerReady(ctx, &backupSession{
		namespace:     "app",
		workerPodName: "unsched-pod",
		readyCh:       make(chan struct{}),
	})
	if unschedErr == nil || !strings.Contains(unschedErr.Error(), "unschedulable") {
		t.Fatalf("expected unschedulable fail-fast error, got: %v", unschedErr)
	}

	_, err = cs.CoreV1().Pods("app").Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "mount-pod", Namespace: "app"},
		Status:     corev1.PodStatus{Phase: corev1.PodPending},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = cs.CoreV1().Events("app").Create(ctx, &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: "ev-1", Namespace: "app"},
		InvolvedObject: corev1.ObjectReference{Name: "mount-pod", Namespace: "app"},
		Reason:         "FailedMount",
		Message:        `secret "missing-db-secret" not found`,
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	mountErr := smFast.waitForWorkerReady(ctx, &backupSession{
		namespace:     "app",
		workerPodName: "mount-pod",
		readyCh:       make(chan struct{}),
	})
	if mountErr == nil || !strings.Contains(mountErr.Error(), "missing-db-secret") {
		t.Fatalf("expected FailedMount fail-fast error, got: %v", mountErr)
	}
}
