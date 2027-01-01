package operator

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/mtls"
	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestKubeTokenVerifierValidatesBoundPodClaims(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cs.PrependReactor("create", "tokenreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca, _ := action.(k8stesting.CreateAction)
		trObj, _ := ca.GetObject().(*authv1.TokenReview)
		tr := trObj.DeepCopy()
		switch tr.Spec.Token {
		case "good-token":
			tr.Status = authv1.TokenReviewStatus{
				Authenticated: true,
				User: authv1.UserInfo{
					Username: "system:serviceaccount:app:default",
					Extra: map[string]authv1.ExtraValue{
						"authentication.kubernetes.io/pod-name": {"pbs-bk-abc"},
						"authentication.kubernetes.io/pod-uid":  {"uid-123"},
					},
				},
			}
		default:
			tr.Status = authv1.TokenReviewStatus{Authenticated: false, Error: "invalid token"}
		}
		return true, tr, nil
	})

	verifier := NewKubeTokenVerifier(cs)
	id, err := verifier.VerifyWorkerToken(context.Background(), "good-token")
	if err != nil {
		t.Fatalf("expected good token to verify, got: %v", err)
	}
	if id.Namespace != "app" || id.PodName != "pbs-bk-abc" || id.PodUID != "uid-123" {
		t.Fatalf("unexpected verified identity: %+v", id)
	}
	if _, err := verifier.VerifyWorkerToken(context.Background(), "bad-token"); err == nil {
		t.Fatal("expected bad token to be rejected")
	}
}

func TestSessionManagerSweepOrphansPreservesActiveSessions(t *testing.T) {
	oldTime := metav1.NewTime(time.Now().Add(-30 * time.Minute))
	cs := fake.NewSimpleClientset(
		&corev1.Pod{
			Name:              "pbs-bk-orphan",
			Namespace:         "default",
			CreationTimestamp: oldTime,
			Labels:            map[string]string{ManagedByLabel: ManagedByValue, ComponentLabel: "backup-worker"},
			Annotations:       map[string]string{BackupIDAnnotation: "old-job"},
		},
		&corev1.Pod{
			Name:              "pbs-bk-active",
			Namespace:         "default",
			CreationTimestamp: oldTime,
			Labels:            map[string]string{ManagedByLabel: ManagedByValue, ComponentLabel: "backup-worker"},
			Annotations:       map[string]string{BackupIDAnnotation: "active-job"},
		},
		&corev1.PersistentVolumeClaim{
			Name:              "pbs-pvc-orphan",
			Namespace:         "default",
			CreationTimestamp: oldTime,
			Labels:            map[string]string{ManagedByLabel: ManagedByValue, ComponentLabel: "backup-pvc"},
			Annotations:       map[string]string{BackupIDAnnotation: "old-job"},
		},
	)
	dyn := newFakeDynamicSnapshots()
	_, err := dyn.Resource(volumeSnapshotGVR).Namespace("default").Create(context.Background(), &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "snapshot.storage.k8s.io/v1",
			"kind":       "VolumeSnapshot",
			"metadata": map[string]any{
				"name":              "pbs-snap-orphan",
				"namespace":         "default",
				"creationTimestamp": oldTime.UTC().Format(time.RFC3339),
				"labels": map[string]any{
					ManagedByLabel: ManagedByValue,
					ComponentLabel: "backup-snapshot",
				},
				"annotations": map[string]any{
					BackupIDAnnotation: "old-job",
				},
			},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}

	sm := NewSnapshotManager(cs, dyn, "")
	sessMgr := NewSessionManager(cs, sm, func() WorkerPodConfig { return WorkerPodConfig{} })
	sessMgr.sessions["active-job"] = &backupSession{backupID: "active-job"}

	sessMgr.SweepOrphans(context.Background(), metav1.NamespaceAll, 5*time.Minute)

	pods, _ := cs.CoreV1().Pods("default").List(context.Background(), metav1.ListOptions{})
	if len(pods.Items) != 1 || pods.Items[0].Name != "pbs-bk-active" {
		t.Fatalf("expected only active pod to remain, got %+v", pods.Items)
	}
	pvcs, _ := cs.CoreV1().PersistentVolumeClaims("default").List(context.Background(), metav1.ListOptions{})
	if len(pvcs.Items) != 0 {
		t.Fatalf("expected orphan PVC deleted, got %d", len(pvcs.Items))
	}
	snaps, _ := sm.ListManagedSnapshots(context.Background(), "default")
	if len(snaps) != 0 {
		t.Fatalf("expected orphan VolumeSnapshot deleted, got %d", len(snaps))
	}
}

func TestSessionManagerFailsFastOnWorkerImagePullBackOff(t *testing.T) {
	cs := fake.NewSimpleClientset(&corev1.PersistentVolumeClaim{
		Name:        "rwx-vol",
		Namespace:   "app",
		Annotations: map[string]string{BackupAnnotation: "true"},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany},
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	})
	cs.PrependReactor("create", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca, _ := action.(k8stesting.CreateAction)
		podObj, _ := ca.GetObject().(*corev1.Pod)
		pod := podObj.DeepCopy()
		pod.UID = types.UID("pod-uid-fail")
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name: WorkerContainerName,
				State: corev1.ContainerState{
					Waiting: &corev1.ContainerStateWaiting{
						Reason:  "ImagePullBackOff",
						Message: "back-off pulling image",
					},
				},
			},
		}
		if err := cs.Tracker().Add(pod); err != nil {
			return true, nil, err
		}
		return true, pod, nil
	})

	sessMgr := NewSessionManager(cs, NewSnapshotManager(cs, newFakeDynamicSnapshots(), ""), func() WorkerPodConfig {
		return WorkerPodConfig{Image: "bad/image:latest", RelayAdvertiseAddr: "127.0.0.1:1", RelayCAFingerprint: "aa"}
	})
	sessMgr.podPollInterval = 10 * time.Millisecond

	_, err := sessMgr.StartBackup(context.Background(), fswire.BackupReq{
		Drive:    "app/rwx-vol",
		BackupID: "job-img-fail",
		ReadMode: "standard",
	})
	if err == nil || !strings.Contains(err.Error(), "ImagePullBackOff") {
		t.Fatalf("expected ImagePullBackOff fast failure, got: %v", err)
	}
	if sessMgr.ActiveCount() != 0 {
		t.Fatalf("expected active session rolled back, got %d", sessMgr.ActiveCount())
	}
	pods, _ := cs.CoreV1().Pods("app").List(context.Background(), metav1.ListOptions{})
	if len(pods.Items) != 0 {
		t.Fatalf("expected failed worker pod cleaned up, found %d", len(pods.Items))
	}
}

func TestEndToEndLoopbackBackupStream(t *testing.T) {
	cases := []struct {
		name        string
		pvcName     string
		accessMode  corev1.PersistentVolumeAccessMode
		annotations map[string]string
		wantMode    string
	}{
		{
			name:        "RWO_Snapshot",
			pvcName:     "db-data",
			accessMode:  corev1.ReadWriteOnce,
			annotations: map[string]string{BackupAnnotation: "true"},
			wantMode:    "snapshot",
		},
		{
			name:        "RWX_Direct",
			pvcName:     "shared-media",
			accessMode:  corev1.ReadWriteMany,
			annotations: map[string]string{BackupAnnotation: "true"},
			wantMode:    "direct",
		},
		{
			name:        "RWX_OptInSnapshot",
			pvcName:     "shared-media-snap",
			accessMode:  corev1.ReadWriteMany,
			annotations: map[string]string{BackupAnnotation: "true", SnapshotAnnotation: "true"},
			wantMode:    "snapshot",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runLoopbackBackupTest(t, tc.pvcName, tc.accessMode, tc.annotations, tc.wantMode)
		})
	}
}

func runLoopbackBackupTest(
	t *testing.T,
	pvcName string,
	accessMode corev1.PersistentVolumeAccessMode,
	annotations map[string]string,
	wantMode string,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. Set up real mTLS CA, server cert, and operator client cert.
	certDir := t.TempDir()
	srvCertPath, srvKeyPath, caCertPath, caKeyPath, err := mtls.EnsureLocalCAAndServerCert(certDir, "PBS Test", "PBS Test CA", 2048, 30)
	if err != nil {
		t.Fatalf("EnsureLocalCAAndServerCert: %v", err)
	}
	caCertPEM := mustReadFile(t, caCertPath)
	caKeyPEM := mustReadFile(t, caKeyPath)
	csrPEM, clientKeyPEM, err := mtls.GenerateCSR("test-cluster", 2048)
	if err != nil {
		t.Fatalf("GenerateCSR: %v", err)
	}
	clientCertPEM, err := mtls.SignCSR(caCertPEM, caKeyPEM, csrPEM, 30, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
	if err != nil {
		t.Fatalf("SignCSR: %v", err)
	}
	clientTLS, err := mtls.BuildClientTLS(clientCertPEM, clientKeyPEM, caCertPEM, nil)
	if err != nil {
		t.Fatalf("BuildClientTLS: %v", err)
	}
	serverTLS, err := mtls.BuildServerTLS(srvCertPath, srvKeyPath, caCertPath, "", []string{"pbsarpc"}, tls.RequireAndVerifyClientCert, true)
	if err != nil {
		t.Fatalf("BuildServerTLS: %v", err)
	}

	// 2. Start a real PBS Plus aRPC server on an ephemeral localhost port.
	agentsMgr := arpc.NewAgentsManager()
	backupID := "k8s-job-" + pvcName
	streamID := "test-cluster|" + backupID
	agentsMgr.Expect(streamID)

	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	arpcAddr := ln.Addr().String()
	_ = ln.Close()

	go func() {
		_ = arpc.ListenAndServe(ctx, arpcAddr, agentsMgr, serverTLS, arpc.NewRouter())
	}()

	// Wait for aRPC listener to bind.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		dialer := net.Dialer{Timeout: 100 * time.Millisecond}
		c, dialErr := dialer.DialContext(ctx, "tcp", arpcAddr)
		if dialErr == nil {
			_ = c.Close()
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	// 3. Prepare fake K8s cluster with the target PVC and dynamic VolumeSnapshot controller.
	cs := fake.NewSimpleClientset(&corev1.PersistentVolumeClaim{
		Name:        pvcName,
		Namespace:   "prod",
		Annotations: annotations,
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{accessMode},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("5Gi")},
			},
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	})
	dyn := newFakeDynamicSnapshots()
	dyn.PrependReactor("create", "volumesnapshots", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca, _ := action.(k8stesting.CreateAction)
		uObj, _ := ca.GetObject().(*unstructured.Unstructured)
		obj := uObj.DeepCopy()
		obj.Object["status"] = map[string]any{"readyToUse": true}
		if err := dyn.Tracker().Add(obj); err != nil {
			return true, nil, err
		}
		return true, obj, nil
	})

	// Temp directory simulating the mounted /backup PVC content.
	backupRoot := t.TempDir()
	const fileContent = "hello from k8s pvc snapshot"
	if err := os.WriteFile(filepath.Join(backupRoot, "hello.txt"), []byte(fileContent), 0o600); err != nil {
		t.Fatal(err)
	}
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("projected-jwt-token"), 0o600); err != nil {
		t.Fatal(err)
	}

	var (
		relay      *Relay
		createdPod *corev1.Pod
		workerDone = make(chan error, 1)
	)

	// When SessionManager creates the worker Pod, assign a UID and spawn RunWorker in-process.
	cs.PrependReactor("create", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca, _ := action.(k8stesting.CreateAction)
		podObj, _ := ca.GetObject().(*corev1.Pod)
		pod := podObj.DeepCopy()
		pod.UID = types.UID("worker-uid-" + pvcName)
		if err := cs.Tracker().Add(pod); err != nil {
			return true, nil, err
		}
		createdPod = pod
		go func() {
			workerDone <- RunWorker(ctx, WorkerRuntimeConfig{
				RelayAddr:          relay.Addr(),
				RelayCAFingerprint: relay.CAFingerprint(),
				BackupID:           backupID,
				ReadMode:           "standard",
				Root:               backupRoot,
				TokenFile:          tokenFile,
				Version:            "v1.0.0-test",
			})
		}()
		return true, pod, nil
	})

	sm := NewSnapshotManager(cs, dyn, "")
	sm.pollInterval = 10 * time.Millisecond
	sessMgr := NewSessionManager(cs, sm, func() WorkerPodConfig {
		return WorkerPodConfig{
			Image:              "ghcr.io/pbs-plus/pbs-plus-operator:test",
			RelayAdvertiseAddr: relay.Addr(),
			RelayCAFingerprint: relay.CAFingerprint(),
		}
	})
	sessMgr.podPollInterval = 20 * time.Millisecond

	verifier := staticTokenVerifier(func(token string) (VerifiedWorkerIdentity, error) {
		if token != "projected-jwt-token" {
			return VerifiedWorkerIdentity{}, fmt.Errorf("unexpected token %q", token)
		}
		return VerifiedWorkerIdentity{
			Namespace: "prod",
			PodName:   createdPod.Name,
			PodUID:    string(createdPod.UID),
		}, nil
	})

	relay, err = NewRelay("127.0.0.1:0", verifier, sessMgr, func(dialCtx context.Context) (net.Conn, error) {
		cfg := clientTLS.Clone()
		cfg.NextProtos = []string{"pbsarpc"}
		d := &tls.Dialer{Config: cfg}
		return d.DialContext(dialCtx, "tcp", arpcAddr)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := relay.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = relay.Close() }()

	// 4. Trigger StartBackup just like PBS Plus MountRPCService does.
	mode, err := sessMgr.StartBackup(ctx, fswire.BackupReq{
		Drive:    "prod/" + pvcName,
		BackupID: backupID,
		ReadMode: "standard",
	})
	if err != nil {
		t.Fatalf("StartBackup failed: %v", err)
	}
	if mode != wantMode {
		t.Fatalf("backup mode = %q, want %q", mode, wantMode)
	}

	// Verify direct vs snapshot VolumeSnapshot & PVC mount behavior while backup is active.
	snapsDuringBackup, err := sm.ListManagedSnapshots(ctx, "prod")
	if err != nil {
		t.Fatal(err)
	}
	pvcsDuringBackup, err := cs.CoreV1().PersistentVolumeClaims("prod").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if wantMode == "direct" {
		if len(snapsDuringBackup) != 0 {
			t.Fatalf("direct mode should not create VolumeSnapshots, got %d", len(snapsDuringBackup))
		}
		if len(pvcsDuringBackup.Items) != 1 {
			t.Fatalf("direct mode should not create restored PVCs, got %d", len(pvcsDuringBackup.Items))
		}
		volClaim := createdPod.Spec.Volumes[0].PersistentVolumeClaim
		if volClaim == nil || volClaim.ClaimName != pvcName || !volClaim.ReadOnly {
			t.Fatalf("direct mode worker pod must mount original PVC %q read-only, got %+v", pvcName, volClaim)
		}
	} else {
		if len(snapsDuringBackup) != 1 {
			t.Fatalf("snapshot mode should create 1 VolumeSnapshot, got %d", len(snapsDuringBackup))
		}
		if len(pvcsDuringBackup.Items) != 2 {
			t.Fatalf("snapshot mode should create restored PVC, got %d PVCs", len(pvcsDuringBackup.Items))
		}
	}

	// 5. Wait for PBS Plus AgentsManager to register the bridged stream and read /hello.txt via agentfs!
	var pipe *arpc.StreamPipe
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if p, ok := agentsMgr.GetStreamPipe(streamID); ok {
			pipe = p
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if pipe == nil {
		t.Fatalf("expected PBS Plus server to receive stream %q", streamID)
	}

	openBytes, err := pipe.CallData(ctx, "OpenFile", &fswire.OpenFileReq{
		Path: "/hello.txt",
		Flag: os.O_RDONLY,
	})
	if err != nil {
		t.Fatalf("agentfs OpenFile failed: %v", err)
	}
	var handleID fswire.FileHandleID
	if err := cbor.Unmarshal(openBytes, &handleID); err != nil {
		t.Fatalf("unmarshal FileHandleID: %v", err)
	}

	buf := make([]byte, len(fileContent))
	n, err := pipe.CallBinary(ctx, "ReadAt", &fswire.ReadAtReq{
		HandleID: handleID,
		Offset:   0,
		Length:   len(fileContent),
	}, buf)
	if err != nil {
		t.Fatalf("agentfs ReadAt failed: %v", err)
	}
	if string(buf[:n]) != fileContent {
		t.Fatalf("read %q, want %q", string(buf[:n]), fileContent)
	}
	_, _ = pipe.CallMessage(ctx, "Close", &fswire.CloseReq{HandleID: handleID})

	// 6. Trigger CleanupBackup and verify worker exits and all K8s resources are deleted.
	if err := sessMgr.CleanupBackup(ctx, backupID); err != nil {
		t.Fatalf("CleanupBackup failed: %v", err)
	}
	select {
	case werr := <-workerDone:
		if werr != nil {
			t.Fatalf("RunWorker returned error: %v", werr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for RunWorker to exit after cleanup")
	}

	pods, _ := cs.CoreV1().Pods("prod").List(ctx, metav1.ListOptions{})
	if len(pods.Items) != 0 {
		t.Fatalf("expected worker pod deleted, found %d", len(pods.Items))
	}
	pvcs, _ := cs.CoreV1().PersistentVolumeClaims("prod").List(ctx, metav1.ListOptions{})
	if len(pvcs.Items) != 1 || pvcs.Items[0].Name != pvcName {
		t.Fatalf("expected only original PVC %q to remain, got %+v", pvcName, pvcs.Items)
	}
	snaps, _ := sm.ListManagedSnapshots(ctx, "prod")
	if len(snaps) != 0 {
		t.Fatalf("expected VolumeSnapshot deleted, found %d", len(snaps))
	}
}

type staticTokenVerifier func(token string) (VerifiedWorkerIdentity, error)

func (f staticTokenVerifier) VerifyWorkerToken(_ context.Context, token string) (VerifiedWorkerIdentity, error) {
	return f(token)
}

func TestShouldSweepOrphan(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	oldTime := now.Add(-10 * time.Minute)
	recentTime := now.Add(-1 * time.Minute)
	grace := 5 * time.Minute

	sessMgr := NewSessionManager(fake.NewSimpleClientset(), nil, func() WorkerPodConfig { return WorkerPodConfig{} })
	sessMgr.sessions["active-backup"] = &backupSession{backupID: "active-backup"}
	sessMgr.sessions[restoreSessionKey("active-restore")] = &backupSession{restoreID: "active-restore", isRestore: true}

	tests := []struct {
		name        string
		labels      map[string]string
		annotations map[string]string
		createdAt   time.Time
		gracePeriod time.Duration
		want        bool
	}{
		{
			name:        "unknown component is skipped",
			labels:      map[string]string{ComponentLabel: "other"},
			annotations: map[string]string{BackupIDAnnotation: "orphan-backup"},
			createdAt:   oldTime,
			gracePeriod: grace,
			want:        false,
		},
		{
			name:        "active backup session is preserved",
			labels:      map[string]string{ComponentLabel: "backup-worker"},
			annotations: map[string]string{BackupIDAnnotation: "active-backup"},
			createdAt:   oldTime,
			gracePeriod: grace,
			want:        false,
		},
		{
			name:        "inactive old backup is swept",
			labels:      map[string]string{ComponentLabel: "backup-worker"},
			annotations: map[string]string{BackupIDAnnotation: "orphan-backup"},
			createdAt:   oldTime,
			gracePeriod: grace,
			want:        true,
		},
		{
			name:        "active restore session is preserved",
			labels:      map[string]string{ComponentLabel: "restore-worker"},
			annotations: map[string]string{RestoreIDAnnotation: "active-restore"},
			createdAt:   oldTime,
			gracePeriod: grace,
			want:        false,
		},
		{
			name:        "inactive old restore is swept",
			labels:      map[string]string{ComponentLabel: "restore-worker"},
			annotations: map[string]string{RestoreIDAnnotation: "orphan-restore"},
			createdAt:   oldTime,
			gracePeriod: grace,
			want:        true,
		},
		{
			name:        "restore with missing annotation is swept after grace",
			labels:      map[string]string{ComponentLabel: "restore-worker"},
			annotations: map[string]string{},
			createdAt:   oldTime,
			gracePeriod: grace,
			want:        true,
		},
		{
			name:        "recent orphan within grace period is preserved",
			labels:      map[string]string{ComponentLabel: "backup-worker"},
			annotations: map[string]string{BackupIDAnnotation: "orphan-backup"},
			createdAt:   recentTime,
			gracePeriod: grace,
			want:        false,
		},
		{
			name:        "zero grace period sweeps recent orphan",
			labels:      map[string]string{ComponentLabel: "backup-worker"},
			annotations: map[string]string{BackupIDAnnotation: "orphan-backup"},
			createdAt:   recentTime,
			gracePeriod: 0,
			want:        true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := sessMgr.shouldSweepOrphan(tc.labels, tc.annotations, tc.createdAt, "backup-worker", "restore-worker", now, tc.gracePeriod)
			if got != tc.want {
				t.Fatalf("shouldSweepOrphan() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestStartDatabaseRestoreRecordsFailureStatusOnPodCreateError(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cs.PrependReactor("create", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("quota exceeded")
	})

	sessMgr := NewSessionManager(cs, nil, func() WorkerPodConfig {
		return WorkerPodConfig{
			Image:              "worker:latest",
			RelayAdvertiseAddr: "127.0.0.1:1",
			RelayCAFingerprint: "aa",
		}
	})

	target := DatabaseTargetInfo{
		Namespace:      "app",
		Name:           "pg",
		Engine:         "postgres",
		Host:           "pg.app.svc",
		Port:           5432,
		SecretName:     "pg-secret",
		RestoreEnabled: true,
	}
	sessMgr.ConfigureDatabase(func(drive string) (DatabaseTargetInfo, bool) {
		if drive == "db/app/pg" {
			return target, true
		}
		return DatabaseTargetInfo{}, false
	}, nil)

	var gotStatus, gotMsg string
	sessMgr.ConfigureDatabaseRestore(func(_ context.Context, _ DatabaseTargetInfo, status, msg string) {
		gotStatus = status
		gotMsg = msg
	})

	err := sessMgr.StartRestore(context.Background(), fswire.RestoreReq{
		Drive:     "db/app/pg",
		RestoreID: "restore-pod-fail",
	})
	if err == nil {
		t.Fatal("StartRestore returned nil error, want pod create failure")
	}
	if gotStatus != "Failed" {
		t.Fatalf("restore status = %q, want %q", gotStatus, "Failed")
	}
	if !strings.Contains(gotMsg, "create database restore worker pod") {
		t.Fatalf("restore status message = %q, want substring %q", gotMsg, "create database restore worker pod")
	}
	if sessMgr.ActiveCount() != 0 {
		t.Fatalf("active session count = %d, want 0 after rollback", sessMgr.ActiveCount())
	}
}
