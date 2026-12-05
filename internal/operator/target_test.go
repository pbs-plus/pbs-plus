package operator

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
)

func TestTargetTrackerReconcilesPVCsAndChecksStatus(t *testing.T) {
	scName := "gp3"
	blockMode := corev1.PersistentVolumeBlock
	fsMode := corev1.PersistentVolumeFilesystem

	cs := fake.NewSimpleClientset(
		&corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pg-data",
				Namespace: "prod",
				Annotations: map[string]string{
					BackupAnnotation:              "true",
					VolumeSnapshotClassAnnotation: "csi-ebs",
				},
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				StorageClassName: &scName,
				VolumeMode:       &fsMode,
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
				},
			},
			Status: corev1.PersistentVolumeClaimStatus{
				Phase:    corev1.ClaimBound,
				Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
			},
		},
		&corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "rwop-data",
				Namespace:   "prod",
				Annotations: map[string]string{BackupAnnotation: "true"},
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOncePod},
			},
			Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
		},
		&corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "shared-rwx",
				Namespace:   "media",
				Annotations: map[string]string{BackupAnnotation: "true"},
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany},
			},
			Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
		},
		&corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "raw-block",
				Namespace:   "prod",
				Annotations: map[string]string{BackupAnnotation: "true"},
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				VolumeMode:  &blockMode,
			},
			Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
		},
		&corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "pending-pvc",
				Namespace:   "prod",
				Annotations: map[string]string{BackupAnnotation: "true"},
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			},
			Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
		},
		&corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "pbs-pvc-temp",
				Namespace:   "prod",
				Labels:      map[string]string{ManagedByLabel: ManagedByValue},
				Annotations: map[string]string{BackupAnnotation: "true"},
			},
			Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
		},
	)

	var (
		mu         sync.Mutex
		lastSynced []fswire.DriveInfo
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	factory := informers.NewSharedInformerFactory(cs, 0)
	pvcInformer := factory.Core().V1().PersistentVolumeClaims()
	tracker := NewTargetTracker(pvcInformer.Lister(), func(_ context.Context, drives []fswire.DriveInfo) error {
		mu.Lock()
		lastSynced = drives
		mu.Unlock()
		return nil
	})
	tracker.debounceDelay = 50 * time.Millisecond

	if _, err := pvcInformer.Informer().AddEventHandler(tracker.EventHandler()); err != nil {
		t.Fatal(err)
	}
	factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), pvcInformer.Informer().HasSynced) {
		t.Fatal("cache sync failed")
	}

	done := make(chan struct{})
	go func() {
		tracker.Run(ctx, 1)
		close(done)
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(lastSynced)
		mu.Unlock()
		if n == 5 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Operator-managed temp PVC must be ignored.
	if _, ok := tracker.Get("prod/pbs-pvc-temp"); ok {
		t.Fatal("operator-managed temporary PVC should not be tracked")
	}

	pg, ok := tracker.Get("prod/pg-data")
	if !ok || !pg.UseSnapshot || pg.SnapshotClass != "csi-ebs" || pg.StorageClass != "gp3" {
		t.Fatalf("unexpected prod/pg-data info: ok=%v info=%+v", ok, pg)
	}

	rwop, ok := tracker.Get("prod/rwop-data")
	if !ok || !rwop.UseSnapshot {
		t.Fatalf("ReadWriteOncePod PVC must require snapshot: ok=%v info=%+v", ok, rwop)
	}

	rwx, ok := tracker.Get("media/shared-rwx")
	if !ok || rwx.UseSnapshot {
		t.Fatalf("ReadWriteMany PVC should default to direct mode: ok=%v info=%+v", ok, rwx)
	}

	if st := tracker.CheckStatus("prod/pg-data"); st.Reachable == nil || !*st.Reachable {
		t.Fatalf("expected prod/pg-data reachable, got %+v", st)
	}
	if st := tracker.CheckStatus("prod/raw-block"); st.Reachable == nil || *st.Reachable {
		t.Fatalf("expected Block PVC unreachable, got %+v", st)
	}
	if st := tracker.CheckStatus("prod/pending-pvc"); st.Reachable == nil || *st.Reachable {
		t.Fatalf("expected Pending PVC unreachable, got %+v", st)
	}
	if st := tracker.CheckStatus("prod/does-not-exist"); st.Reachable == nil || *st.Reachable {
		t.Fatalf("expected missing PVC unreachable, got %+v", st)
	}

	// Verify tombstone delete handling unwraps DeletedFinalStateUnknown cleanly.
	if err := cs.CoreV1().PersistentVolumeClaims("media").Delete(ctx, "shared-rwx", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	tracker.enqueueObj(cache.DeletedFinalStateUnknown{
		Key: "media/shared-rwx",
		Obj: &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: "media", Name: "shared-rwx"}},
	})

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, exists := tracker.Get("media/shared-rwx"); !exists {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if _, exists := tracker.Get("media/shared-rwx"); exists {
		t.Fatal("media/shared-rwx should have been removed after tombstone delete")
	}

	cancel()
	<-done
}
