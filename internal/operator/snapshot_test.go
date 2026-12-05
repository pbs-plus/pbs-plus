package operator

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func newFakeDynamicSnapshots() *dynamicfake.FakeDynamicClient {
	scheme := runtime.NewScheme()
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		volumeSnapshotGVR: "VolumeSnapshotList",
	})
}

func TestSnapshotManagerPrepareDoesNotBlockOnWaitForFirstConsumer(t *testing.T) {
	cs := fake.NewSimpleClientset()
	dyn := newFakeDynamicSnapshots()

	// Simulate CSI snapshot controller setting status.readyToUse=true upon creation.
	dyn.PrependReactor("create", "volumesnapshots", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca := action.(k8stesting.CreateAction)
		obj := ca.GetObject().(*unstructured.Unstructured).DeepCopy()
		obj.Object["status"] = map[string]any{"readyToUse": true}
		if err := dyn.Tracker().Add(obj); err != nil {
			return true, nil, err
		}
		return true, obj, nil
	})

	sm := NewSnapshotManager(cs, dyn, "default-snapclass")
	sm.pollInterval = 10 * time.Millisecond
	sm.snapshotTimeout = 2 * time.Second

	sc := "ebs-gp3-wffc"
	orig := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "postgres-data",
			Namespace:   "db",
			Annotations: map[string]string{VolumeSnapshotClassAnnotation: "ebs-snap"},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &sc,
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("20Gi")},
			},
		},
		Status: corev1.PersistentVolumeClaimStatus{
			Phase:    corev1.ClaimBound,
			Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("30Gi")},
		},
	}

	snapName, restoredPVCName, err := sm.PrepareSnapshotPVC(context.Background(), orig, "0123456789abcdef", "job-1")
	if err != nil {
		t.Fatalf("PrepareSnapshotPVC failed: %v", err)
	}

	// Verify restored PVC was created with Pending phase (no ClaimBound wait) and expanded capacity.
	restored, err := cs.CoreV1().PersistentVolumeClaims("db").Get(context.Background(), restoredPVCName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("restored PVC not found: %v", err)
	}
	if restored.Spec.DataSource == nil || restored.Spec.DataSource.Name != snapName {
		t.Fatalf("restored PVC missing snapshot DataSource: %+v", restored.Spec.DataSource)
	}
	if got := restored.Spec.Resources.Requests[corev1.ResourceStorage]; got.Cmp(resource.MustParse("30Gi")) != 0 {
		t.Fatalf("restored PVC storage request = %s, want 30Gi", got.String())
	}

	// Verify snapshot used PVC annotation class override.
	snapObj, err := dyn.Resource(volumeSnapshotGVR).Namespace("db").Get(context.Background(), snapName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("snapshot not found: %v", err)
	}
	scGot, _, _ := unstructured.NestedString(snapObj.Object, "spec", "volumeSnapshotClassName")
	if scGot != "ebs-snap" {
		t.Fatalf("volumeSnapshotClassName = %q, want ebs-snap", scGot)
	}

	// Cleanup must delete both and succeed idempotently.
	if err := sm.CleanupSnapshotResources(context.Background(), "db", restoredPVCName, snapName); err != nil {
		t.Fatalf("cleanup failed: %v", err)
	}
	if err := sm.CleanupSnapshotResources(context.Background(), "db", restoredPVCName, snapName); err != nil {
		t.Fatalf("second cleanup should ignore NotFound, got: %v", err)
	}
}

func TestSnapshotManagerFailsFastOnStatusErrorAndRollsBack(t *testing.T) {
	cs := fake.NewSimpleClientset()
	dyn := newFakeDynamicSnapshots()

	dyn.PrependReactor("create", "volumesnapshots", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca := action.(k8stesting.CreateAction)
		obj := ca.GetObject().(*unstructured.Unstructured).DeepCopy()
		obj.Object["status"] = map[string]any{
			"readyToUse": false,
			"error": map[string]any{
				"message": "CSI driver does not support snapshots",
			},
		}
		if err := dyn.Tracker().Add(obj); err != nil {
			return true, nil, err
		}
		return true, obj, nil
	})

	sm := NewSnapshotManager(cs, dyn, "")
	sm.pollInterval = 10 * time.Millisecond
	sm.snapshotTimeout = 10 * time.Second

	orig := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "default"},
		Spec: corev1.PersistentVolumeClaimSpec{
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			},
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}

	start := time.Now()
	_, _, err := sm.PrepareSnapshotPVC(context.Background(), orig, "deadbeefcafebabe", "job-fail")
	elapsed := time.Since(start)
	if err == nil || !strings.Contains(err.Error(), "CSI driver does not support snapshots") {
		t.Fatalf("expected fast CSI error, got: %v", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("expected fast failure, took %v", elapsed)
	}

	snaps, err := sm.ListManagedSnapshots(context.Background(), "default")
	if err != nil {
		t.Fatal(err)
	}
	if len(snaps) != 0 {
		t.Fatalf("expected failed VolumeSnapshot to be rolled back, found %d", len(snaps))
	}
}
