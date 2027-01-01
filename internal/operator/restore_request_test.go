package operator

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/dynamicinformer"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

type fakeRestoreRequestClient struct {
	cluster     string
	mu          sync.Mutex
	triggers    []AgentRestoreRequest
	triggerErrs []error
	statuses    []AgentRestoreResponse
	statusErr   error
	deleted     []string
	statusIx    int
	statusCnt   int
}

func (f *fakeRestoreRequestClient) ClusterName() string { return f.cluster }

func (f *fakeRestoreRequestClient) TriggerAgentRestore(_ context.Context, req AgentRestoreRequest) (AgentRestoreResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.triggers = append(f.triggers, req)
	if len(f.triggerErrs) > 0 {
		err := f.triggerErrs[0]
		f.triggerErrs = f.triggerErrs[1:]
		if err != nil {
			return AgentRestoreResponse{}, err
		}
	}
	return AgentRestoreResponse{
		ID:        req.ID,
		Snapshot:  "host/prod-job/1700000000",
		UPID:      "UPID:test:restore",
		JobStatus: "running",
	}, nil
}

func (f *fakeRestoreRequestClient) GetAgentRestoreStatus(_ context.Context, restoreID string) (AgentRestoreResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statusCnt++
	if f.statusErr != nil {
		return AgentRestoreResponse{}, f.statusErr
	}
	if f.statusIx < len(f.statuses) {
		r := f.statuses[f.statusIx]
		f.statusIx++
		return r, nil
	}
	return AgentRestoreResponse{
		ID:        restoreID,
		Snapshot:  "host/prod-job/1700000000",
		UPID:      "UPID:test:restore",
		State:     "OK",
		JobStatus: "idle",
	}, nil
}

func (f *fakeRestoreRequestClient) DeleteAgentRestore(_ context.Context, restoreID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, restoreID)
	return nil
}

func TestParseRestoreRequestAndNamespaceAllowlist(t *testing.T) {
	rr := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "pbs-plus.io/v1alpha1",
			"kind":       "RestoreRequest",
			"metadata": map[string]any{
				"name":      "restore-app",
				"namespace": "staging",
				"uid":       "uid-123",
			},
			"spec": map[string]any{
				"targetRef": map[string]any{
					"kind": "DatabaseBackupTarget",
					"name": "staging-pg",
				},
				"source": map[string]any{
					"store":     "test",
					"namespace": "k8s",
					"sourceTargetRef": map[string]any{
						"name":      "prod-pg",
						"namespace": "prod",
					},
				},
				"database": map[string]any{
					"sourceDatabase":      "app",
					"destinationDatabase": "app_staging",
					"replaceExisting":     true,
				},
			},
		},
	}

	info := ParseRestoreRequest(rr)
	if info.ValidationErr != "" {
		t.Fatalf("unexpected validation error: %s", info.ValidationErr)
	}
	if info.DestTargetKey() != "db/staging/staging-pg" || info.Snapshot != "latest" {
		t.Fatalf("unexpected parsed info: %+v", info)
	}

	tracker := NewTargetTracker(nil, nil)
	tracker.pvcs["staging/dest-pvc"] = buildPVCInfo(&corev1.PersistentVolumeClaim{
		Name:        "dest-pvc",
		Namespace:   "staging",
		Annotations: map[string]string{BackupAnnotation: "true"},
		Status:      corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	})
	tracker.pvcs["prod/allowed-pvc"] = buildPVCInfo(&corev1.PersistentVolumeClaim{
		Name:      "allowed-pvc",
		Namespace: "prod",
		Annotations: map[string]string{
			BackupAnnotation:                   "true",
			AllowRestoreToNamespacesAnnotation: "staging, dev",
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	})
	tracker.pvcs["prod/private-pvc"] = buildPVCInfo(&corev1.PersistentVolumeClaim{
		Name:        "private-pvc",
		Namespace:   "prod",
		Annotations: map[string]string{BackupAnnotation: "true"},
		Status:      corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	})
	tracker.dbTargets["db/prod/prod-pg"] = DatabaseTargetInfo{
		Namespace:                "prod",
		Name:                     "prod-pg",
		AllowRestoreToNamespaces: []string{"staging"},
	}

	allowedPVC := tracker.AllowedSourceTargetsForNamespace("kind", "staging", false)
	if !slices.Contains(allowedPVC, "kind - staging/dest-pvc") ||
		!slices.Contains(allowedPVC, "kind - prod/allowed-pvc") ||
		slices.Contains(allowedPVC, "kind - prod/private-pvc") {
		t.Fatalf("unexpected allowed PVC targets for staging: %v", allowedPVC)
	}

	allowedDB := tracker.AllowedSourceTargetsForNamespace("kind", "staging", true)
	if !slices.Contains(allowedDB, "kind - db/prod/prod-pg") {
		t.Fatalf("expected db/prod/prod-pg allowed for staging, got: %v", allowedDB)
	}
	if deniedDB := tracker.AllowedSourceTargetsForNamespace("kind", "dev", true); slices.Contains(deniedDB, "kind - db/prod/prod-pg") {
		t.Fatalf("expected db/prod/prod-pg denied for dev, got: %v", deniedDB)
	}
}

func TestRestoreRequestControllerLifecycleIsolationAndOneShot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	rrPending := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "pbs-plus.io/v1alpha1",
			"kind":       "RestoreRequest",
			"metadata": map[string]any{
				"name":      "restore-pvc-ok",
				"namespace": "app",
				"uid":       "uid-ok-1",
			},
			"spec": map[string]any{
				"targetRef": map[string]any{
					"kind": "PersistentVolumeClaim",
					"name": "data-pvc",
				},
				"source": map[string]any{
					"store": "test",
				},
				"pvc": map[string]any{
					"destSubpath": "restored",
					"mode":        "noAttr",
				},
			},
		},
	}
	rrDone := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "pbs-plus.io/v1alpha1",
			"kind":       "RestoreRequest",
			"metadata": map[string]any{
				"name":      "already-done",
				"namespace": "app",
				"uid":       "uid-done-1",
			},
			"spec": map[string]any{
				"targetRef": map[string]any{
					"kind": "PersistentVolumeClaim",
					"name": "data-pvc",
				},
				"source": map[string]any{"store": "test"},
			},
			"status": map[string]any{
				"phase":        RestorePhaseSucceeded,
				"restoreJobID": "k8s-rr-old",
			},
		},
	}
	rrCrossDenied := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "pbs-plus.io/v1alpha1",
			"kind":       "RestoreRequest",
			"metadata": map[string]any{
				"name":      "cross-denied",
				"namespace": "app",
				"uid":       "uid-denied-1",
			},
			"spec": map[string]any{
				"targetRef": map[string]any{
					"kind": "PersistentVolumeClaim",
					"name": "data-pvc",
				},
				"source": map[string]any{
					"store": "test",
					"sourceTargetRef": map[string]any{
						"name":      "secret-pvc",
						"namespace": "prod",
					},
				},
			},
		},
	}

	scheme := runtime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		RestoreRequestGVR: "RestoreRequestList",
	}, rrPending, rrDone, rrCrossDenied)

	tracker := NewTargetTracker(nil, nil)
	tracker.pvcs["app/data-pvc"] = buildPVCInfo(&corev1.PersistentVolumeClaim{
		Name:        "data-pvc",
		Namespace:   "app",
		Annotations: map[string]string{BackupAnnotation: "true"},
		Status:      corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	})
	tracker.pvcs["prod/secret-pvc"] = buildPVCInfo(&corev1.PersistentVolumeClaim{
		Name:        "secret-pvc",
		Namespace:   "prod",
		Annotations: map[string]string{BackupAnnotation: "true"},
		Status:      corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	})

	client := &fakeRestoreRequestClient{
		cluster: "kind-e2e",
		statuses: []AgentRestoreResponse{
			{ID: restoreRequestJobID("uid-ok-1", "app/restore-pvc-ok"), JobStatus: "running", State: "RUNNING:UPID"},
			{ID: restoreRequestJobID("uid-ok-1", "app/restore-pvc-ok"), JobStatus: "idle", State: "OK"},
		},
	}

	dynFactory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(dyn, 0, metav1.NamespaceAll, nil)
	rrInformer := dynFactory.ForResource(RestoreRequestGVR)
	ctrl := NewRestoreRequestController(rrInformer.Lister(), dyn, tracker, client, func() bool { return true })
	ctrl.pollInterval = 15 * time.Millisecond
	if _, err := rrInformer.Informer().AddEventHandler(ctrl.EventHandler()); err != nil {
		t.Fatal(err)
	}

	dynFactory.Start(ctx.Done())
	done := make(chan struct{})
	go func() {
		ctrl.Run(ctx, 1)
		close(done)
	}()

	waitPhase := func(name, want string) *unstructured.Unstructured {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			obj, err := dyn.Resource(RestoreRequestGVR).Namespace("app").Get(ctx, name, metav1.GetOptions{})
			if err == nil {
				phase, _, _ := unstructured.NestedString(obj.Object, "status", "phase")
				if phase == want {
					return obj
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("RestoreRequest %s did not reach phase %q", name, want)
		return nil
	}

	okObj := waitPhase("restore-pvc-ok", RestorePhaseSucceeded)
	snap, _, _ := unstructured.NestedString(okObj.Object, "status", "snapshot")
	if snap != "host/prod-job/1700000000" {
		t.Fatalf("unexpected snapshot status %q", snap)
	}

	deniedObj := waitPhase("cross-denied", RestorePhaseFailed)
	msg, _, _ := unstructured.NestedString(deniedObj.Object, "status", "message")
	if !strings.Contains(msg, "not permitted") {
		t.Fatalf("expected cross-namespace denial message, got %q", msg)
	}

	client.mu.Lock()
	triggerCount := len(client.triggers)
	deleted := slices.Clone(client.deleted)
	client.mu.Unlock()
	if triggerCount != 1 {
		t.Fatalf("expected exactly 1 TriggerAgentRestore (ignoring Succeeded & cross-ns denied), got %d", triggerCount)
	}
	wantJobID := restoreRequestJobID("uid-ok-1", "app/restore-pvc-ok")
	if !slices.Contains(deleted, wantJobID) {
		t.Fatalf("expected finished job %q to be auto-deleted on PBS Plus, deleted=%v", wantJobID, deleted)
	}

	cancel()
	<-done
}

func TestRestoreRequestController404AndDeletedWhileRunning(t *testing.T) {
	scheme := runtime.NewScheme()

	// Case 1: Resumed Running CR whose restore job is missing (404) on PBS Plus fails immediately without deleting.
	t.Run("missing_404_fails_fast", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		rrRunning := &unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": "pbs-plus.io/v1alpha1",
				"kind":       "RestoreRequest",
				"metadata": map[string]any{
					"name":      "resumed-missing",
					"namespace": "app",
					"uid":       "uid-404",
				},
				"spec": map[string]any{
					"targetRef": map[string]any{"kind": "PersistentVolumeClaim", "name": "data-pvc"},
					"source":    map[string]any{"store": "test"},
				},
				"status": map[string]any{
					"phase":        RestorePhaseRunning,
					"restoreJobID": "k8s-rr-missing",
				},
			},
		}

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
			RestoreRequestGVR: "RestoreRequestList",
		}, rrRunning)
		client := &fakeRestoreRequestClient{
			cluster:   "kind-e2e",
			statusErr: &HTTPStatusError{StatusCode: http.StatusNotFound, Path: "/plus/agent/restore/k8s-rr-missing", Body: "restore job not found"},
		}

		dynFactory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(dyn, 0, metav1.NamespaceAll, nil)
		rrInformer := dynFactory.ForResource(RestoreRequestGVR)
		ctrl := NewRestoreRequestController(rrInformer.Lister(), dyn, NewTargetTracker(nil, nil), client, func() bool { return true })
		ctrl.pollInterval = 10 * time.Millisecond
		if _, err := rrInformer.Informer().AddEventHandler(ctrl.EventHandler()); err != nil {
			t.Fatal(err)
		}

		dynFactory.Start(ctx.Done())
		done := make(chan struct{})
		go func() {
			ctrl.Run(ctx, 2)
			close(done)
		}()

		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			obj, err := dyn.Resource(RestoreRequestGVR).Namespace("app").Get(ctx, "resumed-missing", metav1.GetOptions{})
			if err == nil {
				phase, _, _ := unstructured.NestedString(obj.Object, "status", "phase")
				if phase == RestorePhaseFailed {
					client.mu.Lock()
					delCount := len(client.deleted)
					client.mu.Unlock()
					if delCount != 0 {
						t.Fatalf("did not expect DeleteAgentRestore on 404, got %v", client.deleted)
					}
					cancel()
					<-done
					return
				}
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatal("timed out waiting for resumed 404 RestoreRequest to transition to Failed")
	})

	// Case 2: Deleting a Running RestoreRequest exits pollUntilDone and shuts down workers cleanly.
	t.Run("deleted_cr_stops_polling", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		rrRunning := &unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": "pbs-plus.io/v1alpha1",
				"kind":       "RestoreRequest",
				"metadata": map[string]any{
					"name":      "running-deleted",
					"namespace": "app",
					"uid":       "uid-del",
				},
				"spec": map[string]any{
					"targetRef": map[string]any{"kind": "PersistentVolumeClaim", "name": "data-pvc"},
					"source":    map[string]any{"store": "test"},
				},
				"status": map[string]any{
					"phase":        RestorePhaseRunning,
					"restoreJobID": "k8s-rr-deleted",
				},
			},
		}

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
			RestoreRequestGVR: "RestoreRequestList",
		}, rrRunning)
		// Keep statuses running on every call so only CR deletion can exit pollUntilDone without ctx cancel.
		client := &fakeRestoreRequestClient{
			cluster: "kind-e2e",
			statuses: []AgentRestoreResponse{
				{ID: "k8s-rr-deleted", JobStatus: "running", State: "RUNNING:UPID"},
			},
		}

		// Override statuses slice growth by making statusIx wrap or use statusErr=nil with custom long slice.
		for range 100 {
			client.statuses = append(client.statuses, AgentRestoreResponse{ID: "k8s-rr-deleted", JobStatus: "running", State: "RUNNING:UPID"})
		}

		dynFactory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(dyn, 0, metav1.NamespaceAll, nil)
		rrInformer := dynFactory.ForResource(RestoreRequestGVR)
		ctrl := NewRestoreRequestController(rrInformer.Lister(), dyn, NewTargetTracker(nil, nil), client, func() bool { return true })
		ctrl.pollInterval = 15 * time.Millisecond
		if _, err := rrInformer.Informer().AddEventHandler(ctrl.EventHandler()); err != nil {
			t.Fatal(err)
		}

		dynFactory.Start(ctx.Done())
		done := make(chan struct{})
		go func() {
			ctrl.Run(ctx, 1)
			close(done)
		}()

		// Wait until at least one poll occurred, then delete the CR.
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			client.mu.Lock()
			cnt := client.statusCnt
			client.mu.Unlock()
			if cnt >= 1 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err := dyn.Resource(RestoreRequestGVR).Namespace("app").Delete(ctx, "running-deleted", metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}

		// Wait long enough for informer deletion cache sync + a poll tick, then verify Run exits immediately on cancel.
		time.Sleep(80 * time.Millisecond)
		client.mu.Lock()
		beforeCancel := client.statusCnt
		client.mu.Unlock()
		time.Sleep(80 * time.Millisecond)
		client.mu.Lock()
		afterWait := client.statusCnt
		client.mu.Unlock()
		if afterWait-beforeCancel > 1 {
			t.Fatalf("expected polling to stop after CR deletion, statusCnt went %d -> %d", beforeCancel, afterWait)
		}

		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("RestoreRequestController.Run did not shut down cleanly")
		}
	})
}

func TestRestoreRequestControllerRetriesTriggerAfter404TargetSync(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rr := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "pbs-plus.io/v1alpha1",
			"kind":       "RestoreRequest",
			"metadata": map[string]any{
				"name":      "retry-after-404",
				"namespace": "app",
				"uid":       "uid-retry-404",
			},
			"spec": map[string]any{
				"targetRef": map[string]any{"kind": "PersistentVolumeClaim", "name": "data-pvc"},
				"source":    map[string]any{"store": "test"},
			},
		},
	}

	scheme := runtime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		RestoreRequestGVR: "RestoreRequestList",
	}, rr)

	var syncCalls atomic.Int32
	tracker := NewTargetTracker(nil, func(_ context.Context, _ []fswire.DriveInfo) error {
		syncCalls.Add(1)
		return nil
	})
	tracker.pvcs["app/data-pvc"] = buildPVCInfo(&corev1.PersistentVolumeClaim{
		Name:        "data-pvc",
		Namespace:   "app",
		Annotations: map[string]string{BackupAnnotation: "true"},
		Status:      corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	})

	client := &fakeRestoreRequestClient{
		cluster: "kind-e2e",
		triggerErrs: []error{
			&HTTPStatusError{StatusCode: http.StatusNotFound, Path: "/plus/agent/restore", Body: "target not found"},
			nil,
		},
	}

	dynFactory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(dyn, 0, metav1.NamespaceAll, nil)
	rrInformer := dynFactory.ForResource(RestoreRequestGVR)
	ctrl := NewRestoreRequestController(rrInformer.Lister(), dyn, tracker, client, func() bool { return true })
	ctrl.pollInterval = 10 * time.Millisecond
	if _, err := rrInformer.Informer().AddEventHandler(ctrl.EventHandler()); err != nil {
		t.Fatal(err)
	}

	dynFactory.Start(ctx.Done())
	done := make(chan struct{})
	go func() {
		ctrl.Run(ctx, 1)
		close(done)
	}()

	deadline := time.Now().Add(5 * time.Second)
	var finalPhase string
	for time.Now().Before(deadline) {
		obj, err := dyn.Resource(RestoreRequestGVR).Namespace("app").Get(ctx, "retry-after-404", metav1.GetOptions{})
		if err == nil {
			phase, _, _ := unstructured.NestedString(obj.Object, "status", "phase")
			finalPhase = phase
			if phase == RestorePhaseSucceeded {
				break
			}
			if phase == RestorePhaseFailed {
				msg, _, _ := unstructured.NestedString(obj.Object, "status", "message")
				t.Fatalf("expected retry after 404 to succeed, got Failed: %s", msg)
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	if finalPhase != RestorePhaseSucceeded {
		t.Fatalf("final phase = %q, want %q", finalPhase, RestorePhaseSucceeded)
	}

	client.mu.Lock()
	triggerCount := len(client.triggers)
	client.mu.Unlock()
	if triggerCount != 2 {
		t.Fatalf("TriggerAgentRestore called %d times, want 2 (initial 404 + retry)", triggerCount)
	}
	if got := syncCalls.Load(); got != 1 {
		t.Fatalf("target sync called %d times, want 1", got)
	}

	cancel()
	<-done
}
