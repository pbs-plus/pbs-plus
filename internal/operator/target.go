package operator

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/log"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
)

const (
	BackupAnnotation              = "pbs-plus.io/backup"
	SnapshotAnnotation            = "pbs-plus.io/snapshot"
	VolumeSnapshotClassAnnotation = "pbs-plus.io/volumesnapshotclass"

	ManagedByLabel = "app.kubernetes.io/managed-by"
	ManagedByValue = "pbs-plus-operator"
	ComponentLabel = "app.kubernetes.io/component"
	SessionLabel   = "pbs-plus.io/session"

	BackupIDAnnotation       = "pbs-plus.io/backup-id"
	OriginalPVCAnnotation    = "pbs-plus.io/original-pvc"
	RestoredPVCAnnotation    = "pbs-plus.io/restored-pvc"
	VolumeSnapshotAnnotation = "pbs-plus.io/volume-snapshot"
	SessionCreatedAnnotation = "pbs-plus.io/session-created-at"
)

// PVCInfo holds the cached state of an annotated PVC eligible for backup.
type PVCInfo struct {
	Namespace     string
	Name          string
	StorageClass  string
	Phase         corev1.PersistentVolumeClaimPhase
	AccessModes   []corev1.PersistentVolumeAccessMode
	VolumeMode    corev1.PersistentVolumeMode
	CapacityBytes uint64
	UseSnapshot   bool
	SnapshotClass string
}

// Key returns the "<namespace>/<name>" target identifier used as the PBS Plus drive ID.
func (p PVCInfo) Key() string {
	return p.Namespace + "/" + p.Name
}

// TargetTracker watches PVCs via a workqueue and keeps the tracked set in sync with PBS Plus.
type TargetTracker struct {
	lister corelisters.PersistentVolumeClaimLister
	queue  workqueue.TypedRateLimitingInterface[string]
	onSync func(context.Context, []fswire.DriveInfo) error

	debounceDelay time.Duration

	mu       sync.RWMutex
	pvcs     map[string]PVCInfo
	dirtyCh  chan struct{}
	stopOnce sync.Once
}

func NewTargetTracker(
	lister corelisters.PersistentVolumeClaimLister,
	onSync func(context.Context, []fswire.DriveInfo) error,
) *TargetTracker {
	return &TargetTracker{
		lister: lister,
		queue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.DefaultTypedControllerRateLimiter[string](),
			workqueue.TypedRateLimitingQueueConfig[string]{Name: "pvc-targets"},
		),
		onSync:        onSync,
		debounceDelay: 2 * time.Second,
		pvcs:          make(map[string]PVCInfo),
		dirtyCh:       make(chan struct{}, 1),
	}
}

// EventHandler returns informer callbacks that enqueue PVC keys without blocking the informer loop.
func (t *TargetTracker) EventHandler() cache.ResourceEventHandler {
	return cache.ResourceEventHandlerFuncs{
		AddFunc:    t.enqueueObj,
		UpdateFunc: func(_, newObj any) { t.enqueueObj(newObj) },
		DeleteFunc: t.enqueueObj,
	}
}

func (t *TargetTracker) enqueueObj(obj any) {
	if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = d.Obj
	}
	key, err := cache.MetaNamespaceKeyFunc(obj)
	if err != nil {
		log.Error(err, "failed to extract key from PVC event")
		return
	}
	t.queue.Add(key)
}

// Run processes queued PVC events and debounces target synchronization calls to PBS Plus.
func (t *TargetTracker) Run(ctx context.Context, workers int) {
	if workers <= 0 {
		workers = 2
	}
	defer t.stopOnce.Do(t.queue.ShutDown)

	go func() {
		<-ctx.Done()
		t.stopOnce.Do(t.queue.ShutDown)
	}()

	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for t.processNext(ctx) {
			}
		})
	}

	wg.Go(func() {
		t.syncLoop(ctx)
	})

	wg.Wait()
}

func (t *TargetTracker) processNext(ctx context.Context) bool {
	key, shutdown := t.queue.Get()
	if shutdown {
		return false
	}
	defer t.queue.Done(key)

	if err := t.reconcileKey(key); err != nil {
		log.Error(err, "failed to reconcile PVC", "pvc", key)
		t.queue.AddRateLimited(key)
		return true
	}
	t.queue.Forget(key)
	return true
}

func (t *TargetTracker) reconcileKey(key string) error {
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		return nil
	}

	pvc, err := t.lister.PersistentVolumeClaims(namespace).Get(name)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			t.remove(key)
			return nil
		}
		return err
	}

	// Never track temporary PVCs created by the operator itself.
	if pvc.Labels[ManagedByLabel] == ManagedByValue {
		t.remove(key)
		return nil
	}

	if pvc.DeletionTimestamp != nil || pvc.Annotations[BackupAnnotation] != "true" {
		t.remove(key)
		return nil
	}

	info := buildPVCInfo(pvc)
	t.upsert(key, info)
	return nil
}

func (t *TargetTracker) upsert(key string, info PVCInfo) {
	t.mu.Lock()
	prev, exists := t.pvcs[key]
	changed := !exists || !pvcInfoEqual(prev, info)
	t.pvcs[key] = info
	t.mu.Unlock()

	if changed {
		t.markDirty()
	}
}

func (t *TargetTracker) remove(key string) {
	t.mu.Lock()
	_, existed := t.pvcs[key]
	if existed {
		delete(t.pvcs, key)
	}
	t.mu.Unlock()

	if existed {
		t.markDirty()
	}
}

func (t *TargetTracker) markDirty() {
	select {
	case t.dirtyCh <- struct{}{}:
	default:
	}
}

func (t *TargetTracker) syncLoop(ctx context.Context) {
	if t.onSync == nil {
		return
	}
	periodic := time.NewTicker(5 * time.Minute)
	defer periodic.Stop()

	var debounce *time.Timer
	var debounceC <-chan time.Time

	for {
		select {
		case <-ctx.Done():
			if debounce != nil {
				debounce.Stop()
			}
			return
		case <-t.dirtyCh:
			if debounce == nil {
				debounce = time.NewTimer(t.debounceDelay)
				debounceC = debounce.C
			} else {
				debounce.Reset(t.debounceDelay)
			}
		case <-debounceC:
			debounce = nil
			debounceC = nil
			t.syncNow(ctx)
		case <-periodic.C:
			t.syncNow(ctx)
		}
	}
}

func (t *TargetTracker) syncNow(ctx context.Context) {
	drives := t.ListDrives()
	if len(drives) == 0 {
		return
	}
	syncCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := t.onSync(syncCtx, drives); err != nil {
		log.Error(err, "failed to sync PVC targets with PBS Plus", "count", len(drives))
	}
}

// Get returns the tracked PVCInfo for a "<namespace>/<name>" key.
func (t *TargetTracker) Get(key string) (PVCInfo, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	info, ok := t.pvcs[key]
	return info, ok
}

// ListDrives converts all tracked PVCs into PBS Plus DriveInfo entries sorted by key.
func (t *TargetTracker) ListDrives() []fswire.DriveInfo {
	t.mu.RLock()
	items := make([]PVCInfo, 0, len(t.pvcs))
	for _, info := range t.pvcs {
		items = append(items, info)
	}
	t.mu.RUnlock()

	sort.Slice(items, func(i, j int) bool {
		return items[i].Key() < items[j].Key()
	})

	drives := make([]fswire.DriveInfo, 0, len(items))
	for _, info := range items {
		fsName := info.StorageClass
		if fsName == "" {
			fsName = "Kubernetes PVC"
		}
		drives = append(drives, fswire.DriveInfo{
			Letter:     info.Key(),
			Type:       "Kubernetes PVC",
			VolumeName: info.Name,
			FileSystem: fsName,
			TotalBytes: info.CapacityBytes,
			Total:      fswire.HumanizeBytes(info.CapacityBytes),
		})
	}
	return drives
}

// CheckStatus evaluates whether a "<namespace>/<name>" PVC is ready to be backed up.
func (t *TargetTracker) CheckStatus(drive string) fswire.TargetDriveStatus {
	info, ok := t.Get(drive)
	if !ok {
		return fswire.TargetDriveStatus{
			Reachable: new(false),
			Message:   "PVC not found or backup annotation disabled",
		}
	}
	if info.VolumeMode == corev1.PersistentVolumeBlock {
		return fswire.TargetDriveStatus{
			Reachable: new(false),
			Message:   "block volumeMode is not supported",
		}
	}
	if info.Phase != corev1.ClaimBound {
		return fswire.TargetDriveStatus{
			Reachable: new(false),
			Message:   fmt.Sprintf("PVC phase is %s (must be Bound)", info.Phase),
		}
	}
	return fswire.TargetDriveStatus{
		Reachable: new(true),
		Message:   "reachable",
	}
}

func buildPVCInfo(pvc *corev1.PersistentVolumeClaim) PVCInfo {
	var sc string
	if pvc.Spec.StorageClassName != nil {
		sc = *pvc.Spec.StorageClassName
	}
	volMode := corev1.PersistentVolumeFilesystem
	if pvc.Spec.VolumeMode != nil {
		volMode = *pvc.Spec.VolumeMode
	}

	var capacity uint64
	if q, ok := pvc.Status.Capacity[corev1.ResourceStorage]; ok && q.Value() > 0 {
		capacity = uint64(q.Value())
	} else if q, ok := pvc.Spec.Resources.Requests[corev1.ResourceStorage]; ok && q.Value() > 0 {
		capacity = uint64(q.Value())
	}

	forceSnapshot := strings.EqualFold(pvc.Annotations[SnapshotAnnotation], "true")
	accessModes := slices.Clone(pvc.Spec.AccessModes)

	return PVCInfo{
		Namespace:     pvc.Namespace,
		Name:          pvc.Name,
		StorageClass:  sc,
		Phase:         pvc.Status.Phase,
		AccessModes:   accessModes,
		VolumeMode:    volMode,
		CapacityBytes: capacity,
		UseSnapshot:   requiresSnapshot(accessModes) || forceSnapshot,
		SnapshotClass: strings.TrimSpace(pvc.Annotations[VolumeSnapshotClassAnnotation]),
	}
}

func requiresSnapshot(modes []corev1.PersistentVolumeAccessMode) bool {
	return slices.Contains(modes, corev1.ReadWriteOnce) ||
		slices.Contains(modes, corev1.ReadWriteOncePod)
}

func pvcInfoEqual(a, b PVCInfo) bool {
	return a.Namespace == b.Namespace &&
		a.Name == b.Name &&
		a.StorageClass == b.StorageClass &&
		a.Phase == b.Phase &&
		a.VolumeMode == b.VolumeMode &&
		a.CapacityBytes == b.CapacityBytes &&
		a.UseSnapshot == b.UseSnapshot &&
		a.SnapshotClass == b.SnapshotClass &&
		slices.Equal(a.AccessModes, b.AccessModes)
}
