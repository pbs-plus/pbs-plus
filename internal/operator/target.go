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
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
)

const (
	BackupAnnotation                   = "pbs-plus.io/backup"
	RestoreAnnotation                  = "pbs-plus.io/restore"
	AllowRestoreToNamespacesAnnotation = "pbs-plus.io/allow-restore-to-namespaces"
	SnapshotAnnotation                 = "pbs-plus.io/snapshot"
	VolumeSnapshotClassAnnotation      = "pbs-plus.io/volumesnapshotclass"

	ManagedByLabel = "app.kubernetes.io/managed-by"
	ManagedByValue = "pbs-plus-operator"
	ComponentLabel = "app.kubernetes.io/component"
	SessionLabel   = "pbs-plus.io/session"

	BackupIDAnnotation       = "pbs-plus.io/backup-id"
	RestoreIDAnnotation      = "pbs-plus.io/restore-id"
	OriginalPVCAnnotation    = "pbs-plus.io/original-pvc"
	DatabaseTargetAnnotation = "pbs-plus.io/database-target"
	RestoredPVCAnnotation    = "pbs-plus.io/restored-pvc"
	VolumeSnapshotAnnotation = "pbs-plus.io/volume-snapshot"
	SessionCreatedAnnotation = "pbs-plus.io/session-created-at"
)

// PVCInfo holds the cached state of an annotated PVC eligible for backup.
type PVCInfo struct {
	Namespace                string
	Name                     string
	StorageClass             string
	Phase                    corev1.PersistentVolumeClaimPhase
	AccessModes              []corev1.PersistentVolumeAccessMode
	VolumeMode               corev1.PersistentVolumeMode
	CapacityBytes            uint64
	UseSnapshot              bool
	SnapshotClass            string
	RestoreDisabled          bool
	AllowRestoreToNamespaces []string
}

// Key returns the "<namespace>/<name>" target identifier used as the PBS Plus drive ID.
func (p PVCInfo) Key() string {
	return p.Namespace + "/" + p.Name
}

// TargetTracker watches PVCs and DatabaseBackupTarget CRs via a workqueue and keeps
// the tracked target set in sync with PBS Plus.
type TargetTracker struct {
	lister     corelisters.PersistentVolumeClaimLister
	dbLister   cache.GenericLister
	queue      workqueue.TypedRateLimitingInterface[string]
	onSync     func(context.Context, []fswire.DriveInfo) error
	onDBStatus func(context.Context, DatabaseTargetInfo)

	debounceDelay time.Duration

	mu        sync.RWMutex
	pvcs      map[string]PVCInfo
	dbTargets map[string]DatabaseTargetInfo
	dirtyCh   chan struct{}
	stopOnce  sync.Once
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
		dbTargets:     make(map[string]DatabaseTargetInfo),
		dirtyCh:       make(chan struct{}, 1),
	}
}

// ConfigureDatabaseTargets attaches the dynamic DatabaseBackupTarget lister and status callback.
func (t *TargetTracker) ConfigureDatabaseTargets(lister cache.GenericLister, onStatus func(context.Context, DatabaseTargetInfo)) {
	t.dbLister = lister
	t.onDBStatus = onStatus
}

// EventHandler returns informer callbacks that enqueue PVC keys without blocking the informer loop.
func (t *TargetTracker) EventHandler() cache.ResourceEventHandler {
	return cache.ResourceEventHandlerFuncs{
		AddFunc:    t.enqueueObj,
		UpdateFunc: func(_, newObj any) { t.enqueueObj(newObj) },
		DeleteFunc: t.enqueueObj,
	}
}

// DatabaseTargetEventHandler returns informer callbacks that enqueue DatabaseBackupTarget keys.
func (t *TargetTracker) DatabaseTargetEventHandler() cache.ResourceEventHandler {
	return cache.ResourceEventHandlerFuncs{
		AddFunc:    t.enqueueDBObj,
		UpdateFunc: func(_, newObj any) { t.enqueueDBObj(newObj) },
		DeleteFunc: t.enqueueDBObj,
	}
}

func (t *TargetTracker) enqueueObj(obj any) {
	t.enqueuePrefixedObj("pvc:", obj)
}

func (t *TargetTracker) enqueueDBObj(obj any) {
	t.enqueuePrefixedObj("db:", obj)
}

func (t *TargetTracker) enqueuePrefixedObj(prefix string, obj any) {
	if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = d.Obj
	}
	key, err := cache.MetaNamespaceKeyFunc(obj)
	if err != nil {
		log.Error(err, "failed to extract key from target event")
		return
	}
	t.queue.Add(prefix + key)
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

	if err := t.reconcileKey(ctx, key); err != nil {
		log.Error(err, "failed to reconcile target", "key", key)
		t.queue.AddRateLimited(key)
		return true
	}
	t.queue.Forget(key)
	return true
}

func (t *TargetTracker) reconcileKey(ctx context.Context, key string) error {
	if dbKey, ok := strings.CutPrefix(key, "db:"); ok {
		return t.reconcileDBKey(ctx, dbKey)
	}
	pvcKey := strings.TrimPrefix(key, "pvc:")
	return t.reconcilePVCKey(pvcKey)
}

func (t *TargetTracker) reconcilePVCKey(key string) error {
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		return nil //nolint:nilerr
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

func (t *TargetTracker) reconcileDBKey(ctx context.Context, key string) error {
	if t.dbLister == nil {
		return nil
	}
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		return nil //nolint:nilerr
	}
	driveKey := "db/" + namespace + "/" + name

	rawObj, err := t.dbLister.ByNamespace(namespace).Get(name)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			t.removeDB(driveKey)
			return nil
		}
		return err
	}
	u, ok := rawObj.(*unstructured.Unstructured)
	if !ok {
		return fmt.Errorf("unexpected DatabaseBackupTarget object type %T", rawObj)
	}
	if u.GetDeletionTimestamp() != nil {
		t.removeDB(driveKey)
		return nil
	}

	info := ParseDatabaseTarget(u)
	changed := t.upsertDB(info.Key(), info)
	if changed && t.onDBStatus != nil {
		t.onDBStatus(ctx, info)
	}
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

func (t *TargetTracker) upsertDB(key string, info DatabaseTargetInfo) bool {
	t.mu.Lock()
	prev, exists := t.dbTargets[key]
	changed := !exists || !databaseTargetEqual(prev, info)
	validChanged := changed && ((exists && prev.ValidationErr == "") != (info.ValidationErr == "") || info.ValidationErr == "")
	t.dbTargets[key] = info
	t.mu.Unlock()

	if validChanged {
		t.markDirty()
	}
	return changed
}

func (t *TargetTracker) removeDB(key string) {
	t.mu.Lock()
	_, existed := t.dbTargets[key]
	if existed {
		delete(t.dbTargets, key)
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

// GetDatabaseTarget returns the tracked DatabaseTargetInfo for a "db/<namespace>/<name>" key.
func (t *TargetTracker) GetDatabaseTarget(key string) (DatabaseTargetInfo, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	info, ok := t.dbTargets[key]
	return info, ok
}

// ListDrives converts all tracked PVCs and valid DatabaseBackupTargets into sorted PBS Plus DriveInfo entries.
func (t *TargetTracker) ListDrives() []fswire.DriveInfo {
	t.mu.RLock()
	items := make([]PVCInfo, 0, len(t.pvcs))
	for _, info := range t.pvcs {
		items = append(items, info)
	}
	dbItems := make([]DatabaseTargetInfo, 0, len(t.dbTargets))
	for _, dbInfo := range t.dbTargets {
		if dbInfo.ValidationErr == "" {
			dbItems = append(dbItems, dbInfo)
		}
	}
	t.mu.RUnlock()

	sort.Slice(items, func(i, j int) bool {
		return items[i].Key() < items[j].Key()
	})
	sort.Slice(dbItems, func(i, j int) bool {
		return dbItems[i].Key() < dbItems[j].Key()
	})

	drives := make([]fswire.DriveInfo, 0, len(items)+len(dbItems))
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
	for _, dbInfo := range dbItems {
		drives = append(drives, DatabaseTargetDrive(dbInfo))
	}
	return drives
}

// CheckStatus evaluates whether a PVC or DatabaseBackupTarget drive is ready to be backed up.
func (t *TargetTracker) CheckStatus(drive string) fswire.TargetDriveStatus {
	return t.checkDriveStatus(drive, false)
}

// CheckRestoreStatus evaluates whether a PVC or DatabaseBackupTarget drive is ready to receive a restore.
func (t *TargetTracker) CheckRestoreStatus(drive string) fswire.TargetDriveStatus {
	return t.checkDriveStatus(drive, true)
}

func (t *TargetTracker) checkDriveStatus(drive string, restore bool) fswire.TargetDriveStatus {
	if strings.HasPrefix(drive, "db/") {
		dbInfo, ok := t.GetDatabaseTarget(drive)
		if !ok {
			return fswire.TargetDriveStatus{
				Reachable: new(false),
				Message:   "database backup target not found",
			}
		}
		if dbInfo.ValidationErr != "" {
			return fswire.TargetDriveStatus{
				Reachable: new(false),
				Message:   dbInfo.ValidationErr,
			}
		}
		if restore && !dbInfo.RestoreEnabled {
			return fswire.TargetDriveStatus{
				Reachable: new(false),
				Message:   "restore is disabled on DatabaseBackupTarget",
			}
		}
		return fswire.TargetDriveStatus{
			Reachable: new(true),
			Message:   "reachable",
		}
	}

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
	if restore && info.RestoreDisabled {
		return fswire.TargetDriveStatus{
			Reachable: new(false),
			Message:   fmt.Sprintf("PVC has %s=false annotation", RestoreAnnotation),
		}
	}
	if info.Phase != corev1.ClaimBound && (!restore || info.Phase != corev1.ClaimPending) {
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
		Namespace:                pvc.Namespace,
		Name:                     pvc.Name,
		StorageClass:             sc,
		Phase:                    pvc.Status.Phase,
		AccessModes:              accessModes,
		VolumeMode:               volMode,
		CapacityBytes:            capacity,
		UseSnapshot:              requiresSnapshot(accessModes) || forceSnapshot,
		SnapshotClass:            strings.TrimSpace(pvc.Annotations[VolumeSnapshotClassAnnotation]),
		RestoreDisabled:          strings.EqualFold(strings.TrimSpace(pvc.Annotations[RestoreAnnotation]), "false"),
		AllowRestoreToNamespaces: parseNamespaceAllowlist(pvc.Annotations[AllowRestoreToNamespacesAnnotation]),
	}
}

func parseNamespaceAllowlist(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	seen := make(map[string]struct{})
	var out []string
	for part := range strings.SplitSeq(raw, ",") {
		ns := strings.TrimSpace(part)
		if ns == "" {
			continue
		}
		if _, ok := seen[ns]; !ok {
			seen[ns] = struct{}{}
			out = append(out, ns)
		}
	}
	slices.Sort(out)
	return out
}

func namespaceAllowed(srcNS, destNS string, allowlist []string) bool {
	if srcNS != "" && srcNS == destNS {
		return true
	}
	for _, entry := range allowlist {
		if entry == "*" || entry == destNS {
			return true
		}
	}
	return false
}

// AllowedSourceTargetsForNamespace returns the PBS Plus target names whose snapshots a RestoreRequest
// in destNS is permitted to read, honoring same-namespace isolation plus explicit allowlists.
func (t *TargetTracker) AllowedSourceTargetsForNamespace(clusterName, destNS string, wantDB bool) []string {
	t.mu.RLock()
	defer t.mu.RUnlock()

	var keys []string
	if wantDB {
		for _, dbInfo := range t.dbTargets {
			if dbInfo.ValidationErr != "" {
				continue
			}
			if namespaceAllowed(dbInfo.Namespace, destNS, dbInfo.AllowRestoreToNamespaces) {
				keys = append(keys, dbInfo.Key())
			}
		}
	} else {
		for _, pvcInfo := range t.pvcs {
			if namespaceAllowed(pvcInfo.Namespace, destNS, pvcInfo.AllowRestoreToNamespaces) {
				keys = append(keys, pvcInfo.Key())
			}
		}
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, clusterName+" - "+k)
	}
	return out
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
		a.RestoreDisabled == b.RestoreDisabled &&
		slices.Equal(a.AllowRestoreToNamespaces, b.AllowRestoreToNamespaces) &&
		slices.Equal(a.AccessModes, b.AccessModes)
}
