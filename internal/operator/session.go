package operator

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/log"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const (
	restoreKeyPrefix       = "restore:"
	rollbackCleanupTimeout = 30 * time.Second
	logFieldBackupID       = "backupID"
	logFieldRestoreID      = "restoreID"
)

func restoreSessionKey(id string) string {
	return restoreKeyPrefix + id
}

type backupSession struct {
	backupID        string
	restoreID       string
	isRestore       bool
	sessionHash     string
	namespace       string
	originalPVCName string
	restoredPVCName string
	snapshotName    string
	useSnapshot     bool
	isDatabase      bool
	dbTarget        DatabaseTargetInfo
	stagingPVCName  string

	mu            sync.Mutex
	workerPodName string
	workerPodUID  string
	closeRelay    func()
	outcomeErr    string

	podCreatedCh chan struct{}
	readyCh      chan struct{}
	readyOnce    sync.Once
}

func (s *backupSession) setPod(name, uid string) {
	s.mu.Lock()
	s.workerPodName = name
	s.workerPodUID = uid
	s.mu.Unlock()
	close(s.podCreatedCh)
}

func (s *backupSession) markReady(closeFn func()) {
	s.mu.Lock()
	s.closeRelay = closeFn
	s.mu.Unlock()
	s.readyOnce.Do(func() {
		close(s.readyCh)
	})
}

func (s *backupSession) closeBridge() {
	s.mu.Lock()
	fn := s.closeRelay
	s.closeRelay = nil
	s.mu.Unlock()
	if fn != nil {
		fn()
	}
}

// SessionManager coordinates on-demand backup and restore sessions, worker readiness, cleanup, and orphan sweeping.
type SessionManager struct {
	clientset          kubernetes.Interface
	snapshotMgr        *SnapshotManager
	workerCfg          func() WorkerPodConfig
	podPollInterval    time.Duration
	unschedulableGrace time.Duration
	mountFailGrace     time.Duration
	dbLookup           func(string) (DatabaseTargetInfo, bool)
	onDBStatus         func(context.Context, DatabaseTargetInfo, string, string)
	onDBRestoreStatus  func(context.Context, DatabaseTargetInfo, string, string)

	mu       sync.Mutex
	sessions map[string]*backupSession
}

func NewSessionManager(
	clientset kubernetes.Interface,
	snapshotMgr *SnapshotManager,
	workerCfg func() WorkerPodConfig,
) *SessionManager {
	return &SessionManager{
		clientset:          clientset,
		snapshotMgr:        snapshotMgr,
		workerCfg:          workerCfg,
		podPollInterval:    2 * time.Second,
		unschedulableGrace: 30 * time.Second,
		mountFailGrace:     20 * time.Second,
		sessions:           make(map[string]*backupSession),
	}
}

// ConfigureDatabase attaches the database target lookup and CRD status callback.
func (m *SessionManager) ConfigureDatabase(
	dbLookup func(string) (DatabaseTargetInfo, bool),
	onDBStatus func(context.Context, DatabaseTargetInfo, string, string),
) {
	m.dbLookup = dbLookup
	m.onDBStatus = onDBStatus
}

// ConfigureDatabaseRestore attaches the database target restore CRD status callback.
func (m *SessionManager) ConfigureDatabaseRestore(
	onDBRestoreStatus func(context.Context, DatabaseTargetInfo, string, string),
) {
	m.onDBRestoreStatus = onDBRestoreStatus
}

// ActiveCount returns the number of currently active backup sessions.
func (m *SessionManager) ActiveCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.sessions)
}

// StartBackup prepares a PVC or DatabaseBackupTarget, launches an ephemeral worker Pod,
// and waits until the worker connects to the relay and bridges its stream to PBS Plus.
func (m *SessionManager) StartBackup(ctx context.Context, req fswire.BackupReq) (string, error) {
	if strings.TrimSpace(req.BackupID) == "" {
		return "", errors.New("backup ID is required")
	}
	if strings.HasPrefix(req.Drive, "db/") {
		return m.startDatabaseBackup(ctx, req)
	}
	namespace, pvcName, ok := strings.Cut(req.Drive, "/")
	if !ok || namespace == "" || pvcName == "" {
		return "", fmt.Errorf("invalid Kubernetes backup target identifier %q", req.Drive)
	}

	pvc, err := m.clientset.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, pvcName, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("get PVC %s/%s: %w", namespace, pvcName, err)
	}
	if pvc.Annotations[BackupAnnotation] != "true" {
		return "", fmt.Errorf("PVC %s/%s does not have %s=true annotation", namespace, pvcName, BackupAnnotation)
	}
	if pvc.Status.Phase != corev1.ClaimBound {
		return "", fmt.Errorf("PVC %s/%s is in phase %s (must be Bound)", namespace, pvcName, pvc.Status.Phase)
	}
	if pvc.Spec.VolumeMode != nil && *pvc.Spec.VolumeMode == corev1.PersistentVolumeBlock {
		return "", fmt.Errorf("PVC %s/%s uses Block volumeMode which is not supported", namespace, pvcName)
	}

	useSnapshot := requiresSnapshot(pvc.Spec.AccessModes) || strings.EqualFold(pvc.Annotations[SnapshotAnnotation], "true")
	sessionHash, err := newSessionHash(req.BackupID, req.Drive)
	if err != nil {
		return "", fmt.Errorf("generate session hash: %w", err)
	}

	sess := &backupSession{
		backupID:        req.BackupID,
		sessionHash:     sessionHash,
		namespace:       namespace,
		originalPVCName: pvcName,
		useSnapshot:     useSnapshot,
		podCreatedCh:    make(chan struct{}),
		readyCh:         make(chan struct{}),
	}

	m.mu.Lock()
	if _, exists := m.sessions[req.BackupID]; exists {
		m.mu.Unlock()
		return "", fmt.Errorf("backup session %s is already active", req.BackupID)
	}
	m.sessions[req.BackupID] = sess
	m.mu.Unlock()

	success := false
	defer func() {
		if !success {
			rollbackSessionStart(sess, nil, func(cleanupCtx context.Context) error {
				return m.CleanupBackup(cleanupCtx, req.BackupID)
			}, "failed rolling back backup session", logFieldBackupID, req.BackupID)
		}
	}()

	pvcToMount := pvcName
	if useSnapshot {
		snapName, restoredPVCName, err := m.snapshotMgr.PrepareSnapshotPVC(ctx, pvc, sessionHash, req.BackupID)
		if err != nil {
			return "", err
		}
		sess.snapshotName = snapName
		sess.restoredPVCName = restoredPVCName
		pvcToMount = restoredPVCName
	}

	podSpec := BuildWorkerPod(m.workerCfg(), WorkerPodOptions{
		Namespace:       namespace,
		PVCName:         pvcToMount,
		OriginalPVCName: pvcName,
		BackupID:        req.BackupID,
		SessionHash:     sessionHash,
		ReadMode:        req.ReadMode,
		SnapshotName:    sess.snapshotName,
		UseSnapshot:     useSnapshot,
	})

	createdPod, err := m.clientset.CoreV1().Pods(namespace).Create(ctx, podSpec, metav1.CreateOptions{})
	if err != nil {
		return "", fmt.Errorf("create worker pod %s/%s: %w", namespace, podSpec.Name, err)
	}
	sess.setPod(createdPod.Name, string(createdPod.UID))

	log.Info("created ephemeral backup worker pod",
		"pod", namespace+"/"+createdPod.Name,
		"pvc", namespace+"/"+pvcName,
		"useSnapshot", useSnapshot,
		logFieldBackupID, req.BackupID)

	if err := m.waitForWorkerReady(ctx, sess); err != nil {
		return "", err
	}

	success = true
	if useSnapshot {
		return "snapshot", nil
	}
	return "direct", nil
}

func (m *SessionManager) startDatabaseBackup(ctx context.Context, req fswire.BackupReq) (string, error) {
	if m.dbLookup == nil {
		return "", errors.New("database backups are not configured")
	}
	dbTarget, ok := m.dbLookup(req.Drive)
	if !ok {
		return "", fmt.Errorf("database backup target %q not found", req.Drive)
	}
	if dbTarget.ValidationErr != "" {
		return "", fmt.Errorf("database backup target %s is invalid: %s", req.Drive, dbTarget.ValidationErr)
	}

	sessionHash, err := newSessionHash(req.BackupID, req.Drive)
	if err != nil {
		return "", fmt.Errorf("generate session hash: %w", err)
	}

	sess := &backupSession{
		backupID:     req.BackupID,
		sessionHash:  sessionHash,
		namespace:    dbTarget.Namespace,
		isDatabase:   true,
		dbTarget:     dbTarget,
		podCreatedCh: make(chan struct{}),
		readyCh:      make(chan struct{}),
	}

	m.mu.Lock()
	if _, exists := m.sessions[req.BackupID]; exists {
		m.mu.Unlock()
		return "", fmt.Errorf("backup session %s is already active", req.BackupID)
	}
	m.sessions[req.BackupID] = sess
	m.mu.Unlock()

	var startErr error
	success := false
	defer func() {
		if !success {
			rollbackSessionStart(sess, startErr, func(cleanupCtx context.Context) error {
				return m.CleanupBackup(cleanupCtx, req.BackupID)
			}, "failed rolling back database backup session", logFieldBackupID, req.BackupID)
		}
	}()

	if dbTarget.StagingStorageClass != "" {
		pvcName, pvcErr := m.createDBStagingPVC(ctx, dbTarget, sessionHash, "backup-pvc", BackupIDAnnotation, "pbs-pvc-", req.BackupID)
		if pvcErr != nil {
			startErr = pvcErr
			return "", pvcErr
		}
		sess.stagingPVCName = pvcName
	}

	podSpec := BuildDatabaseWorkerPod(m.workerCfg(), DatabaseWorkerPodOptions{
		Target:         dbTarget,
		BackupID:       req.BackupID,
		SessionHash:    sessionHash,
		ReadMode:       req.ReadMode,
		StagingPVCName: sess.stagingPVCName,
	})

	createdPod, err := m.clientset.CoreV1().Pods(dbTarget.Namespace).Create(ctx, podSpec, metav1.CreateOptions{})
	if err != nil {
		startErr = fmt.Errorf("create database worker pod %s/%s: %w", dbTarget.Namespace, podSpec.Name, err)
		return "", startErr
	}
	sess.setPod(createdPod.Name, string(createdPod.UID))

	if m.onDBStatus != nil {
		m.onDBStatus(ctx, dbTarget, "Running", "database backup worker running")
	}

	log.Info("created ephemeral database backup worker pod",
		"pod", dbTarget.Namespace+"/"+createdPod.Name,
		"target", dbTarget.Key(),
		"engine", dbTarget.Engine,
		"scope", dbTarget.Scope,
		logFieldBackupID, req.BackupID)

	if err := m.waitForWorkerReady(ctx, sess); err != nil {
		startErr = err
		return "", err
	}

	success = true
	return "database", nil
}

func (m *SessionManager) createDBStagingPVC(ctx context.Context, dbTarget DatabaseTargetInfo, sessionHash, component, idAnnotation, prefix, jobID string) (string, error) {
	qty, err := resource.ParseQuantity(dbTarget.StagingSize)
	if err != nil {
		return "", fmt.Errorf("parse staging PVC size %q: %w", dbTarget.StagingSize, err)
	}
	pvcName := fmt.Sprintf("%s%s", prefix, sessionHash)
	sc := dbTarget.StagingStorageClass
	pvc := &corev1.PersistentVolumeClaim{
		Name:      pvcName,
		Namespace: dbTarget.Namespace,
		Labels: map[string]string{
			ManagedByLabel: ManagedByValue,
			ComponentLabel: component,
			SessionLabel:   sessionHash,
		},
		Annotations: map[string]string{
			idAnnotation:             jobID,
			DatabaseTargetAnnotation: dbTarget.Namespace + "/" + dbTarget.Name,
			SessionCreatedAnnotation: time.Now().UTC().Format(time.RFC3339),
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName: &sc,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: qty,
				},
			},
		},
	}
	if _, err := m.clientset.CoreV1().PersistentVolumeClaims(dbTarget.Namespace).Create(ctx, pvc, metav1.CreateOptions{}); err != nil {
		return "", fmt.Errorf("create staging PVC %s/%s: %w", dbTarget.Namespace, pvcName, err)
	}
	return pvcName, nil
}

// StartRestore prepares a PVC or DatabaseBackupTarget restore worker Pod and waits for its relay stream.
func (m *SessionManager) StartRestore(ctx context.Context, req fswire.RestoreReq) error {
	if strings.TrimSpace(req.RestoreID) == "" {
		return errors.New("restore ID is required")
	}
	drive, subpath := deriveRestoreDriveAndSubpath(req.Drive, req.Subpath, req.DestPath)
	req.Subpath = subpath
	if strings.HasPrefix(drive, "db/") {
		return m.startDatabaseRestore(ctx, drive, req)
	}
	return m.startPVCRestore(ctx, drive, req)
}

func deriveRestoreDriveAndSubpath(drive, subpath, destPath string) (string, string) {
	drive = strings.TrimSpace(drive)
	if drive != "" {
		return strings.Trim(drive, "/"), subpath
	}
	cleaned := strings.Trim(filepath.ToSlash(strings.TrimSpace(destPath)), "/")
	if cleaned == "" {
		return "", subpath
	}
	parts := strings.Split(cleaned, "/")
	if parts[0] == "db" && len(parts) >= 3 {
		return strings.Join(parts[:3], "/"), subpath
	}
	if len(parts) >= 2 {
		if strings.TrimSpace(subpath) == "" && len(parts) > 2 {
			subpath = strings.Join(parts[2:], "/")
		}
		return strings.Join(parts[:2], "/"), subpath
	}
	return cleaned, subpath
}

func cleanRestoreSubpath(subpath string) (string, error) {
	s := strings.ReplaceAll(strings.TrimSpace(subpath), "\\", "/")
	s = strings.Trim(s, "/")
	if s == "" {
		return "", nil
	}
	for seg := range strings.SplitSeq(s, "/") {
		if seg == ".." {
			return "", fmt.Errorf("invalid restore subpath %q: path traversal is not allowed", subpath)
		}
	}
	return filepath.ToSlash(filepath.Clean(s)), nil
}

func (m *SessionManager) startPVCRestore(ctx context.Context, drive string, req fswire.RestoreReq) error {
	namespace, pvcName, ok := strings.Cut(drive, "/")
	if !ok || namespace == "" || pvcName == "" {
		return fmt.Errorf("invalid Kubernetes restore target identifier %q", drive)
	}
	destSubpath, err := cleanRestoreSubpath(req.Subpath)
	if err != nil {
		return err
	}

	pvc, err := m.clientset.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, pvcName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get PVC %s/%s: %w", namespace, pvcName, err)
	}
	if pvc.Annotations[BackupAnnotation] != "true" {
		return fmt.Errorf("PVC %s/%s does not have %s=true annotation", namespace, pvcName, BackupAnnotation)
	}
	if strings.EqualFold(strings.TrimSpace(pvc.Annotations[RestoreAnnotation]), "false") {
		return fmt.Errorf("PVC %s/%s has %s=false annotation", namespace, pvcName, RestoreAnnotation)
	}
	if pvc.Status.Phase != corev1.ClaimBound && pvc.Status.Phase != corev1.ClaimPending {
		return fmt.Errorf("PVC %s/%s is in phase %s (must be Bound or Pending)", namespace, pvcName, pvc.Status.Phase)
	}
	if pvc.Spec.VolumeMode != nil && *pvc.Spec.VolumeMode == corev1.PersistentVolumeBlock {
		return fmt.Errorf("PVC %s/%s uses Block volumeMode which is not supported", namespace, pvcName)
	}
	if requiresSnapshot(pvc.Spec.AccessModes) {
		if err := checkPVCNotMounted(ctx, m.clientset, namespace, pvcName); err != nil {
			return err
		}
	}

	sessionKey := restoreSessionKey(req.RestoreID)
	sessionHash, err := newSessionHash(req.RestoreID, drive)
	if err != nil {
		return fmt.Errorf("generate session hash: %w", err)
	}

	sess := &backupSession{
		restoreID:       req.RestoreID,
		isRestore:       true,
		sessionHash:     sessionHash,
		namespace:       namespace,
		originalPVCName: pvcName,
		podCreatedCh:    make(chan struct{}),
		readyCh:         make(chan struct{}),
	}

	m.mu.Lock()
	if _, exists := m.sessions[sessionKey]; exists {
		m.mu.Unlock()
		return fmt.Errorf("restore session %s is already active", req.RestoreID)
	}
	m.sessions[sessionKey] = sess
	m.mu.Unlock()

	success := false
	defer func() {
		if !success {
			rollbackSessionStart(sess, nil, func(cleanupCtx context.Context) error {
				return m.CleanupRestore(cleanupCtx, req.RestoreID)
			}, "failed rolling back PVC restore session", logFieldRestoreID, req.RestoreID)
		}
	}()

	podSpec := BuildPVCRestoreWorkerPod(m.workerCfg(), PVCRestoreWorkerPodOptions{
		Namespace:   namespace,
		PVCName:     pvcName,
		RestoreID:   req.RestoreID,
		SessionHash: sessionHash,
		SrcPath:     req.SrcPath,
		DestSubpath: destSubpath,
		RestoreMode: req.Mode,
	})

	createdPod, err := m.clientset.CoreV1().Pods(namespace).Create(ctx, podSpec, metav1.CreateOptions{})
	if err != nil {
		return fmt.Errorf("create restore worker pod %s/%s: %w", namespace, podSpec.Name, err)
	}
	sess.setPod(createdPod.Name, string(createdPod.UID))

	log.Info("created ephemeral PVC restore worker pod",
		"pod", namespace+"/"+createdPod.Name,
		"pvc", namespace+"/"+pvcName,
		"subpath", destSubpath,
		logFieldRestoreID, req.RestoreID)

	if err := m.waitForWorkerReady(ctx, sess); err != nil {
		return err
	}

	success = true
	return nil
}

func checkPVCNotMounted(ctx context.Context, clientset kubernetes.Interface, namespace, pvcName string) error {
	pods, err := clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("list pods in %s checking PVC %s usage: %w", namespace, pvcName, err)
	}
	var inUseBy []string
	for _, pod := range pods.Items {
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		for _, vol := range pod.Spec.Volumes {
			if vol.PersistentVolumeClaim != nil && vol.PersistentVolumeClaim.ClaimName == pvcName {
				inUseBy = append(inUseBy, pod.Name)
				break
			}
		}
	}
	if len(inUseBy) > 0 {
		return fmt.Errorf("cannot restore RWO/RWOP PVC %s/%s while mounted by active pod(s): %s; scale down those pods or restore into an unused PVC",
			namespace, pvcName, strings.Join(inUseBy, ", "))
	}
	return nil
}

func (m *SessionManager) startDatabaseRestore(ctx context.Context, drive string, req fswire.RestoreReq) error {
	if m.dbLookup == nil {
		return errors.New("database targets are not configured")
	}
	dbTarget, ok := m.dbLookup(drive)
	if !ok {
		return fmt.Errorf("database target %q not found", drive)
	}
	if dbTarget.ValidationErr != "" {
		return fmt.Errorf("database target %s is invalid: %s", drive, dbTarget.ValidationErr)
	}
	if !dbTarget.RestoreEnabled {
		return fmt.Errorf("restore is disabled on DatabaseBackupTarget %s", drive)
	}

	srcDB := strings.TrimSpace(req.SourceDatabase)
	destDB := strings.TrimSpace(req.DestinationDatabase)
	if srcDB == "" && destDB == "" && dbTarget.Scope == "database" && dbTarget.Database != "" {
		destDB = dbTarget.Database
	}

	sessionKey := restoreSessionKey(req.RestoreID)
	sessionHash, err := newSessionHash(req.RestoreID, drive)
	if err != nil {
		return fmt.Errorf("generate session hash: %w", err)
	}

	sess := &backupSession{
		restoreID:    req.RestoreID,
		isRestore:    true,
		sessionHash:  sessionHash,
		namespace:    dbTarget.Namespace,
		isDatabase:   true,
		dbTarget:     dbTarget,
		podCreatedCh: make(chan struct{}),
		readyCh:      make(chan struct{}),
	}

	m.mu.Lock()
	if _, exists := m.sessions[sessionKey]; exists {
		m.mu.Unlock()
		return fmt.Errorf("restore session %s is already active", req.RestoreID)
	}
	m.sessions[sessionKey] = sess
	m.mu.Unlock()

	var startErr error
	success := false
	defer func() {
		if !success {
			rollbackSessionStart(sess, startErr, func(cleanupCtx context.Context) error {
				return m.CleanupRestore(cleanupCtx, req.RestoreID)
			}, "failed rolling back database restore session", logFieldRestoreID, req.RestoreID)
		}
	}()

	if dbTarget.StagingStorageClass != "" {
		pvcName, pvcErr := m.createDBStagingPVC(ctx, dbTarget, sessionHash, "restore-pvc", RestoreIDAnnotation, "pbs-rstage-", req.RestoreID)
		if pvcErr != nil {
			startErr = pvcErr
			return pvcErr
		}
		sess.stagingPVCName = pvcName
	}

	podSpec := BuildDatabaseRestoreWorkerPod(m.workerCfg(), DatabaseRestoreWorkerPodOptions{
		Target:              dbTarget,
		RestoreID:           req.RestoreID,
		SessionHash:         sessionHash,
		SourceDatabase:      srcDB,
		DestinationDatabase: destDB,
		ReplaceExisting:     req.ReplaceExisting,
		StagingPVCName:      sess.stagingPVCName,
	})

	createdPod, err := m.clientset.CoreV1().Pods(dbTarget.Namespace).Create(ctx, podSpec, metav1.CreateOptions{})
	if err != nil {
		startErr = fmt.Errorf("create database restore worker pod %s/%s: %w", dbTarget.Namespace, podSpec.Name, err)
		return startErr
	}
	sess.setPod(createdPod.Name, string(createdPod.UID))

	if m.onDBRestoreStatus != nil {
		m.onDBRestoreStatus(ctx, dbTarget, "Running", "database restore worker running")
	}

	log.Info("created ephemeral database restore worker pod",
		"pod", dbTarget.Namespace+"/"+createdPod.Name,
		"target", dbTarget.Key(),
		"engine", dbTarget.Engine,
		logFieldRestoreID, req.RestoreID)

	if err := m.waitForWorkerReady(ctx, sess); err != nil {
		startErr = err
		return err
	}

	success = true
	return nil
}

// CleanupRestore terminates the relay bridge and deletes the restore worker Pod and any staging PVC.
func (m *SessionManager) CleanupRestore(ctx context.Context, restoreID string) error {
	return m.CleanupRestoreWithReason(ctx, restoreID, "")
}

// CleanupRestoreWithReason tears down a restore session and records an explicit failure reason if supplied.
func (m *SessionManager) CleanupRestoreWithReason(ctx context.Context, restoreID, reason string) error {
	sessionKey := restoreSessionKey(restoreID)
	m.mu.Lock()
	sess, ok := m.sessions[sessionKey]
	if ok {
		delete(m.sessions, sessionKey)
	}
	m.mu.Unlock()
	if !ok {
		return nil
	}

	sess.closeBridge()

	var errs []error
	sess.mu.Lock()
	podName := sess.workerPodName
	errMsg := strings.TrimSpace(reason)
	if errMsg == "" {
		errMsg = sess.outcomeErr
	}
	sess.mu.Unlock()

	if podName != "" {
		if sess.isDatabase && errMsg == "" {
			if pod, gErr := m.clientset.CoreV1().Pods(sess.namespace).Get(ctx, podName, metav1.GetOptions{}); gErr == nil {
				if termErr := checkPodTerminatedError(pod); termErr != nil {
					errMsg = termErr.Error()
				}
			}
		}
		if err := m.clientset.CoreV1().Pods(sess.namespace).Delete(ctx, podName, metav1.DeleteOptions{
			GracePeriodSeconds: new(int64(10)),
		}); err != nil && !k8serrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("delete restore worker pod %s/%s: %w", sess.namespace, podName, err))
		}
	}

	if sess.stagingPVCName != "" {
		if err := m.clientset.CoreV1().PersistentVolumeClaims(sess.namespace).Delete(ctx, sess.stagingPVCName, metav1.DeleteOptions{}); err != nil && !k8serrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("delete restore staging PVC %s/%s: %w", sess.namespace, sess.stagingPVCName, err))
		}
	}

	if sess.isDatabase {
		if m.onDBRestoreStatus != nil {
			if errMsg != "" {
				m.onDBRestoreStatus(ctx, sess.dbTarget, "Failed", errMsg)
			} else {
				m.onDBRestoreStatus(ctx, sess.dbTarget, "Succeeded", "target registered with PBS Plus")
			}
		}
		log.Info("cleaned up database restore session", logFieldRestoreID, restoreID, "target", sess.dbTarget.Key())
		return errors.Join(errs...)
	}

	log.Info("cleaned up PVC restore session", logFieldRestoreID, restoreID, "pvc", sess.namespace+"/"+sess.originalPVCName)
	return errors.Join(errs...)
}

// OnStreamClosed implements RelayStreamCloseNotifier. For restore sessions it waits briefly
// for the worker Pod to exit (capturing termination errors) and tears down session resources.
func (m *SessionManager) OnStreamClosed(sessionKey string) {
	if !strings.HasPrefix(sessionKey, restoreKeyPrefix) {
		return
	}
	restoreID := strings.TrimPrefix(sessionKey, restoreKeyPrefix)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		m.mu.Lock()
		sess, ok := m.sessions[sessionKey]
		m.mu.Unlock()
		if !ok {
			return
		}

		sess.mu.Lock()
		podName := sess.workerPodName
		sess.mu.Unlock()

		if podName != "" {
			waitCtx, waitCancel := context.WithTimeout(ctx, 10*time.Second)
			ticker := time.NewTicker(250 * time.Millisecond)
			for {
				pod, err := m.clientset.CoreV1().Pods(sess.namespace).Get(waitCtx, podName, metav1.GetOptions{})
				if err != nil {
					break
				}
				if termErr := checkPodTerminatedError(pod); termErr != nil {
					sess.mu.Lock()
					if sess.outcomeErr == "" {
						sess.outcomeErr = termErr.Error()
					}
					sess.mu.Unlock()
					break
				}
				if pod.Status.Phase == corev1.PodSucceeded {
					break
				}
				select {
				case <-waitCtx.Done():
					goto doneWait
				case <-ticker.C:
				}
			}
		doneWait:
			ticker.Stop()
			waitCancel()
		}

		if err := m.CleanupRestore(ctx, restoreID); err != nil {
			log.Error(err, "failed cleaning up finished restore session", logFieldRestoreID, restoreID)
		}
	}()
}

// AuthorizeWorker implements RelaySessionLookup. It verifies that the authenticated pod matches the active session.
func (m *SessionManager) AuthorizeWorker(ctx context.Context, sessionKey string, id VerifiedWorkerIdentity) error {
	m.mu.Lock()
	sess, ok := m.sessions[sessionKey]
	m.mu.Unlock()
	if !ok {
		return fmt.Errorf("no active session for %s", sessionKey)
	}

	select {
	case <-sess.podCreatedCh:
	case <-ctx.Done():
		return ctx.Err()
	}

	sess.mu.Lock()
	expectedName := sess.workerPodName
	expectedUID := sess.workerPodUID
	sess.mu.Unlock()

	if id.Namespace != sess.namespace || id.PodName != expectedName || id.PodUID != expectedUID {
		return fmt.Errorf("pod %s/%s (%s) does not match expected worker %s/%s (%s)",
			id.Namespace, id.PodName, id.PodUID, sess.namespace, expectedName, expectedUID)
	}
	return nil
}

// MarkStreamConnected implements RelaySessionLookup.
func (m *SessionManager) MarkStreamConnected(sessionKey string, closeFn func()) {
	m.mu.Lock()
	sess, ok := m.sessions[sessionKey]
	m.mu.Unlock()
	if !ok {
		if closeFn != nil {
			closeFn()
		}
		return
	}
	sess.markReady(closeFn)
}

// CleanupBackup terminates the relay bridge and deletes the worker Pod, restored PVC, and VolumeSnapshot.
func (m *SessionManager) CleanupBackup(ctx context.Context, backupID string) error {
	m.mu.Lock()
	sess, ok := m.sessions[backupID]
	if ok {
		delete(m.sessions, backupID)
	}
	m.mu.Unlock()
	if !ok {
		return nil
	}

	sess.closeBridge()

	var errs []error
	sess.mu.Lock()
	podName := sess.workerPodName
	sess.mu.Unlock()

	if podName != "" {
		if err := m.clientset.CoreV1().Pods(sess.namespace).Delete(ctx, podName, metav1.DeleteOptions{
			GracePeriodSeconds: new(int64(10)),
		}); err != nil && !k8serrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("delete worker pod %s/%s: %w", sess.namespace, podName, err))
		}
	}

	if sess.useSnapshot {
		if err := m.snapshotMgr.CleanupSnapshotResources(ctx, sess.namespace, sess.restoredPVCName, sess.snapshotName); err != nil {
			errs = append(errs, err)
		}
	}
	if sess.stagingPVCName != "" {
		if err := m.clientset.CoreV1().PersistentVolumeClaims(sess.namespace).Delete(ctx, sess.stagingPVCName, metav1.DeleteOptions{}); err != nil && !k8serrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("delete staging PVC %s/%s: %w", sess.namespace, sess.stagingPVCName, err))
		}
	}

	if sess.isDatabase {
		if m.onDBStatus != nil {
			sess.mu.Lock()
			errMsg := sess.outcomeErr
			sess.mu.Unlock()
			if errMsg != "" {
				m.onDBStatus(ctx, sess.dbTarget, "Failed", errMsg)
			} else {
				m.onDBStatus(ctx, sess.dbTarget, "Succeeded", "target registered with PBS Plus")
			}
		}
		log.Info("cleaned up database backup session", logFieldBackupID, backupID, "target", sess.dbTarget.Key())
		return errors.Join(errs...)
	}

	log.Info("cleaned up backup session", logFieldBackupID, backupID, "pvc", sess.namespace+"/"+sess.originalPVCName)
	return errors.Join(errs...)
}

// CleanupAll tears down every active backup and restore session during graceful shutdown.
func (m *SessionManager) CleanupAll(ctx context.Context) {
	m.mu.Lock()
	keys := make([]string, 0, len(m.sessions))
	for k := range m.sessions {
		keys = append(keys, k)
	}
	m.mu.Unlock()

	for _, key := range keys {
		if after, ok := strings.CutPrefix(key, restoreKeyPrefix); ok {
			id := after
			if err := m.CleanupRestore(ctx, id); err != nil {
				log.Error(err, "failed cleaning up restore session on shutdown", logFieldRestoreID, id)
			}
			continue
		}
		if err := m.CleanupBackup(ctx, key); err != nil {
			log.Error(err, "failed cleaning up session on shutdown", logFieldBackupID, key)
		}
	}
}

func rollbackSessionStart(
	sess *backupSession,
	startErr error,
	cleanup func(context.Context) error,
	errMsg string,
	idKey string,
	idVal string,
) {
	if startErr != nil {
		sess.mu.Lock()
		sess.outcomeErr = startErr.Error()
		sess.mu.Unlock()
	}
	cleanupCtx, cancel := context.WithTimeout(context.Background(), rollbackCleanupTimeout)
	defer cancel()
	if cerr := cleanup(cleanupCtx); cerr != nil {
		log.Error(cerr, errMsg, idKey, idVal)
	}
}

func (m *SessionManager) isSessionActive(sessionKey string) bool {
	if sessionKey == "" {
		return false
	}
	m.mu.Lock()
	_, ok := m.sessions[sessionKey]
	m.mu.Unlock()
	return ok
}

func (m *SessionManager) shouldSweepOrphan(
	labels map[string]string,
	annotations map[string]string,
	createdAt time.Time,
	backupComponent string,
	restoreComponent string,
	now time.Time,
	gracePeriod time.Duration,
) bool {
	var sessionKey string
	switch labels[ComponentLabel] {
	case backupComponent:
		sessionKey = annotations[BackupIDAnnotation]
	case restoreComponent:
		if rid := annotations[RestoreIDAnnotation]; rid != "" {
			sessionKey = restoreSessionKey(rid)
		}
	default:
		return false
	}
	if m.isSessionActive(sessionKey) {
		return false
	}
	if gracePeriod > 0 && now.Sub(createdAt) < gracePeriod {
		return false
	}
	return true
}

// SweepOrphans deletes operator-managed Pods, restored PVCs, and VolumeSnapshots that do not belong
// to an active backup session and are older than gracePeriod.
func (m *SessionManager) SweepOrphans(ctx context.Context, watchNamespace string, gracePeriod time.Duration) {
	selector := fmt.Sprintf("%s=%s", ManagedByLabel, ManagedByValue)
	now := time.Now()

	pods, err := m.clientset.CoreV1().Pods(watchNamespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		log.Error(err, "orphan sweep failed listing pods")
	} else {
		for _, pod := range pods.Items {
			if !m.shouldSweepOrphan(pod.Labels, pod.Annotations, pod.CreationTimestamp.Time, "backup-worker", "restore-worker", now, gracePeriod) {
				continue
			}
			log.Info("sweeping orphan worker pod", "pod", pod.Namespace+"/"+pod.Name)
			if err := m.clientset.CoreV1().Pods(pod.Namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{}); err != nil && !k8serrors.IsNotFound(err) {
				log.Error(err, "failed sweeping orphan pod", "pod", pod.Namespace+"/"+pod.Name)
			}
		}
	}

	pvcs, err := m.clientset.CoreV1().PersistentVolumeClaims(watchNamespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		log.Error(err, "orphan sweep failed listing PVCs")
	} else {
		for _, pvc := range pvcs.Items {
			if !m.shouldSweepOrphan(pvc.Labels, pvc.Annotations, pvc.CreationTimestamp.Time, "backup-pvc", "restore-pvc", now, gracePeriod) {
				continue
			}
			log.Info("sweeping orphan temporary PVC", "pvc", pvc.Namespace+"/"+pvc.Name)
			if err := m.clientset.CoreV1().PersistentVolumeClaims(pvc.Namespace).Delete(ctx, pvc.Name, metav1.DeleteOptions{}); err != nil && !k8serrors.IsNotFound(err) {
				log.Error(err, "failed sweeping orphan PVC", "pvc", pvc.Namespace+"/"+pvc.Name)
			}
		}
	}

	if m.snapshotMgr != nil && m.snapshotMgr.dynamicClient != nil {
		snaps, err := m.snapshotMgr.ListManagedSnapshots(ctx, watchNamespace)
		if err != nil {
			log.Error(err, "orphan sweep failed listing VolumeSnapshots")
		} else {
			for _, snap := range snaps {
				if m.isSessionActive(snap.GetAnnotations()[BackupIDAnnotation]) {
					continue
				}
				if gracePeriod > 0 && now.Sub(snap.GetCreationTimestamp().Time) < gracePeriod {
					continue
				}
				log.Info("sweeping orphan VolumeSnapshot", "snapshot", snap.GetNamespace()+"/"+snap.GetName())
				if err := m.snapshotMgr.CleanupSnapshotResources(ctx, snap.GetNamespace(), "", snap.GetName()); err != nil {
					log.Error(err, "failed sweeping orphan VolumeSnapshot", "snapshot", snap.GetNamespace()+"/"+snap.GetName())
				}
			}
		}
	}
}

func (m *SessionManager) waitForWorkerReady(ctx context.Context, sess *backupSession) error {
	pollInterval := m.podPollInterval
	if pollInterval <= 0 {
		pollInterval = 2 * time.Second
	}
	unschedGrace := m.unschedulableGrace
	if unschedGrace <= 0 {
		unschedGrace = 30 * time.Second
	}
	mountGrace := m.mountFailGrace
	if mountGrace <= 0 {
		mountGrace = 20 * time.Second
	}

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	var (
		pendingSince       time.Time
		unschedulableSince time.Time
	)

	for {
		select {
		case <-sess.readyCh:
			return nil
		case <-ctx.Done():
			return fmt.Errorf("timed out waiting for worker pod %s/%s: %w", sess.namespace, sess.workerPodName, ctx.Err())
		case <-ticker.C:
			pod, err := m.clientset.CoreV1().Pods(sess.namespace).Get(ctx, sess.workerPodName, metav1.GetOptions{})
			if err != nil {
				if k8serrors.IsNotFound(err) {
					return fmt.Errorf("worker pod %s/%s was deleted before connecting", sess.namespace, sess.workerPodName)
				}
				continue
			}
			if failErr := checkWorkerPodFailure(pod); failErr != nil {
				return failErr
			}

			now := time.Now()
			if unschedMsg := podUnschedulableMessage(pod); unschedMsg != "" {
				if unschedulableSince.IsZero() {
					unschedulableSince = now
				} else if now.Sub(unschedulableSince) >= unschedGrace {
					return fmt.Errorf("worker pod %s/%s unschedulable: %s", pod.Namespace, pod.Name, unschedMsg)
				}
			} else {
				unschedulableSince = time.Time{}
			}

			if pod.Status.Phase == corev1.PodPending {
				if pendingSince.IsZero() {
					pendingSince = now
				} else if now.Sub(pendingSince) >= mountGrace {
					if mountMsg := m.checkPodMountFailure(ctx, pod); mountMsg != "" {
						return fmt.Errorf("worker pod %s/%s mount failed: %s", pod.Namespace, pod.Name, mountMsg)
					}
				}
			} else {
				pendingSince = time.Time{}
			}
		}
	}
}

func podUnschedulableMessage(pod *corev1.Pod) string {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse && cond.Reason == "Unschedulable" {
			if strings.TrimSpace(cond.Message) != "" {
				return strings.TrimSpace(cond.Message)
			}
			return "pod could not be scheduled"
		}
	}
	return ""
}

func (m *SessionManager) checkPodMountFailure(ctx context.Context, pod *corev1.Pod) string {
	events, err := m.clientset.CoreV1().Events(pod.Namespace).List(ctx, metav1.ListOptions{
		FieldSelector: "involvedObject.name=" + pod.Name + ",reason=FailedMount",
	})
	if err != nil || events == nil {
		return ""
	}
	for _, ev := range events.Items {
		if ev.Reason == "FailedMount" && strings.TrimSpace(ev.Message) != "" {
			return strings.TrimSpace(ev.Message)
		}
	}
	return ""
}

func checkPodTerminatedError(pod *corev1.Pod) error {
	for _, cs := range append(slicesCloneStatuses(pod.Status.InitContainerStatuses), pod.Status.ContainerStatuses...) {
		if cs.State.Waiting != nil {
			switch cs.State.Waiting.Reason {
			case "ImagePullBackOff", "ErrImagePull", "CreateContainerConfigError", "CreateContainerError", "InvalidImageName":
				return fmt.Errorf("worker pod %s/%s container %s error (%s): %s", pod.Namespace, pod.Name, cs.Name, cs.State.Waiting.Reason, cs.State.Waiting.Message)
			}
		}
		if cs.State.Terminated != nil && cs.State.Terminated.ExitCode != 0 {
			msg := strings.TrimSpace(cs.State.Terminated.Message)
			if msg == "" {
				msg = cs.State.Terminated.Reason
			}
			return fmt.Errorf("worker pod %s/%s container %s exited with code %d: %s", pod.Namespace, pod.Name, cs.Name, cs.State.Terminated.ExitCode, msg)
		}
	}
	if pod.Status.Phase == corev1.PodFailed {
		return fmt.Errorf("worker pod %s/%s failed: %s", pod.Namespace, pod.Name, pod.Status.Message)
	}
	return nil
}

func checkWorkerPodFailure(pod *corev1.Pod) error {
	if err := checkPodTerminatedError(pod); err != nil {
		return err
	}
	if pod.Status.Phase == corev1.PodSucceeded {
		return fmt.Errorf("worker pod %s/%s exited before stream became ready", pod.Namespace, pod.Name)
	}
	return nil
}

func slicesCloneStatuses(in []corev1.ContainerStatus) []corev1.ContainerStatus {
	out := make([]corev1.ContainerStatus, len(in), len(in)*2)
	copy(out, in)
	return out
}

func newSessionHash(backupID, drive string) (string, error) {
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", err
	}
	h := sha256.New()
	_, _ = h.Write([]byte(backupID))
	_, _ = h.Write([]byte("|"))
	_, _ = h.Write([]byte(drive))
	_, _ = h.Write(nonce[:])
	sum := h.Sum(nil)
	return hex.EncodeToString(sum[:8]), nil
}
