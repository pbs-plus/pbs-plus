package operator

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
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

type backupSession struct {
	backupID        string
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

// SessionManager coordinates on-demand backup sessions, worker readiness, cleanup, and orphan sweeping.
type SessionManager struct {
	clientset       kubernetes.Interface
	snapshotMgr     *SnapshotManager
	workerCfg       func() WorkerPodConfig
	podPollInterval time.Duration
	dbLookup        func(string) (DatabaseTargetInfo, bool)
	onDBStatus      func(context.Context, DatabaseTargetInfo, string, string)

	mu       sync.Mutex
	sessions map[string]*backupSession
}

func NewSessionManager(
	clientset kubernetes.Interface,
	snapshotMgr *SnapshotManager,
	workerCfg func() WorkerPodConfig,
) *SessionManager {
	return &SessionManager{
		clientset:       clientset,
		snapshotMgr:     snapshotMgr,
		workerCfg:       workerCfg,
		podPollInterval: 2 * time.Second,
		sessions:        make(map[string]*backupSession),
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
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if cerr := m.CleanupBackup(cleanupCtx, req.BackupID); cerr != nil {
				log.Error(cerr, "failed rolling back backup session", "backupID", req.BackupID)
			}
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
		"backupID", req.BackupID)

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
			if startErr != nil {
				sess.mu.Lock()
				sess.outcomeErr = startErr.Error()
				sess.mu.Unlock()
			}
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if cerr := m.CleanupBackup(cleanupCtx, req.BackupID); cerr != nil {
				log.Error(cerr, "failed rolling back database backup session", "backupID", req.BackupID)
			}
		}
	}()

	if dbTarget.StagingStorageClass != "" {
		pvcName, pvcErr := m.createDBStagingPVC(ctx, dbTarget, sessionHash, req.BackupID)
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
		"backupID", req.BackupID)

	if err := m.waitForWorkerReady(ctx, sess); err != nil {
		startErr = err
		return "", err
	}

	success = true
	return "database", nil
}

func (m *SessionManager) createDBStagingPVC(ctx context.Context, dbTarget DatabaseTargetInfo, sessionHash, backupID string) (string, error) {
	qty, err := resource.ParseQuantity(dbTarget.StagingSize)
	if err != nil {
		return "", fmt.Errorf("parse staging PVC size %q: %w", dbTarget.StagingSize, err)
	}
	pvcName := fmt.Sprintf("pbs-pvc-%s", sessionHash)
	sc := dbTarget.StagingStorageClass
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: dbTarget.Namespace,
			Labels: map[string]string{
				ManagedByLabel: ManagedByValue,
				ComponentLabel: "backup-pvc",
				SessionLabel:   sessionHash,
			},
			Annotations: map[string]string{
				BackupIDAnnotation:       backupID,
				DatabaseTargetAnnotation: dbTarget.Namespace + "/" + dbTarget.Name,
				SessionCreatedAnnotation: time.Now().UTC().Format(time.RFC3339),
			},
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

// AuthorizeWorker implements RelaySessionLookup. It verifies that the authenticated pod matches the active session.
func (m *SessionManager) AuthorizeWorker(ctx context.Context, backupID string, id VerifiedWorkerIdentity) error {
	m.mu.Lock()
	sess, ok := m.sessions[backupID]
	m.mu.Unlock()
	if !ok {
		return fmt.Errorf("no active backup session for %s", backupID)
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
func (m *SessionManager) MarkStreamConnected(backupID string, closeFn func()) {
	m.mu.Lock()
	sess, ok := m.sessions[backupID]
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
		log.Info("cleaned up database backup session", "backupID", backupID, "target", sess.dbTarget.Key())
		return errors.Join(errs...)
	}

	log.Info("cleaned up backup session", "backupID", backupID, "pvc", sess.namespace+"/"+sess.originalPVCName)
	return errors.Join(errs...)
}

// CleanupAll tears down every active backup session during graceful shutdown.
func (m *SessionManager) CleanupAll(ctx context.Context) {
	m.mu.Lock()
	ids := make([]string, 0, len(m.sessions))
	for id := range m.sessions {
		ids = append(ids, id)
	}
	m.mu.Unlock()

	for _, id := range ids {
		if err := m.CleanupBackup(ctx, id); err != nil {
			log.Error(err, "failed cleaning up session on shutdown", "backupID", id)
		}
	}
}

// SweepOrphans deletes operator-managed Pods, restored PVCs, and VolumeSnapshots that do not belong
// to an active backup session and are older than gracePeriod.
func (m *SessionManager) SweepOrphans(ctx context.Context, watchNamespace string, gracePeriod time.Duration) {
	selector := fmt.Sprintf("%s=%s", ManagedByLabel, ManagedByValue)
	now := time.Now()

	isActive := func(backupID string) bool {
		if backupID == "" {
			return false
		}
		m.mu.Lock()
		_, ok := m.sessions[backupID]
		m.mu.Unlock()
		return ok
	}

	pods, err := m.clientset.CoreV1().Pods(watchNamespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		log.Error(err, "orphan sweep failed listing pods")
	} else {
		for _, pod := range pods.Items {
			if pod.Labels[ComponentLabel] != "backup-worker" {
				continue
			}
			if isActive(pod.Annotations[BackupIDAnnotation]) {
				continue
			}
			if gracePeriod > 0 && now.Sub(pod.CreationTimestamp.Time) < gracePeriod {
				continue
			}
			log.Info("sweeping orphan backup worker pod", "pod", pod.Namespace+"/"+pod.Name)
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
			if pvc.Labels[ComponentLabel] != "backup-pvc" {
				continue
			}
			if isActive(pvc.Annotations[BackupIDAnnotation]) {
				continue
			}
			if gracePeriod > 0 && now.Sub(pvc.CreationTimestamp.Time) < gracePeriod {
				continue
			}
			log.Info("sweeping orphan restored PVC", "pvc", pvc.Namespace+"/"+pvc.Name)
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
				if isActive(snap.GetAnnotations()[BackupIDAnnotation]) {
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
	ticker := time.NewTicker(m.podPollInterval)
	defer ticker.Stop()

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
		}
	}
}

func checkWorkerPodFailure(pod *corev1.Pod) error {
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
	if pod.Status.Phase == corev1.PodSucceeded {
		return fmt.Errorf("worker pod %s/%s exited before backup stream became ready", pod.Namespace, pod.Name)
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
