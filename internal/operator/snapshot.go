package operator

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/log"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

var volumeSnapshotGVR = schema.GroupVersionResource{
	Group:    "snapshot.storage.k8s.io",
	Version:  "v1",
	Resource: "volumesnapshots",
}

// SnapshotManager creates and cleans up CSI VolumeSnapshots and temporary restored PVCs using the dynamic client.
type SnapshotManager struct {
	clientset            kubernetes.Interface
	dynamicClient        dynamic.Interface
	defaultSnapshotClass string
	pollInterval         time.Duration
	snapshotTimeout      time.Duration
}

func NewSnapshotManager(clientset kubernetes.Interface, dynamicClient dynamic.Interface, defaultSnapshotClass string) *SnapshotManager {
	return &SnapshotManager{
		clientset:            clientset,
		dynamicClient:        dynamicClient,
		defaultSnapshotClass: strings.TrimSpace(defaultSnapshotClass),
		pollInterval:         2 * time.Second,
		snapshotTimeout:      4 * time.Minute,
	}
}

// PrepareSnapshotPVC creates a VolumeSnapshot, waits for ReadyToUse (failing fast on CSI errors),
// and creates a temporary restored PVC. It intentionally does not wait for ClaimBound before the
// worker Pod is scheduled so WaitForFirstConsumer StorageClasses bind cleanly.
func (sm *SnapshotManager) PrepareSnapshotPVC(
	ctx context.Context,
	originalPVC *corev1.PersistentVolumeClaim,
	sessionHash string,
	backupID string,
) (snapshotName, restoredPVCName string, err error) {
	if originalPVC.Status.Phase != corev1.ClaimBound {
		return "", "", fmt.Errorf("PVC %s/%s is in phase %s (must be Bound)", originalPVC.Namespace, originalPVC.Name, originalPVC.Status.Phase)
	}
	if originalPVC.Spec.VolumeMode != nil && *originalPVC.Spec.VolumeMode == corev1.PersistentVolumeBlock {
		return "", "", fmt.Errorf("PVC %s/%s uses Block volumeMode which is not supported", originalPVC.Namespace, originalPVC.Name)
	}

	namespace := originalPVC.Namespace
	snapshotName = fmt.Sprintf("pbs-snap-%s", sessionHash)
	restoredPVCName = fmt.Sprintf("pbs-pvc-%s", sessionHash)
	createdAt := time.Now().UTC().Format(time.RFC3339)

	log.Info("creating VolumeSnapshot for PVC", "snapshot", namespace+"/"+snapshotName, "pvc", namespace+"/"+originalPVC.Name, "backupID", backupID)

	if err := sm.createVolumeSnapshot(ctx, namespace, snapshotName, originalPVC, sessionHash, backupID, createdAt); err != nil {
		return "", "", fmt.Errorf("create VolumeSnapshot: %w", err)
	}

	if err := sm.waitForSnapshotReady(ctx, namespace, snapshotName); err != nil {
		sm.deleteVolumeSnapshotBestEffort(namespace, snapshotName)
		return "", "", fmt.Errorf("wait for VolumeSnapshot ready: %w", err)
	}

	log.Info("creating restored PVC from snapshot", "restoredPVC", namespace+"/"+restoredPVCName, "snapshot", snapshotName, "backupID", backupID)

	if err := sm.createRestoredPVC(ctx, namespace, restoredPVCName, snapshotName, originalPVC, sessionHash, backupID, createdAt); err != nil {
		sm.deleteVolumeSnapshotBestEffort(namespace, snapshotName)
		return "", "", fmt.Errorf("create restored PVC: %w", err)
	}

	return snapshotName, restoredPVCName, nil
}

// CleanupSnapshotResources removes the temporary restored PVC and VolumeSnapshot (ignoring NotFound).
func (sm *SnapshotManager) CleanupSnapshotResources(ctx context.Context, namespace, restoredPVCName, snapshotName string) error {
	var errs []error
	if restoredPVCName != "" {
		if err := sm.clientset.CoreV1().PersistentVolumeClaims(namespace).Delete(ctx, restoredPVCName, metav1.DeleteOptions{}); err != nil && !k8serrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("delete restored PVC %s/%s: %w", namespace, restoredPVCName, err))
		}
	}
	if snapshotName != "" {
		if err := sm.dynamicClient.Resource(volumeSnapshotGVR).Namespace(namespace).Delete(ctx, snapshotName, metav1.DeleteOptions{}); err != nil && !k8serrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("delete VolumeSnapshot %s/%s: %w", namespace, snapshotName, err))
		}
	}
	return errors.Join(errs...)
}

// ListManagedSnapshots returns all operator-managed VolumeSnapshots in the given namespace (or all namespaces if empty).
func (sm *SnapshotManager) ListManagedSnapshots(ctx context.Context, namespace string) ([]unstructured.Unstructured, error) {
	selector := fmt.Sprintf("%s=%s", ManagedByLabel, ManagedByValue)
	var list *unstructured.UnstructuredList
	var err error
	if namespace == "" {
		list, err = sm.dynamicClient.Resource(volumeSnapshotGVR).List(ctx, metav1.ListOptions{LabelSelector: selector})
	} else {
		list, err = sm.dynamicClient.Resource(volumeSnapshotGVR).Namespace(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	}
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return list.Items, nil
}

func (sm *SnapshotManager) createVolumeSnapshot(
	ctx context.Context,
	namespace, name string,
	sourcePVC *corev1.PersistentVolumeClaim,
	sessionHash, backupID, createdAt string,
) error {
	spec := map[string]any{
		"source": map[string]any{
			"persistentVolumeClaimName": sourcePVC.Name,
		},
	}
	if sc := sm.resolveSnapshotClass(sourcePVC); sc != "" {
		spec["volumeSnapshotClassName"] = sc
	}

	obj := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "snapshot.storage.k8s.io/v1",
			"kind":       "VolumeSnapshot",
			"metadata": map[string]any{
				"name":      name,
				"namespace": namespace,
				"labels": map[string]any{
					ManagedByLabel: ManagedByValue,
					ComponentLabel: "backup-snapshot",
					SessionLabel:   sessionHash,
				},
				"annotations": map[string]any{
					BackupIDAnnotation:       backupID,
					OriginalPVCAnnotation:    sourcePVC.Namespace + "/" + sourcePVC.Name,
					SessionCreatedAnnotation: createdAt,
				},
			},
			"spec": spec,
		},
	}

	_, err := sm.dynamicClient.Resource(volumeSnapshotGVR).Namespace(namespace).Create(ctx, obj, metav1.CreateOptions{})
	return err
}

func (sm *SnapshotManager) createRestoredPVC(
	ctx context.Context,
	namespace, name, snapshotName string,
	originalPVC *corev1.PersistentVolumeClaim,
	sessionHash, backupID, createdAt string,
) error {
	storageReq := originalPVC.Spec.Resources.Requests[corev1.ResourceStorage]
	if capQ, ok := originalPVC.Status.Capacity[corev1.ResourceStorage]; ok && capQ.Cmp(storageReq) > 0 {
		storageReq = capQ
	}

	fsMode := corev1.PersistentVolumeFilesystem
	apiGroup := "snapshot.storage.k8s.io"
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				ManagedByLabel: ManagedByValue,
				ComponentLabel: "backup-pvc",
				SessionLabel:   sessionHash,
			},
			Annotations: map[string]string{
				BackupIDAnnotation:       backupID,
				OriginalPVCAnnotation:    originalPVC.Namespace + "/" + originalPVC.Name,
				VolumeSnapshotAnnotation: snapshotName,
				SessionCreatedAnnotation: createdAt,
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			VolumeMode:  &fsMode,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: storageReq,
				},
			},
			DataSource: &corev1.TypedLocalObjectReference{
				APIGroup: &apiGroup,
				Kind:     "VolumeSnapshot",
				Name:     snapshotName,
			},
		},
	}
	if originalPVC.Spec.StorageClassName != nil {
		sc := *originalPVC.Spec.StorageClassName
		pvc.Spec.StorageClassName = &sc
	}

	_, err := sm.clientset.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, pvc, metav1.CreateOptions{})
	return err
}

func (sm *SnapshotManager) waitForSnapshotReady(ctx context.Context, namespace, name string) error {
	return wait.PollUntilContextTimeout(ctx, sm.pollInterval, sm.snapshotTimeout, true, func(ctx context.Context) (bool, error) {
		obj, err := sm.dynamicClient.Resource(volumeSnapshotGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			if k8serrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}

		if errMsg, found, _ := unstructured.NestedString(obj.Object, "status", "error", "message"); found && errMsg != "" {
			return false, fmt.Errorf("VolumeSnapshot %s/%s failed: %s", namespace, name, errMsg)
		}

		ready, found, err := unstructured.NestedBool(obj.Object, "status", "readyToUse")
		if err != nil {
			return false, err
		}
		return found && ready, nil
	})
}

func (sm *SnapshotManager) resolveSnapshotClass(pvc *corev1.PersistentVolumeClaim) string {
	if ann := strings.TrimSpace(pvc.Annotations[VolumeSnapshotClassAnnotation]); ann != "" {
		return ann
	}
	return sm.defaultSnapshotClass
}

func (sm *SnapshotManager) deleteVolumeSnapshotBestEffort(namespace, name string) {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := sm.dynamicClient.Resource(volumeSnapshotGVR).Namespace(namespace).Delete(cleanupCtx, name, metav1.DeleteOptions{}); err != nil && !k8serrors.IsNotFound(err) {
		log.Error(err, "failed to clean up VolumeSnapshot", "snapshot", namespace+"/"+name)
	}
}
