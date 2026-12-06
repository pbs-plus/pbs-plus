package operator

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/log"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
)

const (
	RestorePhaseRunning   = "Running"
	RestorePhaseSucceeded = "Succeeded"
	RestorePhaseFailed    = "Failed"
)

// RestoreRequestGVR identifies the pbs-plus.io/v1alpha1 RestoreRequest CRD.
var RestoreRequestGVR = schema.GroupVersionResource{
	Group:    "pbs-plus.io",
	Version:  "v1alpha1",
	Resource: "restorerequests",
}

// RestoreRequestInfo holds the parsed spec and status snapshot of a RestoreRequest CR.
type RestoreRequestInfo struct {
	Namespace             string
	Name                  string
	UID                   string
	Generation            int64
	CreationTimestamp     time.Time
	TargetKind            string
	TargetName            string
	Store                 string
	PBSNamespace          string
	BackupJob             string
	Snapshot              string
	SourceTargetName      string
	SourceTargetNamespace string
	SrcPath               string
	DestSubpath           string
	PVCMode               int
	SourceDatabase        string
	DestinationDatabase   string
	ReplaceExisting       bool
	StatusPhase           string
	RestoreJobID          string
	StatusSnapshot        string
	StatusUPID            string
	StatusStartTime       string
	ValidationErr         string
}

// DestTargetKey returns the PBS Plus drive key corresponding to spec.targetRef.
func (r RestoreRequestInfo) DestTargetKey() string {
	if r.TargetKind == "DatabaseBackupTarget" {
		return "db/" + r.Namespace + "/" + r.TargetName
	}
	return r.Namespace + "/" + r.TargetName
}

// ParseRestoreRequest parses and validates an unstructured RestoreRequest CR.
func ParseRestoreRequest(obj *unstructured.Unstructured) RestoreRequestInfo {
	info := RestoreRequestInfo{
		Namespace:         obj.GetNamespace(),
		Name:              obj.GetName(),
		UID:               string(obj.GetUID()),
		Generation:        obj.GetGeneration(),
		CreationTimestamp: obj.GetCreationTimestamp().Time,
	}

	var errs []string
	spec, _, _ := unstructured.NestedMap(obj.Object, "spec")

	info.TargetKind = strings.TrimSpace(nestedStr(spec, "targetRef", "kind"))
	switch info.TargetKind {
	case "PersistentVolumeClaim", "DatabaseBackupTarget":
	default:
		errs = append(errs, fmt.Sprintf("spec.targetRef.kind %q must be PersistentVolumeClaim or DatabaseBackupTarget", info.TargetKind))
	}
	info.TargetName = strings.TrimSpace(nestedStr(spec, "targetRef", "name"))
	if info.TargetName == "" {
		errs = append(errs, "spec.targetRef.name is required")
	}

	info.Store = strings.TrimSpace(nestedStr(spec, "source", "store"))
	if info.Store == "" {
		errs = append(errs, "spec.source.store is required")
	}
	info.PBSNamespace = strings.TrimSpace(nestedStr(spec, "source", "namespace"))
	info.BackupJob = strings.TrimSpace(nestedStr(spec, "source", "backupJob"))
	info.Snapshot = strings.TrimSpace(nestedStr(spec, "source", "snapshot"))
	if info.Snapshot == "" {
		info.Snapshot = "latest"
	}
	info.SourceTargetName = strings.TrimSpace(nestedStr(spec, "source", "sourceTargetRef", "name"))
	info.SourceTargetNamespace = strings.TrimSpace(nestedStr(spec, "source", "sourceTargetRef", "namespace"))
	info.SrcPath = strings.TrimSpace(nestedStr(spec, "source", "path"))
	if info.SrcPath == "" {
		info.SrcPath = "/"
	}

	info.DestSubpath = strings.TrimSpace(nestedStr(spec, "pvc", "destSubpath"))
	modeStr := strings.TrimSpace(nestedStr(spec, "pvc", "mode"))
	switch strings.ToLower(modeStr) {
	case "", "normal":
		info.PVCMode = 0
	case "zip", "zipped":
		info.PVCMode = 1
	case "noattr", "no-attr", "no_attr":
		info.PVCMode = 2
	default:
		errs = append(errs, fmt.Sprintf("spec.pvc.mode %q must be normal, zip, or noAttr", modeStr))
	}

	info.SourceDatabase = strings.TrimSpace(nestedStr(spec, "database", "sourceDatabase"))
	info.DestinationDatabase = strings.TrimSpace(nestedStr(spec, "database", "destinationDatabase"))
	if rep, found, err := unstructured.NestedBool(spec, "database", "replaceExisting"); err != nil {
		errs = append(errs, fmt.Sprintf("invalid spec.database.replaceExisting: %v", err))
	} else if found {
		info.ReplaceExisting = rep
	}

	status, _, _ := unstructured.NestedMap(obj.Object, "status")
	info.StatusPhase = strings.TrimSpace(nestedStr(status, "phase"))
	info.RestoreJobID = strings.TrimSpace(nestedStr(status, "restoreJobID"))
	info.StatusSnapshot = strings.TrimSpace(nestedStr(status, "snapshot"))
	info.StatusUPID = strings.TrimSpace(nestedStr(status, "upid"))
	info.StatusStartTime = strings.TrimSpace(nestedStr(status, "startTime"))

	if len(errs) > 0 {
		info.ValidationErr = strings.Join(errs, "; ")
	}
	return info
}

// RestoreRequestClient is the subset of IdentityManager used by RestoreRequestController.
type RestoreRequestClient interface {
	ClusterName() string
	TriggerAgentRestore(ctx context.Context, req AgentRestoreRequest) (AgentRestoreResponse, error)
	GetAgentRestoreStatus(ctx context.Context, restoreID string) (AgentRestoreResponse, error)
	DeleteAgentRestore(ctx context.Context, restoreID string) error
}

// RestoreRequestController reconciles GitOps RestoreRequest CRs as strictly one-shot restore operations.
type RestoreRequestController struct {
	lister          cache.GenericLister
	dynamicClient   dynamic.Interface
	targets         *TargetTracker
	client          RestoreRequestClient
	isConnected     func() bool
	queue           workqueue.TypedRateLimitingInterface[string]
	pollInterval    time.Duration
	maxPollDuration time.Duration
	stopOnce        sync.Once
}

// NewRestoreRequestController constructs a controller for RestoreRequest custom resources.
func NewRestoreRequestController(
	lister cache.GenericLister,
	dynamicClient dynamic.Interface,
	targets *TargetTracker,
	client RestoreRequestClient,
	isConnected func() bool,
) *RestoreRequestController {
	return &RestoreRequestController{
		lister:          lister,
		dynamicClient:   dynamicClient,
		targets:         targets,
		client:          client,
		isConnected:     isConnected,
		queue:           workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]()),
		pollInterval:    3 * time.Second,
		maxPollDuration: 12 * time.Hour,
	}
}

// EventHandler returns informer callbacks for RestoreRequest CRs.
func (c *RestoreRequestController) EventHandler() cache.ResourceEventHandler {
	return cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) { c.enqueueObj(obj) },
		UpdateFunc: func(_, newObj any) {
			u, ok := newObj.(*unstructured.Unstructured)
			if !ok {
				return
			}
			phase, _, _ := unstructured.NestedString(u.Object, "status", "phase")
			if phase == RestorePhaseSucceeded || phase == RestorePhaseFailed {
				return
			}
			c.enqueueObj(u)
		},
	}
}

func (c *RestoreRequestController) enqueueObj(obj any) {
	if tomb, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tomb.Obj
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return
	}
	phase, _, _ := unstructured.NestedString(u.Object, "status", "phase")
	if phase == RestorePhaseSucceeded || phase == RestorePhaseFailed {
		return
	}
	key := u.GetNamespace() + "/" + u.GetName()
	c.queue.Add(key)
}

// Run processes RestoreRequest events until ctx is canceled and waits for workers to exit.
func (c *RestoreRequestController) Run(ctx context.Context, workers int) {
	if workers <= 0 {
		workers = 1
	}
	defer c.stopOnce.Do(c.queue.ShutDown)

	go func() {
		<-ctx.Done()
		c.stopOnce.Do(c.queue.ShutDown)
	}()

	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for c.processNextWorkItem(ctx) {
			}
		})
	}
	wg.Wait()
}

func (c *RestoreRequestController) processNextWorkItem(ctx context.Context) bool {
	key, shutdown := c.queue.Get()
	if shutdown {
		return false
	}
	defer c.queue.Done(key)

	if err := c.reconcile(ctx, key); err != nil {
		log.Warn("retrying RestoreRequest reconciliation", "key", key, "error", err.Error())
		c.queue.AddRateLimited(key)
		return true
	}
	c.queue.Forget(key)
	return true
}

func (c *RestoreRequestController) reconcile(ctx context.Context, key string) error {
	ns, name, ok := strings.Cut(key, "/")
	if !ok || ns == "" || name == "" {
		return nil
	}

	rawObj, err := c.lister.ByNamespace(ns).Get(name)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	u, ok := rawObj.(*unstructured.Unstructured)
	if !ok {
		return nil
	}

	info := ParseRestoreRequest(u)
	// Strictly one-shot: never re-run completed or failed RestoreRequests.
	if info.StatusPhase == RestorePhaseSucceeded || info.StatusPhase == RestorePhaseFailed {
		return nil
	}

	// Resume polling if operator restarted while restore was Running.
	if info.StatusPhase == RestorePhaseRunning && info.RestoreJobID != "" {
		return c.pollUntilDone(ctx, info, info.RestoreJobID, info.StatusSnapshot, info.StatusUPID, info.StatusStartTime)
	}

	if info.ValidationErr != "" {
		return c.updateStatus(ctx, info, restoreStatusUpdate{
			phase:   RestorePhaseFailed,
			message: info.ValidationErr,
			done:    true,
		})
	}

	if c.isConnected != nil && !c.isConnected() {
		c.queue.AddAfter(key, 2*time.Second)
		return nil
	}

	destKey := info.DestTargetKey()
	status := c.targets.CheckRestoreStatus(destKey)
	if status.Reachable == nil || !*status.Reachable {
		if !info.CreationTimestamp.IsZero() && time.Since(info.CreationTimestamp) < 15*time.Second {
			c.queue.AddAfter(key, 2*time.Second)
			return nil
		}
		return c.updateStatus(ctx, info, restoreStatusUpdate{
			phase:   RestorePhaseFailed,
			message: status.Message,
			done:    true,
		})
	}

	clusterName := c.client.ClusterName()
	destTargetName := clusterName + " - " + destKey
	isDB := info.TargetKind == "DatabaseBackupTarget"
	allowedSources := c.targets.AllowedSourceTargetsForNamespace(clusterName, info.Namespace, isDB)

	sourceTargetName := ""
	if info.SourceTargetName != "" {
		srcNS := info.SourceTargetNamespace
		if srcNS == "" {
			srcNS = info.Namespace
		}
		srcKey := srcNS + "/" + info.SourceTargetName
		if isDB {
			srcKey = "db/" + srcKey
		}
		sourceTargetName = clusterName + " - " + srcKey
		if !slices.Contains(allowedSources, sourceTargetName) {
			return c.updateStatus(ctx, info, restoreStatusUpdate{
				phase:   RestorePhaseFailed,
				message: fmt.Sprintf("cross-namespace restore from %s to namespace %s is not permitted", sourceTargetName, info.Namespace),
				done:    true,
			})
		}
	} else if !slices.Contains(allowedSources, destTargetName) {
		allowedSources = append(allowedSources, destTargetName)
	}

	jobID := restoreRequestJobID(info.UID, info.Namespace+"/"+info.Name)
	startTime := time.Now().UTC().Format(time.RFC3339)

	// Persist Running state before calling the server so operator restarts never re-trigger.
	if err := c.updateStatus(ctx, info, restoreStatusUpdate{
		phase:     RestorePhaseRunning,
		jobID:     jobID,
		startTime: startTime,
		message:   "submitting restore job to PBS Plus",
	}); err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		return err
	}

	req := AgentRestoreRequest{
		ID:                   jobID,
		Store:                info.Store,
		Namespace:            info.PBSNamespace,
		DestTarget:           destTargetName,
		SourceTarget:         sourceTargetName,
		BackupJob:            info.BackupJob,
		Snapshot:             info.Snapshot,
		AllowedSourceTargets: allowedSources,
		SrcPath:              info.SrcPath,
		DestSubpath:          info.DestSubpath,
		Mode:                 info.PVCMode,
		SourceDatabase:       info.SourceDatabase,
		DestinationDatabase:  info.DestinationDatabase,
		ReplaceExisting:      info.ReplaceExisting,
		Comment:              fmt.Sprintf("gitops RestoreRequest %s/%s", info.Namespace, info.Name),
	}

	resp, err := c.client.TriggerAgentRestore(ctx, req)
	if err != nil {
		// If the target hasn't completed initial sync on PBS Plus yet, trigger sync once and retry briefly.
		if strings.Contains(err.Error(), "status 404") || strings.Contains(strings.ToLower(err.Error()), "not found") {
			if c.targets != nil {
				c.targets.syncNow(ctx)
				resp, err = c.client.TriggerAgentRestore(ctx, req)
			}
		}
	}
	if err != nil {
		return c.updateStatus(ctx, info, restoreStatusUpdate{
			phase:     RestorePhaseFailed,
			jobID:     jobID,
			startTime: startTime,
			message:   err.Error(),
			done:      true,
		})
	}

	if resp.ID != "" {
		jobID = resp.ID
	}
	if err := c.updateStatus(ctx, info, restoreStatusUpdate{
		phase:     RestorePhaseRunning,
		jobID:     jobID,
		snapshot:  resp.Snapshot,
		upid:      resp.UPID,
		startTime: startTime,
		message:   "restore running on PBS Plus",
	}); err != nil {
		return err
	}

	return c.pollUntilDone(ctx, info, jobID, resp.Snapshot, resp.UPID, startTime)
}

func (c *RestoreRequestController) pollUntilDone(ctx context.Context, info RestoreRequestInfo, jobID, snap, upid, startTime string) error {
	pollInterval := c.pollInterval
	if pollInterval <= 0 {
		pollInterval = 3 * time.Second
	}
	maxDur := c.maxPollDuration
	if maxDur <= 0 {
		maxDur = 12 * time.Hour
	}
	deadline := time.Now().Add(maxDur)
	if startTime != "" {
		if parsed, err := time.Parse(time.RFC3339, startTime); err == nil {
			deadline = parsed.Add(maxDur)
		}
	}

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		if c.lister != nil && info.Namespace != "" && info.Name != "" {
			if _, getErr := c.lister.ByNamespace(info.Namespace).Get(info.Name); k8serrors.IsNotFound(getErr) {
				return nil
			}
		}

		resp, err := c.client.GetAgentRestoreStatus(ctx, jobID)
		if err != nil {
			errLower := strings.ToLower(err.Error())
			if strings.Contains(err.Error(), "status 404") || strings.Contains(errLower, "restore job not found") {
				return c.updateStatus(ctx, info, restoreStatusUpdate{
					phase:     RestorePhaseFailed,
					jobID:     jobID,
					snapshot:  snap,
					upid:      upid,
					startTime: startTime,
					message:   fmt.Sprintf("restore job %s not found on PBS Plus: %s", jobID, err.Error()),
					done:      true,
				})
			}
			if time.Now().After(deadline) {
				return c.updateStatus(ctx, info, restoreStatusUpdate{
					phase:     RestorePhaseFailed,
					jobID:     jobID,
					snapshot:  snap,
					upid:      upid,
					startTime: startTime,
					message:   "timed out polling restore job on PBS Plus: " + err.Error(),
					done:      true,
				})
			}
		} else {
			if resp.Snapshot != "" {
				snap = resp.Snapshot
			}
			if resp.UPID != "" {
				upid = resp.UPID
			}
			running := resp.JobStatus == "running" ||
				resp.State == "" ||
				resp.State == "unknown" ||
				strings.HasPrefix(resp.State, "QUEUED:") ||
				strings.HasPrefix(resp.State, "RUNNING:")
			if !running {
				phase := RestorePhaseFailed
				msg := fmt.Sprintf("restore finished with state: %s", resp.State)
				if resp.State == "OK" {
					phase = RestorePhaseSucceeded
					msg = "restore completed successfully"
				}
				if err := c.updateStatus(ctx, info, restoreStatusUpdate{
					phase:     phase,
					jobID:     jobID,
					snapshot:  snap,
					upid:      upid,
					startTime: startTime,
					message:   msg,
					done:      true,
				}); err != nil {
					return err
				}
				c.cleanupAgentRestore(ctx, jobID)
				return nil
			}
			if time.Now().After(deadline) {
				return c.updateStatus(ctx, info, restoreStatusUpdate{
					phase:     RestorePhaseFailed,
					jobID:     jobID,
					snapshot:  snap,
					upid:      upid,
					startTime: startTime,
					message:   "timed out waiting for restore job to finish",
					done:      true,
				})
			}
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (c *RestoreRequestController) cleanupAgentRestore(ctx context.Context, jobID string) {
	if c.client == nil || jobID == "" {
		return
	}
	baseCtx := ctx
	if baseCtx.Err() != nil {
		baseCtx = context.Background()
	}
	delCtx, cancel := context.WithTimeout(baseCtx, 15*time.Second)
	defer cancel()
	if err := c.client.DeleteAgentRestore(delCtx, jobID); err != nil {
		log.Warn("failed cleaning up finished GitOps restore job on PBS Plus", "restoreID", jobID, "error", err.Error())
	}
}

type restoreStatusUpdate struct {
	phase     string
	jobID     string
	snapshot  string
	upid      string
	startTime string
	message   string
	done      bool
}

func (c *RestoreRequestController) updateStatus(ctx context.Context, info RestoreRequestInfo, upd restoreStatusUpdate) error {
	if c.dynamicClient == nil || info.Namespace == "" || info.Name == "" {
		return nil
	}

	nowStr := time.Now().UTC().Format(time.RFC3339)
	condStatus := "False"
	reason := upd.phase
	switch upd.phase {
	case RestorePhaseSucceeded:
		condStatus = "True"
		reason = "RestoreSucceeded"
	case RestorePhaseFailed:
		condStatus = "False"
		reason = "RestoreFailed"
	case RestorePhaseRunning:
		reason = "RestoreRunning"
	}

	for range 3 {
		cur, err := c.dynamicClient.Resource(RestoreRequestGVR).Namespace(info.Namespace).Get(ctx, info.Name, metav1.GetOptions{})
		if err != nil {
			if k8serrors.IsNotFound(err) {
				return nil
			}
			return err
		}

		statusMap, _, _ := unstructured.NestedMap(cur.Object, "status")
		if statusMap == nil {
			statusMap = map[string]any{}
		}
		statusMap["observedGeneration"] = cur.GetGeneration()
		statusMap["phase"] = upd.phase
		if upd.jobID != "" {
			statusMap["restoreJobID"] = upd.jobID
		}
		if upd.snapshot != "" {
			statusMap["snapshot"] = upd.snapshot
		}
		if upd.upid != "" {
			statusMap["upid"] = upd.upid
		}
		if upd.message != "" {
			statusMap["message"] = upd.message
		}
		if upd.startTime != "" {
			statusMap["startTime"] = upd.startTime
		}
		if upd.done {
			statusMap["completionTime"] = nowStr
		}

		conds, _, _ := unstructured.NestedSlice(statusMap, "conditions")
		conds = upsertReadyCondition(conds, condStatus, reason, upd.message, nowStr)
		statusMap["conditions"] = conds
		cur.Object["status"] = statusMap

		_, err = c.dynamicClient.Resource(RestoreRequestGVR).Namespace(info.Namespace).UpdateStatus(ctx, cur, metav1.UpdateOptions{})
		if err == nil {
			return nil
		}
		if !k8serrors.IsConflict(err) {
			return err
		}
	}
	return nil
}

func restoreRequestJobID(uid, fallback string) string {
	seed := uid
	if seed == "" {
		seed = fallback
	}
	sum := sha256.Sum256([]byte(seed))
	return "k8s-rr-" + hex.EncodeToString(sum[:6])
}
