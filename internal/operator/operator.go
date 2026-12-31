package operator

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/crypto"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

// Config holds all configuration for running the PBS Plus Kubernetes Operator.
type Config struct {
	ClusterName             string
	ServerURL               string
	OperatorNamespace       string
	WatchNamespace          string
	BootstrapSecret         string
	CertSecret              string
	WorkerImage             string
	PGWorkerImage           string
	MySQLWorkerImage        string
	MariaDBWorkerImage      string
	WorkerRunAsUser         *int64
	WorkerFSGroup           *int64
	WorkerActiveDeadlineSec int64
	RelayAddr               string
	RelayAdvertiseAddr      string
	SnapshotClass           string
	MetricsAddr             string
	EnableLeaderElection    bool
	LeaderElectionNamespace string
	Version                 string

	Clientset     kubernetes.Interface
	DynamicClient dynamic.Interface
}

// Operator runs the PBS Plus cluster-agent Kubernetes controller.
type Operator struct {
	config Config

	ready     atomic.Bool
	connected atomic.Bool
}

func New(cfg Config) *Operator {
	return &Operator{config: cfg}
}

// Run starts the HTTP health/metrics server and runs the controller (optionally with leader election).
func (o *Operator) Run(ctx context.Context) error {
	if strings.TrimSpace(o.config.ClusterName) == "" {
		return errors.New("cluster name is required")
	}
	if o.config.Clientset == nil {
		return errors.New("kubernetes clientset is required")
	}
	if o.config.DynamicClient == nil {
		return errors.New("kubernetes dynamic client is required")
	}
	if o.config.OperatorNamespace == "" {
		o.config.OperatorNamespace = "pbs-plus-operator"
	}
	if o.config.RelayAddr == "" {
		o.config.RelayAddr = ":9443"
	}
	if o.config.RelayAdvertiseAddr == "" {
		o.config.RelayAdvertiseAddr = fmt.Sprintf("pbs-plus-operator.%s.svc:9443", o.config.OperatorNamespace)
	}

	var httpSrv *http.Server
	if o.config.MetricsAddr != "" {
		mux := http.NewServeMux()
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok\n"))
		})
		mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
			if o.ready.Load() && o.connected.Load() {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("ready\n"))
				return
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("not ready\n"))
		})
		mux.Handle("/metrics", promhttp.Handler())

		httpSrv = &http.Server{
			Addr:              o.config.MetricsAddr,
			Handler:           mux,
			ReadHeaderTimeout: 10 * time.Second,
		}
		go func() {
			log.Info("operator HTTP server listening", "addr", o.config.MetricsAddr)
			if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Error(err, "operator HTTP server error")
			}
		}()
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			_ = httpSrv.Shutdown(shutdownCtx)
		}()
	}

	if !o.config.EnableLeaderElection {
		return o.runController(ctx)
	}

	leNamespace := o.config.LeaderElectionNamespace
	if leNamespace == "" {
		leNamespace = o.config.OperatorNamespace
	}
	holderID, err := os.Hostname()
	if err != nil || holderID == "" {
		holderID = "pbs-plus-operator"
	}

	lock := &resourcelock.LeaseLock{
		LeaseMeta: metav1.ObjectMeta{
			Name:      "pbs-plus-operator-leader",
			Namespace: leNamespace,
		},
		Client: o.config.Clientset.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{
			Identity: holderID,
		},
	}

	var runErr error
	leaderelection.RunOrDie(ctx, leaderelection.LeaderElectionConfig{
		Lock:            lock,
		ReleaseOnCancel: true,
		LeaseDuration:   15 * time.Second,
		RenewDeadline:   10 * time.Second,
		RetryPeriod:     2 * time.Second,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(leadCtx context.Context) {
				log.Info("acquired leader election lease", "holder", holderID, "namespace", leNamespace)
				runErr = o.runController(leadCtx)
			},
			OnStoppedLeading: func() {
				log.Info("lost leader election lease", "holder", holderID)
				o.ready.Store(false)
				o.connected.Store(false)
			},
			OnNewLeader: func(identity string) {
				if identity != holderID {
					log.Info("current leader elected", "leader", identity)
				}
			},
		},
	})
	return runErr
}

func (o *Operator) runController(ctx context.Context) error {
	identity := NewIdentityManager(IdentityConfig{
		Clientset:         o.config.Clientset,
		OperatorNamespace: o.config.OperatorNamespace,
		ClusterName:       o.config.ClusterName,
		ServerURL:         o.config.ServerURL,
		BootstrapSecret:   o.config.BootstrapSecret,
		CertSecret:        o.config.CertSecret,
		Version:           o.config.Version,
	})
	defer identity.Close()

	if err := waitUntilIdentityReady(ctx, identity); err != nil {
		return err
	}

	watchNS := o.config.WatchNamespace
	if watchNS == "" {
		watchNS = metav1.NamespaceAll
	}

	snapshotMgr := NewSnapshotManager(o.config.Clientset, o.config.DynamicClient, o.config.SnapshotClass)

	var relay *Relay
	sessions := NewSessionManager(o.config.Clientset, snapshotMgr, func() WorkerPodConfig {
		fp := ""
		if relay != nil {
			fp = relay.CAFingerprint()
		}
		return WorkerPodConfig{
			Image:                 o.config.WorkerImage,
			PGWorkerImage:         o.config.PGWorkerImage,
			MySQLWorkerImage:      o.config.MySQLWorkerImage,
			MariaDBWorkerImage:    o.config.MariaDBWorkerImage,
			RelayAdvertiseAddr:    o.config.RelayAdvertiseAddr,
			RelayCAFingerprint:    fp,
			RunAsUser:             o.config.WorkerRunAsUser,
			FSGroup:               o.config.WorkerFSGroup,
			ActiveDeadlineSeconds: o.config.WorkerActiveDeadlineSec,
		}
	})

	var err error
	relay, err = NewRelay(
		o.config.RelayAddr,
		NewKubeTokenVerifier(o.config.Clientset),
		sessions,
		func(dialCtx context.Context) (net.Conn, error) {
			tlsCfg, err := identity.TLSConfig()
			if err != nil {
				return nil, err
			}
			tlsCfg.NextProtos = []string{"pbsarpc"}
			dialer := &tls.Dialer{
				NetDialer: &net.Dialer{Timeout: 30 * time.Second},
				Config:    tlsCfg,
			}
			return dialer.DialContext(dialCtx, "tcp", identity.ARPCAddress())
		},
	)
	if err != nil {
		return err
	}
	if err := relay.Start(ctx); err != nil {
		return err
	}
	defer func() { _ = relay.Close() }()

	factory := informers.NewSharedInformerFactoryWithOptions(
		o.config.Clientset,
		5*time.Minute,
		informers.WithNamespace(watchNS),
	)
	pvcInformer := factory.Core().V1().PersistentVolumeClaims()
	targets := NewTargetTracker(pvcInformer.Lister(), identity.SyncTargets)
	if _, err := pvcInformer.Informer().AddEventHandler(targets.EventHandler()); err != nil {
		return err
	}

	updateDBStatus := func(statusCtx context.Context, d DatabaseTargetInfo, lastStatus, msg string) {
		var lastTime *time.Time
		if lastStatus == "Succeeded" || lastStatus == "Failed" {
			now := time.Now().UTC()
			lastTime = &now
		}
		if sErr := UpdateDatabaseTargetStatus(statusCtx, o.config.DynamicClient, d, o.config.ClusterName, lastStatus, lastTime, msg); sErr != nil {
			log.Warn("failed updating DatabaseBackupTarget status", "target", d.Key(), "error", sErr.Error())
		}
	}
	sessions.ConfigureDatabase(targets.GetDatabaseTarget, func(statusCtx context.Context, d DatabaseTargetInfo, status, msg string) {
		updateDBStatus(statusCtx, d, status, msg)
	})
	sessions.ConfigureDatabaseRestore(func(statusCtx context.Context, d DatabaseTargetInfo, status, msg string) {
		var lastTime *time.Time
		if status == "Succeeded" || status == "Failed" {
			now := time.Now().UTC()
			lastTime = &now
		}
		if sErr := UpdateDatabaseTargetRestoreStatus(statusCtx, o.config.DynamicClient, d, o.config.ClusterName, status, lastTime, msg); sErr != nil {
			log.Warn("failed updating DatabaseBackupTarget restore status", "target", d.Key(), "error", sErr.Error())
		}
	})

	synced := []cache.InformerSynced{pvcInformer.Informer().HasSynced}
	dbInstalled := o.crdInstalled(DatabaseBackupTargetGVR)
	rrInstalled := o.crdInstalled(RestoreRequestGVR)

	var dynFactory dynamicinformer.DynamicSharedInformerFactory
	if (dbInstalled || rrInstalled) && o.config.DynamicClient != nil {
		dynFactory = dynamicinformer.NewFilteredDynamicSharedInformerFactory(o.config.DynamicClient, 5*time.Minute, watchNS, nil)
	}

	if dbInstalled && dynFactory != nil {
		dbInformer := dynFactory.ForResource(DatabaseBackupTargetGVR)
		targets.ConfigureDatabaseTargets(dbInformer.Lister(), func(statusCtx context.Context, d DatabaseTargetInfo) {
			updateDBStatus(statusCtx, d, "", "")
		})
		if _, err := dbInformer.Informer().AddEventHandler(targets.DatabaseTargetEventHandler()); err != nil {
			return err
		}
		synced = append(synced, dbInformer.Informer().HasSynced)
	} else {
		log.Info("DatabaseBackupTarget CRD not installed, watching PVCs only")
	}

	var restoreReqCtrl *RestoreRequestController
	if rrInstalled && dynFactory != nil {
		rrInformer := dynFactory.ForResource(RestoreRequestGVR)
		restoreReqCtrl = NewRestoreRequestController(
			rrInformer.Lister(),
			o.config.DynamicClient,
			targets,
			identity,
			o.connected.Load,
		)
		if _, err := rrInformer.Informer().AddEventHandler(restoreReqCtrl.EventHandler()); err != nil {
			return err
		}
		synced = append(synced, rrInformer.Informer().HasSynced)
	} else {
		log.Info("RestoreRequest CRD not installed, GitOps restores disabled")
	}

	factory.Start(ctx.Done())
	if dynFactory != nil {
		dynFactory.Start(ctx.Done())
	}
	log.Info("waiting for informer caches to sync")
	if !cache.WaitForCacheSync(ctx.Done(), synced...) {
		return ctx.Err()
	}

	// Clean up any resources orphaned by a prior operator crash before accepting new backups.
	sessions.SweepOrphans(ctx, watchNS, 0)

	o.ready.Store(true)
	log.Info("operator controller started", "cluster", o.config.ClusterName, "watchNamespace", watchNS)

	var wg sync.WaitGroup
	wg.Go(func() {
		targets.Run(ctx, 2)
	})
	if restoreReqCtrl != nil {
		wg.Go(func() {
			restoreReqCtrl.Run(ctx, 4)
		})
	}
	wg.Go(func() {
		o.renewalLoop(ctx, identity, targets)
	})
	wg.Go(func() {
		o.orphanSweepLoop(ctx, sessions, watchNS)
	})
	wg.Go(func() {
		o.arpcLoop(ctx, identity, targets, sessions)
	})

	<-ctx.Done()
	log.Info("operator shutting down")
	o.ready.Store(false)
	o.connected.Store(false)

	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	sessions.CleanupAll(cleanupCtx)
	cancel()

	wg.Wait()
	return nil
}

func waitUntilIdentityReady(ctx context.Context, identity *IdentityManager) error {
	backoff := 2 * time.Second
	const maxBackoff = 30 * time.Second
	for {
		err := identity.EnsureReady(ctx)
		if err == nil {
			return nil
		}
		log.Error(err, "operator identity bootstrap/load failed, retrying", "retryIn", backoff.String())
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
			backoff = min(backoff*2, maxBackoff)
		}
	}
}

func (o *Operator) renewalLoop(ctx context.Context, identity *IdentityManager, targets *TargetTracker) {
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := identity.RenewIfNeeded(ctx, targets.ListDrives()); err != nil {
				log.Error(err, "operator certificate renewal failed")
			}
		}
	}
}

func (o *Operator) orphanSweepLoop(ctx context.Context, sessions *SessionManager, watchNS string) {
	ticker := time.NewTicker(10 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sessions.SweepOrphans(ctx, watchNS, 5*time.Minute)
		}
	}
}

func (o *Operator) arpcLoop(ctx context.Context, identity *IdentityManager, targets *TargetTracker, sessions *SessionManager) {
	base := 500 * time.Millisecond
	maxWait := 30 * time.Second
	backoff := base

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		tlsCfg, err := identity.TLSConfig()
		if err != nil {
			if bErr := identity.EnsureReady(ctx); bErr != nil {
				log.Error(bErr, "operator identity unavailable")
				if !sleepContext(ctx, backoff) {
					return
				}
				backoff = min(backoff*2, maxWait)
				continue
			}
			continue
		}

		headers := http.Header{}
		headers.Add("X-PBS-Agent", identity.ClusterName())
		headers.Add("X-PBS-Plus-Version", identity.Version())

		address := identity.ARPCAddress()
		var sess arpc.Session
		var connErr error
		transport := "QUIC"

		sess, connErr = arpc.DialQuic(ctx, address, tlsCfg, headers)
		if connErr != nil && !isCertOrAuthError(connErr) {
			var tcpPipe *arpc.StreamPipe
			tcpPipe, connErr = arpc.ConnectToServer(ctx, address, headers, tlsCfg)
			if connErr == nil {
				sess = tcpPipe
				transport = "TCP/mTLS"
			}
		}

		if connErr != nil {
			o.connected.Store(false)
			if isCertOrAuthError(connErr) {
				log.Error(connErr, "certificate error connecting to PBS Plus, re-bootstrapping")
				if rErr := identity.ClearAndRebootstrap(ctx); rErr != nil {
					log.Error(rErr, "re-bootstrap failed")
				}
			} else {
				log.Warn("PBS Plus aRPC connection unavailable, retrying", "addr", address, "error", connErr.Error())
			}

			jittered := time.Duration(float64(backoff) * (0.8 + 0.4*crypto.RandomFloat64()))
			if !sleepContext(ctx, min(jittered, maxWait)) {
				return
			}
			backoff = min(backoff*2, maxWait)
			continue
		}

		backoff = base
		sess.SetHeaders(headers)
		sess.SetRouter(buildOperatorRouter(ctx, identity, targets, sessions))
		o.connected.Store(true)
		log.Info("connected to PBS Plus server", "transport", transport, "addr", address, "cluster", identity.ClusterName())

		// Push current annotated PVC list on every fresh connection.
		go func() {
			if drives := targets.ListDrives(); len(drives) > 0 {
				syncCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
				defer cancel()
				if err := identity.SyncTargets(syncCtx, drives); err != nil {
					log.Error(err, "initial target sync failed")
				}
			}
		}()

		serveDone := make(chan struct{})
		go func() {
			select {
			case <-ctx.Done():
				sess.Close()
			case <-serveDone:
			}
		}()

		serveErr := sess.Serve()
		close(serveDone)
		sess.Close()
		o.connected.Store(false)

		if ctx.Err() != nil {
			return
		}
		if serveErr != nil {
			if isCertOrAuthError(serveErr) {
				log.Error(serveErr, "certificate error during aRPC session, re-bootstrapping")
				if rErr := identity.ClearAndRebootstrap(ctx); rErr != nil {
					log.Error(rErr, "re-bootstrap failed")
				}
			} else {
				log.Warn("PBS Plus aRPC session closed, reconnecting", "error", serveErr.Error())
			}
		}
		if !sleepContext(ctx, time.Second) {
			return
		}
	}
}

func buildOperatorRouter(
	opCtx context.Context,
	identity *IdentityManager,
	targets *TargetTracker,
	sessions *SessionManager,
) arpc.Router {
	router := arpc.NewRouter()

	router.Handle("ping", func(_ *arpc.Request) (arpc.Response, error) {
		b, err := cbor.Marshal(map[string]string{
			"version":  identity.Version(),
			"hostname": identity.ClusterName(),
		})
		if err != nil {
			return arpc.Response{}, err
		}
		return arpc.Response{Status: 200, Data: b}, nil
	})

	router.Handle("target_status", func(req *arpc.Request) (arpc.Response, error) {
		var statusReq fswire.TargetStatusReq
		if err := cbor.Unmarshal(req.Payload, &statusReq); err != nil {
			return arpc.Response{}, arpc.WrapError(err)
		}
		st := targets.CheckStatus(statusReq.Drive)
		if statusReq.Restore {
			st = targets.CheckRestoreStatus(statusReq.Drive)
		}
		if st.Reachable == nil || !*st.Reachable {
			return arpc.Response{}, arpc.WrapError(errors.New(st.Message))
		}
		return arpc.Response{
			Status:  200,
			Message: fmt.Sprintf("reachable|%s", identity.Version()),
		}, nil
	})

	router.Handle("target_status_batch", func(req *arpc.Request) (arpc.Response, error) {
		var batchReq fswire.TargetStatusBatchReq
		if err := cbor.Unmarshal(req.Payload, &batchReq); err != nil {
			return arpc.Response{}, arpc.WrapError(err)
		}
		results := make(map[string]fswire.TargetDriveStatus, len(batchReq.Drives))
		for _, d := range batchReq.Drives {
			results[d.Drive] = targets.CheckStatus(d.Drive)
		}
		data, err := cbor.Marshal(fswire.TargetStatusBatchResp{
			Version: identity.Version(),
			Drives:  results,
		})
		if err != nil {
			return arpc.Response{}, arpc.WrapError(err)
		}
		return arpc.Response{Status: 200, Data: data}, nil
	})

	router.Handle("backup", func(req *arpc.Request) (arpc.Response, error) {
		var backupReq fswire.BackupReq
		if err := cbor.Unmarshal(req.Payload, &backupReq); err != nil {
			return arpc.Response{}, arpc.WrapError(err)
		}
		timeout := 4*time.Minute + 45*time.Second
		if strings.HasPrefix(backupReq.Drive, "db/") {
			timeout = time.Duration(defaultDBTimeoutSeconds) * time.Second
			if dbTarget, ok := targets.GetDatabaseTarget(backupReq.Drive); ok && dbTarget.TimeoutSeconds > 0 {
				timeout = time.Duration(dbTarget.TimeoutSeconds) * time.Second
			}
		}
		callCtx, cancel := context.WithTimeout(opCtx, timeout)
		defer cancel()
		mode, err := sessions.StartBackup(callCtx, backupReq)
		if err != nil {
			log.Error(err, "failed starting backup session", "backupID", backupReq.BackupID, "drive", backupReq.Drive)
			return arpc.Response{}, arpc.WrapError(err)
		}
		return arpc.Response{Status: 200, Message: mode}, nil
	})

	router.Handle("cleanup", func(req *arpc.Request) (arpc.Response, error) {
		var cleanupReq fswire.BackupReq
		if err := cbor.Unmarshal(req.Payload, &cleanupReq); err != nil {
			return arpc.Response{}, arpc.WrapError(err)
		}
		cleanCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := sessions.CleanupBackup(cleanCtx, cleanupReq.BackupID); err != nil {
			log.Error(err, "failed cleaning up PVC backup session", "backupID", cleanupReq.BackupID)
			return arpc.Response{}, arpc.WrapError(err)
		}
		return arpc.Response{Status: 200, Message: "success"}, nil
	})

	router.Handle("restore", func(req *arpc.Request) (arpc.Response, error) {
		var restoreReq fswire.RestoreReq
		if err := cbor.Unmarshal(req.Payload, &restoreReq); err != nil {
			return arpc.Response{}, arpc.WrapError(err)
		}
		timeout := 4*time.Minute + 45*time.Second
		drive, _ := deriveRestoreDriveAndSubpath(restoreReq.Drive, restoreReq.Subpath, restoreReq.DestPath)
		if strings.HasPrefix(drive, "db/") {
			timeout = time.Duration(defaultDBTimeoutSeconds) * time.Second
			if dbTarget, ok := targets.GetDatabaseTarget(drive); ok && dbTarget.RestoreTimeoutSeconds > 0 {
				timeout = time.Duration(dbTarget.RestoreTimeoutSeconds) * time.Second
			}
		}
		callCtx, cancel := context.WithTimeout(opCtx, timeout)
		defer cancel()
		if err := sessions.StartRestore(callCtx, restoreReq); err != nil {
			log.Error(err, "failed starting restore session", "restoreID", restoreReq.RestoreID, "drive", drive)
			return arpc.Response{}, arpc.WrapError(err)
		}
		return arpc.Response{Status: 200, Message: "success"}, nil
	})

	router.Handle("cleanup_restore", func(req *arpc.Request) (arpc.Response, error) {
		var closeReq fswire.RestoreCloseReq
		if err := cbor.Unmarshal(req.Payload, &closeReq); err != nil {
			return arpc.Response{}, arpc.WrapError(err)
		}
		reason := strings.TrimSpace(closeReq.Error)
		if reason == "" && closeReq.Failed {
			reason = "restore failed"
		}
		cleanCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := sessions.CleanupRestoreWithReason(cleanCtx, closeReq.RestoreID, reason); err != nil {
			log.Error(err, "failed cleaning up restore session", "restoreID", closeReq.RestoreID)
			return arpc.Response{}, arpc.WrapError(err)
		}
		return arpc.Response{Status: 200, Message: "success"}, nil
	})

	router.Handle("filetree", func(_ *arpc.Request) (arpc.Response, error) {
		return arpc.Response{}, arpc.WrapError(errors.New("filetree browsing is not supported for on-demand kubernetes PVC targets"))
	})

	return router
}

func (o *Operator) crdInstalled(gvr schema.GroupVersionResource) bool {
	resList, err := o.config.Clientset.Discovery().ServerResourcesForGroupVersion(gvr.GroupVersion().String())
	if err != nil || resList == nil {
		return false
	}
	for _, r := range resList.APIResources {
		if r.Name == gvr.Resource {
			return true
		}
	}
	return false
}

func isCertOrAuthError(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "x509:") ||
		strings.Contains(msg, "tls:") ||
		strings.Contains(msg, "certificate")
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
