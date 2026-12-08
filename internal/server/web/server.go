//go:build linux

package web

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	stdlog "log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"syscall"
	"time"

	"net/http/pprof"

	"github.com/fxamacker/cbor/v2"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/pbsapi"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/reload"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/agentdist"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/backupapi"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/exclusionapi"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/metricsapi"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/mountapi"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/mtfapi"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/notificationapi"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/restoreapi"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/s3repoapi"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/scriptapi"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/targetapi"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/tokenapi"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/v1api"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/verificationapi"
	"github.com/quic-go/quic-go"
)

type Server struct {
	APIServer   *http.Server
	AgentServer *http.Server
	ARPCRouter  arpc.Router
	Store       *application.Runtime
	Version     string

	apiLn     *net.TCPListener
	agentLn   *net.TCPListener
	arpcTCPLn *net.TCPListener

	arpcAcceptCtx    context.Context
	arpcAcceptCancel context.CancelFunc
	arpcConnWg       sync.WaitGroup

	arpcQuicMu        sync.Mutex
	arpcQuicConn      net.PacketConn
	arpcQuicTransport *quic.Transport
	arpcQuicListener  *quic.Listener
	arpcQuicCancel    context.CancelFunc
	arpcQuicWg        sync.WaitGroup

	shutdownCh   chan struct{}
	shutdownOnce sync.Once
	wg           sync.WaitGroup
}

func adoptOrListenTCP(inherited *reload.Inherited, name, addr string) (*net.TCPListener, error) {
	if inherited != nil {
		if ln := inherited.TakeTCP(name); ln != nil {
			return ln, nil
		}
	}
	return arpc.ListenRaw(addr)
}

func adoptOrListenUDP(inherited *reload.Inherited, name, addr string) (net.PacketConn, error) {
	if inherited != nil {
		if pc := inherited.TakePacketConn(name); pc != nil {
			return pc, nil
		}
	}
	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, fmt.Errorf("resolve quic address %q: %w", addr, err)
	}
	conn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return nil, fmt.Errorf("QUIC listen on %s: %w", addr, err)
	}
	return conn, nil
}

func NewServer(app *application.Runtime, version string, inherited *reload.Inherited) (*Server, error) {
	apiLogger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	apiMux := http.NewServeMux()
	agentMux := http.NewServeMux()

	apiMux.HandleFunc("/api2/json/d2d/backup", ServerOnly(app, backupapi.D2DBackupHandler(app)))
	apiMux.HandleFunc("/api2/json/d2d/restore", ServerOnly(app, restoreapi.D2DRestoreHandler(app)))
	apiMux.HandleFunc("/api2/json/d2d/restore/snapshots", ServerOnly(app, restoreapi.D2DRestoreSnapshotsHandler(app, pbsapi.NewLocal())))
	apiMux.HandleFunc("/api2/json/d2d/target", ServerOnly(app, targetapi.D2DTargetHandler(app)))
	apiMux.HandleFunc("/api2/json/d2d/target/tree", ServerOnly(app, backupapi.D2DTargetTreeHandler(app)))
	apiMux.HandleFunc("/api2/json/d2d/database-clients", ServerOnly(app, targetapi.D2DDatabaseClientsHandler()))
	apiMux.HandleFunc("/api2/json/d2d/script", ServerOnly(app, scriptapi.D2DScriptHandler(app)))
	apiMux.HandleFunc("/api2/json/d2d/token", ServerOnly(app, tokenapi.D2DTokenHandler(app)))
	apiMux.HandleFunc("/api2/json/d2d/filetree/{target}", ServerOnly(app, mountapi.D2DFileTree(app)))
	apiMux.HandleFunc("/api2/json/d2d/exclusion", AgentOrServer(app, exclusionapi.D2DExclusionHandler(app)))

	apiMux.HandleFunc("/api2/extjs/d2d/backup", ServerOnly(app, backupapi.ExtJsBackupRunHandler(app)))
	apiMux.HandleFunc("/api2/extjs/d2d/backup/export", ServerOnly(app, backupapi.ExtJsBackupCSVExportHandler(app)))
	apiMux.HandleFunc("/api2/extjs/d2d/restore", ServerOnly(app, restoreapi.ExtJsRestoreRunHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-target", ServerOnly(app, targetapi.ExtJsTargetHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-target-status", ServerOnly(app, targetapi.D2DTargetStatusHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-push-update", ServerOnly(app, targetapi.ExtJsPushUpdateHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-target/{target}", ServerOnly(app, targetapi.ExtJsTargetSingleHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-target/{target}/s3-secret", ServerOnly(app, targetapi.ExtJsTargetS3SecretHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-target/{target}/database-password", ServerOnly(app, targetapi.ExtJsTargetDatabasePasswordHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-agent/{agent}", ServerOnly(app, targetapi.ExtJsAgentSingleHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-mount/{datastore}", ServerOnly(app, mountapi.ExtJsMountHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-mounts", ServerOnly(app, mountapi.ExtJsMountsHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-mounts/{datastore}", ServerOnly(app, mountapi.ExtJsMountsHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-unmount/{datastore}", ServerOnly(app, mountapi.ExtJsUnmountHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-unmount-all/{datastore}", ServerOnly(app, mountapi.ExtJsUnmountAllHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-commit/{datastore}", ServerOnly(app, mountapi.ExtJsCommitHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-init/{datastore}", ServerOnly(app, mountapi.ExtJsInitHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-compose/{datastore}", ServerOnly(app, mountapi.ExtJsComposeHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-outposts", ServerOnly(app, mountapi.ExtJsOutpostsHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-outposts/{name}", ServerOnly(app, mountapi.ExtJsOutpostSingleHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-s3-repositories", AdminOnly(app, s3repoapi.ListHandler()))
	apiMux.HandleFunc("/api2/extjs/config/d2d-s3-repositories/{name}", AdminOnly(app, s3repoapi.SingleHandler()))
	apiMux.HandleFunc("/api2/extjs/config/d2d-s3-repositories/{name}/provisioners", AdminOnly(app, s3repoapi.ProvisionerCollectionHandler()))
	apiMux.HandleFunc("/api2/extjs/config/d2d-s3-repositories/{name}/provisioners/{auth_id}", AdminOnly(app, s3repoapi.ProvisionerHandler()))
	apiMux.HandleFunc("/api2/extjs/config/d2d-s3-repositories/{name}/environments", AdminOnly(app, s3repoapi.EnvironmentCollectionHandler()))
	apiMux.HandleFunc("/api2/json/d2d-s3-repositories/{name}/scopes", ProvisionerOnly(app, s3repoapi.ScopeCollectionHandler()))
	apiMux.HandleFunc("/api2/json/d2d-s3-repositories/{name}/scopes/{database}", ProvisionerOnly(app, s3repoapi.ScopeHandler()))
	apiMux.HandleFunc("/api2/json/d2d-s3-repositories/{name}/scopes/{database}/rotate", ProvisionerOnly(app, s3repoapi.ScopeRotateHandler()))
	apiMux.HandleFunc("/api2/json/d2d-s3-repositories/{name}/scopes/{database}/archive", ProvisionerOnly(app, s3repoapi.ScopeArchiveHandler()))
	apiMux.HandleFunc("/api2/json/d2d-s3-repositories/{name}/scopes/{database}/restore-url", ProvisionerOnly(app, s3repoapi.ScopeRestoreURLHandler()))
	apiMux.HandleFunc("/api2/extjs/config/d2d-mount-profiles", ServerOnly(app, mountapi.ExtJsMountProfilesHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-mount-profiles/preview", ServerOnly(app, mountapi.ExtJsMountProfilePreviewHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-mount-profiles/{id}", ServerOnly(app, mountapi.ExtJsMountProfileSingleHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-mount-profiles/{id}/mount", ServerOnly(app, mountapi.ExtJsMountProfileMountHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-script", ServerOnly(app, scriptapi.ExtJsScriptHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-script/{path}", ServerOnly(app, scriptapi.ExtJsScriptSingleHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-token", ServerOnly(app, tokenapi.ExtJsTokenHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-token/{token}", ServerOnly(app, tokenapi.ExtJsTokenSingleHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-exclusion", ServerOnly(app, exclusionapi.ExtJsExclusionHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-exclusion/{exclusion}", ServerOnly(app, exclusionapi.ExtJsExclusionSingleHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/disk-backup", ServerOnly(app, backupapi.ExtJsBackupHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/disk-backup-bulk", ServerOnly(app, backupapi.ExtJsBackupBulkHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/disk-backup/{backup}", ServerOnly(app, backupapi.ExtJsBackupSingleHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/disk-backup/{backup}/upids", ServerOnly(app, backupapi.ExtJsBackupUPIDsHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/disk-restore", ServerOnly(app, restoreapi.ExtJsRestoreHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/disk-restore/{restore}", ServerOnly(app, restoreapi.ExtJsRestoreSingleHandler(app)))
	apiMux.HandleFunc("/plus/agent/install/win", agentdist.AgentInstallScriptHandler(app, version))
	apiMux.HandleFunc("/api2/json/d2d/verification", ServerOnly(app, verificationapi.D2DVerificationHandler(app)))
	apiMux.HandleFunc("/api2/extjs/d2d/verification", ServerOnly(app, verificationapi.ExtJsVerificationRunHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-verification", ServerOnly(app, verificationapi.ExtJsVerificationConfigHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-verification/{id}", ServerOnly(app, verificationapi.ExtJsVerificationConfigSingleHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-verification/{id}/results", ServerOnly(app, verificationapi.ExtJsVerificationResultsHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/d2d-verification/{id}/results/export", ServerOnly(app, verificationapi.VerificationResultsExportHandler(app)))
	apiMux.HandleFunc("/api2/json/d2d/verification/aggregate", ServerOnly(app, verificationapi.VerificationAggregateHandler(app)))

	apiMux.HandleFunc("/api2/extjs/d2d/mtf-job", ServerOnly(app, mtfapi.ExtJsMtfJobRunHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/mtf-job", ServerOnly(app, mtfapi.ExtJsMtfJobHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/mtf-job/{job}", ServerOnly(app, mtfapi.ExtJsMtfJobSingleHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/mtf-job/{job}/upids", ServerOnly(app, mtfapi.ExtJsMtfJobUPIDsHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/mtf-inventory", ServerOnly(app, mtfapi.ExtJsMtfInventoryHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/mtf-scan", ServerOnly(app, mtfapi.ExtJsMtfScanHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/mtf-mapping", ServerOnly(app, mtfapi.ExtJsMtfMappingHandler(app)))
	apiMux.HandleFunc("/api2/extjs/config/mtf-mapping/{id}", ServerOnly(app, mtfapi.ExtJsMtfMappingSingleHandler(app)))

	apiMux.HandleFunc("/api2/json/d2d/notification-batch", ServerOnly(app, notificationapi.NotificationBatchHandler(app)))
	apiMux.HandleFunc("/api2/json/d2d/notification-batch/jobs", ServerOnly(app, notificationapi.NotificationBatchJobsHandler(app)))
	apiMux.HandleFunc("/api2/json/d2d/notification-batch/status", ServerOnly(app, notificationapi.NotificationBatchStatusHandler(app)))

	apiMux.HandleFunc("/api2/json/d2d/alert-settings", ServerOnly(app, notificationapi.AlertSettingsHandler(app)))
	apiMux.HandleFunc("/api2/json/d2d/alert-settings/{name}", ServerOnly(app, notificationapi.AlertSettingSingleHandler(app)))
	apiMux.HandleFunc("/api2/json/d2d/alert-exclusions", ServerOnly(app, notificationapi.AlertExclusionsHandler(app)))
	apiMux.HandleFunc("/api2/json/d2d/alert-exclusions/{id}", ServerOnly(app, notificationapi.AlertExclusionSingleHandler(app)))

	apiMux.HandleFunc("/plus/metrics", metricsapi.PrometheusMetricsHandler(app))
	apiMux.HandleFunc("/api2/json/plus/ca-fingerprint", ServerOnly(app, agentdist.CAFingerprintHandler(app)))

	v1 := v1api.New(app, pbsapi.NewLocal())
	apiMux.HandleFunc("/api/v1/openapi.json", CORS(app, v1.OpenAPIHandler()))
	apiMux.HandleFunc("/api/v1/backups", ExternalAPIAuth(app, v1.BackupsHandler()))
	apiMux.HandleFunc("/api/v1/backups/{id}", ExternalAPIAuth(app, v1.BackupSingleHandler()))
	apiMux.HandleFunc("/api/v1/backups/{id}/runs", ExternalAPIAuth(app, v1.BackupRunsHandler()))
	apiMux.HandleFunc("/api/v1/backups/{id}/run", ExternalAPIAuth(app, v1.BackupRunHandler()))
	apiMux.HandleFunc("/api/v1/backups/{id}/stop", ExternalAPIAuth(app, v1.BackupStopHandler()))
	apiMux.HandleFunc("/api/v1/restores", ExternalAPIAuth(app, v1.RestoresHandler()))
	apiMux.HandleFunc("/api/v1/restores/trigger", ExternalAPIAuth(app, v1.RestoreTriggerHandler()))
	apiMux.HandleFunc("/api/v1/restores/{id}", ExternalAPIAuth(app, v1.RestoreSingleHandler()))
	apiMux.HandleFunc("/api/v1/restores/{id}/runs", ExternalAPIAuth(app, v1.RestoreRunsHandler()))
	apiMux.HandleFunc("/api/v1/restores/{id}/run", ExternalAPIAuth(app, v1.RestoreRunHandler()))
	apiMux.HandleFunc("/api/v1/restores/{id}/stop", ExternalAPIAuth(app, v1.RestoreStopHandler()))
	apiMux.HandleFunc("/api/v1/verifications", ExternalAPIAuth(app, v1.VerificationsHandler()))
	apiMux.HandleFunc("/api/v1/verifications/{id}", ExternalAPIAuth(app, v1.VerificationSingleHandler()))
	apiMux.HandleFunc("/api/v1/verifications/{id}/results", ExternalAPIAuth(app, v1.VerificationResultsHandler()))
	apiMux.HandleFunc("/api/v1/verifications/{id}/run", ExternalAPIAuth(app, v1.VerificationRunHandler()))
	apiMux.HandleFunc("/api/v1/verifications/{id}/stop", ExternalAPIAuth(app, v1.VerificationStopHandler()))
	apiMux.HandleFunc("/api/v1/mtf-jobs", ExternalAPIAuth(app, v1.MtfJobsHandler()))
	apiMux.HandleFunc("/api/v1/mtf-jobs/{id}", ExternalAPIAuth(app, v1.MtfJobSingleHandler()))
	apiMux.HandleFunc("/api/v1/mtf-jobs/{id}/runs", ExternalAPIAuth(app, v1.MtfJobRunsHandler()))
	apiMux.HandleFunc("/api/v1/mtf-jobs/{id}/run", ExternalAPIAuth(app, v1.MtfJobRunHandler()))
	apiMux.HandleFunc("/api/v1/mtf-jobs/{id}/stop", ExternalAPIAuth(app, v1.MtfJobStopHandler()))
	apiMux.HandleFunc("/api/v1/executions", ExternalAPIAuth(app, v1.ExecutionsHandler()))
	apiMux.HandleFunc("/api/v1/executions/{id}", ExternalAPIAuth(app, v1.ExecutionSingleHandler()))
	apiMux.HandleFunc("/api/v1/executions/{id}/cancel", ExternalAPIAuth(app, v1.ExecutionCancelHandler()))
	apiMux.HandleFunc("/api/v1/tasks/{upid}", ExternalAPIAuth(app, v1.TaskSingleHandler()))
	apiMux.HandleFunc("/api/v1/tasks/{upid}/log", ExternalAPIAuth(app, v1.TaskLogHandler()))
	apiMux.HandleFunc("/api/v1/targets", ExternalAPIAuth(app, v1.TargetsHandler()))
	apiMux.HandleFunc("/api/v1/targets/{name...}", ExternalAPIAuth(app, v1.TargetSingleHandler()))
	apiMux.HandleFunc("/api/v1/snapshots", ExternalAPIAuth(app, v1.SnapshotsHandler()))

	agentMux.HandleFunc("/api2/json/plus/version", agentdist.VersionHandler(app, version))
	agentMux.HandleFunc("/api2/json/plus/binary", agentdist.DownloadBinaryHandler(app, version))
	agentMux.HandleFunc("/api2/json/plus/msi", agentdist.DownloadMsiHandler(app, version))
	agentMux.HandleFunc("/api2/json/plus/binary/sig", agentdist.DownloadSigHandler(app, version))
	agentMux.HandleFunc("/api2/json/plus/binary/ecdsa-sig", agentdist.DownloadECDSASigHandler(app, version))
	agentMux.HandleFunc("/api2/json/plus/binary/checksum", agentdist.DownloadChecksumHandler(app, version))
	agentMux.HandleFunc("/api2/json/d2d/target/agent", AgentOnly(app, targetapi.D2DTargetAgentHandler(app)))
	agentMux.HandleFunc("/api2/json/d2d/agent-log", AgentOnly(app, targetapi.AgentLogHandler(app)))

	agentMux.HandleFunc("/plus/agent/bootstrap", targetapi.AgentBootstrapHandler(app))
	agentMux.HandleFunc("/plus/agent/renew", AgentOnly(app, targetapi.AgentRenewHandler(app)))
	agentMux.HandleFunc("/plus/agent/restore", AgentOnly(app, restoreapi.AgentRestoreCreateHandler(app, pbsapi.NewLocal(), nil)))
	agentMux.HandleFunc("/plus/agent/restore/{restore}", AgentOnly(app, restoreapi.AgentRestoreStatusHandler(app)))

	apiMux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	apiMux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := app.CoreDB.Ping(ctx); err != nil {
			log.Error(err, "readiness check failed")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	apiMux.HandleFunc("/debug/pprof/", pprof.Index)
	apiMux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	apiMux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	apiMux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	apiMux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	apiHandler := SecurityHeaders(RateLimit(Recovery(RequestLogger(apiLogger)(RequestID(apiMux)))))
	agentHandler := SecurityHeaders(RateLimit(Recovery(RequestLogger(apiLogger)(RequestID(agentMux)))))

	serverConfig, err := app.CertManager.APIServerTLSConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to build server TLS config: %w", err)
	}

	apiLn, err := adoptOrListenTCP(inherited, reload.ListenerAPI, conf.ServerAPIExtPort)
	if err != nil {
		return nil, fmt.Errorf("listen api server %s: %w", conf.ServerAPIExtPort, err)
	}
	agentLn, err := adoptOrListenTCP(inherited, reload.ListenerAgentAPI, conf.AgentAPIPort)
	if err != nil {
		_ = apiLn.Close()
		return nil, fmt.Errorf("listen agent server %s: %w", conf.AgentAPIPort, err)
	}
	arpcTCPLn, err := adoptOrListenTCP(inherited, reload.ListenerARPCTCP, conf.ARPCServerPort)
	if err != nil {
		_ = apiLn.Close()
		_ = agentLn.Close()
		return nil, fmt.Errorf("listen arpc tcp %s: %w", conf.ARPCServerPort, err)
	}
	arpcQuicConn, err := adoptOrListenUDP(inherited, reload.ListenerARPCQUIC, conf.ARPCQuicPort)
	if err != nil {
		_ = apiLn.Close()
		_ = agentLn.Close()
		_ = arpcTCPLn.Close()
		return nil, fmt.Errorf("listen arpc quic %s: %w", conf.ARPCQuicPort, err)
	}

	apiServer := &http.Server{
		Addr:           conf.ServerAPIExtPort,
		Handler:        apiHandler,
		ErrorLog:       stdlog.New(io.Discard, "", 0),
		ReadTimeout:    conf.HTTPReadTimeout,
		WriteTimeout:   conf.HTTPWriteTimeout,
		IdleTimeout:    conf.HTTPIdleTimeout,
		MaxHeaderBytes: conf.HTTPMaxHeaderBytes,
	}

	agentServer := &http.Server{
		Addr:           conf.AgentAPIPort,
		Handler:        agentHandler,
		TLSConfig:      serverConfig,
		ErrorLog:       stdlog.New(io.Discard, "", 0),
		ReadTimeout:    conf.HTTPReadTimeout,
		WriteTimeout:   conf.HTTPWriteTimeout,
		IdleTimeout:    conf.HTTPIdleTimeout,
		MaxHeaderBytes: conf.HTTPMaxHeaderBytes,
	}

	router := arpc.NewRouter()
	router.Handle("echo", func(req *arpc.Request) (arpc.Response, error) {
		var msg string
		if err := cbor.Unmarshal(req.Payload, &msg); err != nil {
			return arpc.Response{}, arpc.WrapError(err)
		}
		data, err := cbor.Marshal(msg)
		if err != nil {
			return arpc.Response{}, arpc.WrapError(err)
		}
		return arpc.Response{Status: 200, Data: data}, nil
	})

	arpcAcceptCtx, arpcAcceptCancel := context.WithCancel(context.Background())

	return &Server{
		APIServer:        apiServer,
		AgentServer:      agentServer,
		ARPCRouter:       router,
		Store:            app,
		Version:          version,
		apiLn:            apiLn,
		agentLn:          agentLn,
		arpcTCPLn:        arpcTCPLn,
		arpcAcceptCtx:    arpcAcceptCtx,
		arpcAcceptCancel: arpcAcceptCancel,
		arpcQuicConn:     arpcQuicConn,
		shutdownCh:       make(chan struct{}),
	}, nil
}

func (s *Server) configureAgentsExpect() {
	s.Store.Agents.SetExtraExpectFunc(func(id string, certs []*x509.Certificate) bool {
		if len(strings.Split(id, "|")) > 1 {
			return false
		}
		log.Debug("checking client authorization", "id", id)

		if len(certs) == 0 {
			log.Error(fmt.Errorf("no client certificates received"), "client unauthorized", "id", id)
			return false
		}

		trustedCerts, err := s.Store.CoreDB.LoadAgentHostCerts(id)
		if err != nil {
			log.Error(err, "client unauthorized", "id", id)
			return false
		}

		for _, cert := range certs {
			if certMatchesAny(cert, trustedCerts) {
				log.Debug("client authorized", "id", id)
				return true
			}
		}
		log.Error(fmt.Errorf("did not match trusted certificate"), "client unauthorized", "id", id)
		return false
	})
}

func (s *Server) StartARPC() error {
	arpcTlsConfig, err := s.Store.CertManager.ARPCServerTLSConfig()
	if err != nil {
		return fmt.Errorf("failed to build server TLS config: %w", err)
	}

	s.configureAgentsExpect()

	wrappedLn, err := arpc.WrapTLSListener(s.arpcTCPLn, arpcTlsConfig)
	if err != nil {
		return err
	}

	return arpc.ServeAccept(s.arpcAcceptCtx, s.Store.Ctx, &s.arpcConnWg, s.Store.Agents, wrappedLn, s.ARPCRouter)
}

func (s *Server) StartARPCQuic() error {
	arpcTlsConfig, err := s.Store.CertManager.ARPCServerTLSConfig()
	if err != nil {
		return fmt.Errorf("failed to build server TLS config: %w", err)
	}

	s.configureAgentsExpect()

	resetSecret, err := os.ReadFile(s.Store.CertManager.ServerKeyPath)
	if err != nil {
		log.Error(err, "arpc: cannot read server key for quic stateless reset",
			"path", s.Store.CertManager.ServerKeyPath)
		resetSecret = nil
	}

	s.arpcQuicMu.Lock()
	conn := s.arpcQuicConn
	if conn == nil {
		s.arpcQuicMu.Unlock()
		return errors.New("arpc: quic packet conn is nil")
	}
	transport, err := arpc.NewQuicTransportFromPacketConn(conn, resetSecret)
	if err != nil {
		s.arpcQuicMu.Unlock()
		return err
	}
	listener, err := arpc.ListenQuic(transport, arpcTlsConfig)
	if err != nil {
		_ = arpc.CloseQuicTransport(transport)
		s.arpcQuicMu.Unlock()
		return err
	}
	quicCtx, quicCancel := context.WithCancel(s.Store.Ctx)
	s.arpcQuicTransport = transport
	s.arpcQuicListener = listener
	s.arpcQuicCancel = quicCancel
	s.arpcQuicMu.Unlock()

	defer func() {
		quicCancel()
		_ = listener.Close()
		_ = arpc.CloseQuicTransport(transport)
		s.arpcQuicMu.Lock()
		if s.arpcQuicTransport == transport {
			s.arpcQuicTransport = nil
		}
		if s.arpcQuicListener == listener {
			s.arpcQuicListener = nil
		}
		if s.arpcQuicConn == conn {
			s.arpcQuicConn = nil
		}
		s.arpcQuicMu.Unlock()
	}()

	return arpc.ServeQuic(quicCtx, s.Store.Agents, listener, s.ARPCRouter)
}

func (s *Server) startQuicGoroutine() {
	s.arpcQuicWg.Add(1)
	s.wg.Go(func() {
		defer s.arpcQuicWg.Done()
		log.Info(fmt.Sprintf("arpc: quic endpoint starting on udp %s", conf.ARPCQuicPort))
		if err := s.StartARPCQuic(); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, net.ErrClosed) {
			log.Error(err, "arpc quic agent endpoint server failed")
		}
	})
}

func (s *Server) StartAll() {
	s.wg.Go(func() {
		WatchAndServeListener(s.APIServer, s.apiLn, conf.CertFile, conf.KeyFile, []string{conf.CertFile, conf.KeyFile}, s.shutdownCh)
	})

	s.wg.Go(func() {
		log.Info(fmt.Sprintf("Starting agent endpoint on %s", s.AgentServer.Addr))
		if err := s.Store.CertManager.ServeTLSListener(s.AgentServer, s.agentLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error(err, "http agent endpoint server failed")
		}
	})

	s.wg.Go(func() {
		log.Info(fmt.Sprintf("arpc: endpoint starting on tcp %s", conf.ARPCServerPort))
		if err := s.StartARPC(); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, net.ErrClosed) {
			log.Error(err, "arpc agent endpoint server failed")
		}
	})

	s.startQuicGoroutine()
}

// DupTCPListeners duplicates the server's listening TCP file descriptors for
// passing to a replacement process across a graceful reload.
func (s *Server) DupTCPListeners() (map[string]*os.File, error) {
	fds := make(map[string]*os.File, 3)
	closeAll := func() {
		for _, f := range fds {
			_ = f.Close()
		}
	}

	for name, ln := range map[string]*net.TCPListener{
		reload.ListenerAPI:      s.apiLn,
		reload.ListenerAgentAPI: s.agentLn,
		reload.ListenerARPCTCP:  s.arpcTCPLn,
	} {
		if ln == nil {
			continue
		}
		f, err := reload.DupNonBlock(ln, name)
		if err != nil {
			closeAll()
			return nil, fmt.Errorf("dup tcp listener %s: %w", name, err)
		}
		fds[name] = f
	}
	return fds, nil
}

// SuspendARPCQuic duplicates the UDP QUIC socket and stops the local QUIC
// server so a replacement process can bind and handle QUIC packets without losing
// the socket, returning the duplicated file descriptor for handoff or rollback.
func (s *Server) SuspendARPCQuic() (*os.File, error) {
	s.arpcQuicMu.Lock()
	conn := s.arpcQuicConn
	if conn == nil {
		s.arpcQuicMu.Unlock()
		return nil, errors.New("arpc quic socket is not open")
	}
	sc, ok := conn.(syscall.Conn)
	if !ok {
		s.arpcQuicMu.Unlock()
		return nil, fmt.Errorf("arpc quic conn %T does not support syscall.Conn", conn)
	}
	udpFile, err := reload.DupNonBlock(sc, reload.ListenerARPCQUIC)
	if err != nil {
		s.arpcQuicMu.Unlock()
		return nil, fmt.Errorf("dup quic udp socket: %w", err)
	}
	cancel := s.arpcQuicCancel
	listener := s.arpcQuicListener
	transport := s.arpcQuicTransport
	s.arpcQuicConn = nil
	s.arpcQuicCancel = nil
	s.arpcQuicListener = nil
	s.arpcQuicTransport = nil
	s.arpcQuicMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if listener != nil {
		_ = listener.Close()
	}
	if transport != nil {
		_ = arpc.CloseQuicTransport(transport)
	} else {
		_ = conn.Close()
	}
	s.arpcQuicWg.Wait()
	return udpFile, nil
}

// ResumeARPCQuic restarts the QUIC listener from udpFile (or rebinds if needed)
// when rolling back a failed reload attempt.
func (s *Server) ResumeARPCQuic(udpFile *os.File) error {
	var pc net.PacketConn
	if udpFile != nil {
		adopted, err := net.FilePacketConn(udpFile)
		_ = udpFile.Close()
		if err == nil {
			pc = adopted
		}
	}
	if pc == nil {
		rebound, err := adoptOrListenUDP(nil, reload.ListenerARPCQUIC, conf.ARPCQuicPort)
		if err != nil {
			return err
		}
		pc = rebound
	}
	s.arpcQuicMu.Lock()
	s.arpcQuicConn = pc
	s.arpcQuicMu.Unlock()
	s.startQuicGoroutine()
	return nil
}

// StopAcceptingForDrain stops HTTP and aRPC accept loops and closes primary
// agent control pipes so the replacement instance handles all new traffic while
// existing job data pipes continue running until jobs complete.
func (s *Server) StopAcceptingForDrain(ctx context.Context) error {
	s.shutdownOnce.Do(func() {
		close(s.shutdownCh)
	})
	log.Info("stopping listeners for background drain")

	shutdownCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	var errs []error
	if err := s.APIServer.Shutdown(shutdownCtx); err != nil {
		errs = append(errs, fmt.Errorf("api server: %w", err))
	}
	if err := s.AgentServer.Shutdown(shutdownCtx); err != nil {
		errs = append(errs, fmt.Errorf("agent server: %w", err))
	}

	s.arpcAcceptCancel()
	if s.arpcTCPLn != nil {
		if err := s.arpcTCPLn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			errs = append(errs, fmt.Errorf("arpc tcp listener: %w", err))
		}
	}

	s.wg.Wait()
	s.Store.Agents.CloseControlPipes()

	if len(errs) > 0 {
		return fmt.Errorf("drain stop errors: %w", errors.Join(errs...))
	}
	return nil
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.arpcQuicMu.Lock()
	qCancel := s.arpcQuicCancel
	qLn := s.arpcQuicListener
	qTransport := s.arpcQuicTransport
	qConn := s.arpcQuicConn
	s.arpcQuicCancel = nil
	s.arpcQuicListener = nil
	s.arpcQuicTransport = nil
	s.arpcQuicConn = nil
	s.arpcQuicMu.Unlock()

	if qCancel != nil {
		qCancel()
	}
	if qLn != nil {
		_ = qLn.Close()
	}
	if qTransport != nil {
		_ = arpc.CloseQuicTransport(qTransport)
	} else if qConn != nil {
		_ = qConn.Close()
	}
	s.arpcQuicWg.Wait()

	log.Info("shutting down HTTP servers")
	return s.StopAcceptingForDrain(ctx)
}
