package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/pbs-plus/pbs-plus/internal/crypto"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/operator"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

var Version = "v0.0.0"

func main() {
	if code := runMain(); code != 0 {
		os.Exit(code)
	}
}

func runMain() int {
	if len(os.Args) > 1 && os.Args[1] == "version" {
		fmt.Print(Version)
		return 0
	}

	if err := crypto.AssertFIPS(); err != nil {
		log.Error(err, "FIPS assertion failed")
		return 1
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	if len(os.Args) > 1 && os.Args[1] == "copy-binary" {
		if len(os.Args) != 3 {
			log.Error(fmt.Errorf("expected destination path argument"), "copy-binary failed")
			return 1
		}
		if err := operator.CopyBinary(os.Args[2]); err != nil {
			log.Error(err, "copy-binary failed")
			return 1
		}
		return 0
	}

	if len(os.Args) > 1 && os.Args[1] == "worker" {
		if err := runWorkerCLI(ctx, os.Args[2:]); err != nil {
			log.Error(err, "worker exited with error")
			return 1
		}
		return 0
	}

	if err := runControllerCLI(ctx, os.Args[1:]); err != nil {
		log.Error(err, "operator exited with error")
		return 1
	}
	return 0
}

func runWorkerCLI(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	mode := fs.String("mode", operator.WorkerModePVC, "Worker mode (pvc, database, pvc-restore, or database-restore)")
	relayAddr := fs.String("relay-addr", "", "Operator internal TLS relay address (host:port)")
	relayCAFP := fs.String("relay-ca-fingerprint", "", "Expected SHA-256 hex fingerprint of operator relay certificate")
	backupID := fs.String("backup-id", "", "PBS Plus backup job ID")
	restoreID := fs.String("restore-id", "", "PBS Plus restore job ID")
	readMode := fs.String("read-mode", "standard", "File read mode (standard or mmap)")
	root := fs.String("root", operator.WorkerMountPath, "Mounted backup/restore directory root")
	srcPath := fs.String("src-path", "/", "Snapshot source path for PVC restore")
	destSubpath := fs.String("dest-subpath", "", "Relative destination subpath inside PVC for restore")
	restoreMode := fs.Int("restore-mode", 0, "PXAR restore mode (0=normal, 1=zip, 2=noattr)")
	tokenFile := fs.String("token-file", operator.WorkerTokenFile, "Path to projected ServiceAccount token")

	stagingDir := fs.String("staging-dir", operator.WorkerStagingPath, "Database staging directory")
	dbEngine := fs.String("db-engine", "", "Database engine (postgresql, mysql, or mariadb)")
	dbHost := fs.String("db-host", "", "Database server hostname")
	dbPort := fs.Int("db-port", 0, "Database server port")
	dbTLSMode := fs.String("db-tls-mode", "", "Database TLS mode")
	dbScope := fs.String("db-scope", "server", "Database backup scope (server or database)")
	dbName := fs.String("db-name", "", "Database name when --db-scope=database")
	dbSecretDir := fs.String("db-secret-dir", operator.WorkerDBSecretDir, "Directory containing mounted database credential Secret")
	dbUsername := fs.String("db-username", "", "Literal database username")
	dbUsernameKey := fs.String("db-username-key", "username", "Secret key containing database username")
	dbPasswordKey := fs.String("db-password-key", "password", "Secret key containing database password")
	dbCAFile := fs.String("db-ca-file", "", "Optional path to mounted CA certificate")
	dbClientDir := fs.String("db-client-dir", "", "Optional explicit database client binary directory")
	dbVersionPolicy := fs.String("db-version-policy", "bestEffort", "Client/server version policy (bestEffort or strict)")
	dbSourceDatabase := fs.String("db-source-database", "", "Source database to extract when restoring")
	dbDestinationDatabase := fs.String("db-destination-database", "", "Destination database name when restoring")
	dbReplaceExisting := fs.Bool("db-replace-existing", false, "Replace existing destination databases when restoring")

	if err := fs.Parse(args); err != nil {
		return err
	}

	baseCfg := operator.WorkerRuntimeConfig{
		RelayAddr:          *relayAddr,
		RelayCAFingerprint: *relayCAFP,
		BackupID:           *backupID,
		ReadMode:           *readMode,
		Root:               *root,
		TokenFile:          *tokenFile,
		Version:            Version,
	}

	switch *mode {
	case operator.WorkerModeDatabase:
		log.Info("starting PBS Plus Kubernetes database backup worker", "version", Version, "backupID", *backupID, "engine", *dbEngine)
		return operator.RunDatabaseWorker(ctx, operator.DatabaseWorkerRuntimeConfig{
			WorkerRuntimeConfig: baseCfg,
			StagingDir:          *stagingDir,
			Engine:              *dbEngine,
			Host:                *dbHost,
			Port:                *dbPort,
			TLSMode:             *dbTLSMode,
			Scope:               *dbScope,
			Database:            *dbName,
			SecretDir:           *dbSecretDir,
			Username:            *dbUsername,
			UsernameKey:         *dbUsernameKey,
			PasswordKey:         *dbPasswordKey,
			CAFile:              *dbCAFile,
			ClientDir:           *dbClientDir,
			VersionPolicy:       *dbVersionPolicy,
		})
	case operator.WorkerModePVCRestore:
		log.Info("starting PBS Plus Kubernetes PVC restore worker", "version", Version, "restoreID", *restoreID, "destSubpath", *destSubpath)
		return operator.RunPVCRestoreWorker(ctx, operator.PVCRestoreWorkerRuntimeConfig{
			RelayAddr:          *relayAddr,
			RelayCAFingerprint: *relayCAFP,
			RestoreID:          *restoreID,
			SrcPath:            *srcPath,
			DestSubpath:        *destSubpath,
			RestoreMode:        *restoreMode,
			Root:               *root,
			TokenFile:          *tokenFile,
			Version:            Version,
		})
	case operator.WorkerModeDatabaseRestore:
		log.Info("starting PBS Plus Kubernetes database restore worker", "version", Version, "restoreID", *restoreID, "engine", *dbEngine)
		return operator.RunDatabaseRestoreWorker(ctx, operator.DatabaseRestoreWorkerRuntimeConfig{
			RelayAddr:           *relayAddr,
			RelayCAFingerprint:  *relayCAFP,
			RestoreID:           *restoreID,
			TokenFile:           *tokenFile,
			Version:             Version,
			StagingDir:          *stagingDir,
			Engine:              *dbEngine,
			Host:                *dbHost,
			Port:                *dbPort,
			TLSMode:             *dbTLSMode,
			SecretDir:           *dbSecretDir,
			Username:            *dbUsername,
			UsernameKey:         *dbUsernameKey,
			PasswordKey:         *dbPasswordKey,
			CAFile:              *dbCAFile,
			ClientDir:           *dbClientDir,
			VersionPolicy:       *dbVersionPolicy,
			SourceDatabase:      *dbSourceDatabase,
			DestinationDatabase: *dbDestinationDatabase,
			ReplaceExisting:     *dbReplaceExisting,
		})
	default:
		log.Info("starting PBS Plus Kubernetes backup worker", "version", Version, "backupID", *backupID)
		return operator.RunWorker(ctx, baseCfg)
	}
}

func runControllerCLI(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("operator", flag.ExitOnError)
	clusterName := fs.String("cluster-name", os.Getenv("PBS_PLUS_CLUSTER_NAME"), "Cluster identifier registered as the PBS Plus agent hostname")
	serverURL := fs.String("server-url", "", "Optional PBS Plus server URL override (defaults to server-url key in bootstrap secret)")
	operatorNamespace := fs.String("operator-namespace", detectOperatorNamespace(), "Namespace where the operator and its secrets run")
	watchNamespace := fs.String("watch-namespace", "", "Namespace to watch for PVCs (empty for all namespaces)")
	bootstrapSecret := fs.String("bootstrap-secret", "pbs-plus-bootstrap", "Secret in operator namespace containing bootstrap credentials")
	certSecret := fs.String("cert-secret", "pbs-plus-operator-certs", "Secret in operator namespace used to persist mTLS certificates")
	workerImage := fs.String("worker-image", "ghcr.io/pbs-plus/pbs-plus-operator:latest", "Container image used for ephemeral backup worker pods")
	pgWorkerImage := fs.String("pg-worker-image", "", "Optional default container image for PostgreSQL database backup workers")
	mysqlWorkerImage := fs.String("mysql-worker-image", "", "Optional default container image for MySQL database backup workers")
	mariadbWorkerImage := fs.String("mariadb-worker-image", "", "Optional default container image for MariaDB database backup workers")
	workerRunAsUser := fs.String("worker-run-as-user", "", "Optional numeric UID for worker pods (default 0 with CAP_DAC_OVERRIDE only, allowed by the baseline Pod Security Standard)")
	workerFSGroup := fs.String("worker-fs-group", "", "Optional numeric fsGroup for worker pods")
	workerDeadline := fs.Int64("worker-active-deadline-seconds", 12*3600, "Maximum lifetime in seconds for an ephemeral backup worker pod")
	relayAddr := fs.String("relay-addr", ":9443", "Bind address for internal worker TLS relay")
	relayAdvertiseAddr := fs.String("relay-advertise-addr", "", "Service host:port that worker pods connect to (defaults to pbs-plus-operator.<operator-namespace>.svc:9443)")
	snapshotClass := fs.String("snapshot-class", "", "Default VolumeSnapshotClass to use when not set on the PVC")
	metricsAddr := fs.String("metrics-addr", ":8080", "Bind address for /healthz, /readyz, and /metrics")
	enableLeaderElection := fs.Bool("enable-leader-election", false, "Enable leader election for HA deployments")
	leaderElectionNamespace := fs.String("leader-election-namespace", "", "Namespace for leader election Lease (defaults to operator namespace)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if strings.TrimSpace(*clusterName) == "" {
		return fmt.Errorf("--cluster-name is required")
	}

	runAsPtr, err := parseOptionalInt64(*workerRunAsUser)
	if err != nil {
		return fmt.Errorf("invalid --worker-run-as-user: %w", err)
	}
	fsGroupPtr, err := parseOptionalInt64(*workerFSGroup)
	if err != nil {
		return fmt.Errorf("invalid --worker-fs-group: %w", err)
	}

	log.Info("starting PBS Plus Kubernetes Operator", "version", Version, "cluster", *clusterName)

	restCfg, err := rest.InClusterConfig()
	if err != nil {
		return fmt.Errorf("load in-cluster Kubernetes config: %w", err)
	}

	clientset, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return fmt.Errorf("create Kubernetes clientset: %w", err)
	}
	dynamicClient, err := dynamic.NewForConfig(restCfg)
	if err != nil {
		return fmt.Errorf("create Kubernetes dynamic client: %w", err)
	}

	op := operator.New(operator.Config{
		ClusterName:             strings.TrimSpace(*clusterName),
		ServerURL:               strings.TrimSpace(*serverURL),
		OperatorNamespace:       strings.TrimSpace(*operatorNamespace),
		WatchNamespace:          strings.TrimSpace(*watchNamespace),
		BootstrapSecret:         strings.TrimSpace(*bootstrapSecret),
		CertSecret:              strings.TrimSpace(*certSecret),
		WorkerImage:             strings.TrimSpace(*workerImage),
		PGWorkerImage:           strings.TrimSpace(*pgWorkerImage),
		MySQLWorkerImage:        strings.TrimSpace(*mysqlWorkerImage),
		MariaDBWorkerImage:      strings.TrimSpace(*mariadbWorkerImage),
		WorkerRunAsUser:         runAsPtr,
		WorkerFSGroup:           fsGroupPtr,
		WorkerActiveDeadlineSec: *workerDeadline,
		RelayAddr:               strings.TrimSpace(*relayAddr),
		RelayAdvertiseAddr:      strings.TrimSpace(*relayAdvertiseAddr),
		SnapshotClass:           strings.TrimSpace(*snapshotClass),
		MetricsAddr:             strings.TrimSpace(*metricsAddr),
		EnableLeaderElection:    *enableLeaderElection,
		LeaderElectionNamespace: strings.TrimSpace(*leaderElectionNamespace),
		Version:                 Version,
		Clientset:               clientset,
		DynamicClient:           dynamicClient,
	})

	return op.Run(ctx)
}

func detectOperatorNamespace() string {
	if ns := strings.TrimSpace(os.Getenv("POD_NAMESPACE")); ns != "" {
		return ns
	}
	if data, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace"); err == nil {
		if ns := strings.TrimSpace(string(data)); ns != "" {
			return ns
		}
	}
	return "pbs-plus-operator"
}

func parseOptionalInt64(raw string) (*int64, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return nil, err
	}
	return &v, nil
}
