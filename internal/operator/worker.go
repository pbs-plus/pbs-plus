package operator

import (
	"bufio"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs"
	"github.com/pbs-plus/pbs-plus/internal/agent/snapshots"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/crypto"
	"github.com/pbs-plus/pbs-plus/internal/database"
	"github.com/pbs-plus/pbs-plus/internal/log"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	WorkerModePVC            = "pvc"
	WorkerModeDatabase       = "database"
	WorkerMountPath          = "/backup"
	WorkerStagingPath        = "/staging"
	WorkerTmpPath            = "/tmp"
	WorkerDBSecretDir        = "/run/pbs-plus/db-secret"
	WorkerDBCADir            = "/run/pbs-plus/db-ca"
	WorkerBinDir             = "/pbs-bin"
	WorkerTerminationLog     = "/dev/termination-log"
	WorkerTokenDir           = "/var/run/secrets/pbs-plus"
	WorkerTokenFile          = WorkerTokenDir + "/token"
	WorkerContainerName      = "pbs-plus-worker"
	defaultWorkerDeadlineSec = 12 * 3600
	defaultDBWorkerUID       = int64(1999)
)

// WorkerPodConfig holds cluster-wide defaults for ephemeral backup worker pods.
type WorkerPodConfig struct {
	Image                 string
	PGWorkerImage         string
	MySQLWorkerImage      string
	MariaDBWorkerImage    string
	RelayAdvertiseAddr    string
	RelayCAFingerprint    string
	RunAsUser             *int64
	FSGroup               *int64
	ActiveDeadlineSeconds int64
}

// DatabaseWorkerPodOptions holds per-backup-session parameters for constructing a DB worker Pod.
type DatabaseWorkerPodOptions struct {
	Target         DatabaseTargetInfo
	BackupID       string
	SessionHash    string
	ReadMode       string
	StagingPVCName string
}

// WorkerRuntimeConfig holds CLI parameters for `pbs-plus-operator worker`.
type WorkerRuntimeConfig struct {
	RelayAddr          string
	RelayCAFingerprint string
	BackupID           string
	ReadMode           string
	Root               string
	TokenFile          string
	Version            string
}

// DatabaseWorkerRuntimeConfig holds CLI parameters for `pbs-plus-operator worker --mode=database`.
type DatabaseWorkerRuntimeConfig struct {
	WorkerRuntimeConfig
	StagingDir         string
	Engine             string
	Host               string
	Port               int
	TLSMode            string
	Scope              string
	Database           string
	SecretDir          string
	Username           string
	UsernameKey        string
	PasswordKey        string
	CAFile             string
	ClientDir          string
	VersionPolicy      string
	TerminationLogPath string
	selectBundle       func(context.Context, database.Target, string, string, io.Writer) (database.ClientBundle, database.ServerVersion, error)
}

// WorkerPodOptions holds per-backup-session parameters for constructing a PVC worker Pod.
type WorkerPodOptions struct {
	Namespace       string
	PVCName         string
	OriginalPVCName string
	BackupID        string
	SessionHash     string
	ReadMode        string
	SnapshotName    string
	UseSnapshot     bool
}

// BuildWorkerPod constructs an ephemeral, read-only backup worker Pod spec for a single backup job.
func BuildWorkerPod(cfg WorkerPodConfig, opts WorkerPodOptions) *corev1.Pod {
	readMode := opts.ReadMode
	if readMode != "mmap" {
		readMode = "standard"
	}

	deadline := cfg.ActiveDeadlineSeconds
	if deadline <= 0 {
		deadline = defaultWorkerDeadlineSec
	}

	podName := fmt.Sprintf("pbs-bk-%s", opts.SessionHash)
	annotations := map[string]string{
		BackupIDAnnotation:       opts.BackupID,
		OriginalPVCAnnotation:    opts.Namespace + "/" + opts.OriginalPVCName,
		SessionCreatedAnnotation: time.Now().UTC().Format(time.RFC3339),
	}
	if opts.UseSnapshot {
		annotations[RestoredPVCAnnotation] = opts.PVCName
		annotations[VolumeSnapshotAnnotation] = opts.SnapshotName
	}

	runAsUser := int64(0)
	if cfg.RunAsUser != nil {
		runAsUser = *cfg.RunAsUser
	}

	secCtx := &corev1.SecurityContext{
		RunAsUser:                new(runAsUser),
		ReadOnlyRootFilesystem:   new(true),
		AllowPrivilegeEscalation: new(false),
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{"ALL"},
		},
	}
	if runAsUser == 0 {
		secCtx.Capabilities.Add = []corev1.Capability{"DAC_READ_SEARCH"}
	} else {
		secCtx.RunAsNonRoot = new(true)
	}

	var podSecCtx *corev1.PodSecurityContext
	if cfg.FSGroup != nil {
		podSecCtx = &corev1.PodSecurityContext{
			FSGroup: new(*cfg.FSGroup),
		}
	}

	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: opts.Namespace,
			Labels: map[string]string{
				ManagedByLabel: ManagedByValue,
				ComponentLabel: "backup-worker",
				SessionLabel:   opts.SessionHash,
			},
			Annotations: annotations,
		},
		Spec: corev1.PodSpec{
			AutomountServiceAccountToken: new(false),
			RestartPolicy:                corev1.RestartPolicyNever,
			ActiveDeadlineSeconds:        new(deadline),
			SecurityContext:              podSecCtx,
			Containers: []corev1.Container{
				{
					Name:            WorkerContainerName,
					Image:           cfg.Image,
					ImagePullPolicy: corev1.PullIfNotPresent,
					Args: []string{
						"worker",
						"--relay-addr=" + cfg.RelayAdvertiseAddr,
						"--relay-ca-fingerprint=" + cfg.RelayCAFingerprint,
						"--backup-id=" + opts.BackupID,
						"--read-mode=" + readMode,
						"--root=" + WorkerMountPath,
						"--token-file=" + WorkerTokenFile,
					},
					VolumeMounts: []corev1.VolumeMount{
						{
							Name:      "backup-volume",
							MountPath: WorkerMountPath,
							ReadOnly:  true,
						},
						{
							Name:      "relay-token",
							MountPath: WorkerTokenDir,
							ReadOnly:  true,
						},
					},
					SecurityContext: secCtx,
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("100m"),
							corev1.ResourceMemory: resource.MustParse("128Mi"),
						},
						Limits: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("1000m"),
							corev1.ResourceMemory: resource.MustParse("512Mi"),
						},
					},
				},
			},
			Volumes: []corev1.Volume{
				{
					Name: "backup-volume",
					VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
							ClaimName: opts.PVCName,
							ReadOnly:  true,
						},
					},
				},
				{
					Name: "relay-token",
					VolumeSource: corev1.VolumeSource{
						Projected: &corev1.ProjectedVolumeSource{
							Sources: []corev1.VolumeProjection{
								{
									ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
										Audience:          WorkerTokenAudience,
										ExpirationSeconds: new(int64(3600)),
										Path:              "token",
									},
								},
							},
						},
					},
				},
			},
		},
	}
}

// RunWorker executes inside an ephemeral worker Pod: authenticates to the operator relay,
// opens an aRPC backup stream, and serves cfg.Root via agentfs until PBS Plus closes the stream.
func RunWorker(ctx context.Context, cfg WorkerRuntimeConfig) error {
	if cfg.RelayAddr == "" {
		return errors.New("--relay-addr is required")
	}
	if cfg.BackupID == "" {
		return errors.New("--backup-id is required")
	}
	if cfg.Root == "" {
		cfg.Root = WorkerMountPath
	}
	if cfg.TokenFile == "" {
		cfg.TokenFile = WorkerTokenFile
	}
	if cfg.ReadMode != "mmap" {
		cfg.ReadMode = "standard"
	}

	info, err := os.Stat(cfg.Root)
	if err != nil {
		return fmt.Errorf("stat backup root %s: %w", cfg.Root, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("backup root %s is not a directory", cfg.Root)
	}

	tokenBytes, err := os.ReadFile(cfg.TokenFile)
	if err != nil {
		return fmt.Errorf("read worker token %s: %w", cfg.TokenFile, err)
	}
	token := strings.TrimSpace(string(tokenBytes))
	if token == "" {
		return fmt.Errorf("worker token file %s is empty", cfg.TokenFile)
	}

	tlsCfg, err := workerRelayTLSConfig(cfg.RelayCAFingerprint)
	if err != nil {
		return err
	}

	dialer := &tls.Dialer{
		NetDialer: &net.Dialer{Timeout: 30 * time.Second},
		Config:    tlsCfg,
	}

	rawConn, err := dialer.DialContext(ctx, "tcp", cfg.RelayAddr)
	if err != nil {
		return fmt.Errorf("dial operator relay %s: %w", cfg.RelayAddr, err)
	}
	defer func() { _ = rawConn.Close() }()

	if err := rawConn.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
		return fmt.Errorf("set auth deadline: %w", err)
	}

	authPayload, err := json.Marshal(relayAuthRequest{
		BackupID: cfg.BackupID,
		Token:    token,
	})
	if err != nil {
		return fmt.Errorf("marshal auth payload: %w", err)
	}
	authPayload = append(authPayload, '\n')
	if _, err := rawConn.Write(authPayload); err != nil {
		return fmt.Errorf("send relay auth: %w", err)
	}

	br := bufio.NewReaderSize(rawConn, relayAuthLineLimit)
	respLine, err := br.ReadBytes('\n')
	if err != nil {
		return fmt.Errorf("read relay auth response: %w", err)
	}
	var authResp relayAuthResponse
	if err := json.Unmarshal(bytesTrimSpace(respLine), &authResp); err != nil {
		return fmt.Errorf("decode relay auth response: %w", err)
	}
	if !authResp.OK {
		return fmt.Errorf("relay rejected worker: %s", authResp.Error)
	}

	if err := rawConn.SetDeadline(time.Time{}); err != nil {
		return fmt.Errorf("clear auth deadline: %w", err)
	}

	conn := &bufferedConn{Conn: rawConn, r: br}

	headers := http.Header{}
	headers.Set("X-PBS-Plus-BackupID", cfg.BackupID)
	if cfg.Version != "" {
		headers.Set("X-PBS-Plus-Version", cfg.Version)
	}

	pipe, err := arpc.ConnectOverConn(ctx, conn, headers)
	if err != nil {
		return fmt.Errorf("establish aRPC backup stream: %w", err)
	}
	defer pipe.Close()

	snap := snapshots.Snapshot{
		Path:        cfg.Root,
		SourcePath:  cfg.Root,
		TimeStarted: time.Now(),
		Direct:      true,
	}
	fs := agentfs.NewServer(cfg.BackupID, cfg.ReadMode, snap)
	defer fs.Close()

	router := arpc.NewRouter()
	fs.RegisterHandlers(&router)
	pipe.SetRouter(router)

	go func() {
		<-ctx.Done()
		pipe.Close()
	}()

	log.Info("worker serving backup stream", "backupID", cfg.BackupID, "root", cfg.Root, "readMode", cfg.ReadMode)

	if err := pipe.Serve(); err != nil && ctx.Err() == nil {
		log.Info("worker backup stream ended", "backupID", cfg.BackupID, "reason", err.Error())
	}
	return nil
}

func workerRelayTLSConfig(expectedFingerprint string) (*tls.Config, error) {
	fp := normalizeFingerprint(expectedFingerprint)
	if fp == "" {
		return nil, errors.New("--relay-ca-fingerprint is required")
	}
	cfg := crypto.FIPSClientTLSConfig(tls.VersionTLS13)
	cfg.InsecureSkipVerify = true
	cfg.VerifyConnection = func(cs tls.ConnectionState) error {
		for _, cert := range cs.PeerCertificates {
			sum := sha256.Sum256(cert.Raw)
			if strings.EqualFold(hex.EncodeToString(sum[:]), fp) {
				return nil
			}
		}
		return errors.New("relay TLS certificate fingerprint mismatch")
	}
	return cfg, nil
}

// BuildDatabaseWorkerPod constructs a restricted non-root ephemeral Pod that stages a logical
// database dump inside the target's own namespace and streams it over the operator relay.
func BuildDatabaseWorkerPod(cfg WorkerPodConfig, opts DatabaseWorkerPodOptions) *corev1.Pod {
	target := opts.Target
	readMode := opts.ReadMode
	if readMode != "mmap" {
		readMode = "standard"
	}

	deadline := cfg.ActiveDeadlineSeconds
	if deadline <= 0 {
		deadline = defaultWorkerDeadlineSec
	}
	if minDeadline := target.TimeoutSeconds + 1800; target.TimeoutSeconds > 0 && minDeadline > deadline {
		deadline = minDeadline
	}

	podName := fmt.Sprintf("pbs-db-%s", opts.SessionHash)
	labels := make(map[string]string, len(target.PodLabels)+3)
	for k, v := range target.PodLabels {
		labels[k] = v
	}
	labels[ManagedByLabel] = ManagedByValue
	labels[ComponentLabel] = "backup-worker"
	labels[SessionLabel] = opts.SessionHash

	annotations := map[string]string{
		BackupIDAnnotation:       opts.BackupID,
		DatabaseTargetAnnotation: target.Namespace + "/" + target.Name,
		SessionCreatedAnnotation: time.Now().UTC().Format(time.RFC3339),
	}
	if opts.StagingPVCName != "" {
		annotations[RestoredPVCAnnotation] = opts.StagingPVCName
	}

	runAsUser := defaultDBWorkerUID
	if target.RunAsUser != nil {
		runAsUser = *target.RunAsUser
	} else if cfg.RunAsUser != nil && *cfg.RunAsUser > 0 {
		runAsUser = *cfg.RunAsUser
	}

	fsGroup := defaultDBWorkerUID
	if target.FSGroup != nil {
		fsGroup = *target.FSGroup
	} else if cfg.FSGroup != nil && *cfg.FSGroup > 0 {
		fsGroup = *cfg.FSGroup
	}

	secCtx := &corev1.SecurityContext{
		RunAsNonRoot:             new(true),
		RunAsUser:                new(runAsUser),
		ReadOnlyRootFilesystem:   new(true),
		AllowPrivilegeEscalation: new(false),
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{"ALL"},
		},
	}

	podSecCtx := &corev1.PodSecurityContext{
		FSGroup: new(fsGroup),
		SeccompProfile: &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		},
	}

	workerImage := resolveDatabaseWorkerImage(cfg, target)
	useInjectedBinary := workerImage != "" && cfg.Image != "" && workerImage != cfg.Image

	args := []string{
		"worker",
		"--mode=" + WorkerModeDatabase,
		"--relay-addr=" + cfg.RelayAdvertiseAddr,
		"--relay-ca-fingerprint=" + cfg.RelayCAFingerprint,
		"--backup-id=" + opts.BackupID,
		"--read-mode=" + readMode,
		"--token-file=" + WorkerTokenFile,
		"--staging-dir=" + WorkerStagingPath,
		"--db-engine=" + target.Engine,
		"--db-host=" + target.Host,
		"--db-port=" + strconv.Itoa(target.Port),
		"--db-tls-mode=" + target.TLSMode,
		"--db-scope=" + target.Scope,
		"--db-secret-dir=" + WorkerDBSecretDir,
		"--db-password-key=" + target.PasswordKey,
		"--db-version-policy=" + target.VersionPolicy,
	}
	if target.Database != "" {
		args = append(args, "--db-name="+target.Database)
	}
	if target.Username != "" {
		args = append(args, "--db-username="+target.Username)
	} else {
		args = append(args, "--db-username-key="+target.UsernameKey)
	}
	if target.CASecretName != "" {
		args = append(args, "--db-ca-file="+WorkerDBCADir+"/"+target.CASecretKey)
	}
	if target.ClientDir != "" {
		args = append(args, "--db-client-dir="+target.ClientDir)
	}

	mounts := []corev1.VolumeMount{
		{Name: "staging", MountPath: WorkerStagingPath},
		{Name: "tmp", MountPath: WorkerTmpPath},
		{Name: "db-secret", MountPath: WorkerDBSecretDir, ReadOnly: true},
		{Name: "relay-token", MountPath: WorkerTokenDir, ReadOnly: true},
	}

	stagingSource := corev1.VolumeSource{
		EmptyDir: &corev1.EmptyDirVolumeSource{},
	}
	if opts.StagingPVCName != "" {
		stagingSource = corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: opts.StagingPVCName,
			},
		}
	} else if target.StagingSizeLimit != "" {
		q := resource.MustParse(target.StagingSizeLimit)
		stagingSource.EmptyDir.SizeLimit = &q
	}

	volumes := []corev1.Volume{
		{Name: "staging", VolumeSource: stagingSource},
		{Name: "tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		{
			Name: "db-secret",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{SecretName: target.SecretName},
			},
		},
		{
			Name: "relay-token",
			VolumeSource: corev1.VolumeSource{
				Projected: &corev1.ProjectedVolumeSource{
					Sources: []corev1.VolumeProjection{
						{
							ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
								Audience:          WorkerTokenAudience,
								ExpirationSeconds: new(int64(3600)),
								Path:              "token",
							},
						},
					},
				},
			},
		},
	}

	if target.CASecretName != "" {
		mounts = append(mounts, corev1.VolumeMount{
			Name:      "db-ca",
			MountPath: WorkerDBCADir,
			ReadOnly:  true,
		})
		volumes = append(volumes, corev1.Volume{
			Name: "db-ca",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{SecretName: target.CASecretName},
			},
		})
	}

	resources := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("100m"),
			corev1.ResourceMemory: resource.MustParse("256Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("1000m"),
			corev1.ResourceMemory: resource.MustParse("1Gi"),
		},
	}
	if target.Resources != nil {
		if len(target.Resources.Requests) > 0 {
			resources.Requests = target.Resources.Requests.DeepCopy()
		}
		if len(target.Resources.Limits) > 0 {
			resources.Limits = target.Resources.Limits.DeepCopy()
		}
	}

	mainContainer := corev1.Container{
		Name:            WorkerContainerName,
		Image:           workerImage,
		ImagePullPolicy: corev1.PullIfNotPresent,
		Args:            args,
		Env: []corev1.EnvVar{
			{Name: "HOME", Value: WorkerTmpPath},
			{Name: "TMPDIR", Value: WorkerTmpPath},
		},
		VolumeMounts:    mounts,
		SecurityContext: secCtx,
		Resources:       resources,
	}

	var initContainers []corev1.Container
	if useInjectedBinary {
		mainContainer.Command = []string{WorkerBinDir + "/pbs-plus-operator"}
		mainContainer.VolumeMounts = append(mainContainer.VolumeMounts, corev1.VolumeMount{
			Name:      "pbs-bin",
			MountPath: WorkerBinDir,
			ReadOnly:  true,
		})
		volumes = append(volumes, corev1.Volume{
			Name:         "pbs-bin",
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
		})
		initContainers = []corev1.Container{
			{
				Name:            "copy-operator-binary",
				Image:           cfg.Image,
				ImagePullPolicy: corev1.PullIfNotPresent,
				Args:            []string{"copy-binary", WorkerBinDir + "/pbs-plus-operator"},
				VolumeMounts: []corev1.VolumeMount{
					{Name: "pbs-bin", MountPath: WorkerBinDir},
				},
				SecurityContext: secCtx.DeepCopy(),
			},
		}
	}

	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        podName,
			Namespace:   target.Namespace,
			Labels:      labels,
			Annotations: annotations,
		},
		Spec: corev1.PodSpec{
			ServiceAccountName:           target.ServiceAccountName,
			AutomountServiceAccountToken: new(false),
			RestartPolicy:                corev1.RestartPolicyNever,
			ActiveDeadlineSeconds:        new(deadline),
			SecurityContext:              podSecCtx,
			InitContainers:               initContainers,
			Containers:                   []corev1.Container{mainContainer},
			Volumes:                      volumes,
		},
	}
}

func resolveDatabaseWorkerImage(cfg WorkerPodConfig, target DatabaseTargetInfo) string {
	if target.ClientImage != "" {
		return target.ClientImage
	}
	switch target.Engine {
	case DBEnginePostgreSQL:
		if cfg.PGWorkerImage != "" {
			return cfg.PGWorkerImage
		}
	case DBEngineMySQL:
		if cfg.MySQLWorkerImage != "" {
			return cfg.MySQLWorkerImage
		}
	case DBEngineMariaDB:
		if cfg.MariaDBWorkerImage != "" {
			return cfg.MariaDBWorkerImage
		}
	}
	return cfg.Image
}

// CopyBinary copies the running pbs-plus-operator binary into dst for custom client image injection.
func CopyBinary(dst string) error {
	if strings.TrimSpace(dst) == "" {
		return errors.New("destination path is required")
	}
	src, err := os.Executable()
	if err != nil {
		return fmt.Errorf("locate current executable: %w", err)
	}
	in, err := os.Open(src)
	if err != nil {
		return fmt.Errorf("open executable %s: %w", src, err)
	}
	defer func() { _ = in.Close() }()

	tmp := dst + ".tmp"
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
	if err != nil {
		return fmt.Errorf("create temporary binary %s: %w", tmp, err)
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("copy binary to %s: %w", tmp, err)
	}
	if err := out.Chmod(0o755); err != nil {
		_ = out.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("chmod binary %s: %w", tmp, err)
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("close temporary binary %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("install binary %s: %w", dst, err)
	}
	return nil
}

// RunDatabaseWorker dumps the configured PostgreSQL/MySQL/MariaDB target into a local staging directory,
// connects over the operator relay, and serves the staged manifest.json + SQL archive until completion.
func RunDatabaseWorker(ctx context.Context, cfg DatabaseWorkerRuntimeConfig) error {
	termPath := cfg.TerminationLogPath
	if termPath == "" {
		termPath = WorkerTerminationLog
	}
	fail := func(err error) error {
		writeTerminationMessage(termPath, err)
		return err
	}

	if cfg.StagingDir == "" {
		cfg.StagingDir = WorkerStagingPath
	}
	if cfg.SecretDir == "" {
		cfg.SecretDir = WorkerDBSecretDir
	}
	if cfg.PasswordKey == "" {
		cfg.PasswordKey = "password"
	}
	if cfg.Scope == "" {
		cfg.Scope = "server"
	}
	if cfg.VersionPolicy == "" {
		cfg.VersionPolicy = database.VersionPolicyBestEffort
	}

	username := strings.TrimSpace(cfg.Username)
	if username == "" {
		if cfg.UsernameKey == "" {
			cfg.UsernameKey = "username"
		}
		rawUser, err := os.ReadFile(filepath.Join(cfg.SecretDir, cfg.UsernameKey))
		if err != nil {
			return fail(fmt.Errorf("read database username secret key %q: %w", cfg.UsernameKey, err))
		}
		username = strings.TrimSpace(string(rawUser))
	}
	if username == "" {
		return fail(errors.New("database username is empty"))
	}

	rawPass, err := os.ReadFile(filepath.Join(cfg.SecretDir, cfg.PasswordKey))
	if err != nil {
		return fail(fmt.Errorf("read database password secret key %q: %w", cfg.PasswordKey, err))
	}
	password := strings.TrimRight(string(rawPass), "\r\n")

	if cfg.CAFile != "" {
		if _, err := os.Stat(cfg.CAFile); err != nil {
			return fail(fmt.Errorf("stat database CA certificate %s: %w", cfg.CAFile, err))
		}
	}

	dbTarget := database.Target{
		Host:             cfg.Host,
		Port:             cfg.Port,
		Username:         username,
		TLSMode:          cfg.TLSMode,
		CACertificate:    cfg.CAFile,
		DefaultClientDir: cfg.ClientDir,
	}
	switch strings.ToLower(cfg.Engine) {
	case DBEnginePostgreSQL:
		dbTarget.Engine = database.EnginePostgreSQL
		dbTarget.ClientFamily = database.FamilyPostgreSQL
	case DBEngineMariaDB:
		dbTarget.Engine = database.EngineMySQL
		dbTarget.ClientFamily = database.FamilyMariaDB
	case DBEngineMySQL:
		dbTarget.Engine = database.EngineMySQL
		dbTarget.ClientFamily = database.FamilyMySQL
	default:
		return fail(fmt.Errorf("unsupported database engine %q", cfg.Engine))
	}

	logWriter := &workerLogWriter{backupID: cfg.BackupID}
	selector := cfg.selectBundle
	if selector == nil {
		selector = database.SelectClientBundleWithPolicy
	}
	bundle, serverVer, err := selector(ctx, dbTarget, password, cfg.VersionPolicy, logWriter)
	if err != nil {
		return fail(fmt.Errorf("select database client bundle: %w", err))
	}

	log.Info("staging logical database dump",
		"backupID", cfg.BackupID,
		"engine", cfg.Engine,
		"host", cfg.Host,
		"scope", cfg.Scope,
		"clientVersion", bundle.Version,
		"serverVersion", serverVer.String(),
	)

	staged, err := database.StageDump(ctx, cfg.StagingDir, dbTarget, password, database.DumpOptions{
		Scope:     cfg.Scope,
		Database:  cfg.Database,
		LogWriter: logWriter,
	}, bundle)
	if err != nil {
		return fail(fmt.Errorf("stage database dump: %w", err))
	}
	defer func() {
		if cErr := staged.Cleanup(); cErr != nil {
			log.Error(cErr, "failed removing database staging directory", "backupID", cfg.BackupID)
		}
	}()

	if len(staged.Manifest.Failed) > 0 {
		log.Warn("database dump skipped failed databases", "backupID", cfg.BackupID, "databases", staged.Manifest.Failed)
	}

	rtCfg := cfg.WorkerRuntimeConfig
	rtCfg.Root = staged.ArchiveDir
	if err := RunWorker(ctx, rtCfg); err != nil {
		return fail(err)
	}
	return nil
}

type workerLogWriter struct {
	backupID string
}

func (w *workerLogWriter) Write(p []byte) (int, error) {
	for line := range strings.SplitSeq(strings.TrimSuffix(string(p), "\n"), "\n") {
		line = strings.TrimSpace(line)
		if line != "" {
			log.Info("database client output", "backupID", w.backupID, "line", line)
		}
	}
	return len(p), nil
}

func writeTerminationMessage(path string, err error) {
	if path == "" || err == nil {
		return
	}
	msg := err.Error()
	const maxLen = 3500
	if len(msg) > maxLen {
		msg = msg[:maxLen]
	}
	_ = os.WriteFile(path, []byte(msg), 0o644)
}
