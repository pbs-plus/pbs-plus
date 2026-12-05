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
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs"
	"github.com/pbs-plus/pbs-plus/internal/agent/snapshots"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/crypto"
	"github.com/pbs-plus/pbs-plus/internal/log"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	WorkerMountPath          = "/backup"
	WorkerTokenDir           = "/var/run/secrets/pbs-plus"
	WorkerTokenFile          = WorkerTokenDir + "/token"
	WorkerContainerName      = "pbs-plus-worker"
	defaultWorkerDeadlineSec = 12 * 3600
)

// WorkerPodConfig holds cluster-wide defaults for ephemeral backup worker pods.
type WorkerPodConfig struct {
	Image                 string
	RelayAdvertiseAddr    string
	RelayCAFingerprint    string
	RunAsUser             *int64
	FSGroup               *int64
	ActiveDeadlineSeconds int64
}

// WorkerPodOptions holds per-backup-session parameters for constructing a worker Pod.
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
