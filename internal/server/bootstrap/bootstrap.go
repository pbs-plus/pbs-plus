//go:build linux

package bootstrap

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/crypto"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/backup"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs/jobdb"
	"github.com/pbs-plus/pbs-plus/internal/server/mtf"
	"github.com/pbs-plus/pbs-plus/internal/server/outpost"
	"github.com/pbs-plus/pbs-plus/internal/server/outposttunnel"
	"github.com/pbs-plus/pbs-plus/internal/server/restore"
	"github.com/pbs-plus/pbs-plus/internal/server/rpc/jobrpc"
	"github.com/pbs-plus/pbs-plus/internal/server/rpc/mountrpc"
	"github.com/pbs-plus/pbs-plus/internal/server/s3repo"
	"github.com/pbs-plus/pbs-plus/internal/server/scheduler"
	"github.com/pbs-plus/pbs-plus/internal/server/snapshotmount"
	"github.com/pbs-plus/pbs-plus/internal/server/verification"
	"github.com/pbs-plus/pbs-plus/internal/server/vfs"
)

// Services groups long-lived runtime subsystems returned by bootstrap.Run.
type Services struct {
	Scheduler *scheduler.Scheduler
	Engine    *jobs.Engine
	MountDone <-chan struct{}
}

// Run starts background job execution, RPC servers, outposts, and scheduler,
// tying primary-only endpoints to serveCtx and drainable job execution/mounts to appCtx.
func Run(appCtx, serveCtx context.Context, app *application.Runtime) (*Services, error) {
	setMemLimit(appCtx)
	secKeyPath := "/etc/proxmox-backup/pbs-plus/.key"

	if _, err := os.Lstat(secKeyPath); err != nil {
		key, err := crypto.SecureRandomString(48)
		if err != nil {
			log.Error(err, "")
		} else {
			if err := os.WriteFile(secKeyPath, []byte(key), 0o600); err != nil {
				log.Error(err, "")
			}
		}
	}

	secKey, err := os.ReadFile(secKeyPath)
	if err != nil {
		return nil, fmt.Errorf("failed to read .key: %w", err)
	}

	err = app.CertManager.Validate()
	if err != nil {
		return nil, fmt.Errorf("failed to generate local CA and server cert: %w", err)
	}
	go watchCARotation(serveCtx, app)

	// Initialize token manager
	tokenManager, err := crypto.NewTokenManager(crypto.TokenConfig{
		TokenExpiration: conf.AuthTokenExpiration,
		SecretKey:       string(secKey),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to initialize token manager: %w", err)
	}
	app.CoreDB.TokenManager = tokenManager

	if err := cleanupStaleMounts(appCtx); err != nil {
		log.Error(err, "failed to cleanup stale mounts")
	}
	if err := cleanupStaleMountSockets(); err != nil {
		log.Error(err, "failed to cleanup stale mount sockets")
	}

	mountDone := make(chan struct{})
	go func() {
		defer close(mountDone)
		backoff := 100 * time.Millisecond
		const maxBackoff = 30 * time.Second
		for {
			select {
			case <-appCtx.Done():
				return
			default:
				if err := mountrpc.RunServer(appCtx, conf.MountSocketPath, app); err != nil {
					if appCtx.Err() != nil {
						return
					}
					log.Error(err, "mount rpc server failed, restarting")
					select {
					case <-appCtx.Done():
						return
					case <-time.After(backoff):
					}
					backoff *= 2
					if backoff > maxBackoff {
						backoff = maxBackoff
					}
				} else {
					backoff = 100 * time.Millisecond
				}
			}
		}
	}()

	engineDB, err := jobdb.Open("") //nolint:contextcheck
	if err != nil {
		return nil, fmt.Errorf("opening workflow engine database: %w", err)
	}
	engine, err := jobs.NewEngine(engineDB, jobs.EngineConfig{MaxConcurrent: conf.MaxConcurrentClients})
	if err != nil {
		return nil, fmt.Errorf("creating workflow engine: %w", err)
	}
	if err := registerWorkflows(engine, app); err != nil {
		return nil, fmt.Errorf("registering workflow runners: %w", err)
	}
	if err := engine.Start(appCtx); err != nil {
		return nil, fmt.Errorf("starting workflow engine: %w", err)
	}
	app.Engine = engine
	go snapshotmount.FollowLatestProfiles(serveCtx, engine)
	if err := s3repo.MigrateLegacyOutposts(); err != nil {
		log.Error(err, "migrating s3 outposts to repositories")
	}
	s3repo.StartAll(serveCtx)
	outpost.SetAgentPlacement(outposttunnel.New(app.Agents))
	outpost.StartAll(serveCtx)
	go snapshotmount.ReattachOutposts(serveCtx)
	go func() {
		<-serveCtx.Done()
		outpost.StopAll()
		s3repo.StopAll()
	}()
	s := scheduler.NewScheduler(serveCtx, app)
	s.Start()
	app.OnBackupComplete = s.TriggerPendingVerifications

	go func() {
		backoff := 100 * time.Millisecond
		const maxBackoff = 30 * time.Second
		for {
			select {
			case <-serveCtx.Done():
				return
			default:
				if err := jobrpc.RunServer(serveCtx, conf.JobMutateSocketPath, engine, app); err != nil {
					log.Error(err, "backup rpc server failed, restarting")
					t := time.NewTimer(backoff)
					select {
					case <-t.C:
					case <-serveCtx.Done():
						t.Stop()
						return
					}
					backoff *= 2
					if backoff > maxBackoff {
						backoff = maxBackoff
					}
				} else {
					backoff = 100 * time.Millisecond
				}
			}
		}
	}()

	return &Services{
		Scheduler: s,
		Engine:    engine,
		MountDone: mountDone,
	}, nil
}

// watchCARotation re-runs CA validation so rotation starts inside the grace window without a restart.
func watchCARotation(ctx context.Context, app *application.Runtime) {
	ticker := time.NewTicker(6 * time.Hour)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := app.CertManager.Validate(); err != nil {
				log.Error(err, "periodic CA validation failed")
			}
		}
	}
}

func registerWorkflows(engine *jobs.Engine, app *application.Runtime) error {
	if err := backup.Register(engine, app); err != nil {
		return fmt.Errorf("registering backup workflow: %w", err)
	}
	if err := restore.Register(engine, app); err != nil {
		return fmt.Errorf("registering restore workflow: %w", err)
	}
	if err := verification.Register(engine, app); err != nil {
		return fmt.Errorf("registering verification workflow: %w", err)
	}
	if err := mtf.RegisterMigration(engine, app); err != nil {
		return fmt.Errorf("registering mtf migration workflow: %w", err)
	}
	if err := mtf.RegisterScan(engine, app); err != nil {
		return fmt.Errorf("registering mtf scan workflow: %w", err)
	}
	if err := snapshotmount.Register(engine); err != nil {
		return fmt.Errorf("registering snapshot mount workflows: %w", err)
	}
	return nil
}

func cleanupStaleMounts(ctx context.Context) error {
	return cleanupStaleMountsIn(conf.AgentMountBasePath, conf.MountLockDir, func(mountPoint string) error {
		return unmountMountPoint(ctx, mountPoint)
	})
}

func unmountMountPoint(ctx context.Context, mountPoint string) error {
	umount := exec.CommandContext(ctx, "umount", "-lf", mountPoint)
	umount.Env = os.Environ()
	return umount.Run()
}

func cleanupStaleMountsIn(mountBaseDir, lockDir string, unmount func(string) error) error {
	if err := os.MkdirAll(mountBaseDir, 0o700); err != nil {
		return fmt.Errorf("failed to create agent mount base path: %w", err)
	}

	entries, err := os.ReadDir(mountBaseDir)
	if err != nil {
		return fmt.Errorf("failed to read agent mount base path: %w", err)
	}

	for _, entry := range entries {
		name := entry.Name()
		if vfs.IsMountLocked(lockDir, name) {
			log.Debug("skipping active locked mount during startup cleanup", "mount", name)
			continue
		}

		mountPoint := filepath.Join(mountBaseDir, name)
		if unmount != nil {
			if err := unmount(mountPoint); err != nil {
				log.Error(err, "failed to unmount stale mount", "mountPoint", mountPoint)
			}
		}
		if err := os.RemoveAll(mountPoint); err != nil {
			log.Error(err, "failed to remove stale mount directory", "mountPoint", mountPoint)
		}
		if lockDir != "" {
			lockFile := filepath.Join(lockDir, name+".lock")
			if err := os.Remove(lockFile); err != nil && !os.IsNotExist(err) {
				log.Error(err, "failed to remove stale mount lock", "lockFile", lockFile)
			}
		}
	}

	return nil
}

func cleanupStaleMountSockets() error {
	return cleanupStaleMountSocketsIn(filepath.Dir(conf.MountSocketPath), func(pid int) bool {
		_, err := os.Stat(fmt.Sprintf("/proc/%d", pid))
		return err == nil
	})
}

func cleanupStaleMountSocketsIn(runDir string, pidAlive func(int) bool) error {
	entries, err := os.ReadDir(runDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("failed to scan mount socket dir %s: %w", runDir, err)
	}

	const (
		prefix = "pbs_agent_mount_"
		suffix = ".sock"
	)
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, suffix) {
			continue
		}
		pidStr := strings.TrimSuffix(strings.TrimPrefix(name, prefix), suffix)
		pid, err := strconv.Atoi(pidStr)
		if err != nil || pid <= 0 {
			continue
		}
		if pidAlive != nil && pidAlive(pid) {
			continue
		}
		sockPath := filepath.Join(runDir, name)
		if err := os.Remove(sockPath); err != nil && !os.IsNotExist(err) {
			log.Error(err, "failed to remove stale mount socket", "socket", sockPath)
		}
	}

	return nil
}
