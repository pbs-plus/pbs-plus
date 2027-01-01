package cli

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/agent"
	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs"
	"github.com/pbs-plus/pbs-plus/internal/agent/allowedroots"
	"github.com/pbs-plus/pbs-plus/internal/agent/snapshots"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/crypto"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/safemap"
	"github.com/pbs-plus/pbs-plus/internal/validate"
)

var (
	activeSessions *safemap.Map[string, *backupSession]
)

func init() {
	activeSessions = safemap.New[string, *backupSession]()
}

type backupSession struct {
	backupID string
	ctx      context.Context
	cancel   context.CancelFunc
	store    *agent.BackupStore
	snapshot snapshots.Snapshot
	fs       *agentfs.Server
	once     sync.Once
}

const backupModePrefix = "pbs-plus--child-backup-mode:"

func (s *backupSession) Close() {
	log.Info("session: closing")
	s.once.Do(func() {
		if s.fs != nil {
			log.Info("session: closing agentfs server")
			s.fs.Close()
		}
		if s.snapshot != (snapshots.Snapshot{}) && !s.snapshot.Direct && s.snapshot.Handler != nil {
			log.Info("session: deleting snapshot", "path", s.snapshot.Path)
			if err := s.snapshot.Handler.DeleteSnapshot(s.snapshot); err != nil {
				log.Error(err, "session: delete snapshot failed")
			}
		}
		if s.store != nil {
			if err := s.store.EndBackup(s.backupID); err != nil {
				log.Warn("session: end backup returned error", "error", err.Error())
			}
		}
		activeSessions.Del(s.backupID)
		s.cancel()
	})
	log.Info("session: closed")
}

func cmdBackup(sourceMode, readMode, drive, subpath, backupID *string) {
	if *sourceMode == "" || *drive == "" || *backupID == "" || *readMode == "" {
		log.Error(errors.New("missing required flags"), "backup: validation failed")
		os.Exit(1)
	}
	LoadAllowedRoots()
	if err := allowedroots.Check(filepath.Join(DriveRoot(*drive), *subpath)); err != nil {
		log.Error(err, "backup: source outside allowed roots", "drive", *drive, "subpath", *subpath)
		os.Exit(1)
	}

	if err := validate.ValidateJobID(*backupID); err != nil {
		log.Error(err, "backup: backup id validation failed")
		os.Exit(1)
	}

	log.L = log.WithScope(log.Scope{BackupID: *backupID})

	validSourceModes := map[string]bool{"snapshot": true, "direct": true}
	if !validSourceModes[*sourceMode] {
		log.Error(errors.New("invalid sourceMode"), "CmdBackup: sourceMode validation failed")
		os.Exit(1)
	}

	validReadModes := map[string]bool{"standard": true, "mmap": true}
	if !validReadModes[*readMode] {
		log.Error(errors.New("invalid readMode"), "CmdBackup: readMode validation failed")
		os.Exit(1)
	}

	address, tlsConfig, err := loadARPCConfig(cmdModeBackup)
	if err != nil {
		log.Error(err, "backup: config load failed")
		os.Exit(1)
	}
	headers := http.Header{}
	headers.Add("X-PBS-Plus-BackupID", *backupID)

	ctx, cancel := signalContext(cmdModeBackup)
	defer cancel()

	var wg sync.WaitGroup

	wg.Go(func() {
		defer log.Info("backup: arpc session handler shutting down")

		base := 500 * time.Millisecond
		maxWait := 30 * time.Second
		factor := 2.0
		jitter := 0.2
		backoff := base

		var session *arpc.StreamPipe

		var currentSnap *snapshots.Snapshot
		currentReadMode := *readMode

		for {
			select {
			case <-ctx.Done():
				if session != nil {
					session.Close()
				}
				return
			default:
				log.Info("backup: attempting connection")

				var err error
				session, err = arpc.ConnectToServer(ctx, address, headers, tlsConfig)
				if err != nil {
					if isForbiddenRejection(err) {
						log.Error(err, "backup: authorization failed, shutting down")
						return
					}

					mult := 1 + jitter*(2*crypto.RandomFloat64()-1)
					sleep := min(time.Duration(float64(backoff)*mult), maxWait)
					log.Warn(fmt.Sprintf("Connection failed, retrying in %v", sleep), "error", err.Error())

					timer := time.NewTimer(sleep)
					select {
					case <-ctx.Done():
						timer.Stop()
						return
					case <-timer.C:
						backoff = min(time.Duration(float64(backoff)*factor), maxWait)
						continue
					}
				}
				// Check context AFTER connection to avoid race with cleanup
				select {
				case <-ctx.Done():
					session.Close()
					return
				default:
				}

				session.SetRouter(arpc.NewRouter())
				log.Info("arpc: connection established")
				backoff = base
			}

			if currentSnap == nil {
				snap, backupMode, err := Backup(session, *sourceMode, currentReadMode, *drive, *backupID)
				if err != nil {
					log.Error(err, "backup: initiation failed")
					cancel()
					return
				}
				fmt.Println(backupModePrefix + backupMode)
				currentSnap = snap
				currentReadMode = backupMode
			}

			fs := agentfs.NewServer(*backupID, currentReadMode, *currentSnap)
			router := session.GetRouter()
			if router == nil {
				session.SetRouter(arpc.NewRouter())
				router = session.GetRouter()
			}

			fs.RegisterHandlers(router)
			log.Info("backup: agentfs server registered, session ready",

				"snapshot_path", currentSnap.Path, "mode", currentReadMode)

			if err := session.Serve(); err != nil {
				log.Warn("aRPC connection lost, attempting recovery", "error", err.Error())
				session.Close()
				session = nil

				select {
				case <-ctx.Done():
					return
				default:
				}
			} else {
				return
			}
		}
	})

	wg.Wait()

	if session, ok := activeSessions.Get(*backupID); ok {
		session.Close()
	}
	log.Info("backup: finished")
}

func ExecBackup(sourceMode string, readMode string, drive string, subpath string, backupID string) (*exec.Cmd, string, error) {
	log.Info("backup: exec begin")
	if err := validate.ValidateJobID(backupID); err != nil {
		log.Error(err, "ExecBackup: backupID validation failed")
		return nil, "", fmt.Errorf("invalid backupID: %w", err)
	}

	if sourceMode == "" {
		sourceMode = "snapshot"
	}

	child, err := forkChild(
		cmdModeBackup,
		backupID,
		"--sourceMode="+sourceMode,
		"--readMode="+readMode,
		"--drive="+drive,
		"--subpath="+subpath,
	)
	if err != nil {
		log.Error(err, "ExecBackup: forkChild failed")
		return nil, "", err
	}

	backupMode := make(chan string, 1)

	go func() {
		defer close(backupMode)
		if err := relayLines(child.stdout, func(line string) {
			if mode, found := strings.CutPrefix(line, backupModePrefix); found {
				log.Info("backup: detected mode", "mode", mode)
				select {
				case backupMode <- mode:
				default:
				}
			} else {
				log.Info(line, "forked", true)
			}
		}); err != nil {
			log.Warn("execBackup: stdout scanner error", "error", err.Error())
		}
	}()

	go func() {
		if err := relayLines(child.stderr, func(line string) {
			log.Error(errors.New(line), "", "forked", true)
		}); err != nil {
			log.Warn("execBackup: stderr scanner error", "error", err.Error())
		}
	}()

	rawMode, ok := <-backupMode
	if !ok {
		return child.cmd, "", fmt.Errorf("backup child process exited before reporting mode")
	}
	mode := strings.TrimSpace(rawMode)
	log.Info("backup: returning to parent", "pid", child.cmd.Process.Pid, "mode", mode)

	return child.cmd, mode, nil
}

func Backup(rpcSess *arpc.StreamPipe, sourceMode string, readMode string, drive string, backupID string) (*snapshots.Snapshot, string, error) {
	log.Info("backup: begin")
	if err := validate.ValidateJobID(backupID); err != nil {
		log.Error(err, "Backup: backupID validation failed")
		return nil, "", fmt.Errorf("invalid backupID: %w", err)
	}

	store, err := agent.NewBackupStore()
	if err != nil {
		log.Error(err, "Backup: NewBackupStore failed")
		return nil, "", err
	}
	if existingSession, ok := activeSessions.Get(backupID); ok {
		log.Info("backup: closing existing session")
		existingSession.Close()
		if err := store.EndBackup(backupID); err != nil {
			log.Error(err, "")
		}
	}

	if hasActive, err := store.HasActiveBackupForJob(backupID); hasActive || err != nil {
		if err != nil {
			log.Error(err, "Backup: HasActiveBackupForJob failed")
			return nil, "", err
		}
		log.Info("backup: ending previous active backup")
		if err := store.EndBackup(backupID); err != nil {
			log.Error(err, "")
		}
	}

	if err := store.StartBackup(backupID); err != nil {
		log.Error(err, "Backup: StartBackup failed")
		return nil, "", err
	}

	var snapshot snapshots.Snapshot
	backupMode := sourceMode

	if runtime.GOOS == "windows" {
		switch sourceMode {
		case "direct":
			volName := filepath.VolumeName(fmt.Sprintf("%s:", drive))
			path := volName + "\\"
			snapshot = snapshots.Snapshot{
				Path:        path,
				TimeStarted: time.Now(),
				SourcePath:  drive,
				Direct:      true,
			}
			log.Info("backup: configured direct mode",

				"drive", drive, "path", path)

		default:
			var err error
			snapshot, err = snapshots.Manager.CreateSnapshot(backupID, drive)
			if err != nil && snapshot == (snapshots.Snapshot{}) {
				log.Error(err, "Backup: VSS snapshot failed; switching to direct mode", "drive", drive)
				backupMode = "direct"

				volName := filepath.VolumeName(fmt.Sprintf("%s:", drive))
				path := volName + "\\"

				snapshot = snapshots.Snapshot{
					Path:        path,
					TimeStarted: time.Now(),
					SourcePath:  drive,
					Direct:      true,
				}
			} else {
				log.Info("backup: snapshot created",

					"drive", drive, "path", snapshot.Path)

			}
		}
	} else {
		snapshot = snapshots.Snapshot{
			Path:        "/",
			TimeStarted: time.Now(),
			SourcePath:  "/",
			Direct:      true,
		}
		log.Info("backup: using root snapshot")
	}

	sessionCtx, cancel := context.WithCancel(context.Background())
	session := &backupSession{
		backupID: backupID,
		ctx:      sessionCtx,
		cancel:   cancel,
		store:    store,
		snapshot: snapshot,
	}
	activeSessions.Set(backupID, session)

	return &snapshot, backupMode, nil
}
