package cli

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"runtime/debug"
	"strconv"
	"sync"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/agent"
	"github.com/pbs-plus/pbs-plus/internal/agent/allowedroots"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/pxar"
	"github.com/pbs-plus/pbs-plus/internal/safemap"
	"github.com/pbs-plus/pbs-plus/internal/validate"
)

const restoreDrainTimeout = 5 * time.Second

var (
	activeRestoreSessions *safemap.Map[string, *restoreSession]
)

func init() {
	activeRestoreSessions = safemap.New[string, *restoreSession]()
}

type restoreSession struct {
	restoreID    string
	ctx          context.Context
	cancel       context.CancelFunc
	store        *agent.RestoreStore
	once         sync.Once
	remoteClient *pxar.Client
}

func (s *restoreSession) Close() {
	log.Info("session: closing")
	s.once.Do(func() {
		if s.remoteClient != nil {
			log.Info("session: closing remote client")
			if err := s.remoteClient.Close(); err != nil {
				log.Error(err, "session: close remote client failed")
			}
		}
		if s.store != nil {
			if err := s.store.EndRestore(s.restoreID); err != nil {
				log.Warn("session: end restore returned error", "error", err.Error())
			}
		}
		activeRestoreSessions.Del(s.restoreID)
		s.cancel()
	})
	log.Info("session: closed")
}

func cmdRestore(restoreID *string, srcPath *string, destPath *string, restoreMode *int) {
	if *restoreID == "" || *srcPath == "" || *destPath == "" {
		log.Error(errors.New("missing required flags"), "restore: validation failed")
		os.Exit(1)
	}
	LoadAllowedRoots()
	if err := allowedroots.Check(*destPath); err != nil {
		log.Error(err, "restore: destination outside allowed roots", "destPath", *destPath)
		os.Exit(1)
	}

	if err := validate.ValidateJobID(*restoreID); err != nil {
		log.Error(err, "restore: restore id validation failed")
		os.Exit(1)
	}

	log.L = log.WithScope(log.Scope{RestoreID: *restoreID})

	if err := validate.ValidateRestorePath("srcPath", *srcPath); err != nil {
		log.Error(err, "restore: src path validation failed")
		os.Exit(1)
	}

	if err := validate.ValidateRestorePath("destPath", *destPath); err != nil {
		log.Error(err, "restore: dest path validation failed")
		os.Exit(1)
	}

	var mode pxar.RestoreMode

	if restoreMode != nil {
		mode = pxar.RestoreMode(*restoreMode)
	} else {
		mode = pxar.RestoreModeNormal
	}

	address, tlsConfig, err := loadARPCConfig(cmdModeRestore)
	if err != nil {
		log.Error(err, "CmdRestore: config load failed")
		os.Exit(1)
	}
	headers := http.Header{}
	headers.Add("X-PBS-Plus-RestoreID", *restoreID)

	ctx, cancel := signalContext(cmdModeRestore)
	defer cancel()

	var wg sync.WaitGroup
	var restoreInitiatedOnce sync.Once
	restoreDone := make(chan struct{})

	wg.Go(func() {
		defer log.Info("restore: arpc session handler shutting down")
		log.Info("restore: attempting connection")

		session, err := arpc.ConnectToServer(ctx, address, headers, tlsConfig)
		if err != nil {
			log.Error(err, "Connection failed, exiting")
			cancel()
			return
		}
		defer session.Close()

		router := arpc.NewRouter()
		router.Handle("server_ready", func(req *arpc.Request) (arpc.Response, error) {
			restoreInitiatedOnce.Do(func() {
				go func() {
					defer close(restoreDone)
					// Top-level panic recovery: worker panics are already recovered
					// inside restoreNormal, but this catches setup/teardown too. Log
					// the full stack to the Windows Event Log and stderr (forwarded
					// leaked .pxar-restore-* temps.
					defer func() {
						if r := recover(); r != nil {
							perr := fmt.Errorf("restore panic: %v\n%s", r, debug.Stack())
							log.Error(perr, "restore: panicked")
						}
					}()
					err := Restore(session, *restoreID, *srcPath, *destPath, mode)
					if err != nil {
						log.Error(err, "restore: execution failed")
						cancel()
						return
					}
					log.Info("restore: completed successfully")
					cancel()
				}()
			})
			return arpc.Response{Status: 200, Message: "success"}, nil
		})

		session.SetRouter(router)
		log.Info("aRPC connection established")

		if err := session.Serve(); err != nil {
			log.Warn("aRPC connection lost")
		} else {
			log.Info("aRPC session serve returned normally")
		}

		cancel()
	})

	wg.Wait()

	select {
	case <-restoreDone:
	case <-time.After(restoreDrainTimeout):
	}

	if session, ok := activeRestoreSessions.Get(*restoreID); ok {
		session.Close()
	}
	log.Info("restore: finished")
}

func ExecRestore(id, srcPath, destPath string, mode int) (*exec.Cmd, error) {
	log.Info("restore: exec begin")
	if err := validate.ValidateJobID(id); err != nil {
		log.Error(err, "restore: restore id validation failed")
		return nil, fmt.Errorf("invalid restoreID: %w", err)
	}

	if err := validate.ValidateRestorePath("srcPath", srcPath); err != nil {
		log.Error(err, "restore: src path validation failed")
		return nil, fmt.Errorf("invalid srcPath: %w", err)
	}

	if err := validate.ValidateRestorePath("destPath", destPath); err != nil {
		log.Error(err, "restore: dest path validation failed")
		return nil, fmt.Errorf("invalid destPath: %w", err)
	}

	child, err := forkChild(
		cmdModeRestore,
		id,
		"--restoreMode="+strconv.Itoa(mode),
		"--srcPath="+srcPath,
		"--destPath="+destPath,
	)
	if err != nil {
		log.Error(err, "ExecRestore: forkChild failed")
		return nil, err
	}

	startChildLogRelay(cmdModeRestore, child.stdout, child.stderr, nil)
	log.Info("restore: returning to parent", "pid", child.cmd.Process.Pid)

	return child.cmd, nil
}

func Restore(rpcSess *arpc.StreamPipe, restoreID, source, dest string, mode pxar.RestoreMode) error {
	log.Info("restore: begin")
	if err := validate.ValidateJobID(restoreID); err != nil {
		log.Error(err, "restore: restore id validation failed")
		return fmt.Errorf("invalid restoreID: %w", err)
	}

	if err := validate.ValidateRestorePath("source", source); err != nil {
		log.Error(err, "Restore: source validation failed")
		return fmt.Errorf("invalid source: %w", err)
	}

	if err := validate.ValidateRestorePath("dest", dest); err != nil {
		log.Error(err, "Restore: dest validation failed")
		return fmt.Errorf("invalid dest: %w", err)
	}

	store, err := agent.NewRestoreStore()
	if err != nil {
		log.Error(err, "Restore: NewRestoreStore failed")
		return err
	}
	if existingSession, ok := activeRestoreSessions.Get(restoreID); ok {
		log.Info("restore: closing existing session")
		existingSession.Close()
		if err := store.EndRestore(restoreID); err != nil {
			log.Error(err, "")
		}
	}

	sessionCtx, cancel := context.WithCancel(context.Background())
	session := &restoreSession{
		restoreID: restoreID,
		ctx:       sessionCtx,
		cancel:    cancel,
		store:     store,
	}
	activeRestoreSessions.Set(restoreID, session)

	defer session.Close()

	if hasActive, err := store.HasActiveRestoreForJob(restoreID); hasActive || err != nil {
		if err != nil {
			log.Error(err, "Restore: HasActiveRestoreForRestore failed")
			return err
		}
		log.Info("restore: ending previous active restore")
		if err := store.EndRestore(restoreID); err != nil {
			log.Error(err, "")
		}
	}

	if err := store.StartRestore(restoreID); err != nil {
		log.Error(err, "Restore: StartRestore failed")
		return err
	}

	client := pxar.NewRemoteClient(rpcSess, restoreID)
	if client == nil {
		log.Error(errors.New("client is nil"), "Restore: NewRemoteClient returned nil")
		return fmt.Errorf("client is nil")
	}
	session.remoteClient = client
	log.Info("restore: client registered, session ready")
	err = pxar.RestoreWithOptions(session.ctx, client, []string{source}, pxar.RestoreOptions{
		DestDir: dest,
		Mode:    mode,
	})
	if err != nil {
		return err
	}

	return nil
}
