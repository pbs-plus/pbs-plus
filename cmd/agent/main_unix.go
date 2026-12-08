//go:build agent && unix

package main

import (
	"context"
	"errors"
	"fmt"
	stdlog "log"
	"os"
	"runtime/debug"
	"sync"
	"time"

	"github.com/kardianos/service"
	"github.com/pbs-plus/pbs-plus/internal/agent"
	"github.com/pbs-plus/pbs-plus/internal/agent/allowedroots"
	"github.com/pbs-plus/pbs-plus/internal/agent/binswap"
	"github.com/pbs-plus/pbs-plus/internal/agent/cli"
	"github.com/pbs-plus/pbs-plus/internal/agent/lifecycle"
	"github.com/pbs-plus/pbs-plus/internal/agent/migration"
	"github.com/pbs-plus/pbs-plus/internal/agent/registry"
	"github.com/pbs-plus/pbs-plus/internal/agent/updater"
	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/crypto"
	"github.com/pbs-plus/pbs-plus/internal/log"

	_ "net/http/pprof"
)

var Version = "v0.0.0"

type pbsService struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func (p *pbsService) Start(s service.Service) error {
	if os.Getenv("PBS_PLUS_DISABLE_AUTO_UPDATE") != "true" && os.Getenv("PBS_PLUS__I_AM_INSIDE_CONTAINER") != "true" {
		_, _ = updater.New(updater.Config{
			MinConstraint:  ">= 0.52.0",
			PollInterval:   2 * time.Minute,
			FetchOnStart:   true,
			UpgradeConfirm: func(v string) bool { return true },
			Exit: func(err error) {
				if err != nil {
					log.Error(err, "updater exiting with error")
				}
				log.Info("exiting for service manager to restart with updated binary")
				os.Exit(1)
			},
			Service:        s,
			Context:        p.ctx,
			BootstrapReady: lifecycle.BootstrapReady(),
		})
		// Register a singleton updater (no polling) so the server can still
		// push updates on demand via aRPC.
		_, _ = updater.New(updater.Config{
			MinConstraint:  ">= 0.52.0",
			PollInterval:   0,
			FetchOnStart:   false,
			UpgradeConfirm: func(v string) bool { return true },
			Exit: func(err error) {
				if err != nil {
					log.Error(err, "updater exiting with error")
				}
				log.Info("exiting for service manager to restart with updated binary")
				os.Exit(1)
			},
			Service: s,
			Context: p.ctx,
		})
	}
	go p.run()
	return nil
}

func (p *pbsService) run() {
	_ = log.L.SetServiceLogger()
	_ = registry.CreateEntryIfNotExists(&registry.RegistryEntry{Path: registry.CONFIG, Key: "ServerURL", Value: os.Getenv("PBS_PLUS_INIT_SERVER_URL")})
	_ = registry.CreateEntryIfNotExists(&registry.RegistryEntry{Path: registry.CONFIG, Key: "BootstrapToken", Value: os.Getenv("PBS_PLUS_INIT_BOOTSTRAP_TOKEN")})
	_ = registry.CreateEntryIfNotExists(&registry.RegistryEntry{Path: registry.CONFIG, Key: "ServerCAFingerprint", Value: os.Getenv("PBS_PLUS_INIT_SERVER_CA_FINGERPRINT")})
	if roots := os.Getenv("PBS_PLUS_INIT_ALLOWED_ROOTS"); roots != "" {
		_ = registry.CreateEntryIfNotExists(&registry.RegistryEntry{Path: registry.CONFIG, Key: allowedroots.ConfigKey, Value: roots})
	}

	if err := lifecycle.WaitForServerURL(p.ctx); err != nil {
		return
	}
	if err := allowedroots.Load(); err != nil {
		log.Error(err, "allowed roots")
	}

	for {
		log.Info("waiting for bootstrap")

		if err := lifecycle.WaitForBootstrap(p.ctx); err != nil {
			return
		}
		log.Info("bootstrap complete, starting session")

		if store, err := agent.NewBackupStore(); err == nil {
			_ = store.ClearAll()
		}

		innerCtx, innerCancel := context.WithCancel(p.ctx)

		var innerWg sync.WaitGroup

		innerWg.Go(func() {
			ticker := time.NewTicker(time.Hour)
			defer ticker.Stop()
			for {
				select {
				case <-innerCtx.Done():
					return
				case <-ticker.C:
					if err := agent.RenewCertificateIfExpiring(); err != nil {
						log.Error(err, "certificate renewal failed")
					}
				}
			}
		})

		driveErrCh := make(chan error, 1)
		innerWg.Go(func() {
			defer close(driveErrCh)
			if err := lifecycle.UpdateDrives(); err != nil {
				if lifecycle.IsHostNotExpected(err) {
					select {
					case driveErrCh <- err:
					default:
					}
					return
				}
			}
			ticker := time.NewTicker(agent.ComputeDelay())
			defer ticker.Stop()
			for {
				select {
				case <-innerCtx.Done():
					return
				case <-ticker.C:
					if err := lifecycle.UpdateDrives(); err != nil {
						if lifecycle.IsHostNotExpected(err) {
							select {
							case driveErrCh <- err:
							default:
							}
							return
						}
					}
					ticker.Reset(agent.ComputeDelay())
				}
			}
		})

		certErrCh, err := lifecycle.ConnectARPC(innerCtx, Version)
		if err != nil {
			log.Error(err,
				"failed to start arpc connection")

			innerCancel()
			innerWg.Wait()

			select {
			case <-p.ctx.Done():
				return
			case <-time.After(10 * time.Second):
				continue
			}
		}

		select {
		case <-p.ctx.Done():
			innerCancel()
			innerWg.Wait()
			return

		case err := <-driveErrCh:
			innerCancel()
			innerWg.Wait()
			log.Error(err,
				"host not expected by server (detected via HTTP), waiting for re-bootstrap")

			select {
			case <-p.ctx.Done():
				return
			case <-time.After(5 * time.Minute):
			}

		case certErr, ok := <-certErrCh:
			innerCancel()
			innerWg.Wait()

			if !ok {
				return
			}

			if errors.Is(certErr, lifecycle.ErrHostNotExpected) {
				log.Error(certErr,
					"host not expected by server, waiting for re-bootstrap")

				select {
				case <-p.ctx.Done():
					return
				case <-time.After(5 * time.Minute):
				}
			} else {
				log.Error(certErr,
					"clearing certificates and re-bootstrapping")

				lifecycle.ClearCertificates()

				select {
				case <-p.ctx.Done():
					return
				case <-time.After(5 * time.Second):
				}
			}
		}
	}
}

func (p *pbsService) Stop(s service.Service) error {
	if p.cancel != nil {
		p.cancel()
	}
	done := make(chan struct{})
	go func() { p.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
	}
	return nil
}

func main() {
	pending := updater.CheckPendingOnBoot()

	defer func() {
		if r := recover(); r != nil {
			_ = os.WriteFile("panic.log", fmt.Appendf(nil, "Panic: %v\n%s", r, debug.Stack()), 0644)
			os.Exit(1)
		}
	}()
	conf.Version = Version

	if pending {
		go func() {
			select {
			case <-time.After(binswap.CommitGrace):
				updater.CommitUpdate()
			}
		}()
	}

	if err := crypto.AssertFIPS(); err != nil {
		log.Error(err, "FIPS assertion failed")
		os.Exit(1)
	}

	// This is best-effort; if it fails due to permissions, the agent will fall back
	// to using the legacy paths automatically via initPaths() in conf package.
	_ = migration.TryMigrate()

	cli.Entry()

	svcConfig := &service.Config{
		Name:        "pbs-plus-agent",
		DisplayName: "PBS Plus Agent",
		Description: "Agent for orchestrating backups with PBS Plus",
		UserName:    "pbsplus",
		Option: service.KeyValue{
			"SystemdScript": lifecycle.SYSTEMD_SCRIPT,
			"OpenRCScript":  lifecycle.OPENRC_SCRIPT,
		},
	}
	prg := &pbsService{}
	prg.ctx, prg.cancel = context.WithCancel(context.Background())

	s, err := service.New(prg, svcConfig)
	if err != nil {
		stdlog.Fatal(err)
	}

	if len(os.Args) > 1 {
		if os.Args[1] == "version" {
			fmt.Print(Version)
			return
		}
		if err := service.Control(s, os.Args[1]); err != nil {
			log.Error(err,

				"service control failed", "action", os.Args[1])

			stdlog.Fatal(err)
		}
		return
	}

	dockerEnv := os.Getenv("PBS_PLUS__I_AM_INSIDE_CONTAINER")

	if service.Interactive() || dockerEnv == "true" {
		prg.run()
		return
	}

	err = s.Run()
	if err != nil {
		stdlog.Fatal(err)
	}
}
