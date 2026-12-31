//go:build (agent && unix) || windows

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
	"github.com/pbs-plus/pbs-plus/internal/agent/updater"
	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/crypto"
	"github.com/pbs-plus/pbs-plus/internal/log"

	_ "net/http/pprof" //nolint:gosec
)

const (
	updaterMinConstraint = ">= 0.52.0"
	updaterPollInterval  = 2 * time.Minute
	arpcRetryInterval    = 10 * time.Second
	hostNotExpectedWait  = 5 * time.Minute
	rebootstrapRetryWait = 5 * time.Second
	serviceStopTimeout   = 30 * time.Second
)

var Version = "v0.0.0"

type pbsService struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func (p *pbsService) Start(s service.Service) error {
	if shouldInitUpdater() {
		cfg := updater.Config{
			MinConstraint:  updaterMinConstraint,
			UpgradeConfirm: func(v string) bool { return true },
			Exit:           updaterExit,
			Service:        s,
			Context:        p.ctx,
		}
		if autoUpdateEnabled() {
			cfg.PollInterval = updaterPollInterval
			cfg.FetchOnStart = true
			cfg.BootstrapReady = lifecycle.BootstrapReady()
		}
		if _, err := updater.New(cfg); err != nil {
			log.Error(err, "updater initialization failed")
		}
	}
	go p.run()
	return nil
}

func (p *pbsService) run() {
	if err := log.L.SetServiceLogger(); err != nil {
		log.Error(err, "failed to initialize service logger")
	}
	prepareRun()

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

		if store, err := agent.NewBackupStore(); err != nil {
			log.Error(err, "failed to open backup store")
		} else if err := store.ClearAll(); err != nil {
			log.Error(err, "failed to clear active backup sessions")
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
			log.Error(err, "failed to start arpc connection")

			innerCancel()
			innerWg.Wait()

			select {
			case <-p.ctx.Done():
				return
			case <-time.After(arpcRetryInterval):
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
			log.Error(err, "host not expected by server (detected via HTTP), waiting for re-bootstrap")

			select {
			case <-p.ctx.Done():
				return
			case <-time.After(hostNotExpectedWait):
			}

		case certErr, ok := <-certErrCh:
			innerCancel()
			innerWg.Wait()

			if !ok {
				return
			}

			if errors.Is(certErr, lifecycle.ErrHostNotExpected) {
				log.Error(certErr, "host not expected by server, waiting for re-bootstrap")

				select {
				case <-p.ctx.Done():
					return
				case <-time.After(hostNotExpectedWait):
				}
			} else {
				log.Error(certErr, "clearing certificates and re-bootstrapping")

				lifecycle.ClearCertificates()

				select {
				case <-p.ctx.Done():
					return
				case <-time.After(rebootstrapRetryWait):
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
	case <-time.After(serviceStopTimeout):
	}
	return nil
}

func initBoot(checkPending func() bool, assertFIPS func() error) (bool, error) {
	pending := checkPending()
	if err := assertFIPS(); err != nil {
		return pending, err
	}
	return pending, nil
}

func writePanicLog(path, panicValue string, stack []byte) {
	_ = os.WriteFile(path, fmt.Appendf(nil, "Panic: %s\n%s", panicValue, stack), 0o644)
}

func main() {
	pending, err := initBoot(updater.CheckPendingOnBoot, crypto.AssertFIPS)
	if err != nil {
		log.Error(err, "FIPS assertion failed")
		os.Exit(1)
	}

	defer func() {
		if r := recover(); r != nil {
			writePanicLog("panic.log", fmt.Sprint(r), debug.Stack())
			os.Exit(1)
		}
	}()
	conf.Version = Version

	if pending {
		go func() {
			<-time.After(binswap.CommitGrace)
			updater.CommitUpdate()
		}()
	}

	prepareMain()
	cli.Entry()

	prg := &pbsService{}
	prg.ctx, prg.cancel = context.WithCancel(context.Background())

	s, err := service.New(prg, serviceConfig())
	if err != nil {
		stdlog.Fatal(err)
	}

	if len(os.Args) > 1 {
		if os.Args[1] == "version" {
			fmt.Print(Version)
			return
		}
		if err := service.Control(s, os.Args[1]); err != nil {
			log.Error(err, "service control failed", "action", os.Args[1])
			stdlog.Fatal(err)
		}
		return
	}

	if runInteractive() {
		prg.run()
		return
	}

	if err := s.Run(); err != nil {
		stdlog.Fatal(err)
	}
}
