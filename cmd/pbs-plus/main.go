//go:build linux

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	stdlog "log"
	"net"
	"net/rpc"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/crypto"
	"github.com/pbs-plus/pbs-plus/internal/host"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/cli"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/backup"
	"github.com/pbs-plus/pbs-plus/internal/server/bootstrap"
	"github.com/pbs-plus/pbs-plus/internal/server/outpost"
	"github.com/pbs-plus/pbs-plus/internal/server/reload"
	"github.com/pbs-plus/pbs-plus/internal/server/rpc/jobrpc"
	"github.com/pbs-plus/pbs-plus/internal/server/s3repo"
	"github.com/pbs-plus/pbs-plus/internal/server/web"
)

var Version = "v0.0.0"

func init() {
	conf.IsServer = true
	conf.InitBuffers()
}

type arrayFlags []string

func (i *arrayFlags) String() string {
	return fmt.Sprintf("%v", *i)
}

func (i *arrayFlags) Set(value string) error {
	*i = append(*i, value)
	return nil
}

func main() {
	if code := runMain(); code != 0 {
		os.Exit(code)
	}
}

func runMain() int {
	appCtx, appCancel := context.WithCancel(context.Background())
	defer appCancel()

	serveCtx, serveCancel := context.WithCancel(appCtx)
	defer serveCancel()

	var extExclusions arrayFlags
	var backupsRun arrayFlags
	var restoresRun arrayFlags
	flag.Var(&backupsRun, "backup-job", "Backup ID/s to execute")
	flag.Var(&restoresRun, "restore-job", "Restore ID/s to execute")
	_ = flag.String("retry", "", "Current attempt number") // legacy flag, no-op
	webRun := flag.Bool("web", false, "Backup executed from Web UI")
	stop := flag.Bool("stop", false, "Stop Job ID instead of executing")
	flag.Var(&extExclusions, "skip", "Extra exclusions")
	flag.Parse()

	argsWithoutProg := os.Args[1:]

	if len(argsWithoutProg) > 0 && argsWithoutProg[0] == "clean-task-logs" {
		runCleanTaskLogs()
		return 0
	}
	if len(argsWithoutProg) > 0 && argsWithoutProg[0] == "reload" {
		return runReloadCommand()
	}

	if err := crypto.AssertFIPS(); err != nil {
		log.Error(err, "FIPS assertion failed")
		return 1
	}

	log.L.Server = true
	if err := log.L.SetServiceLogger(); err != nil {
		log.Error(err, "")
	}
	_ = cli.GetToken()

	app, err := application.New(appCtx, nil)
	if err != nil {
		log.Error(err, "failed to initialize store")
		return 0
	}

	if len(backupsRun) > 0 || len(restoresRun) > 0 {
		runOneShotJobs(appCtx, app, backupsRun, restoresRun, extExclusions, *stop, *webRun)
		return 0
	}

	// Isolate mountrpc Unix socket per daemon PID so an upgrading replacement
	// never overwrites the socket used by a draining predecessor's active mounts.
	conf.MountSocketPath = fmt.Sprintf("/var/run/pbs_agent_mount_%d.sock", os.Getpid())

	inherited, err := reload.AdoptFromEnv()
	if err != nil {
		log.Error(err, "failed to adopt reload listeners")
		return 1
	}

	if err := validateEnvironment(); err != nil {
		log.Error(err, "")
		if inherited.IsReload() {
			return 1
		}
		return 0
	}

	hbsHandle, err := web.ModifyPBSHandlebars(
		"/usr/share/javascript/proxmox-backup/index.hbs",
		"/usr/share/javascript/proxmox-backup/js",
	)
	if err != nil {
		log.Error(err, "failed to mount modified proxmox-backup-gui.js")
		if inherited.IsReload() {
			return 1
		}
		return 0
	}

	// Bootstrap: cert generation, secret key, token manager, mount cleanup,
	// queue cleanup, scheduler, and RPC servers.
	services, err := bootstrap.Run(appCtx, serveCtx, app)
	if err != nil {
		log.Error(err, "bootstrap failed")
		if inherited.IsReload() {
			return 1
		}
		return 0
	}

	// Create and start all HTTP/ARPC servers.
	server, err := web.NewServer(app, Version, inherited)
	if err != nil {
		log.Error(err, "failed to create server")
		if inherited.IsReload() {
			return 1
		}
		return 0
	}

	server.StartAll()
	inherited.CloseUnused()

	var (
		reloadMu sync.Mutex
		reloaded bool
	)
	drainCh := make(chan int, 1)

	performReload := func(ctx context.Context) (int, error) {
		reloadMu.Lock()
		defer reloadMu.Unlock()
		if reloaded {
			return 0, errors.New("reload already in progress or completed")
		}

		log.Info("starting seamless draining reload")
		services.Engine.PauseClaiming()
		services.Scheduler.Pause()
		outpost.StopAll()
		s3repo.StopAll()

		rollback := func() {
			app.SetDraining(false)
			s3repo.StartAll(serveCtx)
			outpost.StartAll(serveCtx)
			services.Scheduler.Resume()
			services.Engine.ResumeClaiming()
		}

		setupWaitCtx, setupWaitCancel := context.WithTimeout(ctx, 30*time.Second)
		if werr := app.WaitControlSetup(setupWaitCtx); werr != nil {
			log.Warn("timed out waiting for in-flight control setup before reload", "error", werr.Error())
		}
		setupWaitCancel()

		app.SetDraining(true)
		log.Info("suspending quic for reload")
		udpFD, err := server.SuspendARPCQuic()
		if err != nil {
			rollback()
			return 0, err
		}

		tcpFDs, err := server.DupTCPListeners()
		if err != nil {
			_ = server.ResumeARPCQuic(udpFD)
			rollback()
			return 0, err
		}

		exePath, err := reload.ResolveExecutablePath()
		if err != nil {
			for _, f := range tcpFDs {
				_ = f.Close()
			}
			_ = server.ResumeARPCQuic(udpFD)
			rollback()
			return 0, err
		}

		log.Info("spawning replacement daemon")
		newPID, err := reload.SpawnReplacement(
			ctx,
			exePath,
			os.Args[1:],
			tcpFDs,
			map[string]*os.File{reload.ListenerARPCQUIC: udpFD},
			60*time.Second,
		)
		for _, f := range tcpFDs {
			_ = f.Close()
		}
		if err != nil {
			_ = server.ResumeARPCQuic(udpFD)
			rollback()
			return 0, err
		}
		_ = udpFD.Close()

		log.Info("replacement daemon ready, stopping listeners for drain", "replacementPID", newPID)
		reloaded = true
		hbsHandle.StopWatching()
		app.StopBackground()
		serveCancel()

		drainStopCtx, drainStopCancel := context.WithTimeout(appCtx, 15*time.Second)
		if err := server.StopAcceptingForDrain(drainStopCtx); err != nil {
			log.Error(err, "drain listener shutdown error")
		}
		drainStopCancel()
		log.Info("listeners stopped for drain", "replacementPID", newPID)
		tasklog.CloseUnboundQueuedTasks(services.Engine.BoundTaskUPIDs())

		select {
		case drainCh <- newPID:
		default:
		}
		return newPID, nil
	}

	controlDone := make(chan struct{})
	go func() {
		defer close(controlDone)
		if err := reload.RunControlServer(serveCtx, conf.ReloadSocketPath, performReload); err != nil && serveCtx.Err() == nil {
			log.Error(err, "reload control server exited")
		}
	}()

	if err := inherited.NotifyReady(); err != nil {
		log.Error(err, "failed to signal daemon readiness")
	}

	sigCh := make(chan os.Signal, 4)
	signal.Notify(sigCh, syscall.SIGHUP, syscall.SIGTERM, syscall.SIGINT)

	for {
		select {
		case sig := <-sigCh:
			if sig == syscall.SIGHUP {
				go func() {
					reloadCtx, cancel := context.WithTimeout(appCtx, 90*time.Second)
					defer cancel()
					if newPID, err := performReload(reloadCtx); err != nil {
						log.Error(err, "SIGHUP reload failed, continuing as primary")
					} else {
						log.Info("SIGHUP reload handed off to replacement daemon", "replacementPID", newPID)
					}
				}()
				continue
			}

			log.Info(fmt.Sprintf("received %s, shutting down gracefully", sig))
			hbsHandle.Cleanup()
			app.StopBackground()
			serveCancel()

			shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
			if err := server.Shutdown(shutdownCtx); err != nil {
				log.Error(err, "shutdown error")
			}
			shutdownCancel()

			appCancel()
			waitMountExit(services.MountDone)
			if err := app.Close(); err != nil {
				log.Error(err, "runtime close error")
			}
			log.Info("shutdown complete")
			return 0

		case newPID := <-drainCh:
			<-controlDone
			log.Info("entering background drain mode", "replacementPID", newPID, "activeJobs", services.Engine.ActiveCount())

			waitDone := make(chan struct{})
			go func() {
				_ = services.Engine.WaitActive(appCtx)
				close(waitDone)
			}()

		drainWait:
			for {
				select {
				case <-waitDone:
					log.Info("all draining jobs finished, exiting cleanly", "replacementPID", newPID)
					break drainWait
				case sig := <-sigCh:
					if sig == syscall.SIGHUP {
						continue
					}
					log.Info(fmt.Sprintf("received %s while draining, stopping remaining active jobs", sig))
					services.Engine.Close()
					break drainWait
				}
			}

			appCancel()
			waitMountExit(services.MountDone)
			if err := app.Close(); err != nil {
				log.Error(err, "runtime close error during drain exit")
			}
			log.Info("drain shutdown complete")
			return 0
		}
	}
}

func waitMountExit(done <-chan struct{}) {
	if done == nil {
		return
	}
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
	}
}

func runReloadCommand() int {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	newPID, err := reload.RequestReload(ctx, conf.ReloadSocketPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "reload failed: %v\n", err)
		return 1
	}
	fmt.Printf("reloaded pbs-plus (new pid: %d)\n", newPID)
	return 0
}

func validateEnvironment() error {
	// PBS-style startup reconciliation: fold dead workers out of the
	// active list into the archive. Best effort; the tasks directory may
	// not exist in test environments or Docker containers.
	if err := tasklog.Reconcile(""); err != nil {
		log.Error(err, "")
	}

	hn, ok := conf.Env.Hostname, conf.Env.Hostname != ""
	if !ok {
		return fmt.Errorf("PBS_PLUS_HOSTNAME is not set; you may use /etc/proxmox-backup/pbs-plus/pbs-plus.env to modify environment variables")
	}

	if err := host.ValidateHostname(hn); err != nil {
		return fmt.Errorf("PBS_PLUS_HOSTNAME is an invalid hostname/fqdn: %s", hn)
	}

	return nil
}

const jobMutateDialTimeout = 5 * time.Minute

func runOneShotJobs(ctx context.Context, app *application.Runtime, backupsRun, restoresRun, extExclusions []string, stop, webRun bool) {
	dialer := &net.Dialer{Timeout: jobMutateDialTimeout}
	conn, err := dialer.DialContext(ctx, "unix", conf.JobMutateSocketPath)
	if err != nil {
		log.Error(err, "", "restores", restoresRun, "backups", backupsRun)

		return
	}
	rpcClient := rpc.NewClient(conn)
	defer func() {
		if err := rpcClient.Close(); err != nil {
			log.Error(err, "")
		}
	}()

	for _, backupRun := range backupsRun {
		backupTask, err := app.CoreDB.GetBackup(backupRun)
		if err != nil {
			log.Error(err, "", "backupID", backupRun)
			continue
		}

		args := &jobrpc.BackupQueueArgs{
			Job:             backupTask,
			SkipCheck:       true,
			Stop:            stop,
			Web:             webRun,
			ExtraExclusions: extExclusions,
		}
		var reply jobrpc.QueueReply
		if err := rpcClient.Call(jobrpc.ServiceName+".BackupQueue", args, &reply); err != nil {
			log.Error(err, "", "backupID", backupRun)
			continue
		}
		if reply.Status != 200 {
			log.Error(fmt.Errorf("%s", reply.Message), "", "backupID", backupRun)
		}
	}

	for _, restoreRun := range restoresRun {
		restoreTask, err := app.CoreDB.GetRestore(restoreRun)
		if err != nil {
			log.Error(err, "", "restoreID", restoreRun)
			continue
		}

		args := &jobrpc.RestoreQueueArgs{
			Job:       restoreTask,
			SkipCheck: true,
			Stop:      stop,
			Web:       webRun,
		}
		var reply jobrpc.QueueReply
		if err := rpcClient.Call(jobrpc.ServiceName+".RestoreQueue", args, &reply); err != nil {
			log.Error(err, "", "restoreID", restoreRun)
			continue
		}
		if reply.Status != 200 {
			log.Error(fmt.Errorf("%s", reply.Message), "", "restoreID", restoreRun)
		}
	}
}

func runCleanTaskLogs() {
	fmt.Println("WARNING: You are about to remove all junk logs recursively from:")
	fmt.Println("         " + conf.TaskLogsBasePath)
	fmt.Println()
	fmt.Println("All log entries with the following substrings will be removed if found in any log file:")
	for _, substr := range backup.JunkSubstrings {
		fmt.Printf(" - %s\n", substr)
	}
	fmt.Println()
	fmt.Println("If this is not what you intend, press Ctrl+C within the next 10 seconds to cancel.")
	fmt.Println()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt)

	cancelChan := make(chan struct{})
	go func() {
		<-sigChan
		fmt.Println("\nOperation cancelled by user.")
		close(cancelChan)
	}()

	for i := 10; i > 0; i-- {
		select {
		case <-cancelChan:
			return
		default:
			fmt.Printf("Proceeding in %d seconds...\n", i)
			time.Sleep(1 * time.Second)
		}
	}

	fmt.Println("Proceeding with log cleanup...")
	removed, err := backup.RemoveJunkLogsRecursively(conf.TaskLogsBasePath)
	if err != nil {
		stdlog.Fatal(err)
	}
	fmt.Printf("Successfully removed %d of junk lines from all task logs files.\n", removed)
}
