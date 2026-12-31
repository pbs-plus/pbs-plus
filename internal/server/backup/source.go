//go:build linux

package backup

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/database"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/dovecot"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/rpc/mountrpc"
	"github.com/pbs-plus/pbs-plus/internal/server/staging"
)

type taskLogWriter struct {
	destination io.Writer
	logLine     func(string)
}

func (w taskLogWriter) Write(data []byte) (int, error) {
	text := strings.TrimSuffix(string(data), "\n")
	if text != "" && w.logLine != nil {
		for line := range strings.SplitSeq(text, "\n") {
			w.logLine(line)
		}
	}
	if w.destination == nil {
		return len(data), nil
	}
	written, err := w.destination.Write(data)
	if err == nil && written != len(data) {
		err = io.ErrShortWrite
	}
	return written, err
}

func (b *backupJob) logQueuedLine(line string) {
	b.mu.RLock()
	task := b.scriptTask
	b.mu.RUnlock()
	if task != nil {
		task.LogString(line)
	}
}

func (b *backupJob) validateTargetConnection(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return jobs.ErrCanceled
	default:
	}

	if b.skipCheck {
		return nil
	}

	b.mu.RLock()
	job := b.job
	b.mu.RUnlock()

	switch job.Target.Type {
	case coredb.TargetTypeFilesystem:
		if job.Target.IsLocal() {
			if _, err := os.Stat(job.Target.Path); err != nil {
				return fmt.Errorf("%w: %s: %w", jobs.ErrTargetUnreachable, job.Target.Name, err)
			}
			break
		}
		if err := validateAgentConnection(job.Target, b.app.Agents.IsOnline(job.Target.GetHostname())); err != nil {
			return err
		}

	case coredb.TargetTypeS3,
		coredb.TargetTypePostgreSQL,
		coredb.TargetTypeMySQL,
		coredb.TargetTypeLDAP,
		coredb.TargetTypeDovecot:
	}

	return nil
}

func validateAgentConnection(target coredb.Target, online bool) error {
	if !online {
		return fmt.Errorf("%w: %s", jobs.ErrTargetUnreachable, target.Name)
	}
	return nil
}

func (b *backupJob) mountSource(ctx context.Context, target coredb.Target) (string, error) {
	select {
	case <-ctx.Done():
		return "", jobs.ErrCanceled
	default:
	}

	var (
		srcPath    = target.Path
		agentMount *mountrpc.AgentMount
		s3Mount    *mountrpc.S3Mount
		err        error
	)

	b.mu.RLock()
	job := b.job
	b.mu.RUnlock()

	switch {
	case target.IsDatabase() && b.databaseAware:
		password, err := b.app.CoreDB.GetDatabasePassword(target.Name)
		if err != nil {
			return "", fmt.Errorf("get database password: %w", err)
		}
		databaseLog := taskLogWriter{
			destination: b.logger.JobStdoutWriter(),
			logLine:     b.logQueuedLine,
		}
		if _, err := fmt.Fprintf(databaseLog, "--- %s log starts here ---\n", databaseLogLabel(target)); err != nil {
			return "", fmt.Errorf("write database log marker: %w", err)
		}
		dbTarget := databaseTargetFromCore(target)
		bundle, err := database.SelectClientBundle(ctx, dbTarget, password, databaseLog)
		if err != nil {
			return "", err
		}
		scope := job.DatabaseScope
		if scope == "" && target.Type == coredb.TargetTypeLDAP {
			scope = "server"
		}
		stagedDump, err := database.StageDump(ctx, staging.Root(ctx, job.Store), dbTarget, password, database.DumpOptions{
			Scope:     scope,
			Database:  job.DatabaseName,
			LogWriter: databaseLog,
		}, bundle)
		if err != nil {
			return "", err
		}
		b.mu.Lock()
		b.stagedDump = stagedDump
		b.mu.Unlock()
		srcPath = stagedDump.ArchiveDir
		if len(stagedDump.Manifest.Failed) > 0 {
			b.logger.Warn("database dump skipped failed databases", "databases", stagedDump.Manifest.Failed)
		}
	case target.IsDovecot() && b.databaseAware:
		password, err := b.app.CoreDB.GetDatabasePassword(target.Name)
		if err != nil {
			return "", fmt.Errorf("get Dovecot password: %w", err)
		}
		dovecotLog := taskLogWriter{
			destination: b.logger.JobStdoutWriter(),
			logLine:     b.logQueuedLine,
		}
		if _, err := fmt.Fprintln(dovecotLog, "--- Dovecot log starts here ---"); err != nil {
			return "", fmt.Errorf("write Dovecot log marker: %w", err)
		}
		client, err := dovecot.SelectClient(ctx, target)
		if err != nil {
			return "", err
		}
		if _, err := fmt.Fprintf(dovecotLog, "using Dovecot client %s from %s\n", client.Version, client.Program); err != nil {
			return "", fmt.Errorf("write Dovecot client selection: %w", err)
		}
		stagedBackup, err := dovecot.StageBackup(ctx, staging.Root(ctx, job.Store), target, password, dovecot.BackupOptions{
			Scope:     job.DovecotScope,
			Username:  job.DovecotUsername,
			Mailbox:   job.DovecotMailbox,
			LogWriter: dovecotLog,
		}, client)
		if err != nil {
			return "", err
		}
		b.mu.Lock()
		b.stagedDovecot = stagedBackup
		b.mu.Unlock()
		srcPath = stagedBackup.ArchiveDir
		if len(stagedBackup.Manifest.Failed) > 0 {
			b.logger.Warn("Dovecot backup skipped failed users", "users", stagedBackup.Manifest.Failed)
		}
	case target.IsAgent():
		mountTimeout := 5 * time.Minute
		if strings.HasPrefix(target.VolumeID, "db/") {
			mountTimeout = 4 * time.Hour
		}
		timedCtx, timedCtxCancel := context.WithTimeout(ctx, mountTimeout)
		defer timedCtxCancel()

		b.logger.Info("mounting agent source",
			"agent", target.AgentHost.Name, "agentAddress", target.AgentHost.IP, "sourcePath", target.Path)
		agentMount, err = mountrpc.AgentFSMount(timedCtx, b.app, job, target)
		if err != nil {
			return "", err
		}
		b.mu.Lock()
		b.agentMount = agentMount
		b.mu.Unlock()
		srcPath = agentMount.Path
		b.logger.Info("agent source mounted",
			"agent", target.AgentHost.Name, "mountpoint", agentMount.Path)

		select {
		case <-ctx.Done():
			return "", jobs.ErrCanceled
		default:
		}

		b.mu.Lock()
		if latestBackup, err := b.app.CoreDB.GetBackup(b.job.ID); err == nil {
			b.job = latestBackup
		}
		job = b.job
		b.mu.Unlock()

		if agentMount.IsEmpty() {
			return "", jobs.ErrMountEmpty
		}
	case target.IsS3():
		timedCtx, timedCtxCancel := context.WithTimeout(ctx, 5*time.Minute)
		defer timedCtxCancel()

		b.logger.Info("mounting S3 source", "target", target.Name)
		s3Mount, err = mountrpc.S3FSMount(timedCtx, b.app, job, target)
		if err != nil {
			return "", err
		}
		b.mu.Lock()
		b.s3Mount = s3Mount
		b.mu.Unlock()
		srcPath = s3Mount.Path
		b.logger.Info("S3 source mounted", "target", target.Name, "mountpoint", s3Mount.Path)

		select {
		case <-ctx.Done():
			return "", jobs.ErrCanceled
		default:
		}

		b.mu.Lock()
		if latestBackup, err := b.app.CoreDB.GetBackup(b.job.ID); err == nil {
			b.job = latestBackup
		}
		job = b.job
		b.mu.Unlock()

		if s3Mount.IsEmpty() {
			return "", jobs.ErrMountEmpty
		}
	}

	if !target.IsDatabase() && !target.IsDovecot() {
		srcPath = filepath.Join(srcPath, job.Subpath)
	}

	if job.Subpath != "" && !target.IsS3() {
		info, err := os.Stat(srcPath)
		if err != nil {
			if os.IsNotExist(err) {
				return "", fmt.Errorf("%w: %q does not exist under the mount point", jobs.ErrSubpathNotFound, job.Subpath)
			}
			return "", fmt.Errorf("%w: cannot access subpath %q: %w", jobs.ErrSubpathNotFound, job.Subpath, err)
		}
		if !info.IsDir() {
			return "", fmt.Errorf("%w: %q is not a directory", jobs.ErrSubpathNotFound, job.Subpath)
		}
	}

	return srcPath, nil
}

func databaseTargetFromCore(target coredb.Target) database.Target {
	return database.Target{
		Engine:           string(target.Type),
		Host:             target.DatabaseHost,
		Port:             target.DatabasePort,
		Username:         target.DatabaseUsername,
		TLSMode:          target.DatabaseTLSMode,
		CACertificate:    target.DatabaseCACertificate,
		DefaultClientDir: target.DatabaseDefaultClientDir,
		ClientFamily:     target.DatabaseClientFamily,
		LdapBaseDN:       target.LdapBaseDN,
	}
}
