//go:build linux

package restore

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/pbs-plus/pbs-plus/internal/database"
	"github.com/pbs-plus/pbs-plus/internal/pxar"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/staging"
)

type taskLineWriter struct {
	task *RestoreTask
}

func (w taskLineWriter) Write(data []byte) (int, error) {
	text := strings.TrimSuffix(string(data), "\n")
	if text != "" && w.task != nil {
		for line := range strings.SplitSeq(text, "\n") {
			w.task.WriteString(line)
		}
	}
	return len(data), nil
}

func (b *restoreJob) databaseExecute(ctx context.Context) error {
	stagingDir, err := b.restoreArchive(ctx, ".pbs-plus-database-restore-")
	if err != nil {
		return err
	}

	password, err := b.app.CoreDB.GetDatabasePassword(b.job.DestTarget.Name)
	if err != nil {
		return fmt.Errorf("get database password: %w", err)
	}
	destTarget := databaseTargetFromCore(b.job.DestTarget)
	bundle, err := database.SelectClientBundle(ctx, destTarget, password, taskLineWriter{task: b.task})
	if err != nil {
		return err
	}
	if err := database.RestoreDump(ctx, stagingDir, destTarget, password, database.RestoreOptions{
		SourceDatabase:      b.job.SourceDatabase,
		DestinationDatabase: b.job.DestinationDatabase,
		ReplaceExisting:     b.job.ReplaceExisting,
	}, bundle); err != nil {
		return err
	}
	b.runPostScript(ctx)
	return nil
}

func (b *restoreJob) restoreArchive(ctx context.Context, pattern string) (string, error) {
	return b.restoreArchiveSources(ctx, pattern, []string{"/"})
}

func (b *restoreJob) restoreArchiveSources(ctx context.Context, pattern string, sources []string) (string, error) {
	stagingDir, err := os.MkdirTemp(staging.Root(ctx, b.job.Store), pattern)
	if err != nil {
		return "", fmt.Errorf("create restore staging directory: %w", err)
	}
	if err := os.Chmod(stagingDir, 0o700); err != nil { //nolint:gosec
		_ = os.RemoveAll(stagingDir)
		return "", fmt.Errorf("secure restore staging directory: %w", err)
	}
	b.stagingDir = stagingDir
	if err := b.startLocalRestore(ctx, stagingDir, sources, pxar.RestoreModeNormal); err != nil {
		return "", err
	}
	if err := b.waitForTransfer(ctx); err != nil {
		return "", err
	}
	return stagingDir, nil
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
