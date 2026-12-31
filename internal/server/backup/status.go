//go:build linux

package backup

import (
	"context"

	"github.com/pbs-plus/pbs-plus/internal/proxmox"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobrun"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
)

func updateBackupStatus(ctx context.Context, succeeded bool, warningsNum int, backup coredb.Backup, task proxmox.Task, executionID string, workflowStart, workflowEnd int64, app *application.Runtime) error {
	return jobs.UpdateJobHistory(
		ctx,
		backup.ID,
		executionID,
		backup.CurrentPID,
		succeeded,
		warningsNum,
		task,
		func() (coredb.JobHistory, int, error) {
			b, err := app.CoreDB.GetBackup(backup.ID)
			return b.History, b.CurrentPID, err
		},
		func(history coredb.JobHistory, currentPID int) error {
			jobrun.ApplyBounds(&history, workflowStart, workflowEnd, succeeded)
			return app.CoreDB.UpdateBackupHistory(backup.ID, history, currentPID)
		},
	)
}
