//go:build linux

package backup

import (
	"context"

	"github.com/pbs-plus/pbs-plus/internal/proxmox"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobrun"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
)

func backupQueue(app *application.Runtime, job coredb.Backup) jobrun.Queue {
	return jobrun.Queue{
		Engine:     app.Engine,
		Kind:       jobs.WorkflowBackup,
		JobID:      job.ID,
		WorkerType: "backup",
		WorkerID:   func() (string, error) { return backupWorkerID(job) },
		Record: func(executionID string, queued *tasklog.QueuedTask, end int64) error {
			return updateBackupStatus(false, 0, job, proxmox.Task{UPID: queued.UPID()}, executionID, queued.Task.StartTime, end, app)
		},
	}
}

// PrepareQueue mints the queued task at submit time so a slot-waiting job is
// visible (log, history, stoppable); the workflow's NewQueuedTask attaches by key.
func PrepareQueue(app *application.Runtime, job coredb.Backup, web bool) error {
	ctx := app.Ctx
	if ctx == nil {
		ctx = context.Background()
	}
	return backupQueue(app, job).Prepare(ctx, web)
}

// CancelQueued stops a queued job: pre-claim it closes the task as canceled
// (JobStatusCanceled, retry counter untouched); claimed ones finalize normally.
func CancelQueued(app *application.Runtime, job coredb.Backup) error {
	return backupQueue(app, job).Cancel(context.Background())
}
