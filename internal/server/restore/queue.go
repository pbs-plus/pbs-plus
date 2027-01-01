//go:build linux

package restore

import (
	"context"

	"github.com/pbs-plus/pbs-plus/internal/proxmox"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobrun"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
)

func restoreQueue(app *application.Runtime, job coredb.Restore) jobrun.Queue {
	return jobrun.Queue{
		Engine:     app.Engine,
		Kind:       jobs.WorkflowRestore,
		JobID:      job.ID,
		WorkerType: "reader",
		WorkerID:   jobrun.StaticWorkerID(restoreWorkerID(job)),
		Record: func(ctx context.Context, executionID string, queued *tasklog.QueuedTask, end int64) error {
			task := proxmox.Task{UPID: queued.UPID()}
			if end > 0 {
				task.StartTime = queued.Task.StartTime
				task.EndTime = end
			}
			return updateRestoreStatus(ctx, false, 0, job, task, executionID, app)
		},
	}
}

// PrepareQueue mints the queued task at submit time so a slot-waiting job is
// visible (log, history, stoppable); the workflow's NewQueuedTask attaches by key.
func PrepareQueue(ctx context.Context, app *application.Runtime, job coredb.Restore, web bool) error {
	return restoreQueue(app, job).Prepare(context.WithoutCancel(ctx), web)
}

// CancelQueued stops a queued job: pre-claim it closes the task as canceled
// (JobStatusCanceled, retry counter untouched); claimed ones finalize normally.
func CancelQueued(ctx context.Context, app *application.Runtime, job coredb.Restore) error {
	return restoreQueue(app, job).Cancel(context.WithoutCancel(ctx))
}
