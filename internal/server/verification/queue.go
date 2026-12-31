//go:build linux

package verification

import (
	"context"

	"github.com/pbs-plus/pbs-plus/internal/proxmox"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobrun"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
)

func queuedWorkerID(job coredb.VerificationJob) string {
	return proxmox.EncodeToHexEscapes(job.ID)
}

func verificationQueue(app *application.Runtime, job coredb.VerificationJob) jobrun.Queue {
	return jobrun.Queue{
		Engine:     app.Engine,
		Kind:       jobs.WorkflowVerification,
		JobID:      job.ID,
		WorkerType: "verification",
		WorkerID:   jobrun.StaticWorkerID(queuedWorkerID(job)),
		Record: func(_ context.Context, executionID string, queued *tasklog.QueuedTask, end int64) error {
			if end == 0 {
				if jobs.RunFinalized(job.ID, executionID) {
					return jobs.ErrRunFinalized
				}
				current, err := app.CoreDB.GetVerificationJob(job.ID)
				if err != nil {
					return err
				}
				current.History.LastRunUpid = queued.UPID()
				current.History.LastRunStarttime = queued.Task.StartTime
				current.History.LastRunState = ""
				return app.CoreDB.UpdateVerificationJob(nil, current)
			}
			current, err := app.CoreDB.GetVerificationJob(job.ID)
			if err != nil {
				return err
			}
			current.History.LastRunUpid = queued.UPID()
			current.History.LastRunStarttime = queued.Task.StartTime
			current.History.LastRunEndtime = end
			current.History.LastRunState = "operation canceled"
			current.History.LastRunStatus = coredb.JobStatusCanceled
			if err := app.CoreDB.UpdateVerificationJob(nil, current); err != nil {
				return err
			}
			jobs.MarkRunFinalized(job.ID, executionID)
			return nil
		},
	}
}

// PrepareQueue mints the queued task at submit time so a slot-waiting job is
// visible (log, history, stoppable); the workflow's NewQueuedTask attaches by key.
func PrepareQueue(ctx context.Context, app *application.Runtime, job coredb.VerificationJob, web bool) error {
	return verificationQueue(app, job).Prepare(context.WithoutCancel(ctx), web)
}

// CancelQueued stops a queued job: pre-claim it closes the task as canceled
// (JobStatusCanceled, retry counter untouched); claimed ones finalize normally.
func CancelQueued(ctx context.Context, app *application.Runtime, job coredb.VerificationJob) error {
	return verificationQueue(app, job).Cancel(context.WithoutCancel(ctx))
}
