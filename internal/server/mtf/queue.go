//go:build linux

package mtf

import (
	"context"

	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobrun"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/mtf/mtfdb"
)

func mtfQueue(ctx context.Context, app *application.Runtime, jobID string) jobrun.Queue {
	var job mtfdb.MTFJob
	return jobrun.Queue{
		Engine:     app.Engine,
		Kind:       jobs.WorkflowMtfMigration,
		JobID:      jobID,
		WorkerType: mtfWorkerType,
		WorkerID: func() (string, error) {
			j, err := app.MtfDB.GetMtfJob(ctx, jobID)
			if err != nil {
				return "", err
			}
			job = j
			return tasklog.FormatWorkerID(j.Datastore, "mtf-", j.ID), nil
		},
		Record: func(_ context.Context, executionID string, queued *tasklog.QueuedTask, end int64) error {
			if end == 0 {
				if jobs.RunFinalized(job.ID, executionID) {
					return jobs.ErrRunFinalized
				}
				return app.MtfDB.UpdateMtfJobHistory(ctx, job.ID, mtfdb.JobHistory{
					LastRunUpid:      queued.UPID(),
					LastRunStatus:    coredb.JobStatusUnknown,
					LastRunStarttime: queued.Task.StartTime,
				}, "")
			}
			if err := app.MtfDB.UpdateMtfJobHistory(ctx, job.ID, mtfdb.JobHistory{
				LastRunUpid:      queued.UPID(),
				LastRunStatus:    coredb.JobStatusCanceled,
				LastRunStarttime: queued.Task.StartTime,
				LastRunEndtime:   end,
			}, ""); err != nil {
				return err
			}
			jobs.MarkRunFinalized(job.ID, executionID)
			return nil
		},
	}
}

// PrepareQueue mints the queued task at submit time so a slot-waiting job is
// visible (log, history, stoppable); the workflow's NewQueuedTask attaches by key.
func PrepareQueue(ctx context.Context, app *application.Runtime, jobID string, web bool) error {
	prepareCtx := context.WithoutCancel(ctx)
	return mtfQueue(prepareCtx, app, jobID).Prepare(prepareCtx, web)
}

// CancelQueued stops a queued job: pre-claim it closes the task as canceled
// (JobStatusCanceled, retry counter untouched); claimed ones finalize normally.
func CancelQueued(ctx context.Context, app *application.Runtime, jobID string) error {
	cancelCtx := context.WithoutCancel(ctx)
	return mtfQueue(cancelCtx, app, jobID).Cancel(cancelCtx)
}
