package scheduler

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/calendar"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/backup"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs/jobdb"
	"github.com/pbs-plus/pbs-plus/internal/server/restore"
	"github.com/pbs-plus/pbs-plus/internal/server/verification"
)

const schedulerTickInterval = 30 * time.Second

type Scheduler struct {
	ctx    context.Context
	cancel context.CancelFunc
	app    *application.Runtime
	paused atomic.Bool
}

func NewScheduler(ctx context.Context, app *application.Runtime) *Scheduler {
	newCtx, cancel := context.WithCancel(ctx)
	return &Scheduler{ctx: newCtx, cancel: cancel, app: app}
}

func (s *Scheduler) Pause()  { s.paused.Store(true) }
func (s *Scheduler) Resume() { s.paused.Store(false) }
func (s *Scheduler) Stop()   { s.cancel() }

func (s *Scheduler) runSafe() (panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			panicked = true
			log.Error(fmt.Errorf("scheduler panic: %v", r), "Scheduler: panic recovered")
		}
	}()
	s.run()
	return false
}

func (s *Scheduler) Start() {
	go func() {
		for {
			panicked := s.runSafe()
			if !panicked {
				return
			}
			if s.ctx.Err() != nil {
				return
			}
			t := time.NewTimer(time.Second)
			select {
			case <-t.C:
			case <-s.ctx.Done():
				t.Stop()
				return
			}
		}
	}()
}

func (s *Scheduler) run() {
	ticker := time.NewTicker(schedulerTickInterval)
	defer ticker.Stop()
	log.Info("internal scheduler started")

	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			if s.paused.Load() {
				continue
			}
			s.checkBackups()
			s.checkRestores()
			s.checkVerifications()
		}
	}
}

// hasActiveExecution reports a pending or running execution for the definition.
func (s *Scheduler) hasActiveExecution(kind, definitionID string) bool {
	_, err := s.app.Engine.ActiveExecution(s.app.Ctx, kind, definitionID)
	if errors.Is(err, jobdb.ErrNotFound) {
		return false
	}
	if err != nil {
		log.Error(err, "scheduler: active execution lookup failed", "kind", kind, "definitionID", definitionID)
	}
	return true
}

func (s *Scheduler) submitBackup(b coredb.Backup, trigger string, occurrence time.Time) error {
	if s.hasActiveExecution(jobs.WorkflowBackup, b.ID) {
		log.Info("scheduler: skipping backup, execution already queued or running", "backupID", b.ID, "trigger", trigger)
		return nil
	}
	request, err := jobs.NewWorkflowSubmit(
		jobs.WorkflowBackup,
		b.ID,
		trigger,
		fmt.Sprintf("backup:%s:%s:%d", b.ID, trigger, occurrence.Unix()),
		jobs.BackupInput{},
		[]string{"backup:" + b.ID},
		b.Retry+1,
		time.Duration(max(b.RetryInterval, 1))*time.Minute,
	)
	if err != nil {
		return err
	}
	_, created, err := s.app.Engine.Submit(s.app.Ctx, request)
	if err != nil {
		return err
	}
	if created {
		if err := backup.PrepareQueue(s.app, b, false); err != nil {
			log.Error(err, "Scheduler: failed to mint backup queued task", "backupID", b.ID)
		}
	}
	return nil
}

func (s *Scheduler) checkBackups() {
	backups, err := s.app.CoreDB.GetAllBackups()
	if err != nil {
		log.Error(err, "Scheduler: failed to get all backups")
		return
	}

	now := time.Now()

	for _, b := range backups {
		if b.Schedule != "" {
			if nextRun, ok := s.shouldRunScheduled(b.Schedule, b.History.LastRunStarttime, now); ok {
				log.Info("scheduler: scheduled backup is due, submitting", "backupID", b.ID, "nextRun", nextRun)
				if err := s.submitBackup(b, "scheduled", nextRun); err != nil {
					log.Error(err, "Scheduler: failed to submit backup", "backupID", b.ID)
				}
			}
		}
		if b.Retry > 0 && s.shouldRetryBackup(b, now) {
			log.Info("scheduler: backup retry is due, submitting", "backupID", b.ID)
			if err := s.submitBackup(b, "retry", time.Unix(b.History.LastRunEndtime, 0)); err != nil {
				log.Error(err, "Scheduler: failed to submit backup retry", "backupID", b.ID)
			}
		}
	}
}

// shouldRunScheduled reports the occurrence of schedule due after lastRun.
// Occurrence-keyed dedupe makes submission exactly-once across restarts; downtime yields one catch-up run.
func (s *Scheduler) shouldRunScheduled(schedule string, lastRun int64, now time.Time) (time.Time, bool) {
	ev, err := calendar.Parse(schedule)
	if err != nil {
		return time.Time{}, false
	}
	refTime := now
	if lastRun > 0 {
		refTime = time.Unix(lastRun, 0)
	}
	nextRun, err := calendar.ComputeNextEvent(ev, refTime, time.Local)
	if err != nil || nextRun.After(now) {
		return time.Time{}, false
	}
	return nextRun, true
}

func (s *Scheduler) shouldRetryBackup(b coredb.Backup, now time.Time) bool {
	if b.History.LastRunEndtime == 0 {
		return false
	}
	if now.Sub(time.Unix(b.History.LastRunEndtime, 0)) < time.Duration(b.RetryInterval)*time.Minute {
		return false
	}
	if !lastRunRetryable(b.History.LastRunStatus, b.History.LastRunState) {
		return false
	}
	return b.History.RetryCount < b.Retry
}

func lastRunRetryable(status coredb.JobStatus, state string) bool {
	if status == coredb.JobStatusUnknown {
		return coredb.JobStatusFromString(state).ShouldRetry()
	}
	return status.ShouldRetry()
}

func (s *Scheduler) checkRestores() {
	restores, err := s.app.CoreDB.GetAllRestores()
	if err != nil {
		log.Error(err, "Scheduler: failed to get all restores")
		return
	}

	now := time.Now()

	for _, r := range restores {
		if s.removeSucceededOneShot(r) {
			continue
		}
		if r.Retry == 0 || !s.shouldRetryRestore(r, now) {
			continue
		}
		if s.hasActiveExecution(jobs.WorkflowRestore, r.ID) {
			log.Info("scheduler: skipping restore, execution already queued or running", "restoreID", r.ID)
			continue
		}
		request, err := jobs.NewWorkflowSubmit(
			jobs.WorkflowRestore,
			r.ID,
			"retry",
			fmt.Sprintf("restore:%s:retry:%d-%d", r.ID, r.History.LastRunEndtime, r.History.RetryCount),
			jobs.RestoreInput{},
			[]string{"restore:" + r.ID},
			r.Retry+1,
			time.Duration(max(r.RetryInterval, 1))*time.Minute,
		)
		if err != nil {
			log.Error(err, "Scheduler: failed to build restore submit", "restoreID", r.ID)
			continue
		}
		if _, created, err := s.app.Engine.Submit(s.app.Ctx, request); err != nil {
			log.Error(err, "Scheduler: failed to submit restore", "restoreID", r.ID)
		} else if created {
			if err := restore.PrepareQueue(s.app, r, false); err != nil {
				log.Error(err, "Scheduler: failed to mint restore queued task", "restoreID", r.ID)
			}
		}
	}
}

func oneShotRestoreSucceeded(r coredb.Restore) bool {
	h := r.History
	return r.RemoveOnSuccess && h.LastRunEndtime != 0 && h.LastSuccessfulUpid != "" && h.LastSuccessfulUpid == h.LastRunUpid
}

func (s *Scheduler) removeSucceededOneShot(r coredb.Restore) bool {
	if !oneShotRestoreSucceeded(r) {
		return false
	}
	if s.hasActiveExecution(jobs.WorkflowRestore, r.ID) {
		return false
	}
	removed, err := s.app.Restore.DeleteSucceededOneShotRestore(r.ID, r.History.LastSuccessfulUpid)
	if err != nil {
		log.Error(err, "Scheduler: failed to remove one-shot restore", "restoreID", r.ID)
		return false
	}
	if removed {
		log.Info("scheduler: removed one-shot restore after a successful run", "restoreID", r.ID, "upid", r.History.LastSuccessfulUpid)
	}
	return removed
}

func (s *Scheduler) shouldRetryRestore(r coredb.Restore, now time.Time) bool {
	if r.History.LastRunEndtime == 0 {
		return false
	}
	if now.Sub(time.Unix(r.History.LastRunEndtime, 0)) < time.Duration(r.RetryInterval)*time.Minute {
		return false
	}
	if !lastRunRetryable(r.History.LastRunStatus, r.History.LastRunState) {
		return false
	}
	return r.History.RetryCount < r.Retry
}

func (s *Scheduler) checkVerifications() {
	vJobs, err := s.app.CoreDB.GetAllVerificationJobs()
	if err != nil {
		log.Error(err, "Scheduler: failed to get verification jobs")
		return
	}

	now := time.Now()

	for _, vJob := range vJobs {
		if vJob.Schedule == "" {
			continue
		}
		if _, due := s.shouldRunScheduled(vJob.Schedule, vJob.History.LastRunEndtime, now); !due {
			continue
		}
		if vJob.RunOnBackupComplete {
			if vJob.PendingSince == 0 {
				vJob.PendingSince = now.Unix()
				if err := s.app.CoreDB.UpdateVerificationJob(nil, vJob); err != nil {
					log.Error(err, "Scheduler: failed to set pending_since", "verificationJobID", vJob.ID)
				}
			}
			continue
		}
		if err := s.submitVerification(vJob, "scheduled", time.Unix(vJob.History.LastRunEndtime, 0)); err != nil {
			log.Error(err, "Scheduler: failed to submit verification", "verificationJobID", vJob.ID)
		}
	}
}

func (s *Scheduler) submitVerification(vJob coredb.VerificationJob, trigger string, occurrence time.Time) error {
	if s.hasActiveExecution(jobs.WorkflowVerification, vJob.ID) {
		log.Info("scheduler: skipping verification, execution already queued or running", "verificationJobID", vJob.ID, "trigger", trigger)
		return nil
	}
	request, err := jobs.NewWorkflowSubmit(
		jobs.WorkflowVerification,
		vJob.ID,
		trigger,
		fmt.Sprintf("verification:%s:%s:%d", vJob.ID, trigger, occurrence.Unix()),
		jobs.VerificationInput{},
		[]string{"verification:" + vJob.ID},
		vJob.Retry+1,
		time.Duration(max(vJob.RetryInterval, 1))*time.Minute,
	)
	if err != nil {
		return err
	}
	_, created, err := s.app.Engine.Submit(s.app.Ctx, request)
	if err != nil {
		return err
	}
	if created {
		if err := verification.PrepareQueue(s.app, vJob, false); err != nil {
			log.Error(err, "Scheduler: failed to mint verification queued task", "verificationJobID", vJob.ID)
		}
	}
	return nil
}

// TriggerPendingVerifications submits verification jobs that waited on backup completion.
func (s *Scheduler) TriggerPendingVerifications(backupJobID string) {
	vJobs, err := s.app.CoreDB.GetAllVerificationJobs()
	if err != nil {
		log.Error(err, "TriggerPendingVerifications: failed to list verification jobs")
		return
	}

	completedBackup, err := s.app.CoreDB.GetBackup(backupJobID)
	if err != nil {
		log.Error(err, "TriggerPendingVerifications: failed to get backup job")
		return
	}

	for _, vJob := range vJobs {
		if vJob.PendingSince == 0 {
			continue
		}
		matched := false
		if vJob.TargetMode == "backup_job" && vJob.BackupJobID == backupJobID {
			matched = true
		} else if vJob.TargetMode == "namespace" && vJob.Store == completedBackup.Store {
			if vJob.Recursive {
				matched = vJob.Namespace == "" || completedBackup.Namespace == vJob.Namespace || strings.HasPrefix(completedBackup.Namespace, vJob.Namespace+"/")
			} else {
				matched = completedBackup.Namespace == vJob.Namespace
			}
		}
		if !matched {
			continue
		}

		vJob.PendingSince = 0
		if err := s.app.CoreDB.UpdateVerificationJob(nil, vJob); err != nil {
			log.Error(err, "failed to clear pending_since", "verificationJobID", vJob.ID)
			continue
		}
		if err := s.submitVerification(vJob, "backup_complete", time.Unix(vJob.History.LastRunEndtime, 0)); err != nil {
			log.Error(err, "failed to submit verification", "backupJobID", backupJobID, "verificationJobID", vJob.ID)
		}
	}
}
