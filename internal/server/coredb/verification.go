//go:build linux

package coredb

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/calendar"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb/corequery"
	"github.com/pbs-plus/pbs-plus/internal/sqldb"
	"github.com/pbs-plus/pbs-plus/internal/validate"
)

func verificationJobFromRow(row corequery.VerificationJob) VerificationJob {
	job := VerificationJob{
		ID:                  row.ID,
		BackupJobID:         row.BackupJobID,
		Store:               row.Store,
		Namespace:           sqldb.FromNullString(row.Namespace),
		Mode:                row.Mode,
		Schedule:            sqldb.FromNullString(row.Schedule),
		Comment:             sqldb.FromNullString(row.Comment),
		NotificationMode:    sqldb.FromNullString(row.NotificationMode),
		Retry:               int(sqldb.FromNullInt64(row.Retry)),
		RetryInterval:       int(sqldb.FromNullInt64(row.RetryInterval)),
		RunOnBackupComplete: sqldb.FromNullInt64ToBool(row.RunOnBackupComplete),
		PendingSince:        sqldb.FromNullInt64(row.PendingSince),
		History: JobHistory{
			LastRunUpid:           sqldb.FromNullString(row.LastRunUpid),
			LastSuccessfulUpid:    sqldb.FromNullString(row.LastSuccessfulUpid),
			LastRunStatus:         JobStatus(sqldb.FromNullInt64(row.LastRunStatus)),
			RetryCount:            int(sqldb.FromNullInt64(row.RetryCount)),
			LastRunStarttime:      sqldb.FromNullInt64(row.LastRunStarttime),
			LastRunEndtime:        sqldb.FromNullInt64(row.LastRunEndtime),
			LastSuccessfulEndtime: sqldb.FromNullInt64(row.LastSuccessfulEndtime),
		},
		CreatedAt: sqldb.FromNullInt64(row.CreatedAt),
	}

	if spotConfigStr := sqldb.FromNullString(row.SpotConfig); spotConfigStr != "" {
		if err := json.Unmarshal([]byte(spotConfigStr), &job.SpotConfig); err != nil {
			log.Error(err, "failed to unmarshal spot_config", "id", row.ID)
		}
	}

	return job
}

func verificationResultFromRow(row corequery.VerificationResult) VerificationResult {
	r := VerificationResult{
		ID:                int(row.ID),
		VerificationJobID: row.VerificationJobID,
		UPID:              sqldb.FromNullString(row.Upid),
		Snapshot:          row.Snapshot,
		SnapshotTime:      row.SnapshotTime,
		TotalFiles:        int(sqldb.FromNullInt64(row.TotalFiles)),
		VerifiedFiles:     int(sqldb.FromNullInt64(row.VerifiedFiles)),
		FailedFiles:       int(sqldb.FromNullInt64(row.FailedFiles)),
		SkippedFiles:      int(sqldb.FromNullInt64(row.SkippedFiles)),
		Status:            sqldb.FromNullString(row.Status),
		StartedAt:         sqldb.FromNullInt64(row.StartedAt),
		CompletedAt:       sqldb.FromNullInt64(row.CompletedAt),
		TotalPopulation:   int(row.TotalPopulation),
	}

	if detailsStr := sqldb.FromNullString(row.Details); detailsStr != "" {
		if err := json.Unmarshal([]byte(detailsStr), &r.Details); err != nil {
			log.Error(err, "failed to unmarshal details", "id", row.ID)
		}
	}

	return r
}

const verificationIDSuffix = "-verify"

func (db *Store) CreateVerificationJob(tx *Transaction, job VerificationJob) error {
	return db.withTxHandle(db.ctx, tx, func(tx *Transaction, q *corequery.Queries) error {
		if job.ID == "" {
			var baseID string
			switch {
			case job.BackupJobID != "":
				baseID = validate.Slugify(job.BackupJobID) + verificationIDSuffix
			case job.Namespace != "":
				baseID = validate.Slugify(job.Store+"-"+strings.ReplaceAll(job.Namespace, "/", "-")) + verificationIDSuffix
			default:
				baseID = validate.Slugify(job.Store) + verificationIDSuffix
			}
			if baseID == verificationIDSuffix {
				return errors.New("invalid backup_job_id: slugified value is empty")
			}
			id, err := sqldb.RetryUniqueID(baseID, maxAttempts, func(newID string) (bool, error) {
				_, err := db.readQueries.VerificationJobExists(db.ctx, newID)
				if errors.Is(err, sql.ErrNoRows) {
					return false, nil
				}
				if err != nil {
					return false, fmt.Errorf("CreateVerificationJob: error checking existence: %w", err)
				}
				return true, nil
			})
			if err != nil {
				return err
			}
			job.ID = id
		}

		if job.BackupJobID == "" && job.TargetMode != "namespace" {
			return fmt.Errorf("%w: backup_job_id is required", ErrValidationFailed)
		}
		if job.Store == "" {
			return fmt.Errorf("%w: store is required", ErrValidationFailed)
		}
		if !validate.IsValidID(job.ID) && job.ID != "" {
			return fmt.Errorf("CreateVerificationJob: invalid id string -> %s", job.ID)
		}
		if !validate.IsValidNamespace(job.Namespace) && job.Namespace != "" {
			return fmt.Errorf("invalid namespace string: %s", job.Namespace)
		}
		if err := validate.ValidateOnCalendar(job.Schedule); err != nil && job.Schedule != "" {
			return fmt.Errorf("invalid schedule string: %s", job.Schedule)
		}
		if job.RetryInterval <= 0 {
			job.RetryInterval = 1
		}
		if job.Retry < 0 {
			job.Retry = 0
		}
		if job.Mode == "" {
			job.Mode = "random_spot"
		}
		if job.SpotConfig.SampleCount <= 0 && job.SpotConfig.SampleCountPercent <= 0 {
			job.SpotConfig.SampleCount = 10
		}

		spotConfigJSON, err := json.Marshal(job.SpotConfig)
		if err != nil {
			return fmt.Errorf("CreateVerificationJob: failed to marshal spot_config: %w", err)
		}

		if err := q.CreateVerificationJob(db.ctx, corequery.CreateVerificationJobParams{
			ID:                    job.ID,
			BackupJobID:           job.BackupJobID,
			Store:                 job.Store,
			Namespace:             sqldb.NullString(job.Namespace),
			Mode:                  job.Mode,
			Schedule:              sqldb.NullString(job.Schedule),
			Comment:               sqldb.NullString(job.Comment),
			SpotConfig:            sqldb.NullString(string(spotConfigJSON)),
			LastRunUpid:           sqldb.NullString(job.History.LastRunUpid),
			LastSuccessfulUpid:    sqldb.NullString(job.History.LastSuccessfulUpid),
			LastRunStatus:         sqldb.NullInt64(int64(job.History.LastRunStatus)),
			RetryCount:            sqldb.NullInt64(int64(job.History.RetryCount)),
			Retry:                 sqldb.NullInt64(int64(job.Retry)),
			RetryInterval:         sqldb.NullInt64(int64(job.RetryInterval)),
			LastRunStarttime:      sqldb.NullInt64(job.History.LastRunStarttime),
			LastRunEndtime:        sqldb.NullInt64(job.History.LastRunEndtime),
			LastSuccessfulEndtime: sqldb.NullInt64(job.History.LastSuccessfulEndtime),
			RunOnBackupComplete:   sqldb.BoolToNullInt64(job.RunOnBackupComplete),
			PendingSince:          sqldb.NullInt64(job.PendingSince),
			NotificationMode:      sqldb.NullString(job.NotificationMode),
		}); err != nil {
			return fmt.Errorf("CreateVerificationJob: error inserting verification job: %w", err)
		}

		targetMode := job.TargetMode
		if targetMode == "" {
			targetMode = "backup_job"
		}
		if _, err := tx.ExecContext(db.ctx,
			"UPDATE verification_jobs SET target_mode = ?, recursive = ? WHERE id = ?",
			targetMode, job.Recursive, job.ID); err != nil {
			return fmt.Errorf("CreateVerificationJob: error setting target_mode/recursive: %w", err)
		}
		return nil
	})
}

func (db *Store) GetVerificationJob(id string) (VerificationJob, error) {
	row, err := db.readQueries.GetVerificationJob(db.ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return VerificationJob{}, ErrNotFound
	}
	if err != nil {
		return VerificationJob{}, fmt.Errorf("GetVerificationJob: error querying: %w", err)
	}

	job := verificationJobFromRow(row)
	db.populateVerificationJobExtras(&job)
	return job, nil
}

func (db *Store) populateVerificationJobExtras(job *VerificationJob) {
	if db.Reader() != nil {
		var targetMode string
		var recursive int
		if err := db.Reader().QueryRowContext(db.ctx,
			"SELECT COALESCE(target_mode, 'backup_job'), COALESCE(recursive, 0) FROM verification_jobs WHERE id = ?",
			job.ID,
		).Scan(&targetMode, &recursive); err == nil {
			job.TargetMode = targetMode
			job.Recursive = recursive != 0
		}
	}

	if job.Schedule != "" {
		ev, err := calendar.Parse(job.Schedule)
		if err == nil {
			if nextRun, err := calendar.ComputeNextEvent(ev, time.Now(), time.Local); err == nil {
				job.NextRun = nextRun.Unix()
			}
		}
	}

	if job.History.LastRunUpid != "" {
		task, err := tasklog.GetTaskByUPID(db.ctx, job.History.LastRunUpid)
		if err == nil {
			job.History.LastRunStarttime = task.StartTime
			job.History.LastRunEndtime = task.EndTime
			if task.Status == "stopped" {
				job.History.LastRunState = task.ExitStatus
				job.History.Duration = task.EndTime - task.StartTime
			} else if qs := tasklog.QueuedState(task.UPID); qs != "" {
				job.History.LastRunState = qs
			} else if task.StartTime > 0 {
				job.History.Duration = time.Now().Unix() - task.StartTime
			}
		}
	}
	if job.History.LastSuccessfulUpid != "" {
		if successTask, err := tasklog.GetTaskByUPID(db.ctx, job.History.LastSuccessfulUpid); err == nil {
			job.History.LastSuccessfulEndtime = successTask.EndTime
		}
	}
}

func (db *Store) GetAllVerificationJobs() ([]VerificationJob, error) {
	rows, err := db.readQueries.ListAllVerificationJobs(db.ctx)
	if err != nil {
		return nil, fmt.Errorf("GetAllVerificationJobs: error querying: %w", err)
	}

	jobs := make([]VerificationJob, len(rows))
	for i, row := range rows {
		job := verificationJobFromRow(row)
		db.populateVerificationJobExtras(&job)
		jobs[i] = job
	}

	return jobs, nil
}

func (db *Store) UpdateVerificationJob(tx *Transaction, job VerificationJob) error {
	return db.withTxHandle(db.ctx, tx, func(tx *Transaction, q *corequery.Queries) error {
		if !validate.IsValidID(job.ID) && job.ID != "" {
			return fmt.Errorf("UpdateVerificationJob: invalid id string -> %s", job.ID)
		}
		if job.BackupJobID == "" && job.TargetMode != "namespace" {
			return fmt.Errorf("%w: backup_job_id is required", ErrValidationFailed)
		}
		if !validate.IsValidNamespace(job.Namespace) && job.Namespace != "" {
			return fmt.Errorf("invalid namespace string: %s", job.Namespace)
		}
		if err := validate.ValidateOnCalendar(job.Schedule); err != nil && job.Schedule != "" {
			return fmt.Errorf("invalid schedule string: %s", job.Schedule)
		}
		if job.RetryInterval <= 0 {
			job.RetryInterval = 1
		}
		if job.Retry < 0 {
			job.Retry = 0
		}

		spotConfigJSON, err := json.Marshal(job.SpotConfig)
		if err != nil {
			return fmt.Errorf("UpdateVerificationJob: failed to marshal spot_config: %w", err)
		}

		if err := q.UpdateVerificationJob(db.ctx, corequery.UpdateVerificationJobParams{
			BackupJobID:           job.BackupJobID,
			Store:                 job.Store,
			Namespace:             sqldb.NullString(job.Namespace),
			Mode:                  job.Mode,
			Schedule:              sqldb.NullString(job.Schedule),
			Comment:               sqldb.NullString(job.Comment),
			SpotConfig:            sqldb.NullString(string(spotConfigJSON)),
			LastRunUpid:           sqldb.NullString(job.History.LastRunUpid),
			LastSuccessfulUpid:    sqldb.NullString(job.History.LastSuccessfulUpid),
			LastRunStatus:         sqldb.NullInt64(int64(job.History.LastRunStatus)),
			RetryCount:            sqldb.NullInt64(int64(job.History.RetryCount)),
			Retry:                 sqldb.NullInt64(int64(job.Retry)),
			RetryInterval:         sqldb.NullInt64(int64(job.RetryInterval)),
			LastRunStarttime:      sqldb.NullInt64(job.History.LastRunStarttime),
			LastRunEndtime:        sqldb.NullInt64(job.History.LastRunEndtime),
			LastSuccessfulEndtime: sqldb.NullInt64(job.History.LastSuccessfulEndtime),
			RunOnBackupComplete:   sqldb.BoolToNullInt64(job.RunOnBackupComplete),
			PendingSince:          sqldb.NullInt64(job.PendingSince),
			NotificationMode:      sqldb.NullString(job.NotificationMode),
			ID:                    job.ID,
		}); err != nil {
			return fmt.Errorf("UpdateVerificationJob: error updating: %w", err)
		}

		targetMode := job.TargetMode
		if targetMode == "" {
			targetMode = "backup_job"
		}
		if _, err := tx.ExecContext(db.ctx,
			"UPDATE verification_jobs SET target_mode = ?, recursive = ? WHERE id = ?",
			targetMode, job.Recursive, job.ID); err != nil {
			return fmt.Errorf("UpdateVerificationJob: error setting target_mode/recursive: %w", err)
		}
		return nil
	})
}

func (db *Store) DeleteVerificationJob(tx *Transaction, id string) error {
	return db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		if _, err := q.DeleteVerificationResults(db.ctx, id); err != nil {
			log.Error(fmt.Errorf("DeleteVerificationJob: error deleting results: %w", err), "", "id", id)
		}

		rowsAffected, err := q.DeleteVerificationJob(db.ctx, id)
		if err != nil {
			return fmt.Errorf("DeleteVerificationJob: error deleting: %w", err)
		}
		if rowsAffected == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (db *Store) CreateVerificationResult(result *VerificationResult) error {
	detailsJSON, err := json.Marshal(result.Details)
	if err != nil {
		return fmt.Errorf("CreateVerificationResult: failed to marshal details: %w", err)
	}

	res, err := db.queries.CreateVerificationResult(db.ctx, corequery.CreateVerificationResultParams{
		VerificationJobID: result.VerificationJobID,
		Upid:              sqldb.NullString(result.UPID),
		Snapshot:          result.Snapshot,
		SnapshotTime:      result.SnapshotTime,
		TotalFiles:        sqldb.NullInt64(int64(result.TotalFiles)),
		VerifiedFiles:     sqldb.NullInt64(int64(result.VerifiedFiles)),
		FailedFiles:       sqldb.NullInt64(int64(result.FailedFiles)),
		SkippedFiles:      sqldb.NullInt64(int64(result.SkippedFiles)),
		Status:            sqldb.NullString(result.Status),
		StartedAt:         sqldb.NullInt64(result.StartedAt),
		CompletedAt:       sqldb.NullInt64(result.CompletedAt),
		Details:           sqldb.NullString(string(detailsJSON)),
		TotalPopulation:   int64(result.TotalPopulation),
	})
	if err != nil {
		return fmt.Errorf("CreateVerificationResult: error inserting: %w", err)
	}

	id, err := res.LastInsertId()
	if err != nil {
		return fmt.Errorf("CreateVerificationResult: error getting last insert id: %w", err)
	}
	result.ID = int(id)

	return nil
}

func (db *Store) UpdateVerificationResult(result VerificationResult) error {
	detailsJSON, err := json.Marshal(result.Details)
	if err != nil {
		return fmt.Errorf("UpdateVerificationResult: failed to marshal details: %w", err)
	}

	return db.queries.UpdateVerificationResult(db.ctx, corequery.UpdateVerificationResultParams{
		Upid:            sqldb.NullString(result.UPID),
		TotalFiles:      sqldb.NullInt64(int64(result.TotalFiles)),
		VerifiedFiles:   sqldb.NullInt64(int64(result.VerifiedFiles)),
		FailedFiles:     sqldb.NullInt64(int64(result.FailedFiles)),
		SkippedFiles:    sqldb.NullInt64(int64(result.SkippedFiles)),
		Status:          sqldb.NullString(result.Status),
		CompletedAt:     sqldb.NullInt64(result.CompletedAt),
		Details:         sqldb.NullString(string(detailsJSON)),
		TotalPopulation: int64(result.TotalPopulation),
		ID:              int64(result.ID),
	})
}

func (db *Store) MarkVerificationResultStatus(id int, status string, completedAt int64) error {
	return db.queries.MarkVerificationResultStatus(db.ctx, corequery.MarkVerificationResultStatusParams{
		Status:      sqldb.NullString(status),
		CompletedAt: sqldb.NullInt64(completedAt),
		ID:          int64(id),
	})
}

func (db *Store) GetVerificationResults(jobID string) ([]VerificationResult, error) {
	rows, err := db.readQueries.GetVerificationResults(db.ctx, jobID)
	if err != nil {
		return nil, fmt.Errorf("GetVerificationResults: error querying: %w", err)
	}

	results := make([]VerificationResult, len(rows))
	for i, row := range rows {
		results[i] = verificationResultFromRow(row)
	}

	return results, nil
}

func (db *Store) GetLatestVerificationResult(jobID string) (VerificationResult, error) {
	row, err := db.readQueries.GetLatestVerificationResult(db.ctx, jobID)
	if errors.Is(err, sql.ErrNoRows) {
		return VerificationResult{}, ErrNotFound
	}
	if err != nil {
		return VerificationResult{}, fmt.Errorf("GetLatestVerificationResult: error querying: %w", err)
	}

	return verificationResultFromRow(row), nil
}

type VerificationJob struct {
	ID                  string          `json:"id"`
	BackupJobID         string          `json:"backup_job_id"`
	Store               string          `json:"store"`
	Namespace           string          `json:"ns"`
	Mode                string          `json:"mode"`
	Schedule            string          `json:"schedule"`
	Comment             string          `json:"comment"`
	NotificationMode    string          `json:"notification-mode"`
	SpotConfig          SpotCheckConfig `json:"spot_config"`
	NextRun             int64           `json:"next-run"`
	Retry               int             `json:"retry"`
	RetryInterval       int             `json:"retry-interval"`
	History             JobHistory      `json:"history"`
	TargetMode          string          `json:"target_mode"`
	Recursive           bool            `json:"recursive"`
	RunOnBackupComplete bool            `json:"run_on_backup_complete"`
	PendingSince        int64           `json:"pending_since"`
	CreatedAt           int64           `json:"created_at"`
}

type SpotCheckConfig struct {
	SampleCount        int               `json:"sample_count"`
	SampleCountPercent float64           `json:"sample_count_percent"`
	SamplingStrategy   string            `json:"sampling_strategy"` // random, systematic, stratified
	UseLatest          bool              `json:"use_latest"`
	DateFrom           string            `json:"date_from"` // RFC3339 or empty
	DateTo             string            `json:"date_to"`   // RFC3339 or empty
	Filters            []SpotCheckFilter `json:"filters"`
	FailThreshold      int               `json:"fail_threshold"`
}

// SpotCheckFilter defines a filter for selecting files in spot checks.
// Exclude filters take precedence: a file matching any exclude filter is
// always rejected, regardless of include filters.

// SpotCheckFilter defines a filter for selecting files in spot checks.
// Exclude filters take precedence: a file matching any exclude filter is
// always rejected, regardless of include filters.
type SpotCheckFilter struct {
	FilterType  string `json:"filter_type"`
	PathPattern string `json:"path_pattern"`
	MinSize     int64  `json:"min_size"`
	MaxSize     int64  `json:"max_size"`
}

type VerificationResult struct {
	ID                int                      `json:"id"`
	VerificationJobID string                   `json:"verification_job_id"`
	UPID              string                   `json:"upid"`
	Snapshot          string                   `json:"snapshot"`
	SnapshotTime      int64                    `json:"snapshot_time"`
	TotalPopulation   int                      `json:"total_population"`
	TotalFiles        int                      `json:"total_files"`
	VerifiedFiles     int                      `json:"verified_files"`
	FailedFiles       int                      `json:"failed_files"`
	SkippedFiles      int                      `json:"skipped_files"`
	Status            string                   `json:"status"`
	StartedAt         int64                    `json:"started_at"`
	CompletedAt       int64                    `json:"completed_at"`
	Details           []VerificationFileResult `json:"details"`
}

type VerificationFileResult struct {
	Path    string `json:"path"`
	Size    int64  `json:"size"`
	Status  string `json:"status"`
	Message string `json:"message"`
}
