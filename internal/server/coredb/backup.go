//go:build linux

package coredb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb/corequery"
	"github.com/pbs-plus/pbs-plus/internal/sqldb"
	"github.com/pbs-plus/pbs-plus/internal/validate"
)

func (db *Store) generateUniqueJobID(backup Backup) (string, error) {
	baseID := validate.Slugify(backup.Target.Name)
	if baseID == "" {
		return "", fmt.Errorf("invalid target: slugified value is empty")
	}

	return sqldb.RetryUniqueID(baseID, maxAttempts, func(newID string) (bool, error) {
		_, err := db.readQueries.BackupExists(db.ctx, newID)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("generateUniqueJobID: error checking backup existence: %w", err)
		}
		return true, nil
	})
}

func backupFromRow(row corequery.GetBackupRow) Backup {
	backup := Backup{
		ID:         row.ID,
		Store:      row.Store,
		Mode:       interfaceToString(row.Mode),
		SourceMode: interfaceToString(row.SourceMode),
		ReadMode:   interfaceToString(row.ReadMode),
		Target: targetFromFields(targetRow{
			Name:                        row.Target,
			TargetType:                  sqldb.FromNullString(row.TargetType),
			FilesystemAccess:            row.FilesystemAccess,
			Path:                        row.Path,
			AgentName:                   row.AgentName,
			AgentIP:                     row.AgentIp,
			AgentAuth:                   row.AgentAuth,
			AgentTokenUsed:              row.AgentTokenUsed,
			AgentOS:                     row.AgentOs,
			VolumeID:                    row.VolumeID,
			MountScript:                 row.MountScript.String,
			VolumeType:                  row.VolumeType,
			VolumeName:                  row.VolumeName,
			VolumeFS:                    row.VolumeFs,
			VolumeTotalBytes:            row.VolumeTotalBytes,
			VolumeUsedBytes:             row.VolumeUsedBytes,
			VolumeFreeBytes:             row.VolumeFreeBytes,
			VolumeTotal:                 row.VolumeTotal,
			VolumeUsed:                  row.VolumeUsed,
			VolumeFree:                  row.VolumeFree,
			DatabaseHost:                row.DatabaseHost,
			DatabasePort:                row.DatabasePort,
			DovecotAPIPort:              row.DovecotApiPort,
			DatabaseUsername:            row.DatabaseUsername,
			DatabaseTLSMode:             row.DatabaseTlsMode,
			DatabaseCACertificate:       row.DatabaseCaCertificate,
			DatabaseDefaultClientDir:    row.DatabaseDefaultClientDir,
			DatabaseVariant:             row.DatabaseVariant,
			DatabaseDefaultClientFamily: row.DatabaseDefaultClientFamily,
			LDAPBaseDN:                  row.LdapBaseDn,
		}),
		Subpath:          row.Subpath.String,
		Schedule:         row.Schedule.String,
		Comment:          row.Comment.String,
		NotificationMode: row.NotificationMode.String,
		Namespace:        row.Namespace.String,
		CurrentPID:       fromNullStringToInt(row.CurrentPid),
		History: JobHistory{
			LastRunUpid:        sqldb.FromNullString(row.LastRunUpid),
			LastSuccessfulUpid: sqldb.FromNullString(row.LastSuccessfulUpid),
			LastRunStatus:      JobStatus(sqldb.FromNullInt64(row.LastRunStatus)),
			RetryCount:         int(sqldb.FromNullInt64(row.RetryCount)),
		},
		Retry:            int(sqldb.FromNullInt64(row.Retry)),
		RetryInterval:    int(sqldb.FromNullInt64(row.RetryInterval)),
		MaxDirEntries:    int(sqldb.FromNullInt64(row.MaxDirEntries)),
		PreScript:        row.PreScript,
		PostScript:       row.PostScript,
		IncludeXattr:     sqldb.FromNullInt64ToBool(row.IncludeXattr),
		ExpandArchives:   sqldb.FromNullInt64ToBool(row.ExpandArchives),
		ExpandZip:        row.ExpandZip,
		ExpandSevenZip:   row.Expand7z,
		ExpandMaxDepth:   int(row.ExpandMaxDepth),
		ExpandMaxEntries: int(sqldb.FromNullInt64(row.ExpandMaxEntries)),
		StallTimeout:     int(row.StallTimeout),
		StallMinProgress: int(row.StallMinProgress),
		LegacyXattr:      sqldb.FromNullInt64ToBool(row.LegacyXattr),
		DatabaseScope:    row.DatabaseScope,
		DatabaseName:     row.DatabaseName,
		DovecotScope:     row.DovecotScope,
		DovecotUsername:  row.DovecotUsername,
		DovecotMailbox:   row.DovecotMailbox,
	}
	return backup
}

func (db *Store) CreateBackup(tx *Transaction, backup Backup) error {
	return db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		if backup.ID == "" {
			id, err := db.generateUniqueJobID(backup)
			if err != nil {
				return fmt.Errorf("CreateBackup: failed to generate unique id -> %w", err)
			}
			backup.ID = id
		}

		if backup.Target.Name == "" {
			return fmt.Errorf("%w: target is empty", ErrValidationFailed)
		}
		if backup.Store == "" {
			return fmt.Errorf("%w: datastore is empty", ErrValidationFailed)
		}
		if !validate.IsValidID(backup.ID) && backup.ID != "" {
			return fmt.Errorf("CreateBackup: invalid id string -> %s", backup.ID)
		}
		if !validate.IsValidNamespace(backup.Namespace) && backup.Namespace != "" {
			return fmt.Errorf("invalid namespace string: %s", backup.Namespace)
		}
		if err := validate.ValidateOnCalendar(backup.Schedule); err != nil && backup.Schedule != "" {
			return fmt.Errorf("invalid schedule string: %s", backup.Schedule)
		}
		if !validate.IsValidPathString(backup.Subpath) {
			return fmt.Errorf("invalid subpath string: %s", backup.Subpath)
		}

		if backup.RetryInterval <= 0 {
			backup.RetryInterval = 1
		}
		if backup.Retry < 0 {
			backup.Retry = 0
		}
		if backup.MaxDirEntries <= 0 {
			backup.MaxDirEntries = 1048576
		}
		backup.normalizeStallRule()
		if strings.TrimSpace(backup.ReadMode) == "" {
			backup.ReadMode = "standard"
		}
		if strings.TrimSpace(backup.SourceMode) == "" {
			backup.SourceMode = "snapshot"
		}

		if err := q.CreateBackup(db.ctx, corequery.CreateBackupParams{
			ID:                 backup.ID,
			Store:              backup.Store,
			Mode:               sqldb.NullString(backup.Mode),
			SourceMode:         sqldb.NullString(backup.SourceMode),
			ReadMode:           sqldb.NullString(backup.ReadMode),
			Target:             backup.Target.Name,
			Subpath:            sqldb.NullString(backup.Subpath),
			Schedule:           sqldb.NullString(backup.Schedule),
			Comment:            sqldb.NullString(backup.Comment),
			NotificationMode:   sqldb.NullString(backup.NotificationMode),
			Namespace:          sqldb.NullString(backup.Namespace),
			CurrentPid:         intToNullString(backup.CurrentPID),
			LastRunUpid:        sqldb.NullString(backup.History.LastRunUpid),
			LastSuccessfulUpid: sqldb.NullString(backup.History.LastSuccessfulUpid),
			Retry:              sqldb.NullInt64(int64(backup.Retry)),
			RetryInterval:      sqldb.NullInt64(int64(backup.RetryInterval)),
			MaxDirEntries:      sqldb.NullInt64(int64(backup.MaxDirEntries)),
			PreScript:          backup.PreScript,
			PostScript:         backup.PostScript,
			IncludeXattr:       sqldb.BoolToNullInt64(backup.IncludeXattr),
			ExpandArchives:     sqldb.BoolToNullInt64(backup.ExpandArchives),
			ExpandZip:          backup.ExpandZip,
			Expand7z:           backup.ExpandSevenZip,
			ExpandMaxDepth:     int64(backup.ExpandMaxDepth),
			ExpandMaxEntries:   sqldb.NullInt64(int64(backup.ExpandMaxEntries)),
			LegacyXattr:        sqldb.BoolToNullInt64(backup.LegacyXattr),
			LastRunStatus:      sqldb.NullInt64(int64(backup.History.LastRunStatus)),
			RetryCount:         sqldb.NullInt64(int64(backup.History.RetryCount)),
			StallTimeout:       int64(backup.StallTimeout),
			StallMinProgress:   int64(backup.StallMinProgress),
		}); err != nil {
			return fmt.Errorf("CreateBackup: error inserting backup: %w", err)
		}
		if err := db.storeBackupDatabaseOptions(q, backup); err != nil {
			return fmt.Errorf("CreateBackup: %w", err)
		}
		if err := db.storeBackupDovecotOptions(q, backup); err != nil {
			return fmt.Errorf("CreateBackup: %w", err)
		}

		for _, exclusion := range backup.Exclusions {
			if exclusion.JobID == "" {
				exclusion.JobID = backup.ID
			}
			if err := q.CreateExclusion(db.ctx, corequery.CreateExclusionParams{
				JobID:   exclusion.JobID,
				Path:    exclusion.Path,
				Comment: sqldb.NullString(exclusion.Comment),
			}); err != nil {
				log.Error(fmt.Errorf("CreateBackup: failed to create exclusion: %w", err), "", "path", exclusion.Path, "backup_id", backup.ID)
				return fmt.Errorf("CreateBackup: failed to create exclusion '%s': %w", exclusion.Path, err)
			}
		}

		return nil
	})
}

func (db *Store) GetBackup(id string) (Backup, error) {
	row, err := db.readQueries.GetBackup(db.ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return Backup{}, ErrBackupNotFound
	}
	if err != nil {
		return Backup{}, fmt.Errorf("GetBackup: error querying backup: %w", err)
	}

	backup := backupFromRow(row)

	exclusions, err := db.readQueries.GetBackupExclusions(db.ctx, id)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Backup{}, fmt.Errorf("GetBackup: error getting exclusions: %w", err)
	}

	backup.Exclusions = make([]Exclusion, len(exclusions))
	exclusionPaths := make([]string, len(exclusions))
	for i, excl := range exclusions {
		backup.Exclusions[i] = Exclusion{
			JobID: excl.JobID,
			Path:  excl.Path,
		}
		exclusionPaths[i] = excl.Path
	}
	backup.RawExclusions = strings.Join(exclusionPaths, "\n")

	db.populateBackupExtras(&backup)

	return backup, nil
}

func (db *Store) populateBackupExtras(backup *Backup) {
	db.populateBackupExtrasContext(db.ctx, backup)
}

func (db *Store) populateBackupExtrasContext(ctx context.Context, backup *Backup) {
	if backup.History.LastRunUpid != "" {
		if r, ok := tasklog.ResolveHistoryFields(ctx, backup.History.LastRunUpid); ok {
			applyBackupTaskHistory(&backup.History, r, time.Now().Unix())
		}
	}
	if backup.History.LastSuccessfulUpid != "" {
		if successTask, err := tasklog.GetTaskByUPID(ctx, backup.History.LastSuccessfulUpid); err == nil {
			backup.History.LastSuccessfulEndtime = max(backup.History.LastSuccessfulEndtime, successTask.EndTime)
		}
	}

	if nextSchedule, err := backup.getNextSchedule(); err == nil && nextSchedule != nil {
		backup.NextRun = nextSchedule.Unix()
	}
}

func applyBackupTaskHistory(history *JobHistory, resolved tasklog.ResolvedHistory, now int64) {
	start := resolved.Starttime
	if history.LastRunStarttime > 0 && (start == 0 || history.LastRunStarttime < start) {
		start = history.LastRunStarttime
	}
	history.LastRunStarttime = start

	if resolved.Endtime == 0 && history.LastRunEndtime == 0 {
		history.Duration = max(now-start, 0)
	} else {
		history.LastRunEndtime = max(history.LastRunEndtime, resolved.Endtime)
		history.Duration = max(history.LastRunEndtime-start, 0)
	}

	if resolved.State != "" {
		history.LastRunState = resolved.State
	}
}

func (db *Store) UpdateBackupHistory(id string, history JobHistory, currentPID int) error {
	if !validate.IsValidID(id) {
		return fmt.Errorf("UpdateBackupHistory: invalid id string -> %s", id)
	}
	if err := db.queries.UpdateBackupHistory(db.ctx, corequery.UpdateBackupHistoryParams{
		CurrentPid:            intToNullString(currentPID),
		LastRunUpid:           sqldb.NullString(history.LastRunUpid),
		LastSuccessfulUpid:    sqldb.NullString(history.LastSuccessfulUpid),
		LastRunStatus:         sqldb.NullInt64(int64(history.LastRunStatus)),
		RetryCount:            sqldb.NullInt64(int64(history.RetryCount)),
		LastRunState:          sqldb.NullString(history.LastRunState),
		LastRunStarttime:      sqldb.NullInt64(history.LastRunStarttime),
		LastRunEndtime:        sqldb.NullInt64(history.LastRunEndtime),
		LastSuccessfulEndtime: sqldb.NullInt64(history.LastSuccessfulEndtime),
		Duration:              sqldb.NullInt64(history.Duration),
		ID:                    id,
	}); err != nil {
		return fmt.Errorf("UpdateBackupHistory: %w", err)
	}
	if history.LastRunUpid != "" {
		go linkJobLog(conf.BackupLogsBasePath, "linkBackupLog", id, history.LastRunUpid)
	}
	return nil
}

func (db *Store) UpdateBackupNamespace(id, namespace string) error {
	if !validate.IsValidID(id) {
		return fmt.Errorf("UpdateBackupNamespace: invalid id string -> %s", id)
	}
	if !validate.IsValidNamespace(namespace) && namespace != "" {
		return fmt.Errorf("UpdateBackupNamespace: invalid namespace string -> %s", namespace)
	}
	if err := db.queries.UpdateBackupNamespace(db.ctx, corequery.UpdateBackupNamespaceParams{
		Namespace: sqldb.NullString(namespace),
		ID:        id,
	}); err != nil {
		return fmt.Errorf("UpdateBackupNamespace: %w", err)
	}
	return nil
}

func (db *Store) UpdateBackup(tx *Transaction, backup Backup) error {
	if err := db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		if !validate.IsValidID(backup.ID) && backup.ID != "" {
			return fmt.Errorf("UpdateBackup: invalid id string -> %s", backup.ID)
		}
		if backup.Target.Name == "" {
			return fmt.Errorf("%w: target is empty", ErrValidationFailed)
		}
		if backup.Store == "" {
			return fmt.Errorf("%w: datastore is empty", ErrValidationFailed)
		}
		if backup.RetryInterval <= 0 {
			backup.RetryInterval = 1
		}
		if backup.Retry < 0 {
			backup.Retry = 0
		}
		if !validate.IsValidNamespace(backup.Namespace) && backup.Namespace != "" {
			return fmt.Errorf("invalid namespace string: %s", backup.Namespace)
		}
		if err := validate.ValidateOnCalendar(backup.Schedule); err != nil && backup.Schedule != "" {
			return fmt.Errorf("invalid schedule string: %s", backup.Schedule)
		}
		if !validate.IsValidPathString(backup.Subpath) {
			return fmt.Errorf("invalid subpath string: %s", backup.Subpath)
		}
		if strings.TrimSpace(backup.ReadMode) == "" {
			backup.ReadMode = "standard"
		}
		if strings.TrimSpace(backup.SourceMode) == "" {
			backup.SourceMode = "snapshot"
		}

		backup.normalizeStallRule()

		if err := q.UpdateBackup(db.ctx, corequery.UpdateBackupParams{
			Store:              backup.Store,
			Mode:               backup.Mode,
			SourceMode:         backup.SourceMode,
			ReadMode:           backup.ReadMode,
			Target:             backup.Target.Name,
			Subpath:            sqldb.NullString(backup.Subpath),
			Schedule:           sqldb.NullString(backup.Schedule),
			Comment:            sqldb.NullString(backup.Comment),
			NotificationMode:   sqldb.NullString(backup.NotificationMode),
			Namespace:          sqldb.NullString(backup.Namespace),
			CurrentPid:         intToNullString(backup.CurrentPID),
			LastRunUpid:        sqldb.NullString(backup.History.LastRunUpid),
			Retry:              sqldb.NullInt64(int64(backup.Retry)),
			RetryInterval:      sqldb.NullInt64(int64(backup.RetryInterval)),
			LastSuccessfulUpid: sqldb.NullString(backup.History.LastSuccessfulUpid),
			PreScript:          backup.PreScript,
			PostScript:         backup.PostScript,
			MaxDirEntries:      sqldb.NullInt64(int64(backup.MaxDirEntries)),
			IncludeXattr:       sqldb.BoolToNullInt64(backup.IncludeXattr),
			ExpandArchives:     sqldb.BoolToNullInt64(backup.ExpandArchives),
			ExpandZip:          backup.ExpandZip,
			Expand7z:           backup.ExpandSevenZip,
			ExpandMaxDepth:     int64(backup.ExpandMaxDepth),
			ExpandMaxEntries:   sqldb.NullInt64(int64(backup.ExpandMaxEntries)),
			LegacyXattr:        sqldb.BoolToNullInt64(backup.LegacyXattr),
			LastRunStatus:      sqldb.NullInt64(int64(backup.History.LastRunStatus)),
			RetryCount:         sqldb.NullInt64(int64(backup.History.RetryCount)),
			StallTimeout:       int64(backup.StallTimeout),
			StallMinProgress:   int64(backup.StallMinProgress),
			ID:                 backup.ID,
		}); err != nil {
			return fmt.Errorf("UpdateBackup: error updating backup: %w", err)
		}
		if err := db.storeBackupDatabaseOptions(q, backup); err != nil {
			return fmt.Errorf("UpdateBackup: %w", err)
		}
		if err := db.storeBackupDovecotOptions(q, backup); err != nil {
			return fmt.Errorf("UpdateBackup: %w", err)
		}

		if err := q.DeleteBackupExclusions(db.ctx, backup.ID); err != nil {
			return fmt.Errorf("UpdateBackup: error removing old exclusions: %w", err)
		}

		for _, exclusion := range backup.Exclusions {
			if err := q.CreateExclusion(db.ctx, corequery.CreateExclusionParams{
				JobID:   backup.ID,
				Path:    exclusion.Path,
				Comment: sqldb.NullString(exclusion.Comment),
			}); err != nil {
				log.Error(fmt.Errorf("UpdateBackup: failed to create exclusion: %w", err), "", "path", exclusion.Path, "backup_id", backup.ID)
				return fmt.Errorf("UpdateBackup: failed to create exclusion '%s': %w", exclusion.Path, err)
			}
		}

		return nil
	}); err != nil {
		return err
	}

	if backup.History.LastRunUpid != "" {
		go linkJobLog(conf.BackupLogsBasePath, "linkBackupLog", backup.ID, backup.History.LastRunUpid)
	}
	return nil
}

func (db *Store) GetAllBackups() ([]Backup, error) {
	return db.GetAllBackupsContext(db.ctx)
}

func (db *Store) GetAllBackupsContext(ctx context.Context) ([]Backup, error) {
	rows, err := db.readQueries.ListAllBackups(ctx)
	if err != nil {
		return nil, fmt.Errorf("GetAllBackups: error querying backups: %w", err)
	}

	allExclusions, err := db.readQueries.ListAllBackupExclusions(ctx)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("GetAllBackups: error querying exclusions: %w", err)
	}

	exclusionsByJob := make(map[string][]Exclusion)
	for _, excl := range allExclusions {
		exclusionsByJob[excl.JobID] = append(exclusionsByJob[excl.JobID], Exclusion{
			JobID: excl.JobID,
			Path:  excl.Path,
		})
	}

	backups := make([]Backup, len(rows))
	for i, row := range rows {
		backup := backupFromRow(corequery.GetBackupRow(row))
		backup.Exclusions = exclusionsByJob[row.ID]
		if backup.Exclusions == nil {
			backup.Exclusions = make([]Exclusion, 0)
		}

		pathSlice := make([]string, len(backup.Exclusions))
		for k, exclusion := range backup.Exclusions {
			pathSlice[k] = exclusion.Path
		}
		backup.RawExclusions = strings.Join(pathSlice, "\n")

		db.populateBackupExtrasContext(ctx, &backup)
		backups[i] = backup
	}

	return backups, nil
}

func (db *Store) DeleteBackup(tx *Transaction, id string) error {
	if err := db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		if err := q.DeleteBackupExclusions(db.ctx, id); err != nil {
			log.Error(fmt.Errorf("DeleteBackup: error deleting exclusions: %w", err), "", "id", id)
			return fmt.Errorf("DeleteBackup: error deleting exclusions: %w", err)
		}

		rowsAffected, err := q.DeleteBackup(db.ctx, id)
		if err != nil {
			return fmt.Errorf("DeleteBackup: error deleting backup %s: %w", id, err)
		}
		if rowsAffected == 0 {
			return ErrBackupNotFound
		}
		return nil
	}); err != nil {
		return err
	}

	db.removeBackupLogs(id)
	return nil
}

func (db *Store) removeBackupLogs(id string) {
	backupLogsPath := filepath.Join(conf.BackupLogsBasePath, id)
	if err := os.RemoveAll(backupLogsPath); err != nil && !os.IsNotExist(err) {
		log.Error(fmt.Errorf("DeleteBackup: failed removing backup logs: %w", err), "", "id", id)
	}
}

func (b *Backup) GetStreamID() string {
	if b.Target.IsLocal() {
		return ""
	}

	if b.Target.Type == TargetTypeS3 {
		return b.Target.S3Info.Endpoint + "|" + b.ID
	}

	return b.Target.AgentHost.Name + "|" + b.ID
}

func (b *Backup) GetAllUPIDs(ctx context.Context) []Tasks {
	return jobTasks(ctx, conf.BackupLogsBasePath, b.ID, 0)
}

func (b *Backup) RecentTasks(ctx context.Context, limit int) []Tasks {
	return jobTasks(ctx, conf.BackupLogsBasePath, b.ID, limit)
}

type Backup struct {
	ID               string      `json:"id"`
	Store            string      `json:"store"`
	SourceMode       string      `json:"sourcemode"`
	ReadMode         string      `json:"readmode"`
	Mode             string      `json:"mode"`
	Target           Target      `json:"target"`
	IncludeXattr     bool        `json:"include-xattr"`
	LegacyXattr      bool        `json:"legacy-xattr"`
	ExpandArchives   bool        `json:"expand-archives"`
	ExpandZip        bool        `json:"expand-zip"`
	ExpandSevenZip   bool        `json:"expand-7z"`
	ExpandMaxDepth   int         `json:"expand-max-depth"`
	ExpandMaxEntries int         `json:"expand-max-entries"`
	StallTimeout     int         `json:"stall-timeout"`
	StallMinProgress int         `json:"stall-min-progress"`
	Subpath          string      `json:"subpath"`
	Schedule         string      `json:"schedule"`
	Comment          string      `json:"comment"`
	NotificationMode string      `json:"notification-mode"`
	PreScript        string      `json:"pre_script"`
	PostScript       string      `json:"post_script"`
	Namespace        string      `json:"ns"`
	NextRun          int64       `json:"next-run"`
	Retry            int         `json:"retry"`
	RetryInterval    int         `json:"retry-interval"`
	MaxDirEntries    int         `json:"max-dir-entries"`
	CurrentPID       int         `json:"current_pid"`
	Exclusions       []Exclusion `json:"exclusions"`
	RawExclusions    string      `json:"rawexclusions"`
	UPIDs            []Tasks     `json:"upids"`
	CurrentStats     JobStats    `json:"current-stats"`
	History          JobHistory  `json:"history"`
	DatabaseScope    string      `json:"database_scope,omitempty"`
	DatabaseName     string      `json:"database_name,omitempty"`
	DovecotScope     string      `json:"dovecot_scope,omitempty"`
	DovecotUsername  string      `json:"dovecot_username,omitempty"`
	DovecotMailbox   string      `json:"dovecot_mailbox,omitempty"`
}

func (db *Store) storeBackupDatabaseOptions(q *corequery.Queries, backup Backup) error {
	if backup.DatabaseScope == "" && backup.DatabaseName == "" {
		return q.DeleteBackupDatabaseOptions(db.ctx, backup.ID)
	}

	target, err := q.GetTarget(db.ctx, backup.Target.Name)
	if err != nil {
		return fmt.Errorf("error fetching target: %w", err)
	}
	if TargetType(target.TargetType) != TargetTypePostgreSQL && TargetType(target.TargetType) != TargetTypeMySQL && TargetType(target.TargetType) != TargetTypeLDAP {
		return q.DeleteBackupDatabaseOptions(db.ctx, backup.ID)
	}
	if backup.DatabaseScope != "database" && backup.DatabaseScope != "server" {
		return errors.New("database backup scope must be database or server")
	}
	if backup.DatabaseScope == "database" && backup.DatabaseName == "" {
		return errors.New("database name is required for database backup scope")
	}
	if backup.DatabaseScope == "server" {
		backup.DatabaseName = ""
	}
	return q.UpsertBackupDatabaseOptions(db.ctx, corequery.UpsertBackupDatabaseOptionsParams{
		BackupID:     backup.ID,
		Scope:        backup.DatabaseScope,
		DatabaseName: backup.DatabaseName,
	})
}

const (
	DefaultStallTimeout     = 120
	StallTimeoutDisabled    = -1
	DefaultStallMinProgress = 1024
)

func (b *Backup) normalizeStallRule() {
	if b.StallTimeout == 0 || b.StallTimeout < StallTimeoutDisabled {
		b.StallTimeout = DefaultStallTimeout
	}
	if b.StallMinProgress <= 0 {
		b.StallMinProgress = DefaultStallMinProgress
	}
}

// here because it already depends on this package.
const (
	dovecotScopeUser   = "user"
	dovecotScopeServer = "server"
)

func (db *Store) storeBackupDovecotOptions(q *corequery.Queries, backup Backup) error {
	if backup.DovecotScope == "" && backup.DovecotUsername == "" && backup.DovecotMailbox == "" {
		return q.DeleteBackupDovecotOptions(db.ctx, backup.ID)
	}
	target, err := q.GetTarget(db.ctx, backup.Target.Name)
	if err != nil {
		return fmt.Errorf("error fetching target: %w", err)
	}
	if TargetType(target.TargetType) != TargetTypeDovecot {
		return q.DeleteBackupDovecotOptions(db.ctx, backup.ID)
	}
	if backup.DovecotScope == "" {
		backup.DovecotScope = dovecotScopeUser
	}
	if backup.DovecotScope != dovecotScopeUser && backup.DovecotScope != dovecotScopeServer {
		return errors.New("dovecot backup scope must be user or server")
	}
	if backup.DovecotScope == dovecotScopeServer {
		backup.DovecotUsername = ""
	} else if backup.DovecotUsername == "" {
		return errors.New("dovecot username is required")
	}
	return q.UpsertBackupDovecotOptions(db.ctx, corequery.UpsertBackupDovecotOptionsParams{
		BackupID: backup.ID,
		Scope:    backup.DovecotScope,
		Username: backup.DovecotUsername,
		Mailbox:  backup.DovecotMailbox,
	})
}

type Tasks struct {
	UPID      string `json:"upid"`
	Starttime int64  `json:"starttime"`
	Endtime   int64  `json:"endtime"`
	Status    string `json:"status"`
}

type JobStats struct {
	CurrentFileCount   int `json:"current_file_count,omitempty"`
	CurrentFolderCount int `json:"current_folder_count,omitempty"`
	CurrentFilesSpeed  int `json:"current_files_speed,omitempty"`
	CurrentBytesSpeed  int `json:"current_bytes_speed,omitempty"`
	CurrentBytesTotal  int `json:"current_bytes_total,omitempty"`
	StatCacheHits      int `json:"stat_cache_hits,omitempty"`
}

type JobHistory struct {
	LastRunUpid           string    `json:"last-run-upid"`
	LastRunStarttime      int64     `json:"last-run-starttime"`
	LastRunState          string    `json:"last-run-state"` // human-readable message (legacy, for display)
	LastRunStatus         JobStatus `json:"last-run-status"`
	LastRunEndtime        int64     `json:"last-run-endtime"`
	LastSuccessfulEndtime int64     `json:"last-successful-endtime"`
	LastSuccessfulUpid    string    `json:"last-successful-upid"`
	RetryCount            int       `json:"retry-count"`
	LatestSnapshotSize    int       `json:"latest_snapshot_size,omitempty"`
	Duration              int64     `json:"duration"`
}

func (db *Store) UpdateBackups(ids []string, mutate func(*Backup)) error {
	return db.RunInTransaction(db.ctx, func(tx *Transaction, _ *corequery.Queries) error {
		for _, id := range ids {
			backup, err := db.GetBackup(id)
			if err != nil {
				return fmt.Errorf("%s: %w", id, err)
			}
			mutate(&backup)
			if err := db.UpdateBackup(tx, backup); err != nil {
				return fmt.Errorf("%s: %w", id, err)
			}
		}
		return nil
	})
}
