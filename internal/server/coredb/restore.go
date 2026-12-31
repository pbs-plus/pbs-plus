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

func (db *Store) generateUniqueRestoreID(restore Restore) (string, error) {
	baseID := validate.Slugify(restore.DestTarget.Name)
	if baseID == "" {
		return "", fmt.Errorf("invalid target: slugified value is empty")
	}

	return sqldb.RetryUniqueID(baseID, maxAttempts, func(newID string) (bool, error) {
		_, err := db.readQueries.RestoreExists(db.ctx, newID)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("generateUniqueRestoreID: error checking restore existence: %w", err)
		}
		return true, nil
	})
}

func restoreFromRow(row corequery.GetRestoreRow) Restore {
	restore := Restore{
		ID:               row.ID,
		Store:            row.Store,
		Snapshot:         row.Snapshot,
		Namespace:        sqldb.FromNullString(row.Namespace),
		SrcPath:          row.SrcPath,
		NotificationMode: sqldb.FromNullString(row.NotificationMode),
		RemoveOnSuccess:  row.RemoveOnSuccess != 0,
		DestTarget: targetFromFields(targetRow{
			Name:                        row.DestTarget,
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
		DestSubpath: sqldb.FromNullString(row.DestSubpath),
		Comment:     sqldb.FromNullString(row.Comment),
		CurrentPID:  fromNullStringToInt(row.CurrentPid),
		History: JobHistory{
			LastRunUpid:        sqldb.FromNullString(row.LastRunUpid),
			LastSuccessfulUpid: sqldb.FromNullString(row.LastSuccessfulUpid),
			LastRunStatus:      JobStatus(sqldb.FromNullInt64(row.LastRunStatus)),
			RetryCount:         int(sqldb.FromNullInt64(row.RetryCount)),
		},
		Retry:                      int(sqldb.FromNullInt64(row.Retry)),
		RetryInterval:              int(sqldb.FromNullInt64(row.RetryInterval)),
		Mode:                       int(row.RestoreMode),
		PreScript:                  row.PreScript,
		PostScript:                 row.PostScript,
		SourceDatabase:             row.SourceDatabase,
		DestinationDatabase:        row.DestinationDatabase,
		DovecotSourceUsername:      row.DovecotSourceUsername,
		DovecotDestinationUsername: row.DovecotDestinationUsername,
		DovecotMailbox:             row.DovecotMailbox,
		DovecotDestinationMailbox:  row.DovecotDestinationMailbox,
		DovecotMessages:            row.DovecotMessages,
		ReplaceExisting:            row.ReplaceExisting != 0 || row.DovecotReplaceExisting != 0,
	}
	return restore
}

func normalizeRestore(restore *Restore) error {
	if !validate.IsValidPathString(restore.SrcPath) {
		return fmt.Errorf("invalid source path string: %s", restore.SrcPath)
	}
	if !validate.IsValidPathString(restore.DestSubpath) {
		return fmt.Errorf("invalid dest path string: %s", restore.DestSubpath)
	}
	if restore.RetryInterval <= 0 {
		restore.RetryInterval = 1
	}
	if restore.Retry < 0 {
		restore.Retry = 0
	}
	if restore.Mode < 0 {
		restore.Mode = 0
	}
	return nil
}

func (db *Store) CreateRestore(tx *Transaction, restore *Restore) error {
	return db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		if restore.ID == "" {
			id, err := db.generateUniqueRestoreID(*restore)
			if err != nil {
				return fmt.Errorf("CreateRestore: failed to generate unique id -> %w", err)
			}
			restore.ID = id
		}

		if restore.DestTarget.Name == "" {
			return fmt.Errorf("%w: dest target is empty", ErrValidationFailed)
		}
		if restore.Snapshot == "" {
			return fmt.Errorf("%w: snapshot is empty", ErrValidationFailed)
		}
		if restore.Store == "" {
			return fmt.Errorf("%w: datastore is empty", ErrValidationFailed)
		}
		if !validate.IsValidID(restore.ID) && restore.ID != "" {
			return fmt.Errorf("CreateRestore: invalid id string -> %s", restore.ID)
		}
		if err := normalizeRestore(restore); err != nil {
			return err
		}

		if err := q.CreateRestore(db.ctx, corequery.CreateRestoreParams{
			ID:                 restore.ID,
			Store:              restore.Store,
			Namespace:          sqldb.NullString(restore.Namespace),
			Snapshot:           restore.Snapshot,
			SrcPath:            restore.SrcPath,
			DestTarget:         restore.DestTarget.Name,
			DestSubpath:        sqldb.NullString(restore.DestSubpath),
			Comment:            sqldb.NullString(restore.Comment),
			CurrentPid:         intToNullString(restore.CurrentPID),
			LastRunUpid:        sqldb.NullString(restore.History.LastRunUpid),
			LastSuccessfulUpid: sqldb.NullString(restore.History.LastSuccessfulUpid),
			Retry:              sqldb.NullInt64(int64(restore.Retry)),
			RetryInterval:      sqldb.NullInt64(int64(restore.RetryInterval)),
			PreScript:          restore.PreScript,
			PostScript:         restore.PostScript,
			RestoreMode:        int64(restore.Mode),
			LastRunStatus:      sqldb.NullInt64(int64(restore.History.LastRunStatus)),
			RetryCount:         sqldb.NullInt64(int64(restore.History.RetryCount)),
			NotificationMode:   sqldb.NullString(restore.NotificationMode),
			RemoveOnSuccess:    sqldb.BoolToNullInt64(restore.RemoveOnSuccess).Int64,
		}); err != nil {
			return fmt.Errorf("CreateRestore: error inserting restore: %w", err)
		}
		if err := db.storeRestoreDatabaseOptions(q, *restore); err != nil {
			return fmt.Errorf("CreateRestore: %w", err)
		}
		if err := db.storeRestoreDovecotOptions(q, *restore); err != nil {
			return fmt.Errorf("CreateRestore: %w", err)
		}
		return nil
	})
}

func (db *Store) GetRestore(id string) (Restore, error) {
	row, err := db.readQueries.GetRestore(db.ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return Restore{}, ErrRestoreNotFound
	}
	if err != nil {
		return Restore{}, fmt.Errorf("GetRestore: error querying restore: %w", err)
	}

	restore := restoreFromRow(row)
	db.populateRestoreExtras(&restore)
	return restore, nil
}

func (db *Store) populateRestoreExtras(restore *Restore) {
	if restore.History.LastRunUpid != "" {
		task, err := tasklog.GetTaskByUPID(db.ctx, restore.History.LastRunUpid)
		if err == nil {
			restore.History.LastRunEndtime = task.EndTime
			if task.Status == "stopped" {
				restore.History.LastRunState = task.ExitStatus
				restore.History.Duration = task.EndTime - task.StartTime
			} else if qs := tasklog.QueuedState(task.UPID); qs != "" {
				restore.History.LastRunState = qs
			} else if task.StartTime > 0 {
				restore.History.Duration = time.Now().Unix() - task.StartTime
			}
		}
	}
	if restore.History.LastSuccessfulUpid != "" {
		if successTask, err := tasklog.GetTaskByUPID(db.ctx, restore.History.LastSuccessfulUpid); err == nil {
			restore.History.LastSuccessfulEndtime = successTask.EndTime
		}
	}
}

func (db *Store) UpdateRestore(tx *Transaction, restore Restore) error {
	if err := db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		if !validate.IsValidID(restore.ID) && restore.ID != "" {
			return fmt.Errorf("UpdateRestore: invalid id string -> %s", restore.ID)
		}
		if restore.DestTarget.Name == "" {
			return fmt.Errorf("%w: dest target is empty", ErrValidationFailed)
		}
		if restore.Snapshot == "" {
			return fmt.Errorf("%w: snapshot is empty", ErrValidationFailed)
		}
		if restore.Store == "" {
			return fmt.Errorf("%w: datastore is empty", ErrValidationFailed)
		}
		if err := normalizeRestore(&restore); err != nil {
			return err
		}

		if err := q.UpdateRestore(db.ctx, corequery.UpdateRestoreParams{
			Store:              restore.Store,
			Namespace:          sqldb.NullString(restore.Namespace),
			Snapshot:           restore.Snapshot,
			SrcPath:            restore.SrcPath,
			RestoreMode:        int64(restore.Mode),
			DestTarget:         restore.DestTarget.Name,
			DestSubpath:        sqldb.NullString(restore.DestSubpath),
			Comment:            sqldb.NullString(restore.Comment),
			CurrentPid:         intToNullString(restore.CurrentPID),
			LastRunUpid:        sqldb.NullString(restore.History.LastRunUpid),
			LastSuccessfulUpid: sqldb.NullString(restore.History.LastSuccessfulUpid),
			Retry:              sqldb.NullInt64(int64(restore.Retry)),
			RetryInterval:      sqldb.NullInt64(int64(restore.RetryInterval)),
			PreScript:          restore.PreScript,
			PostScript:         restore.PostScript,
			LastRunStatus:      sqldb.NullInt64(int64(restore.History.LastRunStatus)),
			RetryCount:         sqldb.NullInt64(int64(restore.History.RetryCount)),
			NotificationMode:   sqldb.NullString(restore.NotificationMode),
			RemoveOnSuccess:    sqldb.BoolToNullInt64(restore.RemoveOnSuccess).Int64,
			ID:                 restore.ID,
		}); err != nil {
			return fmt.Errorf("UpdateRestore: error updating restore: %w", err)
		}
		if err := db.storeRestoreDatabaseOptions(q, restore); err != nil {
			return fmt.Errorf("UpdateRestore: %w", err)
		}
		if err := db.storeRestoreDovecotOptions(q, restore); err != nil {
			return fmt.Errorf("UpdateRestore: %w", err)
		}
		return nil
	}); err != nil {
		return err
	}

	if restore.History.LastRunUpid != "" {
		go linkJobLog(conf.RestoreLogsBasePath, "linkRestoreLog", restore.ID, restore.History.LastRunUpid)
	}
	return nil
}

func (db *Store) GetAllRestores() ([]Restore, error) {
	rows, err := db.readQueries.ListAllRestores(db.ctx)
	if err != nil {
		return nil, fmt.Errorf("GetAllRestores: error querying restores: %w", err)
	}

	restores := make([]Restore, len(rows))
	for i, row := range rows {
		restore := restoreFromRow(corequery.GetRestoreRow(row))
		db.populateRestoreExtras(&restore)
		restores[i] = restore
	}

	return restores, nil
}

func (db *Store) DeleteRestore(tx *Transaction, id string) error {
	return db.deleteRestore(tx, id, func(q *corequery.Queries) (int64, error) {
		return q.DeleteRestore(db.ctx, id)
	})
}

func (db *Store) DeleteSucceededOneShotRestore(id, upid string) (bool, error) {
	err := db.deleteRestore(nil, id, func(q *corequery.Queries) (int64, error) {
		return q.DeleteSucceededOneShotRestore(db.ctx, corequery.DeleteSucceededOneShotRestoreParams{ID: id, Upid: sqldb.NullString(upid)})
	})
	if errors.Is(err, ErrRestoreNotFound) {
		return false, nil
	}
	return err == nil, err
}

func (db *Store) deleteRestore(tx *Transaction, id string, del func(*corequery.Queries) (int64, error)) error {
	if err := db.withTx(db.ctx, tx, func(q *corequery.Queries) error {
		rows, err := del(q)
		if err != nil {
			return fmt.Errorf("DeleteRestore: error deleting restore %s: %w", id, err)
		}
		if rows == 0 {
			return ErrRestoreNotFound
		}
		return nil
	}); err != nil {
		return err
	}

	if err := os.RemoveAll(filepath.Join(conf.RestoreLogsBasePath, id)); err != nil {
		log.Error(fmt.Errorf("DeleteRestore: failed removing restore logs: %w", err), "", "id", id)
	}
	return nil
}

func (r *Restore) GetAllUPIDs(ctx context.Context) []Tasks {
	return jobTasks(ctx, conf.RestoreLogsBasePath, r.ID, 0)
}

func (r *Restore) RecentTasks(ctx context.Context, limit int) []Tasks {
	return jobTasks(ctx, conf.RestoreLogsBasePath, r.ID, limit)
}

func (r *Restore) GetStreamID() string {
	if r.DestTarget.IsLocal() {
		return ""
	}

	if r.DestTarget.Type == TargetTypeS3 {
		return r.DestTarget.S3Info.Endpoint + "|" + r.ID + "|restore"
	}

	return r.DestTarget.AgentHost.Name + "|" + r.ID + "|restore"
}

type Restore struct {
	ID                         string     `json:"id"`
	Store                      string     `json:"store"`
	Snapshot                   string     `json:"snapshot"`
	Namespace                  string     `json:"ns"`
	Mode                       int        `json:"mode"`
	SrcPath                    string     `json:"src-path"`
	DestTarget                 Target     `json:"dest-target"`
	DestSubpath                string     `json:"dest-subpath"`
	PreScript                  string     `json:"pre_script"`
	PostScript                 string     `json:"post_script"`
	Comment                    string     `json:"comment"`
	NotificationMode           string     `json:"notification-mode"`
	Retry                      int        `json:"retry"`
	RetryInterval              int        `json:"retry-interval"`
	CurrentPID                 int        `json:"current_pid"`
	ExpectedSize               int        `json:"expected_size,omitempty"`
	UPIDs                      []string   `json:"upids"`
	CurrentStats               JobStats   `json:"current-stats"`
	History                    JobHistory `json:"history"`
	SourceDatabase             string     `json:"source_database,omitempty"`
	DestinationDatabase        string     `json:"destination_database,omitempty"`
	DovecotSourceUsername      string     `json:"dovecot_source_username,omitempty"`
	DovecotDestinationUsername string     `json:"dovecot_destination_username,omitempty"`
	DovecotMailbox             string     `json:"dovecot_mailbox,omitempty"`
	DovecotDestinationMailbox  string     `json:"dovecot_destination_mailbox,omitempty"`
	DovecotMessages            string     `json:"dovecot_messages,omitempty"`
	ReplaceExisting            bool       `json:"replace_existing,omitempty"`
	RemoveOnSuccess            bool       `json:"remove_on_success,omitempty"`
}

func (db *Store) storeRestoreDatabaseOptions(q *corequery.Queries, restore Restore) error {
	if restore.SourceDatabase == "" && restore.DestinationDatabase == "" && !restore.ReplaceExisting {
		return q.DeleteRestoreDatabaseOptions(db.ctx, restore.ID)
	}

	target, err := q.GetTarget(db.ctx, restore.DestTarget.Name)
	if err != nil {
		return fmt.Errorf("error fetching destination target: %w", err)
	}
	targetType := TargetType(target.TargetType)
	isAgentDB := target.FilesystemAccess == string(FilesystemAccessAgent) && strings.HasPrefix(target.VolumeID.String, "db/")
	if targetType != TargetTypePostgreSQL && targetType != TargetTypeMySQL && targetType != TargetTypeLDAP && !isAgentDB {
		return q.DeleteRestoreDatabaseOptions(db.ctx, restore.ID)
	}
	return q.UpsertRestoreDatabaseOptions(db.ctx, corequery.UpsertRestoreDatabaseOptionsParams{
		RestoreID:           restore.ID,
		SourceDatabase:      restore.SourceDatabase,
		DestinationDatabase: restore.DestinationDatabase,
		ReplaceExisting:     sqldb.BoolToNullInt64(restore.ReplaceExisting).Int64,
	})
}

func (db *Store) storeRestoreDovecotOptions(q *corequery.Queries, restore Restore) error {
	if restore.DovecotSourceUsername == "" && restore.DovecotDestinationUsername == "" &&
		restore.DovecotMailbox == "" && restore.DovecotDestinationMailbox == "" && restore.DovecotMessages == "" {
		return q.DeleteRestoreDovecotOptions(db.ctx, restore.ID)
	}
	target, err := q.GetTarget(db.ctx, restore.DestTarget.Name)
	if err != nil {
		return fmt.Errorf("error fetching destination target: %w", err)
	}
	if TargetType(target.TargetType) != TargetTypeDovecot {
		return q.DeleteRestoreDovecotOptions(db.ctx, restore.ID)
	}
	if restore.DovecotSourceUsername == "" {
		return errors.New("dovecot source username is required")
	}
	if restore.DovecotDestinationUsername == "" {
		restore.DovecotDestinationUsername = restore.DovecotSourceUsername
	}
	if restore.ReplaceExisting && (restore.DovecotDestinationMailbox != "" || restore.DovecotMessages != "") {
		return errors.New("dovecot replace-existing cannot select messages or a destination mailbox")
	}
	return q.UpsertRestoreDovecotOptions(db.ctx, corequery.UpsertRestoreDovecotOptionsParams{
		RestoreID:           restore.ID,
		SourceUsername:      restore.DovecotSourceUsername,
		DestinationUsername: restore.DovecotDestinationUsername,
		Mailbox:             restore.DovecotMailbox,
		DestinationMailbox:  restore.DovecotDestinationMailbox,
		Messages:            restore.DovecotMessages,
		ReplaceExisting:     sqldb.BoolToNullInt64(restore.ReplaceExisting).Int64,
	})
}
