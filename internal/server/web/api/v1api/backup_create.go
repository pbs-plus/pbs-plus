//go:build linux

package v1api

import (
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/notificationapi"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
	"github.com/pbs-plus/pbs-plus/internal/validate"
)

const (
	defaultBackupMaxDirEntries    = 1048576
	defaultBackupExpandMaxDepth   = 8
	maxBackupIDGenerationAttempts = 100
)

type BackupCreateRequest struct {
	ID                string   `json:"id,omitempty"`
	Store             string   `json:"store"`
	Namespace         string   `json:"namespace,omitempty"`
	Target            string   `json:"target"`
	Subpath           string   `json:"subpath,omitempty"`
	Mode              string   `json:"mode,omitempty"`
	SourceMode        string   `json:"source_mode,omitempty"`
	ReadMode          string   `json:"read_mode,omitempty"`
	Schedule          string   `json:"schedule,omitempty"`
	Comment           string   `json:"comment,omitempty"`
	NotificationMode  string   `json:"notification_mode,omitempty"`
	NotificationBatch string   `json:"notification_batch,omitempty"`
	PreScript         string   `json:"pre_script,omitempty"`
	PostScript        string   `json:"post_script,omitempty"`
	Retry             *int     `json:"retry,omitempty"`
	RetryInterval     *int     `json:"retry_interval,omitempty"`
	MaxDirEntries     *int     `json:"max_dir_entries,omitempty"`
	IncludeXattr      *bool    `json:"include_xattr,omitempty"`
	LegacyXattr       *bool    `json:"legacy_xattr,omitempty"`
	ExpandArchives    *bool    `json:"expand_archives,omitempty"`
	ExpandZip         *bool    `json:"expand_zip,omitempty"`
	ExpandSevenZip    *bool    `json:"expand_7z,omitempty"`
	ExpandMaxDepth    *int     `json:"expand_max_depth,omitempty"`
	ExpandMaxEntries  *int     `json:"expand_max_entries,omitempty"`
	StallTimeout      *int     `json:"stall_timeout,omitempty"`
	StallMinProgress  *int     `json:"stall_min_progress,omitempty"`
	Exclusions        []string `json:"exclusions,omitempty"`
	DatabaseScope     string   `json:"database_scope,omitempty"`
	DatabaseName      string   `json:"database_name,omitempty"`
	DovecotScope      string   `json:"dovecot_scope,omitempty"`
	DovecotUsername   string   `json:"dovecot_username,omitempty"`
	DovecotMailbox    string   `json:"dovecot_mailbox,omitempty"`
}

func intOr(v *int, fallback int) int {
	if v == nil {
		return fallback
	}
	return *v
}

func boolOr(v *bool, fallback bool) bool {
	if v == nil {
		return fallback
	}
	return *v
}

func (req BackupCreateRequest) toBackup() (coredb.Backup, error) {
	id := strings.TrimSpace(req.ID)
	if id != "" {
		if err := validate.ValidateJobID(id); err != nil {
			return coredb.Backup{}, err
		}
	}
	store := strings.TrimSpace(req.Store)
	if store == "" {
		return coredb.Backup{}, errors.New("store is required")
	}
	if err := validate.ValidateDatastore(store); err != nil {
		return coredb.Backup{}, err
	}
	target := strings.TrimSpace(req.Target)
	if target == "" {
		return coredb.Backup{}, errors.New("target is required")
	}
	if err := validate.ValidateNamespace(req.Namespace); err != nil {
		return coredb.Backup{}, err
	}
	if err := validate.ValidateSubpath("subpath", req.Subpath); err != nil {
		return coredb.Backup{}, err
	}
	if err := validate.ValidateScriptPath("pre_script", req.PreScript); err != nil {
		return coredb.Backup{}, err
	}
	if err := validate.ValidateScriptPath("post_script", req.PostScript); err != nil {
		return coredb.Backup{}, err
	}
	if req.Schedule != "" {
		if err := validate.ValidateOnCalendar(req.Schedule); err != nil {
			return coredb.Backup{}, fmt.Errorf("invalid schedule: %w", err)
		}
	}

	retry := intOr(req.Retry, 0)
	if retry < 0 {
		return coredb.Backup{}, errors.New("retry must be 0 or greater")
	}
	retryInterval := intOr(req.RetryInterval, 1)
	if retryInterval < 1 {
		return coredb.Backup{}, errors.New("retry_interval must be a positive number of minutes")
	}
	maxDirEntries := intOr(req.MaxDirEntries, defaultBackupMaxDirEntries)
	if maxDirEntries < 1 {
		return coredb.Backup{}, errors.New("max_dir_entries must be positive")
	}
	expandMaxDepth := intOr(req.ExpandMaxDepth, defaultBackupExpandMaxDepth)
	if expandMaxDepth < -1 {
		return coredb.Backup{}, errors.New("expand_max_depth must be -1 or greater")
	}
	expandMaxEntries := intOr(req.ExpandMaxEntries, 0)
	if expandMaxEntries < -1 {
		return coredb.Backup{}, errors.New("expand_max_entries must be -1 or greater")
	}
	stallTimeout := intOr(req.StallTimeout, coredb.DefaultStallTimeout)
	if stallTimeout == 0 || stallTimeout < coredb.StallTimeoutDisabled {
		return coredb.Backup{}, errors.New("stall_timeout must be -1 (disabled) or a positive number of minutes")
	}
	stallMinProgress := intOr(req.StallMinProgress, coredb.DefaultStallMinProgress)
	if stallMinProgress < 1 {
		return coredb.Backup{}, errors.New("stall_min_progress must be a positive number of MiB")
	}

	exclusions := make([]coredb.Exclusion, 0, len(req.Exclusions))
	for _, raw := range req.Exclusions {
		excl := strings.TrimSpace(raw)
		if excl == "" {
			continue
		}
		if err := validate.ValidateExclusionPath(excl); err != nil {
			return coredb.Backup{}, fmt.Errorf("invalid exclusions entry %q: %w", excl, err)
		}
		exclusions = append(exclusions, coredb.Exclusion{Path: excl})
	}

	return coredb.Backup{
		ID:               id,
		Store:            store,
		Namespace:        req.Namespace,
		Target:           coredb.Target{Name: target},
		Subpath:          req.Subpath,
		Mode:             req.Mode,
		SourceMode:       req.SourceMode,
		ReadMode:         req.ReadMode,
		Schedule:         req.Schedule,
		Comment:          req.Comment,
		NotificationMode: req.NotificationMode,
		PreScript:        req.PreScript,
		PostScript:       req.PostScript,
		Retry:            retry,
		RetryInterval:    retryInterval,
		MaxDirEntries:    maxDirEntries,
		IncludeXattr:     boolOr(req.IncludeXattr, true),
		LegacyXattr:      boolOr(req.LegacyXattr, false),
		ExpandArchives:   boolOr(req.ExpandArchives, false),
		ExpandZip:        boolOr(req.ExpandZip, true),
		ExpandSevenZip:   boolOr(req.ExpandSevenZip, true),
		ExpandMaxDepth:   expandMaxDepth,
		ExpandMaxEntries: expandMaxEntries,
		StallTimeout:     stallTimeout,
		StallMinProgress: stallMinProgress,
		Exclusions:       exclusions,
		DatabaseScope:    req.DatabaseScope,
		DatabaseName:     req.DatabaseName,
		DovecotScope:     req.DovecotScope,
		DovecotUsername:  req.DovecotUsername,
		DovecotMailbox:   req.DovecotMailbox,
	}, nil
}

func validateBackupTargetOptions(job coredb.Backup, target coredb.Target) error {
	switch target.Type {
	case coredb.TargetTypePostgreSQL, coredb.TargetTypeMySQL, coredb.TargetTypeLDAP:
		if job.DatabaseScope == "" && job.DatabaseName == "" {
			return nil
		}
		if job.DatabaseScope != "database" && job.DatabaseScope != "server" {
			return errors.New("database_scope must be database or server")
		}
		if job.DatabaseScope == "database" && strings.TrimSpace(job.DatabaseName) == "" {
			return errors.New("database_name is required for database scope")
		}
	case coredb.TargetTypeDovecot:
		if job.DovecotScope == "" && job.DovecotUsername == "" && job.DovecotMailbox == "" {
			return nil
		}
		scope := job.DovecotScope
		if scope == "" {
			scope = "user"
		}
		if scope != "user" && scope != "server" {
			return errors.New("dovecot_scope must be user or server")
		}
		if scope == "user" && strings.TrimSpace(job.DovecotUsername) == "" {
			return errors.New("dovecot_username is required for user scope")
		}
	case coredb.TargetTypeFilesystem, coredb.TargetTypeS3:
		return nil
	}
	return nil
}

func (a *API) backupExists(id string) (bool, error) {
	_, err := a.app.Backup.GetBackup(id)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, coredb.ErrBackupNotFound) {
		return false, nil
	}
	return false, err
}

func (a *API) generateBackupID(target string) (string, error) {
	base := validate.Slugify(target)
	if base == "" {
		return "", errors.New("unable to derive backup id from target name; provide id explicitly")
	}
	for idx := range maxBackupIDGenerationAttempts {
		candidate := base
		if idx > 0 {
			candidate = fmt.Sprintf("%s-%d", base, idx)
		}
		exists, err := a.backupExists(candidate)
		if err != nil {
			return "", err
		}
		if !exists {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("failed to generate a unique backup id after %d attempts", maxBackupIDGenerationAttempts)
}

func (a *API) backupCreate() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, ok := callerOrForbid(w, r)
		if !ok {
			return
		}

		var req BackupCreateRequest
		if !decodeRequiredJSON(w, r, &req) {
			return
		}

		job, err := req.toBackup()
		if err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}
		if !caller.CanCreateBackup(job.Store) {
			respond.Error(w, http.StatusForbidden, errors.New("insufficient PBS permissions to create backup job"))
			return
		}
		if (job.PreScript != "" || job.PostScript != "") && !caller.IsAdmin() {
			respond.Error(w, http.StatusForbidden, errors.New("pre_script and post_script require administrative privileges"))
			return
		}

		target, err := a.app.Target.GetTarget(job.Target.Name)
		if err != nil {
			if errors.Is(err, coredb.ErrTargetNotFound) {
				respond.BadRequest(w, "target %q does not exist", job.Target.Name)
				return
			}
			writeDomainError(w, err)
			return
		}
		if err := validateBackupTargetOptions(job, target); err != nil {
			respond.BadRequest(w, "%v", err)
			return
		}

		if job.ID == "" {
			job.ID, err = a.generateBackupID(job.Target.Name)
			if err != nil {
				writeDomainError(w, err)
				return
			}
		} else {
			exists, err := a.backupExists(job.ID)
			if err != nil {
				writeDomainError(w, err)
				return
			}
			if exists {
				respond.Error(w, http.StatusConflict, fmt.Errorf("backup job %q already exists", job.ID))
				return
			}
		}

		if err := a.app.Backup.CreateBackup(job); err != nil {
			writeDomainError(w, err)
			return
		}

		if req.NotificationBatch != "" {
			notificationapi.ApplyJobBatchAssignment(a.app, "backup", job.ID, req.NotificationBatch)
		}

		created, err := a.app.Backup.GetBackup(job.ID)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		w.Header().Set("Location", "/api/v1/backups/"+created.ID)
		writeJSON(w, http.StatusCreated, backupToView(r.Context(), created, "", false))
	}
}
