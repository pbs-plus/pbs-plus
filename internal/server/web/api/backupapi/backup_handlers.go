//go:build linux

package backupapi

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/rpc"
	"strconv"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/server/web/api/extjs"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/notificationapi"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"

	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/rpc/jobrpc"
	"github.com/pbs-plus/pbs-plus/internal/validate"
)

func D2DBackupHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}

		allBackups, err := app.Backup.ListBackups()
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		// Resolve stale-backup alert settings for highlighting
		var staleDays int
		var skipUnscheduled bool
		var excludedJobs map[string]bool
		if setting, err := app.CoreDB.GetAlertSetting(r.Context(), "stale-backup"); err == nil {
			staleDays = setting.Threshold
			skipUnscheduled = setting.SkipUnscheduled
			if staleDays <= 0 {
				staleDays = 7
			}
			excluded, err := app.CoreDB.GetExcludedValues(r.Context(), "stale-backup", "job")
			if err != nil {
				log.Error(err, "")
			}
			excludedJobs = excluded
		}

		flatBackups := extjs.FlattenBackups(allBackups, staleDays, skipUnscheduled, excludedJobs, extjs.LoadActiveJobs(r.Context(), app.Engine, jobs.WorkflowBackup))
		for i := range flatBackups {
			flatBackups[i].RecentRuns = extjs.WithStatus(allBackups[i].RecentTasks(r.Context(), extjs.RecentRunCount))
		}

		respond.DigestEnvelope(w, flatBackups)
	}
}

const backupRPCDialTimeout = 10 * time.Second

func ExtJsBackupRunHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost && r.Method != http.MethodDelete {
			respond.MethodNotAllowed(w, r)
			return
		}

		var response BackupRunResponse

		backupIDs := r.URL.Query()["job"]
		if len(backupIDs) == 0 {
			respond.BadRequest(w, "missing job parameter(s)")
			return
		}

		decodedBackupIDs, err := validate.DecodeJobIDs(backupIDs)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		stop := r.Method == http.MethodDelete
		response.Errors = map[string]string{}
		var messages []string

		dialer := net.Dialer{Timeout: backupRPCDialTimeout}
		conn, err := dialer.DialContext(r.Context(), "unix", conf.JobMutateSocketPath)
		if err != nil {
			log.Error(err, "", "backups", decodedBackupIDs)
			respond.WriteErrorResponse(w, err)
			return
		}
		rpcClient := rpc.NewClient(conn)
		defer func() {
			if err := rpcClient.Close(); err != nil {
				log.Error(err, "")
			}
		}()

		for _, backupID := range decodedBackupIDs {
			backupTask, err := app.CoreDB.GetBackup(backupID)
			if err != nil {
				log.Error(err, "", "backupID", backupID)
				response.Errors[backupID] = err.Error()
				messages = append(messages, backupID+": "+err.Error())
				continue
			}

			args := &jobrpc.BackupQueueArgs{
				Job:             backupTask,
				SkipCheck:       true,
				Stop:            stop,
				Web:             true,
				ExtraExclusions: nil,
			}
			var reply jobrpc.QueueReply
			if err := rpcClient.Call(jobrpc.ServiceName+".BackupQueue", args, &reply); err != nil {
				log.Error(err, "", "backupID", backupID)
				response.Errors[backupID] = err.Error()
				messages = append(messages, backupID+": "+err.Error())
				continue
			}
			if reply.Status != 200 {
				log.Error(fmt.Errorf("%s", reply.Message), "", "backupID", backupID)
				response.Errors[backupID] = reply.Message
				messages = append(messages, backupID+": "+reply.Message)
			}
		}

		response.Status = http.StatusOK
		response.Success = len(response.Errors) == 0
		if !response.Success {
			response.Status = http.StatusConflict
			response.Message = strings.Join(messages, "; ")
		}
		respond.JSON(w, http.StatusOK, response)
	}
}

const (
	backupJobType          = "backup"
	notificationBatchField = "notification-batch"
	defaultMaxDirEntries   = 1048576
)

func parseBackupID(r *http.Request) (string, error) {
	backupID := validate.DecodePath(r.PathValue(backupJobType))
	if err := validate.ValidateJobID(backupID); err != nil {
		return "", err
	}
	return backupID, nil
}

func parseRawExclusions(raw, jobID string) ([]coredb.Exclusion, error) {
	exclusions := []coredb.Exclusion{}
	for exclusion := range strings.SplitSeq(raw, "\n") {
		exclusion = strings.TrimSpace(exclusion)
		if exclusion == "" {
			continue
		}
		if err := validate.ValidateExclusionPath(exclusion); err != nil {
			return nil, err
		}
		exclusions = append(exclusions, coredb.Exclusion{
			Path:  exclusion,
			JobID: jobID,
		})
	}
	return exclusions, nil
}

func parseExpandLimit(raw, name string, fallback int) (int, error) {
	if raw == "" {
		return fallback, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < -1 {
		return 0, fmt.Errorf("%s must be -1 or greater", name)
	}
	return value, nil
}

func parseStallTimeout(raw string) (int, error) {
	if raw == "" {
		return coredb.DefaultStallTimeout, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value == 0 || value < coredb.StallTimeoutDisabled {
		return 0, errors.New("stall-timeout must be -1 (disabled) or a positive number of minutes")
	}
	return value, nil
}

func parseStallMinProgress(raw string) (int, error) {
	if raw == "" {
		return coredb.DefaultStallMinProgress, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < 1 {
		return 0, errors.New("stall-min-progress must be a positive number of MiB")
	}
	return value, nil
}

func ExtJsBackupHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		response := BackupConfigResponse{}
		if r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}

		err := r.ParseForm()
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		retry, err := extjs.OptionalInt(r.FormValue("retry"), 0)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		retryInterval, err := extjs.OptionalInt(r.FormValue("retry-interval"), 1)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		maxDirEntries, err := extjs.OptionalInt(r.FormValue("max-dir-entries"), defaultMaxDirEntries)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		includeXattr, err := strconv.ParseBool(r.FormValue("include-xattr"))
		if err != nil {
			includeXattr = true
		}

		legacyXattr, err := strconv.ParseBool(r.FormValue("legacy-xattr"))
		if err != nil {
			legacyXattr = false
		}

		expandArchives, err := strconv.ParseBool(r.FormValue("expand-archives"))
		if err != nil {
			expandArchives = false
		}
		expandZip, err := strconv.ParseBool(r.FormValue("expand-zip"))
		if err != nil {
			expandZip = true
		}
		expandSevenZip, err := strconv.ParseBool(r.FormValue("expand-7z"))
		if err != nil {
			expandSevenZip = true
		}

		expandMaxDepth, err := parseExpandLimit(r.FormValue("expand-max-depth"), "expand-max-depth", 8)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		expandMaxEntries, err := parseExpandLimit(r.FormValue("expand-max-entries"), "expand-max-entries", 0)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		stallTimeout, err := parseStallTimeout(r.FormValue("stall-timeout"))
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		stallMinProgress, err := parseStallMinProgress(r.FormValue("stall-min-progress"))
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		id := r.FormValue("id")
		err = validate.ValidateJobID(id)
		if err != nil && id != "" {
			respond.WriteErrorResponse(w, err)
			return
		}

		namespace := r.FormValue("ns")
		err = validate.ValidateNamespace(namespace)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		datastore := r.FormValue("store")
		err = validate.ValidateDatastore(datastore)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		subpath := r.FormValue("subpath")
		err = validate.ValidateSubpath("subpath", subpath)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		preScript := r.FormValue("pre_script")
		err = validate.ValidateScriptPath("pre_script", preScript)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		postScript := r.FormValue("post_script")
		err = validate.ValidateScriptPath("post_script", postScript)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		newBackup := coredb.Backup{
			ID:               id,
			Store:            datastore,
			SourceMode:       r.FormValue("sourcemode"),
			ReadMode:         r.FormValue("readmode"),
			Mode:             r.FormValue("mode"),
			Target:           coredb.Target{Name: r.FormValue("target")},
			Subpath:          subpath,
			Schedule:         r.FormValue("schedule"),
			Comment:          r.FormValue("comment"),
			Namespace:        namespace,
			MaxDirEntries:    maxDirEntries,
			NotificationMode: r.FormValue("notification-mode"),
			Retry:            retry,
			RetryInterval:    retryInterval,
			Exclusions:       []coredb.Exclusion{},
			PreScript:        preScript,
			PostScript:       postScript,
			IncludeXattr:     includeXattr,
			LegacyXattr:      legacyXattr,
			ExpandArchives:   expandArchives,
			ExpandZip:        expandZip,
			ExpandSevenZip:   expandSevenZip,
			ExpandMaxDepth:   expandMaxDepth,
			ExpandMaxEntries: expandMaxEntries,
			StallTimeout:     stallTimeout,
			StallMinProgress: stallMinProgress,
			DatabaseScope:    r.FormValue("database_scope"),
			DatabaseName:     r.FormValue("database_name"),
			DovecotScope:     r.FormValue("dovecot_scope"),
			DovecotUsername:  r.FormValue("dovecot_username"),
			DovecotMailbox:   r.FormValue("dovecot_mailbox"),
		}

		exclusions, err := parseRawExclusions(r.FormValue("rawexclusions"), newBackup.ID)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		newBackup.Exclusions = exclusions

		err = app.Backup.CreateBackup(newBackup)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		notificationapi.ApplyJobBatchAssignment(app, backupJobType, newBackup.ID, r.FormValue(notificationBatchField))

		response.Status = http.StatusOK
		response.Success = true
		respond.JSON(w, http.StatusOK, response)
	}
}

func ExtJsBackupSingleHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		response := BackupConfigResponse{}
		if r.Method != http.MethodPut && r.Method != http.MethodGet && r.Method != http.MethodDelete {
			respond.MethodNotAllowed(w, r)
			return
		}

		backupID, err := parseBackupID(r)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		if r.Method == http.MethodPut {
			backup, err := app.Backup.GetBackup(backupID)
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			err = r.ParseForm()
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			if r.FormValue("store") != "" {
				if err := validate.ValidateDatastore(r.FormValue("store")); err != nil {
					respond.WriteErrorResponse(w, err)
					return
				}
				backup.Store = r.FormValue("store")
			}
			if r.FormValue("mode") != "" {
				backup.Mode = r.FormValue("mode")
			}
			if r.FormValue("sourcemode") != "" {
				backup.SourceMode = r.FormValue("sourcemode")
			}
			if r.FormValue("readmode") != "" {
				backup.ReadMode = r.FormValue("readmode")
			}
			if r.FormValue("target") != "" {
				backup.Target.Name = r.FormValue("target")
			}
			if r.FormValue("schedule") != "" {
				backup.Schedule = r.FormValue("schedule")
			}
			if r.FormValue("comment") != "" {
				backup.Comment = r.FormValue("comment")
			}
			if r.FormValue("notification-mode") != "" {
				backup.NotificationMode = r.FormValue("notification-mode")
			}
			if r.Form.Has("database_scope") {
				backup.DatabaseScope = r.FormValue("database_scope")
			}
			if r.Form.Has("database_name") {
				backup.DatabaseName = r.FormValue("database_name")
			}
			if r.Form.Has("dovecot_scope") {
				backup.DovecotScope = r.FormValue("dovecot_scope")
			}
			if r.Form.Has("dovecot_username") {
				backup.DovecotUsername = r.FormValue("dovecot_username")
			}
			if r.Form.Has("dovecot_mailbox") {
				backup.DovecotMailbox = r.FormValue("dovecot_mailbox")
			}

			if r.FormValue("include-xattr") != "" {
				includeXattr, err := strconv.ParseBool(r.FormValue("include-xattr"))
				if err != nil {
					includeXattr = true
				}
				backup.IncludeXattr = includeXattr
			}

			if r.FormValue("legacy-xattr") != "" {
				legacyXattr, err := strconv.ParseBool(r.FormValue("legacy-xattr"))
				if err != nil {
					legacyXattr = false
				}
				backup.LegacyXattr = legacyXattr
			}

			if r.FormValue("expand-archives") != "" {
				expandArchives, err := strconv.ParseBool(r.FormValue("expand-archives"))
				if err != nil {
					expandArchives = false
				}
				backup.ExpandArchives = expandArchives
			}

			if r.FormValue("expand-zip") != "" {
				expandZip, err := strconv.ParseBool(r.FormValue("expand-zip"))
				if err != nil {
					respond.WriteErrorResponse(w, err)
					return
				}
				backup.ExpandZip = expandZip
			}
			if r.FormValue("expand-7z") != "" {
				expandSevenZip, err := strconv.ParseBool(r.FormValue("expand-7z"))
				if err != nil {
					respond.WriteErrorResponse(w, err)
					return
				}
				backup.ExpandSevenZip = expandSevenZip
			}

			if r.FormValue("expand-max-depth") != "" {
				expandMaxDepth, err := parseExpandLimit(r.FormValue("expand-max-depth"), "expand-max-depth", 8)
				if err != nil {
					respond.WriteErrorResponse(w, err)
					return
				}
				backup.ExpandMaxDepth = expandMaxDepth
			}
			if r.FormValue("expand-max-entries") != "" {
				expandMaxEntries, err := parseExpandLimit(r.FormValue("expand-max-entries"), "expand-max-entries", 0)
				if err != nil {
					respond.WriteErrorResponse(w, err)
					return
				}
				backup.ExpandMaxEntries = expandMaxEntries
			}
			if r.FormValue("stall-timeout") != "" {
				stallTimeout, err := parseStallTimeout(r.FormValue("stall-timeout"))
				if err != nil {
					respond.WriteErrorResponse(w, err)
					return
				}
				backup.StallTimeout = stallTimeout
			}
			if r.FormValue("stall-min-progress") != "" {
				stallMinProgress, err := parseStallMinProgress(r.FormValue("stall-min-progress"))
				if err != nil {
					respond.WriteErrorResponse(w, err)
					return
				}
				backup.StallMinProgress = stallMinProgress
			}

			preScript := r.FormValue("pre_script")
			if err := validate.ValidateScriptPath("pre_script", preScript); err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}
			backup.PreScript = preScript

			postScript := r.FormValue("post_script")
			if err := validate.ValidateScriptPath("post_script", postScript); err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}
			backup.PostScript = postScript

			retry, err := strconv.Atoi(r.FormValue("retry"))
			if err != nil {
				retry = 0
			}

			retryInterval, err := strconv.Atoi(r.FormValue("retry-interval"))
			if err != nil {
				retryInterval = 1
			}

			maxDirEntries, err := strconv.Atoi(r.FormValue("max-dir-entries"))
			if err != nil {
				maxDirEntries = 1048576
			}

			namespace := r.FormValue("ns")
			err = validate.ValidateNamespace(namespace)
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			backup.Retry = retry
			backup.RetryInterval = retryInterval
			backup.MaxDirEntries = maxDirEntries

			subpath := r.FormValue("subpath")
			if err := validate.ValidateSubpath("subpath", subpath); err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}
			backup.Subpath = subpath
			backup.Namespace = namespace
			exclusions, err := parseRawExclusions(r.FormValue("rawexclusions"), backup.ID)
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}
			backup.Exclusions = exclusions

			if delArr, ok := r.Form["delete"]; ok {
				for _, attr := range delArr {
					switch attr {
					case "store":
						backup.Store = ""
					case "mode":
						backup.Mode = ""
					case "sourcemode":
						backup.SourceMode = ""
					case "readmode":
						backup.ReadMode = ""
					case "target":
						backup.Target.Name = ""
					case "subpath":
						backup.Subpath = ""
					case "schedule":
						backup.Schedule = ""
					case "comment":
						backup.Comment = ""
					case "ns":
						backup.Namespace = ""
					case "retry":
						backup.Retry = 0
					case "retry-interval":
						backup.RetryInterval = 1
					case "max-dir-entries":
						backup.MaxDirEntries = 1048576
					case "stall-timeout":
						backup.StallTimeout = coredb.DefaultStallTimeout
					case "stall-min-progress":
						backup.StallMinProgress = coredb.DefaultStallMinProgress
					case "notification-mode":
						backup.NotificationMode = ""
					case "pre_script":
						backup.PreScript = ""
					case "post_script":
						backup.PostScript = ""
					case "rawexclusions":
						backup.Exclusions = []coredb.Exclusion{}
					case "database_scope":
						backup.DatabaseScope = ""
					case "database_name":
						backup.DatabaseName = ""
					case "dovecot_scope":
						backup.DovecotScope = ""
					case "dovecot_username":
						backup.DovecotUsername = ""
					case "dovecot_mailbox":
						backup.DovecotMailbox = ""
					}
				}
			}

			err = app.Backup.UpdateBackup(backup)
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			notificationapi.ApplyJobBatchAssignment(app, backupJobType, backup.ID, r.FormValue(notificationBatchField))

			response.Status = http.StatusOK
			response.Success = true
			respond.JSON(w, http.StatusOK, response)

			return
		}

		if r.Method == http.MethodGet {
			backup, err := app.Backup.GetBackup(backupID)
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			response.Status = http.StatusOK
			response.Success = true
			flat := extjs.FlattenBackupForEdit(backup)
			flat[notificationBatchField] = notificationapi.GetJobBatchName(app, backupJobType, backup.ID)
			response.Data = flat
			respond.JSON(w, http.StatusOK, response)

			return
		}

		if r.Method == http.MethodDelete {
			err := app.Backup.DeleteBackup(backupID)
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			response.Status = http.StatusOK
			response.Success = true
			respond.JSON(w, http.StatusOK, response)
			return
		}
	}
}

func ExtJsBackupUPIDsHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		response := BackupUPIDsResponse{}
		if r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}

		backupID, err := parseBackupID(r)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		backup, err := app.Backup.GetBackup(backupID)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		response.Status = http.StatusOK
		response.Success = true
		response.Data = extjs.WithStatus(backup.GetAllUPIDs(r.Context()))
		respond.JSON(w, http.StatusOK, response)
	}
}

type BackupConfigResponse struct {
	Errors  map[string]string `json:"errors"`
	Message string            `json:"message"`
	Data    any               `json:"data"`
	Status  int               `json:"status"`
	Success bool              `json:"success"`
}

type BackupUPIDsResponse struct {
	Errors  map[string]string       `json:"errors"`
	Message string                  `json:"message"`
	Data    []extjs.TasksWithStatus `json:"data"`
	Status  int                     `json:"status"`
	Success bool                    `json:"success"`
}

type BackupRunResponse struct {
	Errors  map[string]string `json:"errors"`
	Message string            `json:"message"`
	Data    string            `json:"data"`
	Status  int               `json:"status"`
	Success bool              `json:"success"`
}
