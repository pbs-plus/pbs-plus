//go:build linux

package restoreapi

import (
	"context"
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
	"github.com/pbs-plus/pbs-plus/internal/pxar"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/rpc/jobrpc"
	"github.com/pbs-plus/pbs-plus/internal/server/vfs/sessions"
	"github.com/pbs-plus/pbs-plus/internal/validate"
)

func D2DRestoreHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}

		allRestores, err := app.Restore.GetAllRestores()
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		for i, restore := range allRestores {
			if size, err := application.ResolveTargetSize(restore.DestTarget); err == nil {
				allRestores[i].DestTarget.VolumeTotalBytes = size.VolumeTotalBytes
				allRestores[i].DestTarget.VolumeUsedBytes = size.VolumeUsedBytes
				allRestores[i].DestTarget.VolumeFreeBytes = size.VolumeFreeBytes
			}

			var stats pxar.PxarReaderStats
			session := sessions.GetSessionPxarReader(restore.GetStreamID())
			if session == nil {
				continue
			}

			stats = session.GetStats()

			allRestores[i].CurrentStats.CurrentFileCount = int(stats.FilesAccessed)
			allRestores[i].CurrentStats.CurrentFolderCount = int(stats.FoldersAccessed)
			allRestores[i].CurrentStats.CurrentBytesTotal = int(stats.TotalBytes)
			allRestores[i].CurrentStats.CurrentBytesSpeed = int(stats.ByteReadSpeed)
			allRestores[i].CurrentStats.CurrentFilesSpeed = int(stats.FileAccessSpeed)
			allRestores[i].CurrentStats.StatCacheHits = int(stats.StatCacheHits)
		}

		flatRestores := extjs.FlattenRestores(allRestores, extjs.LoadActiveJobs(r.Context(), app.Engine, jobs.WorkflowRestore))
		for i := range flatRestores {
			flatRestores[i].RecentRuns = extjs.WithStatus(allRestores[i].RecentTasks(r.Context(), extjs.RecentRunCount))
		}

		respond.DigestEnvelope(w, flatRestores)
	}
}

func ExtJsRestoreRunHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost && r.Method != http.MethodDelete {
			respond.MethodNotAllowed(w, r)
			return
		}

		var response RestoreRunResponse

		restoreIDs := r.URL.Query()["job"]
		if len(restoreIDs) == 0 {
			respond.BadRequest(w, "missing restore parameter(s)")
			return
		}

		decodedRestoreIDs, err := validate.DecodeJobIDs(restoreIDs)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		failures, err := queueRestores(r.Context(), app, decodedRestoreIDs, r.Method == http.MethodDelete)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		response.Errors = failures
		var messages []string
		for _, id := range decodedRestoreIDs {
			if msg, ok := failures[id]; ok {
				messages = append(messages, id+": "+msg)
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
	restoreJobType         = "restore"
	notificationBatchField = "notification-batch"
	restoreRPCDialTimeout  = 10 * time.Second
)

func parseRestoreID(r *http.Request) (string, error) {
	restoreID := validate.DecodePath(r.PathValue(restoreJobType))
	if err := validate.ValidateJobID(restoreID); err != nil {
		return "", err
	}
	return restoreID, nil
}

func queueRestores(ctx context.Context, app *application.Runtime, ids []string, stop bool) (map[string]string, error) {
	dialer := net.Dialer{Timeout: restoreRPCDialTimeout}
	conn, err := dialer.DialContext(ctx, "unix", conf.JobMutateSocketPath)
	if err != nil {
		log.Error(err, "", "restores", ids)
		return nil, err
	}
	client := rpc.NewClient(conn)
	defer func() {
		if err := client.Close(); err != nil {
			log.Error(err, "")
		}
	}()

	failures := map[string]string{}
	for _, id := range ids {
		job, err := app.CoreDB.GetRestore(id)
		if err != nil {
			log.Error(err, "", "restoreID", id)
			failures[id] = err.Error()
			continue
		}
		var reply jobrpc.QueueReply
		args := &jobrpc.RestoreQueueArgs{Job: job, SkipCheck: true, Stop: stop, Web: true}
		if err := client.Call(jobrpc.ServiceName+".RestoreQueue", args, &reply); err != nil {
			log.Error(err, "", "restoreID", id)
			failures[id] = err.Error()
			continue
		}
		if reply.Status != http.StatusOK {
			log.Error(fmt.Errorf("%s", reply.Message), "", "restoreID", id)
			failures[id] = reply.Message
		}
	}
	return failures, nil
}

func startCreatedRestore(ctx context.Context, app *application.Runtime, id string) error {
	failures, err := queueRestores(ctx, app, []string{id}, false)
	if err == nil && failures[id] != "" {
		err = errors.New(failures[id])
	}
	if err == nil {
		return nil
	}
	if delErr := app.Restore.DeleteRestore(id); delErr != nil {
		log.Error(delErr, "failed to roll back restore job that could not start", "restoreID", id)
	}
	if batchErr := app.CoreDB.RemoveJobFromAllBatches(restoreJobType, id); batchErr != nil {
		log.Error(batchErr, "", "restoreID", id)
	}
	return fmt.Errorf("%w: restore job could not be started: %w", respond.ErrConflict, err)
}

func ExtJsRestoreHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		response := RestoreConfigResponse{}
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

		mode, err := extjs.OptionalInt(r.FormValue("mode"), 0)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		id := r.FormValue("id")
		if err := validate.ValidateJobID(id); err != nil && id != "" {
			respond.WriteErrorResponse(w, err)
			return
		}

		store := r.FormValue("store")
		if err := validate.ValidateDatastore(store); err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		namespace := r.FormValue("ns")
		if err := validate.ValidateNamespace(namespace); err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		snapshot := r.FormValue("snapshot")
		if err := validate.ValidateSnapshot(snapshot); err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		srcPath := r.FormValue("src-path")
		if err := validate.ValidateSubpath("src-path", srcPath); err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		destSubpath := r.FormValue("dest-subpath")
		if err := validate.ValidateSubpath("dest-subpath", destSubpath); err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		preScript := r.FormValue("pre_script")
		if err := validate.ValidateScriptPath("pre_script", preScript); err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		postScript := r.FormValue("post_script")
		if err := validate.ValidateScriptPath("post_script", postScript); err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		newRestore := coredb.Restore{
			ID:                         id,
			Store:                      store,
			Namespace:                  namespace,
			Snapshot:                   snapshot,
			SrcPath:                    srcPath,
			Mode:                       mode,
			DestTarget:                 coredb.Target{Name: r.FormValue("dest-target")},
			DestSubpath:                destSubpath,
			PreScript:                  preScript,
			PostScript:                 postScript,
			Comment:                    r.FormValue("comment"),
			NotificationMode:           r.FormValue("notification-mode"),
			Retry:                      retry,
			RetryInterval:              retryInterval,
			SourceDatabase:             r.FormValue("source_database"),
			DestinationDatabase:        r.FormValue("destination_database"),
			DovecotSourceUsername:      r.FormValue("dovecot_source_username"),
			DovecotDestinationUsername: r.FormValue("dovecot_destination_username"),
			DovecotMailbox:             r.FormValue("dovecot_mailbox"),
			DovecotDestinationMailbox:  r.FormValue("dovecot_destination_mailbox"),
			DovecotMessages:            r.FormValue("dovecot_messages"),
		}
		if replaceExisting, parseErr := strconv.ParseBool(r.FormValue("replace_existing")); parseErr == nil {
			newRestore.ReplaceExisting = replaceExisting
		}
		if removeOnSuccess, parseErr := strconv.ParseBool(r.FormValue("remove_on_success")); parseErr == nil {
			newRestore.RemoveOnSuccess = removeOnSuccess
		}

		err = app.Restore.CreateRestore(&newRestore)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		notificationapi.ApplyJobBatchAssignment(app, restoreJobType, newRestore.ID, r.FormValue(notificationBatchField))

		if run, _ := strconv.ParseBool(r.FormValue("run")); run {
			if err := startCreatedRestore(r.Context(), app, newRestore.ID); err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}
		}

		response.Status = http.StatusOK
		response.Success = true
		response.Data = map[string]string{"id": newRestore.ID}
		respond.JSON(w, http.StatusOK, response)
	}
}

func ExtJsRestoreSingleHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		response := RestoreConfigResponse{}
		if r.Method != http.MethodPut && r.Method != http.MethodGet && r.Method != http.MethodDelete {
			respond.MethodNotAllowed(w, r)
			return
		}

		restoreID, err := parseRestoreID(r)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		if r.Method == http.MethodPut {
			restore, err := app.Restore.GetRestore(restoreID)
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
				restore.Store = r.FormValue("store")
			}
			if r.FormValue("ns") != "" {
				if err := validate.ValidateNamespace(r.FormValue("ns")); err != nil {
					respond.WriteErrorResponse(w, err)
					return
				}
				restore.Namespace = r.FormValue("ns")
			}
			if r.FormValue("snapshot") != "" {
				if err := validate.ValidateSnapshot(r.FormValue("snapshot")); err != nil {
					respond.WriteErrorResponse(w, err)
					return
				}
				restore.Snapshot = r.FormValue("snapshot")
			}
			if r.FormValue("src-path") != "" {
				if err := validate.ValidateSubpath("src-path", r.FormValue("src-path")); err != nil {
					respond.WriteErrorResponse(w, err)
					return
				}
				restore.SrcPath = r.FormValue("src-path")
			}
			if r.FormValue("dest-target") != "" {
				restore.DestTarget = coredb.Target{Name: r.FormValue("dest-target")}
			}
			if r.FormValue("dest-subpath") != "" {
				if err := validate.ValidateSubpath("dest-subpath", r.FormValue("dest-subpath")); err != nil {
					respond.WriteErrorResponse(w, err)
					return
				}
				restore.DestSubpath = r.FormValue("dest-subpath")
			}
			if r.FormValue("comment") != "" {
				restore.Comment = r.FormValue("comment")
			}
			if r.FormValue("notification-mode") != "" {
				restore.NotificationMode = r.FormValue("notification-mode")
			}
			if r.Form.Has("source_database") {
				restore.SourceDatabase = r.FormValue("source_database")
			}
			if r.Form.Has("destination_database") {
				restore.DestinationDatabase = r.FormValue("destination_database")
			}
			if r.Form.Has("dovecot_source_username") {
				restore.DovecotSourceUsername = r.FormValue("dovecot_source_username")
			}
			if r.Form.Has("dovecot_destination_username") {
				restore.DovecotDestinationUsername = r.FormValue("dovecot_destination_username")
			}
			if r.Form.Has("dovecot_mailbox") {
				restore.DovecotMailbox = r.FormValue("dovecot_mailbox")
			}
			if r.Form.Has("dovecot_destination_mailbox") {
				restore.DovecotDestinationMailbox = r.FormValue("dovecot_destination_mailbox")
			}
			if r.Form.Has("dovecot_messages") {
				restore.DovecotMessages = r.FormValue("dovecot_messages")
			}
			if r.Form.Has("replace_existing") {
				replaceExisting, parseErr := strconv.ParseBool(r.FormValue("replace_existing"))
				if parseErr != nil {
					respond.WriteErrorResponse(w, parseErr)
					return
				}
				restore.ReplaceExisting = replaceExisting
			}
			if r.Form.Has("remove_on_success") {
				removeOnSuccess, parseErr := strconv.ParseBool(r.FormValue("remove_on_success"))
				if parseErr != nil {
					respond.WriteErrorResponse(w, parseErr)
					return
				}
				restore.RemoveOnSuccess = removeOnSuccess
			}

			preScript := r.FormValue("pre_script")
			if err := validate.ValidateScriptPath("pre_script", preScript); err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}
			restore.PreScript = preScript

			postScript := r.FormValue("post_script")
			if err := validate.ValidateScriptPath("post_script", postScript); err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}
			restore.PostScript = postScript

			mode, err := strconv.Atoi(r.FormValue("mode"))
			if err != nil {
				mode = 0
			}

			restore.Mode = mode

			retry, err := strconv.Atoi(r.FormValue("retry"))
			if err != nil {
				retry = 0
			}

			retryInterval, err := strconv.Atoi(r.FormValue("retry-interval"))
			if err != nil {
				retryInterval = 1
			}

			restore.Retry = retry
			restore.RetryInterval = retryInterval

			if delArr, ok := r.Form["delete"]; ok {
				for _, attr := range delArr {
					switch attr {
					case "store":
						restore.Store = ""
					case "ns":
						restore.Namespace = ""
					case "snapshot":
						restore.Snapshot = ""
					case "src-path":
						restore.SrcPath = ""
					case "dest-target":
						restore.DestTarget.Name = ""
					case "dest-subpath":
						restore.DestSubpath = ""
					case "pre_script":
						restore.PreScript = ""
					case "post_script":
						restore.PostScript = ""
					case "comment":
						restore.Comment = ""
					case "notification-mode":
						restore.NotificationMode = ""
					case "mode":
						restore.Mode = 0
					case "retry":
						restore.Retry = 0
					case "retry-interval":
						restore.RetryInterval = 1
					case "source_database":
						restore.SourceDatabase = ""
					case "destination_database":
						restore.DestinationDatabase = ""
					case "dovecot_source_username":
						restore.DovecotSourceUsername = ""
					case "dovecot_destination_username":
						restore.DovecotDestinationUsername = ""
					case "dovecot_mailbox":
						restore.DovecotMailbox = ""
					case "dovecot_destination_mailbox":
						restore.DovecotDestinationMailbox = ""
					case "dovecot_messages":
						restore.DovecotMessages = ""
					case "replace_existing":
						restore.ReplaceExisting = false
					case "remove_on_success":
						restore.RemoveOnSuccess = false
					}
				}
			}

			err = app.Restore.UpdateRestore(restore)
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			notificationapi.ApplyJobBatchAssignment(app, restoreJobType, restore.ID, r.FormValue(notificationBatchField))

			response.Status = http.StatusOK
			response.Success = true
			respond.JSON(w, http.StatusOK, response)

			return
		}

		if r.Method == http.MethodGet {
			restore, err := app.Restore.GetRestore(restoreID)
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			response.Status = http.StatusOK
			response.Success = true
			flat := extjs.FlattenRestoreForEdit(restore)
			flat[notificationBatchField] = notificationapi.GetJobBatchName(app, restoreJobType, restore.ID)
			response.Data = flat
			respond.JSON(w, http.StatusOK, response)

			return
		}

		if r.Method == http.MethodDelete {
			err := app.Restore.DeleteRestore(restoreID)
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

type RestoreConfigResponse struct {
	Errors  map[string]string `json:"errors"`
	Message string            `json:"message"`
	Data    any               `json:"data"`
	Status  int               `json:"status"`
	Success bool              `json:"success"`
}

type RestoreRunResponse struct {
	Errors  map[string]string `json:"errors"`
	Message string            `json:"message"`
	Data    string            `json:"data"`
	Status  int               `json:"status"`
	Success bool              `json:"success"`
}
