//go:build linux

package notificationapi

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
	"github.com/pbs-plus/pbs-plus/internal/validate"
)

const (
	defaultBatchWaitTimeoutSecs = 300
	errBatchNotFoundMsg         = "batch not found"
	queryParamBatch             = "batch"
)

type batchJobRef struct {
	JobType string `json:"job-type"`
	JobID   string `json:"job-id"`
}

type batchDataResponse struct {
	Success bool `json:"success"`
	Data    any  `json:"data"`
}

func isBatchNotFound(err error) bool {
	return errors.Is(err, sql.ErrNoRows) || errors.Is(err, coredb.ErrNotFound)
}

func isValidBatchJobType(jobType string) bool {
	return jobType == "backup" || jobType == "restore" || jobType == "verification"
}

func validateBatchJobs(batchName string, jobList []batchJobRef) ([]coredb.NotificationBatchJob, error) {
	seen := make(map[batchJobRef]struct{}, len(jobList))
	out := make([]coredb.NotificationBatchJob, 0, len(jobList))
	for _, j := range jobList {
		jobType := strings.TrimSpace(j.JobType)
		jobID := strings.TrimSpace(j.JobID)
		if !isValidBatchJobType(jobType) {
			return nil, fmt.Errorf("invalid job-type %q, must be backup, restore, or verification", j.JobType)
		}
		if jobID == "" {
			return nil, errors.New("missing job-id in jobs payload")
		}
		key := batchJobRef{JobType: jobType, JobID: jobID}
		if _, exists := seen[key]; exists {
			return nil, fmt.Errorf("duplicate job entry %s/%s in jobs payload", jobType, jobID)
		}
		seen[key] = struct{}{}
		out = append(out, coredb.NotificationBatchJob{
			BatchName: batchName,
			JobType:   jobType,
			JobID:     jobID,
		})
	}
	return out, nil
}

func NotificationBatchHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			if name := r.URL.Query().Get(queryParamBatch); name != "" {
				getNotificationBatch(app, w, name)
			} else {
				listNotificationBatches(app, w)
			}
		case http.MethodPost:
			createNotificationBatch(app, w, r)
		case http.MethodPut:
			updateNotificationBatch(app, w, r)
		case http.MethodDelete:
			deleteNotificationBatch(app, w, r)
		default:
			respond.MethodNotAllowed(w, r)
		}
	}
}

func listNotificationBatches(app *application.Runtime, w http.ResponseWriter) {
	batches, err := app.CoreDB.ListNotificationBatches()
	if err != nil {
		respond.WriteErrorResponse(w, err)
		return
	}

	type batchWithCount struct {
		coredb.NotificationBatch
		JobCount int `json:"job-count"`
	}

	result := make([]batchWithCount, len(batches))
	for i, b := range batches {
		jobs, err := app.CoreDB.GetBatchJobs(b.Name)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		result[i] = batchWithCount{
			NotificationBatch: b,
			JobCount:          len(jobs),
		}
	}

	respond.DigestEnvelope(w, result)
}

func getNotificationBatch(app *application.Runtime, w http.ResponseWriter, name string) {
	batch, err := app.CoreDB.GetNotificationBatch(name)
	if err != nil {
		if isBatchNotFound(err) {
			respond.NotFound(w, errBatchNotFoundMsg)
			return
		}
		respond.WriteErrorResponse(w, err)
		return
	}
	if batch.Name == "" {
		respond.NotFound(w, errBatchNotFoundMsg)
		return
	}

	respond.JSON(w, http.StatusOK, batchDataResponse{
		Success: true,
		Data:    batch,
	})
}

func createNotificationBatch(app *application.Runtime, w http.ResponseWriter, r *http.Request) {
	name := strings.TrimSpace(r.FormValue("name"))
	if name == "" {
		respond.BadRequest(w, "missing batch name")
		return
	}
	if err := validate.ValidateJobID(name); err != nil {
		respond.Error(w, http.StatusBadRequest, fmt.Errorf("invalid batch name: %w", err))
		return
	}

	existing, err := app.CoreDB.GetNotificationBatch(name)
	if err != nil && !isBatchNotFound(err) {
		respond.WriteErrorResponse(w, err)
		return
	}
	if err == nil && existing.Name != "" {
		respond.Error(w, http.StatusConflict, errors.New("batch already exists"))
		return
	}

	var jobList []batchJobRef
	if jobs := r.FormValue("jobs"); jobs != "" {
		if err := json.Unmarshal([]byte(jobs), &jobList); err != nil {
			respond.BadRequest(w, "invalid jobs payload: %v", err)
			return
		}
	}
	batchJobs, err := validateBatchJobs(name, jobList)
	if err != nil {
		respond.Error(w, http.StatusBadRequest, err)
		return
	}

	comment := r.FormValue("comment")
	mode := r.FormValue("notification-mode")
	timeoutSecs, err := formValueInt(r, "wait-timeout-secs", defaultBatchWaitTimeoutSecs)
	if err != nil {
		respond.Error(w, http.StatusBadRequest, err)
		return
	}
	sendOnTimeout := formValueBool(r, "send-on-timeout", true)

	batch := coredb.NotificationBatch{
		Name:             name,
		Comment:          comment,
		NotificationMode: mode,
		WaitTimeoutSecs:  timeoutSecs,
		SendOnTimeout:    sendOnTimeout,
	}

	if err := app.CoreDB.CreateNotificationBatchWithJobs(batch, batchJobs); err != nil {
		respond.WriteErrorResponse(w, err)
		return
	}

	created, err := app.CoreDB.GetNotificationBatch(name)
	if err != nil {
		respond.WriteErrorResponse(w, err)
		return
	}

	respond.JSON(w, http.StatusOK, batchDataResponse{
		Success: true,
		Data:    created,
	})
}

func updateNotificationBatch(app *application.Runtime, w http.ResponseWriter, r *http.Request) {
	name := r.URL.Query().Get(queryParamBatch)
	if name == "" {
		respond.BadRequest(w, "missing batch parameter")
		return
	}

	existing, err := app.CoreDB.GetNotificationBatch(name)
	if err != nil {
		if isBatchNotFound(err) {
			respond.NotFound(w, errBatchNotFoundMsg)
			return
		}
		respond.WriteErrorResponse(w, err)
		return
	}
	if existing.Name == "" {
		respond.NotFound(w, errBatchNotFoundMsg)
		return
	}

	if v := r.FormValue("comment"); v != "" || r.FormValue("delete") == "comment" {
		existing.Comment = v
	}
	if v := r.FormValue("notification-mode"); v != "" {
		existing.NotificationMode = v
	}
	if v := r.FormValue("wait-timeout-secs"); v != "" {
		i, err := strconv.Atoi(v)
		if err != nil {
			respond.BadRequest(w, "invalid wait-timeout-secs %q: %v", v, err)
			return
		}
		existing.WaitTimeoutSecs = i
	}
	if v := r.FormValue("send-on-timeout"); v != "" {
		existing.SendOnTimeout = v == "1" || v == "true"
	}

	var batchJobs []coredb.NotificationBatchJob
	hasJobs := false
	if jobs := r.FormValue("jobs"); jobs != "" {
		var jobList []batchJobRef
		if err := json.Unmarshal([]byte(jobs), &jobList); err != nil {
			respond.BadRequest(w, "invalid jobs payload: %v", err)
			return
		}
		batchJobs, err = validateBatchJobs(name, jobList)
		if err != nil {
			respond.Error(w, http.StatusBadRequest, err)
			return
		}
		hasJobs = true
	}

	if hasJobs {
		err = app.CoreDB.UpdateNotificationBatchWithJobs(existing, batchJobs)
	} else {
		err = app.CoreDB.UpdateNotificationBatch(existing)
	}
	if err != nil {
		respond.WriteErrorResponse(w, err)
		return
	}

	updated, err := app.CoreDB.GetNotificationBatch(name)
	if err != nil {
		respond.WriteErrorResponse(w, err)
		return
	}

	respond.JSON(w, http.StatusOK, batchDataResponse{
		Success: true,
		Data:    updated,
	})
}

func deleteNotificationBatch(app *application.Runtime, w http.ResponseWriter, r *http.Request) {
	name := r.URL.Query().Get(queryParamBatch)
	if name == "" {
		respond.BadRequest(w, "missing batch parameter")
		return
	}

	if err := app.CoreDB.DeleteNotificationBatch(name); err != nil {
		respond.WriteErrorResponse(w, err)
		return
	}

	respond.JSON(w, http.StatusOK, batchDataResponse{
		Success: true,
		Data:    nil,
	})
}

func NotificationBatchJobsHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			listBatchJobs(app, w, r)
		case http.MethodPost:
			addBatchJob(app, w, r)
		case http.MethodDelete:
			removeBatchJob(app, w, r)
		default:
			respond.MethodNotAllowed(w, r)
		}
	}
}

func listBatchJobs(app *application.Runtime, w http.ResponseWriter, r *http.Request) {
	batchName := r.URL.Query().Get(queryParamBatch)
	if batchName == "" {
		allJobs, err := app.CoreDB.ListBatchJobs()
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}
		respond.JSON(w, http.StatusOK, batchDataResponse{Success: true, Data: allJobs})
		return
	}

	jobs, err := app.CoreDB.GetBatchJobs(batchName)
	if err != nil {
		respond.WriteErrorResponse(w, err)
		return
	}

	respond.JSON(w, http.StatusOK, batchDataResponse{Success: true, Data: jobs})
}

func addBatchJob(app *application.Runtime, w http.ResponseWriter, r *http.Request) {
	batchName := r.FormValue("batch-name")
	jobType := r.FormValue("job-type")
	jobID := r.FormValue("job-id")

	if batchName == "" || jobType == "" || jobID == "" {
		respond.BadRequest(w, "missing batch-name, job-type, or job-id")
		return
	}

	if !isValidBatchJobType(jobType) {
		respond.BadRequest(w, "invalid job-type, must be backup, restore, or verification")
		return
	}

	if err := app.CoreDB.AddJobToBatch(batchName, jobType, jobID); err != nil {
		respond.WriteErrorResponse(w, err)
		return
	}

	respond.JSON(w, http.StatusOK, batchDataResponse{
		Success: true,
		Data: coredb.NotificationBatchJob{
			BatchName: batchName,
			JobType:   jobType,
			JobID:     jobID,
		},
	})
}

func removeBatchJob(app *application.Runtime, w http.ResponseWriter, r *http.Request) {
	batchName := r.FormValue("batch-name")
	jobType := r.FormValue("job-type")
	jobID := r.FormValue("job-id")

	if batchName == "" || jobType == "" || jobID == "" {
		respond.BadRequest(w, "missing batch-name, job-type, or job-id")
		return
	}

	if err := app.CoreDB.RemoveJobFromBatch(batchName, jobType, jobID); err != nil {
		respond.WriteErrorResponse(w, err)
		return
	}

	respond.JSON(w, http.StatusOK, batchDataResponse{Success: true, Data: nil})
}

func NotificationBatchStatusHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}

		if app.BatchTracker == nil {
			respond.JSON(w, http.StatusOK, batchDataResponse{Success: true, Data: map[string]int{}})
			return
		}

		pending := app.BatchTracker.PendingBatches()
		respond.JSON(w, http.StatusOK, batchDataResponse{Success: true, Data: pending})
	}
}

func formValueInt(r *http.Request, key string, defaultVal int) (int, error) {
	v := r.FormValue(key)
	if v == "" {
		return defaultVal, nil
	}
	i, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", key, v, err)
	}
	return i, nil
}

func formValueBool(r *http.Request, key string, defaultVal bool) bool {
	v := r.FormValue(key)
	if v == "" {
		return defaultVal
	}
	return v == "1" || v == "true" || v == "on"
}

// ApplyJobBatchAssignment syncs a job's batch membership based on the
//   - If value is empty or matches delete: job is removed from all batches.
//   - If value is a batch name: job is added to that batch (and removed from others).
func ApplyJobBatchAssignment(app *application.Runtime, jobType, jobID, batchName string) {
	if err := app.CoreDB.RemoveJobFromAllBatches(jobType, jobID); err != nil {
		log.Error(err, "")
	}

	if batchName != "" {
		batch, err := app.CoreDB.GetNotificationBatch(batchName)
		if err != nil {
			if !isBatchNotFound(err) {
				log.Error(err, "failed to load notification batch", queryParamBatch, batchName)
			}
			return
		}
		if batch.Name == "" {
			return
		}
		if err := app.CoreDB.AddJobToBatch(batchName, jobType, jobID); err != nil {
			log.Error(err, "")
		}
	}
}

// GetJobBatchName returns the name of the batch a job is assigned to, or "" if none.
func GetJobBatchName(app *application.Runtime, jobType, jobID string) string {
	batch, err := app.CoreDB.GetBatchForJob(jobType, jobID)
	if err != nil {
		log.Error(err, "failed to get batch for job", "jobType", jobType, "jobID", jobID)
		return ""
	}
	return batch.Name
}
