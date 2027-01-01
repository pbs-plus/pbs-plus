//go:build linux

package v1api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/proxmox"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/cli"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/pbsapi"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs/jobdb"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/extjs"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
	"github.com/pbs-plus/pbs-plus/internal/validate"
)

const (
	defaultWaitTimeoutSeconds = 300
	maxWaitTimeoutSeconds     = 1800
	waitPollInterval          = 250 * time.Millisecond
	maxJSONBodyBytes          = 1 << 20
	maxIdempotencyKeyLen      = 128
)

// API serves the versioned /api/v1 REST endpoints.
type API struct {
	app            *application.Runtime
	pbsClient      *pbsapi.Client
	authReqFactory func(context.Context, *http.Request) (*http.Request, error)
}

// New constructs a v1 API handler set backed by app and pbsClient.
func New(app *application.Runtime, pbsClient *pbsapi.Client) *API {
	if pbsClient == nil {
		pbsClient = pbsapi.NewLocal()
	}
	return &API{
		app:            app,
		pbsClient:      pbsClient,
		authReqFactory: defaultAuthReqFactory,
	}
}

func (a *API) setAuthRequestFactory(fn func(context.Context, *http.Request) (*http.Request, error)) {
	if fn == nil {
		a.authReqFactory = defaultAuthReqFactory
		return
	}
	a.authReqFactory = fn
}

func defaultAuthReqFactory(ctx context.Context, incoming *http.Request) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "/", nil)
	if err != nil {
		return nil, err
	}
	if incoming != nil {
		if auth := incoming.Header.Get("Authorization"); auth != "" {
			req.Header.Set("Authorization", auth)
			return req, nil
		}
		if cookie := incoming.Header.Get("Cookie"); cookie != "" {
			req.Header.Set("Cookie", cookie)
			return req, nil
		}
	}
	if token := strings.TrimSpace(cli.GetToken()); token != "" {
		req.Header.Set("Authorization", fmt.Sprintf("PBSAPIToken=%s:%s", proxmox.AuthID, token))
	}
	return req, nil
}

type PageMeta struct {
	Total   int  `json:"total"`
	Limit   int  `json:"limit"`
	Offset  int  `json:"offset"`
	HasMore bool `json:"has_more"`
}

type Response struct {
	Success bool      `json:"success"`
	Status  int       `json:"status"`
	Data    any       `json:"data"`
	Meta    *PageMeta `json:"meta,omitempty"`
}

type TriggerResponse struct {
	JobID     string        `json:"job_id,omitempty"`
	RestoreID string        `json:"restore_id,omitempty"`
	Snapshot  string        `json:"snapshot,omitempty"`
	Replayed  bool          `json:"replayed"`
	TimedOut  bool          `json:"timed_out,omitempty"`
	Execution ExecutionView `json:"execution"`
}

type StopResponse struct {
	JobID       string `json:"job_id,omitempty"`
	ExecutionID string `json:"execution_id,omitempty"`
	Stopped     bool   `json:"stopped"`
	State       string `json:"state,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	respond.JSON(w, status, Response{
		Success: true,
		Status:  status,
		Data:    data,
	})
}

func writeList(w http.ResponseWriter, data any, meta *PageMeta) {
	respond.JSON(w, http.StatusOK, Response{
		Success: true,
		Status:  http.StatusOK,
		Data:    data,
		Meta:    meta,
	})
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, into any, required bool) bool {
	if r.Body == nil {
		if required {
			respond.BadRequest(w, "request body is required")
			return false
		}
		return true
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxJSONBodyBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(into); err != nil {
		if !required && errors.Is(err, io.EOF) {
			return true
		}
		respond.BadRequest(w, "invalid request body: %v", err)
		return false
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		respond.BadRequest(w, "request body must contain a single JSON object")
		return false
	}
	return true
}

func decodeOptionalJSON(w http.ResponseWriter, r *http.Request, into any) bool {
	return decodeJSONBody(w, r, into, false)
}

func decodeRequiredJSON(w http.ResponseWriter, r *http.Request, into any) bool {
	return decodeJSONBody(w, r, into, true)
}

func idempotencyKeyFromRequest(r *http.Request, bodyKey string) (string, error) {
	key := strings.TrimSpace(bodyKey)
	if key == "" {
		key = strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	}
	if key == "" {
		return "", nil
	}
	if len(key) > maxIdempotencyKeyLen {
		return "", fmt.Errorf("idempotency key exceeds %d characters", maxIdempotencyKeyLen)
	}
	for i := 0; i < len(key); i++ {
		if key[i] <= 32 || key[i] == 127 {
			return "", errors.New("idempotency key must not contain whitespace or control characters")
		}
	}
	return key, nil
}

func callerOrForbid(w http.ResponseWriter, r *http.Request) (Caller, bool) {
	caller, ok := CallerFromContext(r.Context())
	if !ok {
		respond.Error(w, http.StatusUnauthorized, errors.New("authentication required"))
		return Caller{}, false
	}
	return caller, true
}

func requireEngine(w http.ResponseWriter, app *application.Runtime) bool {
	if app == nil || app.Engine == nil {
		respond.Error(w, http.StatusServiceUnavailable, errors.New("workflow engine is unavailable"))
		return false
	}
	return true
}

func isTerminalExecutionState(state string) bool {
	switch state {
	case jobdb.StateSucceeded, jobdb.StateFailed, jobdb.StateCanceled:
		return true
	default:
		return false
	}
}

func waitForExecution(w http.ResponseWriter, r *http.Request, engine *jobs.Engine, executionID string, timeoutSeconds int) (jobdb.Execution, bool, error) {
	if timeoutSeconds <= 0 {
		timeoutSeconds = defaultWaitTimeoutSeconds
	}
	if timeoutSeconds > maxWaitTimeoutSeconds {
		timeoutSeconds = maxWaitTimeoutSeconds
	}
	timeout := time.Duration(timeoutSeconds) * time.Second

	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Now().Add(timeout + 15*time.Second))

	exec, err := engine.Get(r.Context(), executionID)
	if err != nil {
		return jobdb.Execution{}, false, err
	}
	if isTerminalExecutionState(exec.State) {
		return exec, false, nil
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ticker := time.NewTicker(waitPollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return exec, true, r.Context().Err()
		case <-timer.C:
			if latest, getErr := engine.Get(r.Context(), executionID); getErr == nil {
				exec = latest
			}
			return exec, true, nil
		case <-ticker.C:
			latest, getErr := engine.Get(r.Context(), executionID)
			if getErr != nil {
				if errors.Is(getErr, context.Canceled) || errors.Is(getErr, context.DeadlineExceeded) {
					return exec, true, getErr
				}
				return exec, false, getErr
			}
			exec = latest
			if isTerminalExecutionState(exec.State) {
				return exec, false, nil
			}
		}
	}
}

func loadActiveExecutionMap(ctx context.Context, engine *jobs.Engine, kind string) map[string]string {
	out := map[string]string{}
	if engine == nil {
		return out
	}
	for _, state := range []string{jobdb.StatePending, jobdb.StateRunning} {
		list, err := engine.ListExecutions(ctx, jobdb.ListExecutionsFilter{
			Kind:  kind,
			State: state,
			Limit: 200,
		})
		if err != nil {
			log.Error(err, "failed to load active executions", "kind", kind, "state", state)
			continue
		}
		for _, exec := range list {
			if _, exists := out[exec.DefinitionID]; !exists {
				out[exec.DefinitionID] = exec.ID
			}
		}
	}
	return out
}

func parseOptionalIntQuery(r *http.Request, name string) (int, bool, error) {
	raw := strings.TrimSpace(r.URL.Query().Get(name))
	if raw == "" {
		return 0, false, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, true, fmt.Errorf("invalid integer query parameter %q: %w", name, err)
	}
	return v, true, nil
}

func parseBoolQuery(r *http.Request, name string) (bool, error) {
	raw := strings.TrimSpace(r.URL.Query().Get(name))
	if raw == "" {
		return false, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("invalid boolean query parameter %q: %w", name, err)
	}
	return v, nil
}

func writeTriggerResult(w http.ResponseWriter, status int, res TriggerResponse) {
	writeJSON(w, status, res)
}

func writeActiveConflict(w http.ResponseWriter, jobKind, jobID, activeExecID string) {
	respond.FieldErrors(
		w,
		http.StatusConflict,
		fmt.Errorf("%w: %s job %q already has an active execution", jobs.ErrOneInstance, jobKind, jobID),
		map[string]string{"active_execution_id": activeExecID},
	)
}

var errMtfStoreUnavailable = errors.New("MTF store is unavailable")

func writeDomainError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, coredb.ErrValidationFailed):
		respond.Error(w, http.StatusBadRequest, err)
	case errors.Is(err, coredb.ErrNotFound), errors.Is(err, jobdb.ErrNotFound), errors.Is(err, os.ErrNotExist):
		respond.Error(w, http.StatusNotFound, err)
	case errors.Is(err, errMtfStoreUnavailable):
		respond.Error(w, http.StatusServiceUnavailable, err)
	default:
		respond.WriteErrorResponse(w, err)
	}
}

func (a *API) guardRequest(w http.ResponseWriter, r *http.Request, method string, needEngine bool) (Caller, bool) {
	if r.Method != method {
		respond.MethodNotAllowed(w, r)
		return Caller{}, false
	}
	caller, ok := callerOrForbid(w, r)
	if !ok {
		return Caller{}, false
	}
	if needEngine && !requireEngine(w, a.app) {
		return Caller{}, false
	}
	return caller, true
}

func (a *API) guardJobRequest(w http.ResponseWriter, r *http.Request, method string, needEngine bool) (Caller, string, bool) {
	caller, ok := a.guardRequest(w, r, method, needEngine)
	if !ok {
		return Caller{}, "", false
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if err := validate.ValidateJobID(id); err != nil {
		respond.BadRequest(w, "%v", err)
		return Caller{}, "", false
	}
	return caller, id, true
}

func requireScope(w http.ResponseWriter, allowed bool, msg string) bool {
	if !allowed {
		respond.Error(w, http.StatusForbidden, errors.New(msg))
		return false
	}
	return true
}

func (a *API) tryReplayExecution(
	w http.ResponseWriter,
	r *http.Request,
	dedupeKey string,
	wait bool,
	waitTimeoutSeconds int,
	buildResp func(jobdb.Execution) TriggerResponse,
) bool {
	existing, getErr := a.app.Engine.GetByDedupeKey(r.Context(), dedupeKey)
	if getErr != nil {
		if !errors.Is(getErr, jobdb.ErrNotFound) {
			writeDomainError(w, getErr)
			return true
		}
		return false
	}
	timedOut := false
	if wait && !isTerminalExecutionState(existing.State) {
		var waitErr error
		existing, timedOut, waitErr = waitForExecution(w, r, a.app.Engine, existing.ID, waitTimeoutSeconds)
		if waitErr != nil && r.Context().Err() != nil {
			return true
		}
	}
	resp := buildResp(existing)
	resp.Replayed = true
	resp.TimedOut = timedOut
	resp.Execution = a.executionToView(r.Context(), existing, false)
	writeTriggerResult(w, http.StatusOK, resp)
	return true
}

func (a *API) finishTriggerExecution(
	w http.ResponseWriter,
	r *http.Request,
	execution jobdb.Execution,
	created bool,
	wait bool,
	waitTimeoutSeconds int,
	resp TriggerResponse,
) {
	timedOut := false
	status := http.StatusAccepted
	if !created {
		status = http.StatusOK
	}
	if wait {
		waited, tOut, waitErr := waitForExecution(w, r, a.app.Engine, execution.ID, waitTimeoutSeconds)
		if waitErr != nil && r.Context().Err() != nil {
			return
		}
		if waitErr == nil {
			execution = waited
		}
		timedOut = tOut
		if !timedOut {
			status = http.StatusOK
		}
	}
	resp.Replayed = !created
	resp.TimedOut = timedOut
	resp.Execution = a.executionToView(r.Context(), execution, false)
	writeTriggerResult(w, status, resp)
}

type jobTriggerSpec struct {
	workflowKind       string
	jobKindLabel       string
	jobID              string
	restoreID          string
	snapshot           string
	idempotencyKey     string
	wait               bool
	waitTimeoutSeconds int
	input              any
	locks              []string
	maxAttempts        int
	retryInterval      time.Duration
	onCreated          func(context.Context)
}

func (a *API) triggerJobExecution(w http.ResponseWriter, r *http.Request, spec jobTriggerSpec) {
	idemKey, err := idempotencyKeyFromRequest(r, spec.idempotencyKey)
	if err != nil {
		respond.BadRequest(w, "%v", err)
		return
	}
	dedupeKey := ""
	if idemKey != "" {
		dedupeKey = "api:" + spec.jobKindLabel + ":" + spec.jobID + ":" + idemKey
		if a.tryReplayExecution(w, r, dedupeKey, spec.wait, spec.waitTimeoutSeconds, func(jobdb.Execution) TriggerResponse {
			return TriggerResponse{
				JobID:     spec.jobID,
				RestoreID: spec.restoreID,
				Snapshot:  spec.snapshot,
			}
		}) {
			return
		}
	}

	if active, err := a.app.Engine.ActiveExecution(r.Context(), spec.workflowKind, spec.jobID); err == nil {
		writeActiveConflict(w, spec.jobKindLabel, spec.jobID, active.ID)
		return
	} else if !errors.Is(err, jobdb.ErrNotFound) {
		writeDomainError(w, err)
		return
	}

	submitReq, err := jobs.NewWorkflowSubmit(
		spec.workflowKind,
		spec.jobID,
		"api",
		dedupeKey,
		spec.input,
		spec.locks,
		spec.maxAttempts,
		spec.retryInterval,
	)
	if err != nil {
		writeDomainError(w, err)
		return
	}

	execution, created, err := a.app.Engine.Submit(r.Context(), submitReq)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	if created && spec.onCreated != nil {
		spec.onCreated(r.Context())
	}

	a.finishTriggerExecution(w, r, execution, created, spec.wait, spec.waitTimeoutSeconds, TriggerResponse{
		JobID:     spec.jobID,
		RestoreID: spec.restoreID,
		Snapshot:  spec.snapshot,
	})
}

func (a *API) stopJobExecution(w http.ResponseWriter, r *http.Request, workflowKind, jobID string, cancel func(context.Context) error) {
	active, err := a.app.Engine.ActiveExecution(r.Context(), workflowKind, jobID)
	if errors.Is(err, jobdb.ErrNotFound) {
		writeJSON(w, http.StatusOK, StopResponse{JobID: jobID, Stopped: false})
		return
	}
	if err != nil {
		writeDomainError(w, err)
		return
	}

	if err := cancel(r.Context()); err != nil {
		writeDomainError(w, err)
		return
	}

	state := active.State
	if updated, getErr := a.app.Engine.Get(r.Context(), active.ID); getErr == nil {
		state = updated.State
	}
	writeJSON(w, http.StatusOK, StopResponse{
		JobID:       jobID,
		ExecutionID: active.ID,
		Stopped:     true,
		State:       state,
	})
}

func (a *API) activeExecutionID(ctx context.Context, workflowKind, jobID string) string {
	if a.app.Engine == nil {
		return ""
	}
	exec, err := a.app.Engine.ActiveExecution(ctx, workflowKind, jobID)
	if err != nil {
		return ""
	}
	return exec.ID
}

func (a *API) listJobExecutions(ctx context.Context, workflowKind, jobID string) ([]ExecutionView, error) {
	if a.app.Engine == nil {
		return []ExecutionView{}, nil
	}
	execs, err := a.app.Engine.ListExecutions(ctx, jobdb.ListExecutionsFilter{
		Kind:         workflowKind,
		DefinitionID: jobID,
		Limit:        20,
	})
	if err != nil {
		return nil, err
	}
	return a.executionsToViews(ctx, execs), nil
}

func jobStatus(activeExecID string, hist coredb.JobHistory) string {
	parsed := extjs.ParseTaskStatus(hist.LastRunState)
	running := activeExecID != "" || parsed.Category == "queued" || (hist.LastRunUpid != "" && hist.LastRunEndtime == 0)
	return extjs.ClassifyJob(running, hist, parsed)
}

type jobListSpec[T, V any] struct {
	workflowKind string
	items        []T
	id           func(T) string
	store        func(T) string
	match        func(T) bool
	toView       func(ctx context.Context, item T, activeExecID string) (V, string)
}

func writeFilteredJobList[T, V any](a *API, w http.ResponseWriter, r *http.Request, caller Caller, spec jobListSpec[T, V]) {
	ctx := r.Context()
	activeMap := loadActiveExecutionMap(ctx, a.app.Engine, spec.workflowKind)

	q := r.URL.Query()
	filterStore := strings.TrimSpace(q.Get("store"))
	filterStatus := strings.TrimSpace(q.Get("status"))

	out := make([]V, 0, len(spec.items))
	for _, item := range spec.items {
		store := spec.store(item)
		if !caller.CanReadStore(store) {
			continue
		}
		if filterStore != "" && store != filterStore {
			continue
		}
		if spec.match != nil && !spec.match(item) {
			continue
		}
		view, status := spec.toView(ctx, item, activeMap[spec.id(item)])
		if filterStatus != "" && !strings.EqualFold(status, filterStatus) {
			continue
		}
		out = append(out, view)
	}
	writeJSON(w, http.StatusOK, out)
}

type jobLookup[T any] struct {
	method       string
	needEngine   bool
	fetch        func(context.Context, string) (T, error)
	allowed      func(Caller, T) bool
	forbiddenMsg string
}

func loadAuthorizedJob[T any](a *API, w http.ResponseWriter, r *http.Request, spec jobLookup[T]) (T, bool) {
	var zero T
	caller, id, ok := a.guardJobRequest(w, r, spec.method, spec.needEngine)
	if !ok {
		return zero, false
	}
	job, err := spec.fetch(r.Context(), id)
	if err != nil {
		writeDomainError(w, err)
		return zero, false
	}
	if !requireScope(w, spec.allowed(caller, job), spec.forbiddenMsg) {
		return zero, false
	}
	return job, true
}

func writeSingleJobView[V any](a *API, w http.ResponseWriter, r *http.Request, workflowKind, jobID string, toView func(ctx context.Context, activeExecID string) V) {
	ctx := r.Context()
	activeID := a.activeExecutionID(ctx, workflowKind, jobID)
	writeJSON(w, http.StatusOK, toView(ctx, activeID))
}

func (a *API) writeJobRuns(w http.ResponseWriter, r *http.Request, workflowKind, jobID string, loadTasks func(context.Context) []TaskSummary) {
	ctx := r.Context()
	execViews, err := a.listJobExecutions(ctx, workflowKind, jobID)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, JobRunsView{
		JobID:      jobID,
		Tasks:      loadTasks(ctx),
		Executions: execViews,
	})
}
