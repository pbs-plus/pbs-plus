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
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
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

// SetAuthRequestFactory overrides how outgoing PBS API requests inherit caller credentials (for tests).
func (a *API) SetAuthRequestFactory(fn func(context.Context, *http.Request) (*http.Request, error)) {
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
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(Response{
		Success: true,
		Status:  status,
		Data:    data,
	}); err != nil {
		log.Error(err, "failed to encode v1 JSON response")
	}
}

func writeList(w http.ResponseWriter, data any, meta *PageMeta) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(Response{
		Success: true,
		Status:  http.StatusOK,
		Data:    data,
		Meta:    meta,
	}); err != nil {
		log.Error(err, "failed to encode v1 JSON list response")
	}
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

func writeDomainError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, coredb.ErrValidationFailed):
		respond.Error(w, http.StatusBadRequest, err)
	case errors.Is(err, coredb.ErrNotFound), errors.Is(err, jobdb.ErrNotFound), errors.Is(err, os.ErrNotExist):
		respond.Error(w, http.StatusNotFound, err)
	default:
		respond.WriteErrorResponse(w, err)
	}
}
