//go:build linux

package v1api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/pbsapi"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs/jobdb"
	"github.com/pbs-plus/pbs-plus/internal/server/mtf/mtfdb"
)

type testEnv struct {
	app            *application.Runtime
	api            *API
	mux            *http.ServeMux
	pbsServer      *httptest.Server
	backupGateMu   sync.Mutex
	backupGate     chan struct{}
	backupStarted  chan string
	restoreGateMu  sync.Mutex
	restoreGate    chan struct{}
	restoreStarted chan string
	mtfGateMu      sync.Mutex
	mtfGate        chan struct{}
	mtfStarted     chan string
}

func newTestEnv(t *testing.T, registerAll bool) *testEnv {
	t.Helper()

	restoreTask := tasklog.UseTaskDir(t.TempDir())
	t.Cleanup(restoreTask)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	cdb, err := coredb.Initialize(ctx, filepath.Join(t.TempDir(), "core.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cdb.Close() })

	mdb, err := mtfdb.Initialize(ctx, filepath.Join(t.TempDir(), "tapes.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mdb.Close() })

	edb, err := jobdb.Open(t.Context(), filepath.Join(t.TempDir(), "jobs.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = edb.Close() })

	engine, err := jobs.NewEngine(edb, jobs.EngineConfig{
		Owner:         "test-node",
		LeaseDuration: 30 * time.Second,
		PollInterval:  20 * time.Millisecond,
		MaxConcurrent: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(engine.Close)

	env := &testEnv{
		backupStarted:  make(chan string, 16),
		restoreStarted: make(chan string, 16),
		mtfStarted:     make(chan string, 16),
	}

	if registerAll {
		if err := engine.Register(jobs.WorkflowBackup, func(w *jobs.WorkflowContext) error {
			_, err := w.Activity("start", json.RawMessage(`{}`), func(context.Context, jobs.ActivityInfo) (json.RawMessage, error) {
				wt, wtErr := tasklog.NewWorkerTask("pbsplus", "backup", w.Execution.DefinitionID)
				if wtErr != nil {
					return nil, wtErr
				}
				wt.LogString("backup started")
				upid := wt.UPID()
				wt.CloseOK()
				return json.Marshal(map[string]string{"upid": upid})
			})
			if err != nil {
				return err
			}
			select {
			case env.backupStarted <- w.Execution.ID:
			default:
			}
			env.backupGateMu.Lock()
			gate := env.backupGate
			env.backupGateMu.Unlock()
			if gate != nil {
				select {
				case <-gate:
				case <-w.Context.Done():
					return w.Context.Err()
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}

		if err := engine.RegisterVersion(jobs.WorkflowRestore, "1", func(w *jobs.WorkflowContext) error {
			_, err := w.Activity("start-task", json.RawMessage(`{}`), func(context.Context, jobs.ActivityInfo) (json.RawMessage, error) {
				wt, wtErr := tasklog.NewWorkerTask("pbsplus", "reader", w.Execution.DefinitionID)
				if wtErr != nil {
					return nil, wtErr
				}
				upid := wt.UPID()
				wt.CloseOK()
				return json.Marshal(map[string]string{"upid": upid})
			})
			select {
			case env.restoreStarted <- w.Execution.ID:
			default:
			}
			env.restoreGateMu.Lock()
			gate := env.restoreGate
			env.restoreGateMu.Unlock()
			if gate != nil {
				select {
				case <-gate:
				case <-w.Context.Done():
					return w.Context.Err()
				}
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}

		if err := engine.Register(jobs.WorkflowVerification, func(w *jobs.WorkflowContext) error {
			return w.Step("verify", func(context.Context) error { return nil })
		}); err != nil {
			t.Fatal(err)
		}

		if err := engine.Register(jobs.WorkflowMtfMigration, func(w *jobs.WorkflowContext) error {
			if err := w.Step("migrate", func(context.Context) error { return nil }); err != nil {
				return err
			}
			select {
			case env.mtfStarted <- w.Execution.ID:
			default:
			}
			env.mtfGateMu.Lock()
			gate := env.mtfGate
			env.mtfGateMu.Unlock()
			if gate != nil {
				select {
				case <-gate:
				case <-w.Context.Done():
					return w.Context.Err()
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	if err := engine.Start(ctx); err != nil {
		t.Fatal(err)
	}

	pbsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api2/json/admin/datastore/store-a/snapshots" {
			_, _ = w.Write([]byte(`{"data":[
				{"backup-type":"host","backup-id":"bkp-a","backup-time":1700000100,"size":1024,"comment":"older","files":[{"filename":"local-src.pxar.didx"}]},
				{"backup-type":"host","backup-id":"bkp-a","backup-time":1700000200,"size":2048,"comment":"newest","protected":true,"verification":{"state":"ok"},"files":[{"filename":"local-src.pxar.didx"}]},
				{"backup-type":"host","backup-id":"bkp-other","backup-time":1700000300,"size":4096,"files":[{"filename":"other-src.pxar.didx"}]}
			]}`))
			return
		}
		_, _ = w.Write([]byte(`{"data":[]}`))
	}))
	t.Cleanup(pbsSrv.Close)

	agentsManager := arpc.NewAgentsManager()
	app := &application.Runtime{
		Ctx:          ctx,
		CoreDB:       cdb,
		MtfDB:        mdb,
		Agents:       agentsManager,
		Backup:       application.NewBackupService(cdb),
		Restore:      application.NewRestoreService(cdb),
		Target:       application.NewTargetService(cdb, agentsManager),
		Verification: application.NewVerificationService(cdb),
		Engine:       engine,
	}

	api := New(app, pbsapi.New(pbsSrv.URL, nil))
	api.setAuthRequestFactory(func(ctx context.Context, _ *http.Request) (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodGet, "/", nil)
	})

	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/openapi.json", api.OpenAPIHandler())
	mux.HandleFunc("/api/v1/backups", api.BackupsHandler())
	mux.HandleFunc("/api/v1/backups/{id}", api.BackupSingleHandler())
	mux.HandleFunc("/api/v1/backups/{id}/runs", api.BackupRunsHandler())
	mux.HandleFunc("/api/v1/backups/{id}/run", api.BackupRunHandler())
	mux.HandleFunc("/api/v1/backups/{id}/stop", api.BackupStopHandler())
	mux.HandleFunc("/api/v1/restores", api.RestoresHandler())
	mux.HandleFunc("/api/v1/restores/trigger", api.RestoreTriggerHandler())
	mux.HandleFunc("/api/v1/restores/{id}", api.RestoreSingleHandler())
	mux.HandleFunc("/api/v1/restores/{id}/runs", api.RestoreRunsHandler())
	mux.HandleFunc("/api/v1/restores/{id}/run", api.RestoreRunHandler())
	mux.HandleFunc("/api/v1/restores/{id}/stop", api.RestoreStopHandler())
	mux.HandleFunc("/api/v1/verifications", api.VerificationsHandler())
	mux.HandleFunc("/api/v1/verifications/{id}", api.VerificationSingleHandler())
	mux.HandleFunc("/api/v1/verifications/{id}/results", api.VerificationResultsHandler())
	mux.HandleFunc("/api/v1/verifications/{id}/run", api.VerificationRunHandler())
	mux.HandleFunc("/api/v1/verifications/{id}/stop", api.VerificationStopHandler())
	mux.HandleFunc("/api/v1/mtf-jobs", api.MtfJobsHandler())
	mux.HandleFunc("/api/v1/mtf-jobs/{id}", api.MtfJobSingleHandler())
	mux.HandleFunc("/api/v1/mtf-jobs/{id}/runs", api.MtfJobRunsHandler())
	mux.HandleFunc("/api/v1/mtf-jobs/{id}/run", api.MtfJobRunHandler())
	mux.HandleFunc("/api/v1/mtf-jobs/{id}/stop", api.MtfJobStopHandler())
	mux.HandleFunc("/api/v1/executions", api.ExecutionsHandler())
	mux.HandleFunc("/api/v1/executions/{id}", api.ExecutionSingleHandler())
	mux.HandleFunc("/api/v1/executions/{id}/cancel", api.ExecutionCancelHandler())
	mux.HandleFunc("/api/v1/tasks/{upid}", api.TaskSingleHandler())
	mux.HandleFunc("/api/v1/tasks/{upid}/log", api.TaskLogHandler())
	mux.HandleFunc("/api/v1/targets", api.TargetsHandler())
	mux.HandleFunc("/api/v1/targets/{name...}", api.TargetSingleHandler())
	mux.HandleFunc("/api/v1/snapshots", api.SnapshotsHandler())

	env.app = app
	env.api = api
	env.mux = mux
	env.pbsServer = pbsSrv

	seedFixtures(t, app)
	return env
}

func seedFixtures(t *testing.T, app *application.Runtime) {
	t.Helper()
	if err := app.Target.CreateTarget(nil, coredb.Target{
		Name:   "local-src",
		Type:   coredb.TargetTypeFilesystem,
		Access: coredb.FilesystemAccessLocal,
		Path:   t.TempDir(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Target.CreateTarget(nil, coredb.Target{
		Name:   "other-src",
		Type:   coredb.TargetTypeFilesystem,
		Access: coredb.FilesystemAccessLocal,
		Path:   t.TempDir(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.CoreDB.CreateAgentHost(nil, coredb.AgentHost{
		Name:            "cluster-a",
		OperatingSystem: "linux",
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Target.CreateTarget(nil, coredb.Target{
		Name:      "kind-e2e - test-app/rwx-pvc",
		Type:      coredb.TargetTypeFilesystem,
		Access:    coredb.FilesystemAccessAgent,
		AgentHost: coredb.AgentHost{Name: "cluster-a"},
		VolumeID:  "test-app/rwx-pvc",
	}); err != nil {
		t.Fatal(err)
	}

	if err := app.Backup.CreateBackup(coredb.Backup{
		ID:     "bkp-a",
		Store:  "store-a",
		Target: coredb.Target{Name: "local-src"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Backup.CreateBackup(coredb.Backup{
		ID:     "bkp-b",
		Store:  "store-b",
		Target: coredb.Target{Name: "other-src"},
	}); err != nil {
		t.Fatal(err)
	}

	if err := app.Restore.CreateRestore(&coredb.Restore{
		ID:         "rst-a",
		Store:      "store-a",
		Snapshot:   "host/bkp-a/1700000200",
		SrcPath:    "/",
		DestTarget: coredb.Target{Name: "local-src"},
	}); err != nil {
		t.Fatal(err)
	}

	if err := app.Verification.CreateVerificationJob(coredb.VerificationJob{
		ID:          "ver-a",
		BackupJobID: "bkp-a",
		Store:       "store-a",
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.Verification.CreateVerificationResult(&coredb.VerificationResult{
		VerificationJobID: "ver-a",
		UPID:              "UPID:node1:00000001:00000002:00000003:67500000:verification:ver-a:root@pam:",
		Snapshot:          "host/bkp-a/1700000200",
		SnapshotTime:      1700000200,
		TotalFiles:        10,
		VerifiedFiles:     10,
		Status:            "completed",
		StartedAt:         1700000210,
		CompletedAt:       1700000220,
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := app.MtfDB.CreateMtfJob(context.Background(), mtfdb.MTFJob{
		ID:         "mtf-a",
		SourceKind: "cartridge",
		SourceRef:  "cart-1",
		Datastore:  "store-a",
	}); err != nil {
		t.Fatal(err)
	}
}

func (e *testEnv) setBackupGate(ch chan struct{}) {
	e.backupGateMu.Lock()
	e.backupGate = ch
	e.backupGateMu.Unlock()
}

func (e *testEnv) setRestoreGate(ch chan struct{}) {
	e.restoreGateMu.Lock()
	e.restoreGate = ch
	e.restoreGateMu.Unlock()
}

func (e *testEnv) setMtfGate(ch chan struct{}) {
	e.mtfGateMu.Lock()
	e.mtfGate = ch
	e.mtfGateMu.Unlock()
}

func waitForExecutionState(t *testing.T, env *testEnv, executionID string, want string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	var lastState string
	for time.Now().Before(deadline) {
		ex, err := env.app.Engine.Get(context.Background(), executionID)
		if err == nil {
			lastState = ex.State
			if ex.State == want {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("execution %s state = %q, want %q", executionID, lastState, want)
}

func adminCaller() Caller {
	return Caller{Identity: "localhost", Admin: true}
}

func doReq(t *testing.T, mux *http.ServeMux, caller Caller, method, targetPath string, body any, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var reader *bytes.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(b)
	} else {
		reader = bytes.NewReader(nil)
	}
	req := httptest.NewRequestWithContext(t.Context(), method, targetPath, reader)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	req = req.WithContext(WithCaller(req.Context(), caller))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func decodeData(t *testing.T, rec *httptest.ResponseRecorder, into any) {
	t.Helper()
	var env struct {
		Success bool            `json:"success"`
		Status  int             `json:"status"`
		Data    json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode envelope (%d %s): %v", rec.Code, rec.Body.String(), err)
	}
	if into != nil {
		if err := json.Unmarshal(env.Data, into); err != nil {
			t.Fatalf("decode data %s: %v", string(env.Data), err)
		}
	}
}

func TestV1BackupsTriggerIdempotencyConflictWaitAndStop(t *testing.T) {
	env := newTestEnv(t, true)

	// List backups + filter.
	rec := doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/backups?store=store-a", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("list backups = %d (%s)", rec.Code, rec.Body.String())
	}
	var list []BackupView
	decodeData(t, rec, &list)
	if len(list) != 1 || list[0].ID != "bkp-a" {
		t.Fatalf("filtered backups = %+v", list)
	}

	// Gate backup so it stays running while testing replay & conflict.
	gate := make(chan struct{})
	env.setBackupGate(gate)

	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/backups/bkp-a/run", map[string]any{
		"extra_exclusions": []string{"*.tmp"},
	}, map[string]string{"Idempotency-Key": "run-key-1"})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("trigger backup = %d (%s)", rec.Code, rec.Body.String())
	}
	var trig1 TriggerResponse
	decodeData(t, rec, &trig1)
	if trig1.Replayed || trig1.JobID != "bkp-a" || trig1.Execution.ID == "" {
		t.Fatalf("trig1 = %+v", trig1)
	}

	select {
	case <-env.backupStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for backup execution to start")
	}

	// Same Idempotency-Key while running -> 200 OK replay.
	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/backups/bkp-a/run", map[string]any{
		"idempotency_key": "run-key-1",
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("idempotent replay = %d (%s)", rec.Code, rec.Body.String())
	}
	var replay TriggerResponse
	decodeData(t, rec, &replay)
	if !replay.Replayed || replay.Execution.ID != trig1.Execution.ID {
		t.Fatalf("replay = %+v, want exec %s", replay, trig1.Execution.ID)
	}

	// Different Idempotency-Key while active -> 409 Conflict with active_execution_id.
	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/backups/bkp-a/run", map[string]any{
		"idempotency_key": "run-key-2",
	}, nil)
	if rec.Code != http.StatusConflict {
		t.Fatalf("conflict status = %d (%s)", rec.Code, rec.Body.String())
	}
	var errResp struct {
		Errors map[string]string `json:"errors"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &errResp)
	if errResp.Errors["active_execution_id"] != trig1.Execution.ID {
		t.Fatalf("active_execution_id = %q, want %q", errResp.Errors["active_execution_id"], trig1.Execution.ID)
	}

	// Stop active backup.
	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/backups/bkp-a/stop", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("stop backup = %d (%s)", rec.Code, rec.Body.String())
	}
	var stopRes StopResponse
	decodeData(t, rec, &stopRes)
	if !stopRes.Stopped || stopRes.ExecutionID != trig1.Execution.ID {
		t.Fatalf("stopRes = %+v", stopRes)
	}
	close(gate)

	// Wait for canceled terminal state before next test.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		ex, _ := env.app.Engine.Get(context.Background(), trig1.Execution.ID)
		if isTerminalExecutionState(ex.State) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Wait=true completion -> 200 OK succeeded.
	env.setBackupGate(nil)
	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/backups/bkp-a/run", BackupRunRequest{
		IdempotencyKey:     "run-wait-ok",
		Wait:               true,
		WaitTimeoutSeconds: 5,
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("wait=true status = %d (%s)", rec.Code, rec.Body.String())
	}
	var waitRes TriggerResponse
	decodeData(t, rec, &waitRes)
	if waitRes.TimedOut || waitRes.Execution.State != jobdb.StateSucceeded || waitRes.Execution.UPID == "" {
		t.Fatalf("waitRes = %+v", waitRes)
	}

	// Wait=true timeout -> 202 Accepted timed_out=true, job still finishes afterward.
	gate2 := make(chan struct{})
	env.setBackupGate(gate2)
	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/backups/bkp-a/run", BackupRunRequest{
		IdempotencyKey:     "run-wait-timeout",
		Wait:               true,
		WaitTimeoutSeconds: 1,
	}, nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("wait timeout status = %d (%s)", rec.Code, rec.Body.String())
	}
	var timeoutRes TriggerResponse
	decodeData(t, rec, &timeoutRes)
	if !timeoutRes.TimedOut || timeoutRes.Execution.ID == "" {
		t.Fatalf("timeoutRes = %+v", timeoutRes)
	}
	close(gate2)

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		ex, _ := env.app.Engine.Get(context.Background(), timeoutRes.Execution.ID)
		if ex.State == jobdb.StateSucceeded {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	exAfter, _ := env.app.Engine.Get(context.Background(), timeoutRes.Execution.ID)
	if exAfter.State != jobdb.StateSucceeded {
		t.Fatalf("execution after wait timeout state = %q, want succeeded", exAfter.State)
	}

	// Single backup + runs endpoints.
	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/backups/bkp-a", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get backup = %d", rec.Code)
	}
	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/backups/bkp-a/runs", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get backup runs = %d", rec.Code)
	}
	var runsView JobRunsView
	decodeData(t, rec, &runsView)
	if len(runsView.Executions) < 3 {
		t.Fatalf("executions count = %d, want >= 3", len(runsView.Executions))
	}
}

func TestV1RestoresAndAdHocTrigger(t *testing.T) {
	env := newTestEnv(t, true)

	// Saved restore CRUD read/run/stop.
	rec := doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/restores", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("list restores = %d", rec.Code)
	}
	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/restores/rst-a", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get restore = %d", rec.Code)
	}
	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/restores/rst-a/run", RestoreRunRequest{
		Wait:               true,
		WaitTimeoutSeconds: 5,
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("run saved restore = %d (%s)", rec.Code, rec.Body.String())
	}

	// Ad-hoc restore with snapshot="latest" + idempotency + default remove_on_success=true.
	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/restores/trigger", map[string]any{
		"store":           "store-a",
		"dest_target":     "local-src",
		"snapshot":        "latest",
		"idempotency_key": "adhoc-1",
	}, nil)
	if rec.Code != http.StatusAccepted && rec.Code != http.StatusOK {
		t.Fatalf("ad-hoc trigger = %d (%s)", rec.Code, rec.Body.String())
	}
	var adhoc TriggerResponse
	decodeData(t, rec, &adhoc)
	if adhoc.Snapshot != "host/bkp-a/1700000200" || adhoc.RestoreID == "" {
		t.Fatalf("adhoc = %+v", adhoc)
	}
	storedRestore, err := env.app.Restore.GetRestore(adhoc.RestoreID)
	if err != nil {
		t.Fatalf("expected created restore %s: %v", adhoc.RestoreID, err)
	}
	if !storedRestore.RemoveOnSuccess {
		t.Fatal("expected remove_on_success to default to true")
	}

	// Idempotent replay of ad-hoc trigger returns same restore without error.
	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/restores/trigger", map[string]any{
		"store":           "store-a",
		"dest_target":     "local-src",
		"snapshot":        "latest",
		"idempotency_key": "adhoc-1",
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("adhoc replay = %d (%s)", rec.Code, rec.Body.String())
	}
	var adhocReplay TriggerResponse
	decodeData(t, rec, &adhocReplay)
	if !adhocReplay.Replayed || adhocReplay.RestoreID != adhoc.RestoreID {
		t.Fatalf("adhocReplay = %+v", adhocReplay)
	}

	// Missing compatible snapshot -> 404.
	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/restores/trigger", map[string]any{
		"store":         "store-a",
		"dest_target":   "local-src",
		"source_target": "nonexistent-source",
	}, nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing snapshot status = %d, want 404 (%s)", rec.Code, rec.Body.String())
	}
}

func TestV1RestoreTriggerRollback(t *testing.T) {
	// Engine submit failure rolls back created restore record cleanly.
	unregEnv := newTestEnv(t, false)
	rec := doReq(t, unregEnv.mux, adminCaller(), http.MethodPost, "/api/v1/restores/trigger", map[string]any{
		"id":          "rollback-restore-id",
		"store":       "store-a",
		"dest_target": "local-src",
		"snapshot":    "host/bkp-a/1700000200",
	}, nil)
	if rec.Code == http.StatusOK || rec.Code == http.StatusAccepted {
		t.Fatalf("expected error when workflow not registered, got %d", rec.Code)
	}
	if _, getErr := unregEnv.app.Restore.GetRestore("rollback-restore-id"); !errors.Is(getErr, coredb.ErrRestoreNotFound) {
		t.Fatalf("expected rollback delete of restore, got err = %v", getErr)
	}
}

func TestV1RestoreAndMtfStop(t *testing.T) {
	env := newTestEnv(t, true)

	rec := doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/restores/rst-a/stop", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("stop idle restore = %d (%s)", rec.Code, rec.Body.String())
	}
	var restoreIdleStop StopResponse
	decodeData(t, rec, &restoreIdleStop)
	if restoreIdleStop.Stopped || restoreIdleStop.JobID != "rst-a" {
		t.Fatalf("idle restore stop = %+v, want stopped=false job_id=rst-a", restoreIdleStop)
	}

	restoreGate := make(chan struct{})
	env.setRestoreGate(restoreGate)
	t.Cleanup(func() {
		select {
		case <-restoreGate:
		default:
			close(restoreGate)
		}
	})

	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/restores/rst-a/run", nil, nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("run restore = %d, want 202 (%s)", rec.Code, rec.Body.String())
	}
	var restoreTrig TriggerResponse
	decodeData(t, rec, &restoreTrig)

	select {
	case <-env.restoreStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for restore execution to start")
	}

	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/restores/rst-a/stop", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("stop active restore = %d (%s)", rec.Code, rec.Body.String())
	}
	var restoreStop StopResponse
	decodeData(t, rec, &restoreStop)
	if !restoreStop.Stopped || restoreStop.JobID != "rst-a" || restoreStop.ExecutionID != restoreTrig.Execution.ID {
		t.Fatalf("restore stop = %+v, want stopped=true job_id=rst-a execution_id=%s", restoreStop, restoreTrig.Execution.ID)
	}
	waitForExecutionState(t, env, restoreTrig.Execution.ID, jobdb.StateCanceled)

	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/mtf-jobs/mtf-a/stop", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("stop idle mtf = %d (%s)", rec.Code, rec.Body.String())
	}
	var mtfIdleStop StopResponse
	decodeData(t, rec, &mtfIdleStop)
	if mtfIdleStop.Stopped || mtfIdleStop.JobID != "mtf-a" {
		t.Fatalf("idle mtf stop = %+v, want stopped=false job_id=mtf-a", mtfIdleStop)
	}

	mtfGate := make(chan struct{})
	env.setMtfGate(mtfGate)
	t.Cleanup(func() {
		select {
		case <-mtfGate:
		default:
			close(mtfGate)
		}
	})

	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/mtf-jobs/mtf-a/run", nil, nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("run mtf = %d, want 202 (%s)", rec.Code, rec.Body.String())
	}
	var mtfTrig TriggerResponse
	decodeData(t, rec, &mtfTrig)

	select {
	case <-env.mtfStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for mtf execution to start")
	}

	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/mtf-jobs/mtf-a/stop", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("stop active mtf = %d (%s)", rec.Code, rec.Body.String())
	}
	var mtfStop StopResponse
	decodeData(t, rec, &mtfStop)
	if !mtfStop.Stopped || mtfStop.JobID != "mtf-a" || mtfStop.ExecutionID != mtfTrig.Execution.ID {
		t.Fatalf("mtf stop = %+v, want stopped=true job_id=mtf-a execution_id=%s", mtfStop, mtfTrig.Execution.ID)
	}
	waitForExecutionState(t, env, mtfTrig.Execution.ID, jobdb.StateCanceled)
}

func TestV1VerificationsMtfExecutionsTasksTargetsSnapshots(t *testing.T) {
	env := newTestEnv(t, true)

	// Verifications list/get/results/run/stop.
	rec := doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/verifications", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("list verifications = %d", rec.Code)
	}
	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/verifications/ver-a/results?latest=true", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("latest verification result = %d (%s)", rec.Code, rec.Body.String())
	}
	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/verifications/ver-a/run", map[string]any{
		"wait": true,
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("run verification = %d (%s)", rec.Code, rec.Body.String())
	}
	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/verifications/ver-a/stop", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("stop verification = %d", rec.Code)
	}

	// MTF jobs list/get/runs/run/stop.
	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/mtf-jobs", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("list mtf = %d", rec.Code)
	}
	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/mtf-jobs/mtf-a/run", map[string]any{
		"wait": true,
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("run mtf = %d (%s)", rec.Code, rec.Body.String())
	}
	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/mtf-jobs/mtf-a/runs", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("mtf runs = %d", rec.Code)
	}
	// MTF unavailable -> 503.
	savedMtf := env.app.MtfDB
	env.app.MtfDB = nil
	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/mtf-jobs", nil, nil)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("mtf nil status = %d, want 503", rec.Code)
	}
	env.app.MtfDB = savedMtf

	// Trigger a backup to test Executions + Task + TaskLog.
	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/backups/bkp-a/run", BackupRunRequest{Wait: true}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("backup run = %d", rec.Code)
	}
	var bkpTrig TriggerResponse
	decodeData(t, rec, &bkpTrig)
	upid := bkpTrig.Execution.UPID
	if upid == "" {
		t.Fatal("expected execution UPID to be populated")
	}

	// List executions with filters.
	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/executions?kind=backup&trigger=api&limit=10", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("list executions = %d", rec.Code)
	}
	// Get single execution with events.
	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/executions/"+bkpTrig.Execution.ID+"?include_events=true", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get execution = %d", rec.Code)
	}
	var exView ExecutionView
	decodeData(t, rec, &exView)
	if len(exView.Events) == 0 || exView.Task == nil || exView.Task.UPID != upid {
		t.Fatalf("unexpected execution view: %+v", exView)
	}
	// Cancel already succeeded execution -> 409 Conflict.
	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/executions/"+bkpTrig.Execution.ID+"/cancel", nil, nil)
	if rec.Code != http.StatusConflict {
		t.Fatalf("cancel terminal execution = %d, want 409", rec.Code)
	}

	// Task status & task log.
	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/tasks/"+url.PathEscape(upid), nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get task = %d (%s)", rec.Code, rec.Body.String())
	}
	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/tasks/"+url.PathEscape(upid)+"/log?start=1&limit=1", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get task log = %d (%s)", rec.Code, rec.Body.String())
	}
	var logView TaskLogView
	decodeData(t, rec, &logView)
	if logView.Total < 2 || len(logView.Lines) != 1 || !logView.HasMore {
		t.Fatalf("logView = %+v", logView)
	}
	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/tasks/"+url.PathEscape(upid)+"/log?tail=1", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get task log tail = %d", rec.Code)
	}
	missingTask := tasklog.NewTask("node1", "backup", "missing")
	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/tasks/"+url.PathEscape(missingTask.UPID)+"/log", nil, nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing task log = %d, want 404", rec.Code)
	}
	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/tasks/not-a-upid/log", nil, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid upid = %d, want 400", rec.Code)
	}

	// Targets list & multi-segment Kubernetes target name.
	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/targets?agent_host=cluster-a", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("list targets = %d", rec.Code)
	}
	var tgts []TargetView
	decodeData(t, rec, &tgts)
	if len(tgts) != 1 || tgts[0].Name != "kind-e2e - test-app/rwx-pvc" {
		t.Fatalf("targets = %+v", tgts)
	}
	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/targets/kind-e2e%20-%20test-app/rwx-pvc", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get literal multi-segment target = %d (%s)", rec.Code, rec.Body.String())
	}
	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/targets/"+url.PathEscape("kind-e2e - test-app/rwx-pvc"), nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get escaped multi-segment target = %d (%s)", rec.Code, rec.Body.String())
	}

	// Snapshots list + latest=true.
	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/snapshots?store=store-a&target=local-src&latest=true", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("snapshots latest = %d (%s)", rec.Code, rec.Body.String())
	}
	var snaps []json.RawMessage
	decodeData(t, rec, &snaps)
	if len(snaps) != 1 {
		t.Fatalf("latest snapshots len = %d, want 1", len(snaps))
	}
}

func TestV1RBACAndOpenAPI(t *testing.T) {
	env := newTestEnv(t, true)

	backupStoreACaller := Caller{
		Identity: "bot@pbs!store-a",
		Permissions: map[string]map[string]bool{
			"/datastore/store-a": {"Datastore.Backup": false},
		},
	}

	// Filtered list only sees store-a backups.
	rec := doReq(t, env.mux, backupStoreACaller, http.MethodGet, "/api/v1/backups", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("scoped backup list = %d", rec.Code)
	}
	var list []BackupView
	decodeData(t, rec, &list)
	if len(list) != 1 || list[0].ID != "bkp-a" {
		t.Fatalf("scoped backup list = %+v, want only bkp-a", list)
	}

	// Can trigger store-a backup.
	rec = doReq(t, env.mux, backupStoreACaller, http.MethodPost, "/api/v1/backups/bkp-a/run", BackupRunRequest{Wait: true}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("trigger store-a backup = %d (%s)", rec.Code, rec.Body.String())
	}

	// Cannot read or trigger store-b backup -> 403.
	rec = doReq(t, env.mux, backupStoreACaller, http.MethodGet, "/api/v1/backups/bkp-b", nil, nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("get store-b backup = %d, want 403", rec.Code)
	}
	rec = doReq(t, env.mux, backupStoreACaller, http.MethodPost, "/api/v1/backups/bkp-b/run", nil, nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("trigger store-b backup = %d, want 403", rec.Code)
	}

	// Cannot trigger store-a restore without Datastore.Read -> 403.
	rec = doReq(t, env.mux, backupStoreACaller, http.MethodPost, "/api/v1/restores/rst-a/run", nil, nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("trigger store-a restore with backup-only token = %d, want 403", rec.Code)
	}

	// Admin starts a backup on store-b; store-a token cannot cancel it -> 403.
	gate := make(chan struct{})
	env.setBackupGate(gate)
	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/backups/bkp-b/run", nil, nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("admin run bkp-b = %d", rec.Code)
	}
	var bkpB TriggerResponse
	decodeData(t, rec, &bkpB)

	rec = doReq(t, env.mux, backupStoreACaller, http.MethodPost, "/api/v1/executions/"+bkpB.Execution.ID+"/cancel", nil, nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("cross-store execution cancel = %d, want 403", rec.Code)
	}
	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/executions/"+bkpB.Execution.ID+"/cancel", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("admin execution cancel = %d (%s)", rec.Code, rec.Body.String())
	}
	close(gate)

	// OpenAPI spec validation.
	rec = doReq(t, env.mux, Caller{}, http.MethodGet, "/api/v1/openapi.json", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("openapi = %d", rec.Code)
	}
	var spec struct {
		OpenAPI string                     `json:"openapi"`
		Paths   map[string]json.RawMessage `json:"paths"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &spec); err != nil {
		t.Fatalf("openapi unmarshal: %v", err)
	}
	if spec.OpenAPI != "3.1.0" {
		t.Fatalf("openapi version = %q, want 3.1.0", spec.OpenAPI)
	}
	wantPaths := []string{
		"/api/v1/openapi.json",
		"/api/v1/backups",
		"/api/v1/backups/{id}",
		"/api/v1/backups/{id}/runs",
		"/api/v1/backups/{id}/run",
		"/api/v1/backups/{id}/stop",
		"/api/v1/restores",
		"/api/v1/restores/trigger",
		"/api/v1/restores/{id}",
		"/api/v1/restores/{id}/runs",
		"/api/v1/restores/{id}/run",
		"/api/v1/restores/{id}/stop",
		"/api/v1/verifications",
		"/api/v1/verifications/{id}",
		"/api/v1/verifications/{id}/results",
		"/api/v1/verifications/{id}/run",
		"/api/v1/verifications/{id}/stop",
		"/api/v1/mtf-jobs",
		"/api/v1/mtf-jobs/{id}",
		"/api/v1/mtf-jobs/{id}/runs",
		"/api/v1/mtf-jobs/{id}/run",
		"/api/v1/mtf-jobs/{id}/stop",
		"/api/v1/executions",
		"/api/v1/executions/{id}",
		"/api/v1/executions/{id}/cancel",
		"/api/v1/tasks/{upid}",
		"/api/v1/tasks/{upid}/log",
		"/api/v1/targets",
		"/api/v1/targets/{name}",
		"/api/v1/snapshots",
	}
	for _, p := range wantPaths {
		if _, ok := spec.Paths[p]; !ok {
			t.Errorf("openapi.json missing path %s", p)
		}
	}
	var backupsPath map[string]json.RawMessage
	if err := json.Unmarshal(spec.Paths["/api/v1/backups"], &backupsPath); err != nil {
		t.Fatalf("openapi backups path: %v", err)
	}
	if _, ok := backupsPath["post"]; !ok {
		t.Error("openapi.json missing POST /api/v1/backups")
	}
}

func TestV1BackupCreate(t *testing.T) {
	env := newTestEnv(t, true)

	rec := doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/backups", map[string]any{
		"store":      "store-a",
		"target":     "local-src",
		"namespace":  "ns1",
		"schedule":   "daily",
		"comment":    "via api",
		"retry":      2,
		"exclusions": []string{"*.tmp", "cache/"},
	}, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create backup = %d (%s)", rec.Code, rec.Body.String())
	}
	var created BackupView
	decodeData(t, rec, &created)
	if created.ID != "local-src" || created.Store != "store-a" || created.Target != "local-src" || created.Namespace != "ns1" || created.Retry != 2 || created.RetryInterval != 1 {
		t.Fatalf("created = %+v", created)
	}
	if loc := rec.Header().Get("Location"); loc != "/api/v1/backups/local-src" {
		t.Fatalf("location = %q", loc)
	}
	stored, err := env.app.Backup.GetBackup("local-src")
	if err != nil {
		t.Fatal(err)
	}
	if len(stored.Exclusions) != 2 || !stored.IncludeXattr || !stored.ExpandZip || stored.ExpandMaxDepth != 8 || stored.MaxDirEntries != 1048576 {
		t.Fatalf("stored = %+v", stored)
	}

	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/backups", map[string]any{
		"store":  "store-a",
		"target": "local-src",
	}, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create second backup = %d (%s)", rec.Code, rec.Body.String())
	}
	decodeData(t, rec, &created)
	if created.ID != "local-src-1" {
		t.Fatalf("generated id = %q, want local-src-1", created.ID)
	}

	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/backups", map[string]any{
		"id":     "bkp-a",
		"store":  "store-a",
		"target": "local-src",
	}, nil)
	if rec.Code != http.StatusConflict {
		t.Fatalf("duplicate id = %d (%s)", rec.Code, rec.Body.String())
	}

	badCases := []map[string]any{
		{"target": "local-src"},
		{"store": "store-a"},
		{"store": "store-a", "target": "missing-target"},
		{"store": "store-a", "target": "local-src", "schedule": "not a schedule"},
		{"store": "store-a", "target": "local-src", "retry": -1},
		{"store": "store-a", "target": "local-src", "unknown_field": true},
	}
	for i, body := range badCases {
		rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/backups", body, nil)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("bad case %d = %d (%s)", i, rec.Code, rec.Body.String())
		}
	}

	backupOnly := Caller{
		Identity:    "bot@pbs!store-a",
		Permissions: map[string]map[string]bool{"/datastore/store-a": {"Datastore.Backup": false}},
	}
	rec = doReq(t, env.mux, backupOnly, http.MethodPost, "/api/v1/backups", map[string]any{
		"store": "store-a", "target": "local-src",
	}, nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("backup-only caller create = %d (%s)", rec.Code, rec.Body.String())
	}

	modifier := Caller{
		Identity:    "bot@pbs!store-a-mod",
		Permissions: map[string]map[string]bool{"/datastore/store-a": {"Datastore.Modify": false}},
	}
	rec = doReq(t, env.mux, modifier, http.MethodPost, "/api/v1/backups", map[string]any{
		"store": "store-b", "target": "local-src",
	}, nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("modifier other store create = %d (%s)", rec.Code, rec.Body.String())
	}
	rec = doReq(t, env.mux, modifier, http.MethodPost, "/api/v1/backups", map[string]any{
		"store": "store-a", "target": "local-src", "pre_script": "/opt/scripts/pre.sh",
	}, nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("modifier script create = %d (%s)", rec.Code, rec.Body.String())
	}
	rec = doReq(t, env.mux, modifier, http.MethodPost, "/api/v1/backups", map[string]any{
		"id": "mod-job", "store": "store-a", "target": "local-src",
	}, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("modifier create = %d (%s)", rec.Code, rec.Body.String())
	}

	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/backups/mod-job/run", nil, nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("run created backup = %d (%s)", rec.Code, rec.Body.String())
	}
}

func TestV1JobListQueryFilters(t *testing.T) {
	env := newTestEnv(t, false)

	if err := env.app.Backup.CreateBackup(coredb.Backup{
		ID:        "bkp-ns",
		Store:     "store-a",
		Namespace: "ns-a",
		Target:    coredb.Target{Name: "local-src"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := env.app.Restore.CreateRestore(&coredb.Restore{
		ID:         "rst-ns",
		Store:      "store-a",
		Namespace:  "ns-r",
		Snapshot:   "host/bkp-a/1700000200",
		SrcPath:    "/",
		DestTarget: coredb.Target{Name: "other-src"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := env.app.Verification.CreateVerificationJob(coredb.VerificationJob{
		ID:          "ver-b",
		BackupJobID: "bkp-b",
		Store:       "store-a",
	}); err != nil {
		t.Fatal(err)
	}

	backupViewID := func(v BackupView) string { return v.ID }
	restoreViewID := func(v RestoreView) string { return v.ID }
	verificationViewID := func(v VerificationView) string { return v.ID }
	mtfJobViewID := func(v MtfJobView) string { return v.ID }

	assertFilteredListIDs(t, env.mux, "/api/v1/backups", "target=local-src", backupViewID, []string{"bkp-a", "bkp-ns"})
	assertFilteredListIDs(t, env.mux, "/api/v1/backups", "target=missing-target", backupViewID, nil)
	assertFilteredListIDs(t, env.mux, "/api/v1/backups", "ns=ns-a", backupViewID, []string{"bkp-ns"})
	assertFilteredListIDs(t, env.mux, "/api/v1/backups", "ns=missing-ns", backupViewID, nil)
	assertFilteredListIDs(t, env.mux, "/api/v1/backups", "status=NEVER", backupViewID, []string{"bkp-a", "bkp-b", "bkp-ns"})
	assertFilteredListIDs(t, env.mux, "/api/v1/backups", "status=running", backupViewID, nil)

	assertFilteredListIDs(t, env.mux, "/api/v1/restores", "dest_target=other-src", restoreViewID, []string{"rst-ns"})
	assertFilteredListIDs(t, env.mux, "/api/v1/restores", "dest_target=missing-target", restoreViewID, nil)
	assertFilteredListIDs(t, env.mux, "/api/v1/restores", "ns=ns-r", restoreViewID, []string{"rst-ns"})
	assertFilteredListIDs(t, env.mux, "/api/v1/restores", "ns=missing-ns", restoreViewID, nil)
	assertFilteredListIDs(t, env.mux, "/api/v1/restores", "status=NEVER", restoreViewID, []string{"rst-a", "rst-ns"})
	assertFilteredListIDs(t, env.mux, "/api/v1/restores", "status=running", restoreViewID, nil)

	assertFilteredListIDs(t, env.mux, "/api/v1/verifications", "backup_job_id=bkp-b", verificationViewID, []string{"ver-b"})
	assertFilteredListIDs(t, env.mux, "/api/v1/verifications", "backup_job_id=missing-job", verificationViewID, nil)
	assertFilteredListIDs(t, env.mux, "/api/v1/verifications", "status=NEVER", verificationViewID, []string{"ver-a", "ver-b"})
	assertFilteredListIDs(t, env.mux, "/api/v1/verifications", "status=running", verificationViewID, nil)

	assertFilteredListIDs(t, env.mux, "/api/v1/mtf-jobs", "status=NEVER", mtfJobViewID, []string{"mtf-a"})
	assertFilteredListIDs(t, env.mux, "/api/v1/mtf-jobs", "status=running", mtfJobViewID, nil)
}

func assertFilteredListIDs[T any](t *testing.T, mux *http.ServeMux, endpoint, query string, idOf func(T) string, want []string) {
	t.Helper()
	rec := doReq(t, mux, adminCaller(), http.MethodGet, endpoint+"?"+query, nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET %s?%s = %d (%s)", endpoint, query, rec.Code, rec.Body.String())
	}
	var got []T
	decodeData(t, rec, &got)
	if len(got) != len(want) {
		t.Fatalf("GET %s?%s count = %d, want %d (%+v)", endpoint, query, len(got), len(want), got)
	}
	seen := make(map[string]bool, len(got))
	for _, item := range got {
		seen[idOf(item)] = true
	}
	for _, id := range want {
		if !seen[id] {
			t.Fatalf("GET %s?%s missing %q in %+v", endpoint, query, id, got)
		}
	}
}

func TestV1SingleJobAndRestoreRuns(t *testing.T) {
	env := newTestEnv(t, true)

	rec := doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/verifications/ver-a", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/verifications/ver-a = %d (%s)", rec.Code, rec.Body.String())
	}
	var ver VerificationView
	decodeData(t, rec, &ver)
	if ver.ID != "ver-a" || ver.Store != "store-a" || ver.BackupJobID != "bkp-a" {
		t.Fatalf("verification view = %+v", ver)
	}

	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/mtf-jobs/mtf-a", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/mtf-jobs/mtf-a = %d (%s)", rec.Code, rec.Body.String())
	}
	var mtfView MtfJobView
	decodeData(t, rec, &mtfView)
	if mtfView.ID != "mtf-a" || mtfView.Datastore != "store-a" || mtfView.SourceRef != "cart-1" {
		t.Fatalf("mtf view = %+v", mtfView)
	}

	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/restores/rst-a/run", RestoreRunRequest{
		Wait:               true,
		WaitTimeoutSeconds: 5,
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/restores/rst-a/run = %d (%s)", rec.Code, rec.Body.String())
	}
	var trig TriggerResponse
	decodeData(t, rec, &trig)

	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/restores/rst-a/runs", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/restores/rst-a/runs = %d (%s)", rec.Code, rec.Body.String())
	}
	var runs JobRunsView
	decodeData(t, rec, &runs)
	if runs.JobID != "rst-a" || len(runs.Executions) == 0 || runs.Executions[0].ID != trig.Execution.ID {
		t.Fatalf("restore runs = %+v, want execution %q", runs, trig.Execution.ID)
	}
}

func TestV1JobRunsTasks(t *testing.T) {
	oldBackupLogsPath, oldRestoreLogsPath := conf.BackupLogsBasePath, conf.RestoreLogsBasePath
	logsRoot := t.TempDir()
	conf.BackupLogsBasePath = filepath.Join(logsRoot, "backups")
	conf.RestoreLogsBasePath = filepath.Join(logsRoot, "restores")
	t.Cleanup(func() {
		conf.BackupLogsBasePath = oldBackupLogsPath
		conf.RestoreLogsBasePath = oldRestoreLogsPath
	})

	env := newTestEnv(t, true)

	linkTaskLog := func(baseDir, jobID, upid string) {
		t.Helper()
		dir := filepath.Join(baseDir, jobID)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
		orig, err := tasklog.UPIDLogPath(upid)
		if err != nil {
			t.Fatalf("resolve log path for %s: %v", upid, err)
		}
		if err := os.Symlink(orig, filepath.Join(dir, upid)); err != nil {
			t.Fatalf("symlink task log %s: %v", upid, err)
		}
	}

	rec := doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/backups/bkp-a/run", BackupRunRequest{
		Wait:               true,
		WaitTimeoutSeconds: 5,
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/backups/bkp-a/run = %d (%s)", rec.Code, rec.Body.String())
	}
	var bkpTrig TriggerResponse
	decodeData(t, rec, &bkpTrig)
	if bkpTrig.Execution.UPID == "" {
		t.Fatal("expected backup execution UPID to be populated")
	}
	linkTaskLog(conf.BackupLogsBasePath, "bkp-a", bkpTrig.Execution.UPID)

	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/backups/bkp-a/runs", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/backups/bkp-a/runs = %d (%s)", rec.Code, rec.Body.String())
	}
	var bkpRuns JobRunsView
	decodeData(t, rec, &bkpRuns)
	if bkpRuns.JobID != "bkp-a" || len(bkpRuns.Executions) != 1 || bkpRuns.Executions[0].ID != bkpTrig.Execution.ID {
		t.Fatalf("backup runs executions = %+v, want execution %q", bkpRuns, bkpTrig.Execution.ID)
	}
	if len(bkpRuns.Tasks) != 1 || bkpRuns.Tasks[0].UPID != bkpTrig.Execution.UPID {
		t.Fatalf("backup runs tasks = %+v, want single task with UPID %q", bkpRuns.Tasks, bkpTrig.Execution.UPID)
	}

	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/restores/rst-a/run", RestoreRunRequest{
		Wait:               true,
		WaitTimeoutSeconds: 5,
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/restores/rst-a/run = %d (%s)", rec.Code, rec.Body.String())
	}
	var rstTrig TriggerResponse
	decodeData(t, rec, &rstTrig)
	if rstTrig.Execution.UPID == "" {
		t.Fatal("expected restore execution UPID to be populated")
	}
	linkTaskLog(conf.RestoreLogsBasePath, "rst-a", rstTrig.Execution.UPID)

	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/restores/rst-a/runs", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/restores/rst-a/runs = %d (%s)", rec.Code, rec.Body.String())
	}
	var rstRuns JobRunsView
	decodeData(t, rec, &rstRuns)
	if rstRuns.JobID != "rst-a" || len(rstRuns.Executions) != 1 || rstRuns.Executions[0].ID != rstTrig.Execution.ID {
		t.Fatalf("restore runs executions = %+v, want execution %q", rstRuns, rstTrig.Execution.ID)
	}
	if len(rstRuns.Tasks) != 1 || rstRuns.Tasks[0].UPID != rstTrig.Execution.UPID {
		t.Fatalf("restore runs tasks = %+v, want single task with UPID %q", rstRuns.Tasks, rstTrig.Execution.UPID)
	}

	rec = doReq(t, env.mux, adminCaller(), http.MethodPost, "/api/v1/mtf-jobs/mtf-a/run", MtfRunRequest{
		Wait:               true,
		WaitTimeoutSeconds: 5,
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/mtf-jobs/mtf-a/run = %d (%s)", rec.Code, rec.Body.String())
	}
	var mtfTrig TriggerResponse
	decodeData(t, rec, &mtfTrig)

	mtfTask, err := tasklog.NewWorkerTask("pbsplus", "mtf", "mtf-a")
	if err != nil {
		t.Fatalf("create mtf worker task: %v", err)
	}
	mtfUPID := mtfTask.UPID()
	mtfTask.CloseOK()
	if err := env.app.MtfDB.UpdateMtfJobHistory(t.Context(), "mtf-a", mtfdb.JobHistory{
		LastRunUpid:      mtfUPID,
		LastRunStarttime: 1700000200,
		LastRunEndtime:   1700000210,
		LastRunStatus:    coredb.JobStatusSuccess,
	}, ""); err != nil {
		t.Fatalf("update mtf job history: %v", err)
	}

	rec = doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/mtf-jobs/mtf-a/runs", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/mtf-jobs/mtf-a/runs = %d (%s)", rec.Code, rec.Body.String())
	}
	var mtfRuns JobRunsView
	decodeData(t, rec, &mtfRuns)
	if mtfRuns.JobID != "mtf-a" || len(mtfRuns.Executions) != 1 || mtfRuns.Executions[0].ID != mtfTrig.Execution.ID {
		t.Fatalf("mtf runs executions = %+v, want execution %q", mtfRuns, mtfTrig.Execution.ID)
	}
	if len(mtfRuns.Tasks) != 1 || mtfRuns.Tasks[0].UPID != mtfUPID {
		t.Fatalf("mtf runs tasks = %+v, want single task with UPID %q", mtfRuns.Tasks, mtfUPID)
	}
}

func TestV1MtfJobSingleUnavailable(t *testing.T) {
	env := newTestEnv(t, false)
	env.app.MtfDB = nil

	rec := doReq(t, env.mux, adminCaller(), http.MethodGet, "/api/v1/mtf-jobs/mtf-a", nil, nil)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /api/v1/mtf-jobs/mtf-a without MtfDB = %d (%s), want 503", rec.Code, rec.Body.String())
	}
}

func TestV1JobLookupNotFoundAndForbiddenMessage(t *testing.T) {
	env := newTestEnv(t, false)

	for _, path := range []string{
		"/api/v1/backups/missing-job",
		"/api/v1/restores/missing-job",
		"/api/v1/verifications/missing-job",
		"/api/v1/mtf-jobs/missing-job",
	} {
		rec := doReq(t, env.mux, adminCaller(), http.MethodGet, path, nil, nil)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("GET %s = %d (%s), want 404", path, rec.Code, rec.Body.String())
		}
	}

	storeBOnly := Caller{
		Identity:    "bot@pbs!store-b",
		Permissions: map[string]map[string]bool{"/datastore/store-b": {"Datastore.Audit": false}},
	}
	forbiddenCases := []struct {
		path string
		want string
	}{
		{path: "/api/v1/backups/bkp-a", want: "insufficient PBS permissions for backup datastore"},
		{path: "/api/v1/restores/rst-a", want: "insufficient PBS permissions for restore datastore"},
		{path: "/api/v1/verifications/ver-a", want: "insufficient PBS permissions for verification datastore"},
		{path: "/api/v1/mtf-jobs/mtf-a", want: "insufficient PBS permissions for MTF job datastore"},
	}
	for _, tc := range forbiddenCases {
		rec := doReq(t, env.mux, storeBOnly, http.MethodGet, tc.path, nil, nil)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("GET %s = %d (%s), want 403", tc.path, rec.Code, rec.Body.String())
		}
		var errResp struct {
			Success bool   `json:"success"`
			Status  int    `json:"status"`
			Message string `json:"message"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
			t.Fatalf("decode 403 body for %s: %v (%s)", tc.path, err, rec.Body.String())
		}
		if errResp.Message != tc.want {
			t.Fatalf("GET %s error message = %q, want %q", tc.path, errResp.Message, tc.want)
		}
	}
}
