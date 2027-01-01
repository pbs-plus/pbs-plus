//go:build linux

package mountapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs/jobdb"
	"github.com/pbs-plus/pbs-plus/internal/server/snapshotmount"
)

func encodeDatastore(name string) string {
	return url.QueryEscape(base64.StdEncoding.EncodeToString([]byte(name)))
}

func formRequest(datastore string, values url.Values) *http.Request {
	r := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api2/extjs/config/d2d-mount/"+encodeDatastore(datastore), strings.NewReader(values.Encode()))
	r.SetPathValue("datastore", encodeDatastore(datastore))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return r
}

func TestParseMountFormFullParams(t *testing.T) {
	values := url.Values{
		"ns":          {"ns/a"},
		"backup-type": {"host"},
		"backup-id":   {"id1"},
		"backup-time": {"2026-01-02T03:04:05Z"},
		"file-name":   {"root.mpxar.didx"},
		"mode":        {"rw"},
		"backend":     {"nfs"},
		"mount-path":  {"/mnt/custom"},
	}
	r := formRequest("ds1", values)
	if err := r.ParseForm(); err != nil {
		t.Fatal(err)
	}
	f, err := parseMountForm(r)
	if err != nil {
		t.Fatal(err)
	}
	if !f.hasBackupParams() || f.Mode != "rw" || f.Backend != "nfs" || f.MountPath != "/mnt/custom" {
		t.Fatalf("form = %+v", f)
	}
}

func TestParseMountFormMountPathOnly(t *testing.T) {
	r := formRequest("ds1", url.Values{"mount-path": {"/mnt/custom"}, "force": {"1"}})
	if err := r.ParseForm(); err != nil {
		t.Fatal(err)
	}
	f, err := parseMountForm(r)
	if err != nil {
		t.Fatal(err)
	}
	if f.hasBackupParams() {
		t.Fatalf("form = %+v", f)
	}
	if !f.Force {
		t.Fatal("force not parsed")
	}
}

func TestParseMountFormRejectsBadInput(t *testing.T) {
	cases := []url.Values{
		{"mount-path": {"/tmp/elsewhere"}},
		{"mount-path": {"/mnt"}},
		{"mode": {"readwrite"}},
		{"backend": {"smb"}},
		{"backup-time": {"not-a-time"}},
	}
	for _, values := range cases {
		r := formRequest("ds1", values)
		if err := r.ParseForm(); err != nil {
			t.Fatal(err)
		}
		if _, err := parseMountForm(r); err == nil {
			t.Errorf("parseMountForm(%v) succeeded, want error", values)
		}
	}
}

func TestCommitHandlerNoSession(t *testing.T) {
	app := &application.Runtime{}
	r := formRequest("ds1", url.Values{"mount-path": {"/mnt/gone"}})
	w := httptest.NewRecorder()
	if err := r.ParseForm(); err != nil {
		t.Fatal(err)
	}
	ExtJsCommitHandler(app).ServeHTTP(w, r)
	if w.Code < 400 {
		t.Fatalf("status = %d, want >= 400", w.Code)
	}
	if !strings.Contains(w.Body.String(), "no mount session") {
		t.Fatalf("body = %s", w.Body.String())
	}
}

func TestInitHandlerRequiresBackupParams(t *testing.T) {
	req := formRequest("ds1", url.Values{"backup-type": {"host"}})
	rec := httptest.NewRecorder()

	ExtJsInitHandler(nil)(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for missing backup-id, got %d: %s", rec.Code, rec.Body.String())
	}
}

func newMountTestEngine(t *testing.T, registerKind string) (*jobdb.Store, *jobs.Engine) {
	t.Helper()
	restore := tasklog.UseTaskDir(t.TempDir())
	t.Cleanup(restore)

	edb, err := jobdb.Open(t.Context(), filepath.Join(t.TempDir(), "jobs.db"))
	if err != nil {
		t.Fatalf("open jobdb: %v", err)
	}
	t.Cleanup(func() { _ = edb.Close() })

	engine, err := jobs.NewEngine(edb, jobs.EngineConfig{
		Owner:         "test-node",
		LeaseDuration: 30 * time.Second,
		PollInterval:  20 * time.Millisecond,
		MaxConcurrent: 1,
	})
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	t.Cleanup(engine.Close)

	if registerKind != "" {
		if err := engine.Register(registerKind, func(*jobs.WorkflowContext) error { return nil }); err != nil {
			t.Fatalf("register workflow %q: %v", registerKind, err)
		}
	}
	return edb, engine
}

func executionResourceKeys(t *testing.T, edb *jobdb.Store, execID string) []string {
	t.Helper()
	rows, err := edb.Reader().QueryContext(t.Context(), "SELECT resource_key FROM job_execution_resources WHERE execution_id = ?", execID)
	if err != nil {
		t.Fatalf("query execution resources: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var resources []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			t.Fatalf("scan resource key: %v", err)
		}
		resources = append(resources, key)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate resources: %v", err)
	}
	return resources
}

func TestRunSnapshotTaskSuccess(t *testing.T) {
	edb, engine := newMountTestEngine(t, jobs.WorkflowSnapshotMount)
	app := &application.Runtime{Engine: engine}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api2/extjs/config/d2d-mount/ds1", nil)
	rec := httptest.NewRecorder()

	wantKey := "ds1-host-id1-20260102T030405Z"
	wantTimeout := 2 * time.Minute
	runSnapshotTask(rec, req, app, snapshotTaskSpec{
		workerType: "mount",
		datastore:  "ds1",
		workflow:   jobs.WorkflowSnapshotMount,
		key:        wantKey,
		lockPrefix: snapshotMountLockPrefix,
		timeout:    wantTimeout,
		buildInput: func(upid string) any {
			return jobs.SnapshotMountInput{
				Datastore: "ds1",
				UPID:      upid,
				Web:       true,
			}
		},
	})

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}

	var resp struct {
		Success bool   `json:"success"`
		Status  int    `json:"status"`
		Data    string `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v (%s)", err, rec.Body.String())
	}
	if !resp.Success || resp.Status != http.StatusOK || resp.Data == "" {
		t.Fatalf("response = %+v, want success=true status=200 non-empty UPID", resp)
	}
	if !strings.Contains(resp.Data, ":mount:") {
		t.Errorf("UPID = %q, want worker type :mount:", resp.Data)
	}
	t.Cleanup(func() {
		if wt, ok := tasklog.LookupTask(resp.Data); ok {
			wt.CloseOK()
		}
	})

	execs, err := edb.ListExecutions(t.Context(), jobdb.ListExecutionsFilter{})
	if err != nil {
		t.Fatalf("list executions: %v", err)
	}
	if len(execs) != 1 {
		t.Fatalf("execution count = %d, want 1", len(execs))
	}
	exec := execs[0]
	if exec.Kind != jobs.WorkflowSnapshotMount {
		t.Errorf("kind = %q, want %q", exec.Kind, jobs.WorkflowSnapshotMount)
	}
	if exec.DefinitionID != wantKey {
		t.Errorf("definition_id = %q, want %q", exec.DefinitionID, wantKey)
	}
	if exec.DedupeKey == "" {
		t.Error("dedupe_key is empty, want non-empty idempotency key")
	}
	if exec.RetryInitialDelay != wantTimeout || exec.RetryMaxDelay != wantTimeout {
		t.Errorf("retry delays = (%v, %v), want (%v, %v)", exec.RetryInitialDelay, exec.RetryMaxDelay, wantTimeout, wantTimeout)
	}

	var input jobs.SnapshotMountInput
	if err := json.Unmarshal(exec.Payload, &input); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if input.UPID != resp.Data || input.Datastore != "ds1" || !input.Web {
		t.Errorf("payload = %+v, want UPID=%q Datastore=ds1 Web=true", input, resp.Data)
	}

	resources := executionResourceKeys(t, edb, exec.ID)
	wantLock := "snapshot-mount:" + wantKey
	if len(resources) != 1 || resources[0] != wantLock {
		t.Errorf("resources = %v, want [%q]", resources, wantLock)
	}
}

func TestExtJsComposeHandlerSubmitsWorkflow(t *testing.T) {
	edb, engine := newMountTestEngine(t, jobs.WorkflowSnapshotCompose)
	app := &application.Runtime{Engine: engine}

	values := url.Values{
		"backup-type": {"host"},
		"backup-id":   {"src1"},
		"backup-time": {"2026-01-02T03:04:05Z"},
		"file-name":   {"root.mpxar.didx"},
		"target-id":   {"dst1"},
		"paths":       {base64.StdEncoding.EncodeToString([]byte("/etc"))},
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api2/extjs/config/d2d-compose/"+encodeDatastore("ds1"), strings.NewReader(values.Encode()))
	req.SetPathValue("datastore", encodeDatastore("ds1"))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()

	ExtJsComposeHandler(app).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}

	var resp struct {
		Success bool   `json:"success"`
		Status  int    `json:"status"`
		Data    string `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v (%s)", err, rec.Body.String())
	}
	if !resp.Success || resp.Status != http.StatusOK || resp.Data == "" {
		t.Fatalf("response = %+v, want success=true status=200 non-empty UPID", resp)
	}
	if !strings.Contains(resp.Data, ":compose:") {
		t.Errorf("UPID = %q, want worker type :compose:", resp.Data)
	}
	t.Cleanup(func() {
		if wt, ok := tasklog.LookupTask(resp.Data); ok {
			wt.CloseOK()
		}
	})

	execs, err := edb.ListExecutions(t.Context(), jobdb.ListExecutionsFilter{})
	if err != nil {
		t.Fatalf("list executions: %v", err)
	}
	if len(execs) != 1 {
		t.Fatalf("execution count = %d, want 1", len(execs))
	}
	exec := execs[0]
	wantKey := snapshotmount.Key("ds1", "", "host", "dst1", "compose")
	wantTimeout := 10 * time.Minute
	if exec.Kind != jobs.WorkflowSnapshotCompose {
		t.Errorf("kind = %q, want %q", exec.Kind, jobs.WorkflowSnapshotCompose)
	}
	if exec.DefinitionID != wantKey {
		t.Errorf("definition_id = %q, want %q", exec.DefinitionID, wantKey)
	}
	if exec.RetryInitialDelay != wantTimeout || exec.RetryMaxDelay != wantTimeout {
		t.Errorf("retry delays = (%v, %v), want (%v, %v)", exec.RetryInitialDelay, exec.RetryMaxDelay, wantTimeout, wantTimeout)
	}

	resources := executionResourceKeys(t, edb, exec.ID)
	wantLock := "snapshot-compose:" + wantKey
	if len(resources) != 1 || resources[0] != wantLock {
		t.Errorf("resources = %v, want [%q]", resources, wantLock)
	}
}

func TestRunSnapshotTaskSubmitFailureClosesTask(t *testing.T) {
	edb, engine := newMountTestEngine(t, "")
	app := &application.Runtime{Engine: engine}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api2/extjs/config/d2d-compose/ds1", nil)
	rec := httptest.NewRecorder()

	var createdUPID string
	runSnapshotTask(rec, req, app, snapshotTaskSpec{
		workerType: "compose",
		datastore:  "ds1",
		workflow:   jobs.WorkflowSnapshotCompose,
		key:        "ds1-compose-key",
		lockPrefix: snapshotComposeLockPrefix,
		timeout:    snapshotLongTaskTimeout,
		buildInput: func(upid string) any {
			createdUPID = upid
			return jobs.SnapshotComposeInput{
				Datastore: "ds1",
				UPID:      upid,
				Web:       true,
			}
		},
	})

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusInternalServerError, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "not registered") {
		t.Errorf("body = %q, want workflow registration error", rec.Body.String())
	}
	if createdUPID == "" {
		t.Fatal("buildInput did not receive a task UPID")
	}
	if !strings.Contains(createdUPID, ":compose:") {
		t.Errorf("UPID = %q, want worker type :compose:", createdUPID)
	}
	if _, active := tasklog.LookupTask(createdUPID); active {
		t.Fatalf("task %s is still active after submit failure, want closed", createdUPID)
	}

	task, err := tasklog.GetTaskByUPID(t.Context(), createdUPID)
	if err != nil {
		t.Fatalf("get task %s: %v", createdUPID, err)
	}
	if task.Status != "stopped" {
		t.Errorf("task status = %q, want stopped", task.Status)
	}
	if !strings.Contains(task.ExitStatus, "workflow submit failed") {
		t.Errorf("task exit status = %q, want workflow submit failed", task.ExitStatus)
	}

	execs, err := edb.ListExecutions(t.Context(), jobdb.ListExecutionsFilter{})
	if err != nil {
		t.Fatalf("list executions: %v", err)
	}
	if len(execs) != 0 {
		t.Fatalf("execution count = %d, want 0", len(execs))
	}
}
