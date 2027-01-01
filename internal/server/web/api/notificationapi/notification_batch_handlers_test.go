//go:build linux

package notificationapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
)

func newTestBatchApp(t *testing.T) *application.Runtime {
	t.Helper()
	db, err := coredb.Initialize(t.Context(), filepath.Join(t.TempDir(), "batches.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return &application.Runtime{CoreDB: db}
}

func doBatchForm(t *testing.T, handler http.HandlerFunc, method, target string, form url.Values) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), method, target, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()
	handler(rec, req)
	return rec
}

func assertErrorEnvelope(t *testing.T, rec *httptest.ResponseRecorder, wantStatus int) {
	t.Helper()
	if rec.Code != wantStatus {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, wantStatus, rec.Body.String())
	}
	var got respond.ErrorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("invalid error JSON %q: %v", rec.Body.String(), err)
	}
	if got.Success || got.Status != wantStatus {
		t.Fatalf("envelope = %+v, want success=false status=%d", got, wantStatus)
	}
}

func TestNotificationBatchHandlerRejectsInvalidInputs(t *testing.T) {
	app := newTestBatchApp(t)
	handler := NotificationBatchHandler(app)

	cases := []struct {
		name string
		form url.Values
	}{
		{"missing name", url.Values{}},
		{"invalid name", url.Values{"name": {"bad name/with/slashes"}}},
		{"malformed jobs json", url.Values{"name": {"batch-a"}, "jobs": {"[not-json"}}},
		{"invalid job type", url.Values{"name": {"batch-b"}, "jobs": {`[{"job-type":"invalid","job-id":"j1"}]`}}},
		{"missing job id", url.Values{"name": {"batch-c"}, "jobs": {`[{"job-type":"backup","job-id":""}]`}}},
		{"duplicate job entry", url.Values{"name": {"batch-d"}, "jobs": {`[{"job-type":"backup","job-id":"j1"},{"job-type":"backup","job-id":"j1"}]`}}},
		{"invalid wait timeout", url.Values{"name": {"batch-e"}, "wait-timeout-secs": {"not-an-int"}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := doBatchForm(t, handler, http.MethodPost, "/api2/extjs/config/d2d-notification-batch", tc.form)
			assertErrorEnvelope(t, rec, http.StatusBadRequest)
		})
	}
}

func TestNotificationBatchHandlerNotFound(t *testing.T) {
	app := newTestBatchApp(t)
	handler := NotificationBatchHandler(app)

	getReq := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api2/extjs/config/d2d-notification-batch?batch=does-not-exist", nil)
	getRec := httptest.NewRecorder()
	handler(getRec, getReq)
	assertErrorEnvelope(t, getRec, http.StatusNotFound)

	putRec := doBatchForm(t, handler, http.MethodPut, "/api2/extjs/config/d2d-notification-batch?batch=does-not-exist", url.Values{"comment": {"updated"}})
	assertErrorEnvelope(t, putRec, http.StatusNotFound)
}

func TestNotificationBatchHandlerConflictOnDuplicateName(t *testing.T) {
	app := newTestBatchApp(t)
	handler := NotificationBatchHandler(app)

	first := doBatchForm(t, handler, http.MethodPost, "/api2/extjs/config/d2d-notification-batch", url.Values{"name": {"nightly"}})
	if first.Code != http.StatusOK {
		t.Fatalf("first create status = %d, want 200 (body: %s)", first.Code, first.Body.String())
	}

	second := doBatchForm(t, handler, http.MethodPost, "/api2/extjs/config/d2d-notification-batch", url.Values{"name": {"nightly"}})
	assertErrorEnvelope(t, second, http.StatusConflict)
}

func TestNotificationBatchHandlerCreateFailureDoesNotLeavePartialBatch(t *testing.T) {
	app := newTestBatchApp(t)
	handler := NotificationBatchHandler(app)

	bad := doBatchForm(t, handler, http.MethodPost, "/api2/extjs/config/d2d-notification-batch", url.Values{
		"name": {"atomic-create"},
		"jobs": {`[{"job-type":"backup","job-id":"j1"},{"job-type":"bad-type","job-id":"j2"}]`},
	})
	assertErrorEnvelope(t, bad, http.StatusBadRequest)

	if _, err := app.CoreDB.GetNotificationBatch("atomic-create"); err == nil {
		t.Fatalf("expected failed create not to persist batch")
	}

	retry := doBatchForm(t, handler, http.MethodPost, "/api2/extjs/config/d2d-notification-batch", url.Values{
		"name": {"atomic-create"},
		"jobs": {`[{"job-type":"backup","job-id":"j1"}]`},
	})
	if retry.Code != http.StatusOK {
		t.Fatalf("retry after failed create status = %d, want 200 (body: %s)", retry.Code, retry.Body.String())
	}
}

func TestNotificationBatchHandlerUpdateFailurePreservesExistingJobs(t *testing.T) {
	app := newTestBatchApp(t)
	handler := NotificationBatchHandler(app)

	created := doBatchForm(t, handler, http.MethodPost, "/api2/extjs/config/d2d-notification-batch", url.Values{
		"name": {"atomic-update"},
		"jobs": {`[{"job-type":"backup","job-id":"j1"}]`},
	})
	if created.Code != http.StatusOK {
		t.Fatalf("create status = %d, want 200 (body: %s)", created.Code, created.Body.String())
	}

	badUpdate := doBatchForm(t, handler, http.MethodPut, "/api2/extjs/config/d2d-notification-batch?batch=atomic-update", url.Values{
		"jobs": {`[{"job-type":"backup","job-id":"j2"},{"job-type":"backup","job-id":"j2"}]`},
	})
	assertErrorEnvelope(t, badUpdate, http.StatusBadRequest)

	jobs, err := app.CoreDB.GetBatchJobs("atomic-update")
	if err != nil {
		t.Fatalf("GetBatchJobs: %v", err)
	}
	if len(jobs) != 1 || jobs[0].JobType != "backup" || jobs[0].JobID != "j1" {
		t.Fatalf("jobs after failed update = %+v, want original [backup/j1]", jobs)
	}
}

func TestNotificationBatchHandlerUpdateRejectsInvalidInputs(t *testing.T) {
	app := newTestBatchApp(t)
	handler := NotificationBatchHandler(app)

	created := doBatchForm(t, handler, http.MethodPost, "/api2/extjs/config/d2d-notification-batch", url.Values{
		"name": {"update-validation"},
	})
	if created.Code != http.StatusOK {
		t.Fatalf("create status = %d, want 200 (body: %s)", created.Code, created.Body.String())
	}

	cases := []struct {
		name string
		form url.Values
	}{
		{"invalid wait timeout", url.Values{"wait-timeout-secs": {"not-an-int"}}},
		{"malformed jobs json", url.Values{"jobs": {"[not-json"}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := doBatchForm(t, handler, http.MethodPut, "/api2/extjs/config/d2d-notification-batch?batch=update-validation", tc.form)
			assertErrorEnvelope(t, rec, http.StatusBadRequest)
		})
	}
}
