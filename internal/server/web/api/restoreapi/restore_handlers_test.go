//go:build linux

package restoreapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
)

const (
	testRestoreID      = "restore-1"
	testMissingRestore = "missing-restore"
	testRestoreBatchA  = "nightly"
	testRestoreBatchB  = "weekly"
)

type restoreEditPayload struct {
	ID                string `json:"id"`
	Store             string `json:"store"`
	NotificationBatch string `json:"notification-batch"`
}

func newRestoreSingleTestApp(t *testing.T) *application.Runtime {
	t.Helper()

	ctx := context.Background()
	cdb, err := coredb.Initialize(ctx, filepath.Join(t.TempDir(), "core.db"))
	if err != nil {
		t.Fatalf("initialize coredb: %v", err)
	}
	t.Cleanup(func() { _ = cdb.Close() })

	if err := cdb.CreateTarget(nil, coredb.Target{
		Name:   "local-dst",
		Type:   coredb.TargetTypeFilesystem,
		Access: coredb.FilesystemAccessLocal,
		Path:   t.TempDir(),
	}); err != nil {
		t.Fatalf("create target: %v", err)
	}

	restoreJob := &coredb.Restore{
		ID:         testRestoreID,
		Store:      "store-a",
		Snapshot:   "host/backup-1/2026-01-01T00:00:00Z",
		DestTarget: coredb.Target{Name: "local-dst"},
		Comment:    "initial",
	}
	if err := cdb.CreateRestore(nil, restoreJob); err != nil {
		t.Fatalf("create restore: %v", err)
	}

	if err := cdb.CreateNotificationBatchWithJobs(
		coredb.NotificationBatch{Name: testRestoreBatchA},
		[]coredb.NotificationBatchJob{{JobType: restoreJobType, JobID: testRestoreID}},
	); err != nil {
		t.Fatalf("create nightly batch: %v", err)
	}
	if err := cdb.CreateNotificationBatchWithJobs(
		coredb.NotificationBatch{Name: testRestoreBatchB},
		nil,
	); err != nil {
		t.Fatalf("create weekly batch: %v", err)
	}

	return &application.Runtime{
		Ctx:     ctx,
		CoreDB:  cdb,
		Restore: application.NewRestoreService(cdb),
	}
}

func TestExtJsRestoreSingleGetReturnsFlattenedDataWithNotificationBatch(t *testing.T) {
	app := newRestoreSingleTestApp(t)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api2/extjs/config/d2d-restore/"+testRestoreID, nil)
	req.SetPathValue(restoreJobType, base64.RawURLEncoding.EncodeToString([]byte(testRestoreID)))
	rec := httptest.NewRecorder()

	ExtJsRestoreSingleHandler(app)(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, http.StatusOK, rec.Body.String())
	}

	var envelope struct {
		Success bool               `json:"success"`
		Status  int                `json:"status"`
		Data    restoreEditPayload `json:"data"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&envelope); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if !envelope.Success || envelope.Status != http.StatusOK {
		t.Fatalf("unexpected envelope: %+v", envelope)
	}
	if envelope.Data.ID != testRestoreID {
		t.Fatalf("data.id = %q, want %q", envelope.Data.ID, testRestoreID)
	}
	if envelope.Data.Store != "store-a" {
		t.Fatalf("data.store = %q, want %q", envelope.Data.Store, "store-a")
	}
	if envelope.Data.NotificationBatch != testRestoreBatchA {
		t.Fatalf("data.%s = %q, want %q", notificationBatchField, envelope.Data.NotificationBatch, testRestoreBatchA)
	}
}

func TestExtJsRestoreSingleGetReturnsNotFoundForMissingJob(t *testing.T) {
	app := newRestoreSingleTestApp(t)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api2/extjs/config/d2d-restore/"+testMissingRestore, nil)
	req.SetPathValue(restoreJobType, base64.RawURLEncoding.EncodeToString([]byte(testMissingRestore)))
	rec := httptest.NewRecorder()

	ExtJsRestoreSingleHandler(app)(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, http.StatusNotFound, rec.Body.String())
	}
}

func TestExtJsRestoreSinglePutUpdatesRestoreAndNotificationBatch(t *testing.T) {
	app := newRestoreSingleTestApp(t)
	form := url.Values{
		"comment":              {"updated comment"},
		notificationBatchField: {testRestoreBatchB},
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/api2/extjs/config/d2d-restore/"+testRestoreID, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetPathValue(restoreJobType, base64.RawURLEncoding.EncodeToString([]byte(testRestoreID)))
	rec := httptest.NewRecorder()

	ExtJsRestoreSingleHandler(app)(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, http.StatusOK, rec.Body.String())
	}

	got, err := app.Restore.GetRestore(testRestoreID)
	if err != nil {
		t.Fatalf("get updated restore: %v", err)
	}
	if got.Comment != "updated comment" {
		t.Fatalf("comment = %q, want %q", got.Comment, "updated comment")
	}

	batch, err := app.CoreDB.GetBatchForJob(restoreJobType, testRestoreID)
	if err != nil {
		t.Fatalf("get batch for job: %v", err)
	}
	if batch.Name != testRestoreBatchB {
		t.Fatalf("batch name = %q, want %q", batch.Name, testRestoreBatchB)
	}
}

func TestExtJsRestoreSinglePutReturnsNotFoundForMissingJob(t *testing.T) {
	app := newRestoreSingleTestApp(t)
	form := url.Values{
		"comment":              {"updated comment"},
		notificationBatchField: {testRestoreBatchB},
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/api2/extjs/config/d2d-restore/"+testMissingRestore, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetPathValue(restoreJobType, base64.RawURLEncoding.EncodeToString([]byte(testMissingRestore)))
	rec := httptest.NewRecorder()

	ExtJsRestoreSingleHandler(app)(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, http.StatusNotFound, rec.Body.String())
	}
	batch, err := app.CoreDB.GetBatchForJob(restoreJobType, testMissingRestore)
	if err != nil {
		t.Fatalf("get batch for missing job: %v", err)
	}
	if batch.Name != "" {
		t.Fatalf("batch name = %q, want empty when PUT fails", batch.Name)
	}
}

func TestExtJsRestoreSinglePutKeepsNotificationBatchWhenUpdateFails(t *testing.T) {
	app := newRestoreSingleTestApp(t)
	form := url.Values{
		"delete":               {"store"},
		notificationBatchField: {testRestoreBatchB},
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/api2/extjs/config/d2d-restore/"+testRestoreID, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetPathValue(restoreJobType, base64.RawURLEncoding.EncodeToString([]byte(testRestoreID)))
	rec := httptest.NewRecorder()

	ExtJsRestoreSingleHandler(app)(rec, req)

	if rec.Code == http.StatusOK {
		t.Fatalf("status = %d, want non-200 when UpdateRestore fails (body: %s)", rec.Code, rec.Body.String())
	}
	batch, err := app.CoreDB.GetBatchForJob(restoreJobType, testRestoreID)
	if err != nil {
		t.Fatalf("get batch for job: %v", err)
	}
	if batch.Name != testRestoreBatchA {
		t.Fatalf("batch name = %q, want %q unchanged when UpdateRestore fails", batch.Name, testRestoreBatchA)
	}
}

func TestExtJsRestoreSingleDeleteRemovesJob(t *testing.T) {
	app := newRestoreSingleTestApp(t)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/api2/extjs/config/d2d-restore/"+testRestoreID, nil)
	req.SetPathValue(restoreJobType, base64.RawURLEncoding.EncodeToString([]byte(testRestoreID)))
	rec := httptest.NewRecorder()

	ExtJsRestoreSingleHandler(app)(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, http.StatusOK, rec.Body.String())
	}
	_, err := app.Restore.GetRestore(testRestoreID)
	if !errors.Is(err, coredb.ErrRestoreNotFound) {
		t.Fatalf("GetRestore error = %v, want ErrRestoreNotFound", err)
	}
}

func TestExtJsRestoreSingleDeleteReturnsNotFoundForMissingJob(t *testing.T) {
	app := newRestoreSingleTestApp(t)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/api2/extjs/config/d2d-restore/"+testMissingRestore, nil)
	req.SetPathValue(restoreJobType, base64.RawURLEncoding.EncodeToString([]byte(testMissingRestore)))
	rec := httptest.NewRecorder()

	ExtJsRestoreSingleHandler(app)(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, http.StatusNotFound, rec.Body.String())
	}
}
