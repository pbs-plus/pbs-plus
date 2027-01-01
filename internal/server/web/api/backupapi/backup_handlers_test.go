//go:build linux

package backupapi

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

func TestParseExpandLimit(t *testing.T) {
	tests := []struct {
		name     string
		raw      string
		fallback int
		want     int
		wantErr  bool
	}{
		{name: "fallback", fallback: 8, want: 8},
		{name: "unlimited", raw: "-1", want: -1},
		{name: "large user limit", raw: "50000000", want: 50_000_000},
		{name: "below unlimited", raw: "-2", wantErr: true},
		{name: "invalid", raw: "many", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseExpandLimit(tt.raw, "limit", tt.fallback)
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseExpandLimit error = %v", err)
			}
			if got != tt.want {
				t.Fatalf("parseExpandLimit = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestParseBulkBackupChanges(t *testing.T) {
	apply := func(form url.Values) (coredb.Backup, error) {
		b := coredb.Backup{Schedule: "daily", Comment: "old", Retry: 3, RetryInterval: 5, Store: "ds"}
		changes, err := parseBulkBackupChanges(form)
		if err != nil {
			return b, err
		}
		for _, c := range changes {
			c(&b)
		}
		return b, nil
	}

	got, err := apply(url.Values{"schedule": {"weekly"}, "retry": {"1"}, "delete": {"comment", "retry-interval"}})
	if err != nil {
		t.Fatal(err)
	}
	if got.Schedule != "weekly" || got.Retry != 1 || got.Comment != "" || got.RetryInterval != 1 || got.Store != "ds" {
		t.Fatalf("unexpected result %#v", got)
	}

	got, err = apply(url.Values{"stall-timeout": {"-1"}, "stall-min-progress": {"512"}})
	if err != nil {
		t.Fatal(err)
	}
	if got.StallTimeout != coredb.StallTimeoutDisabled || got.StallMinProgress != 512 {
		t.Fatalf("stall rule = (%d, %d), want (-1, 512)", got.StallTimeout, got.StallMinProgress)
	}

	got, err = apply(url.Values{"delete": {"stall-timeout", "stall-min-progress"}})
	if err != nil {
		t.Fatal(err)
	}
	if got.StallTimeout != coredb.DefaultStallTimeout || got.StallMinProgress != coredb.DefaultStallMinProgress {
		t.Fatalf("deleted stall rule = (%d, %d), want defaults", got.StallTimeout, got.StallMinProgress)
	}

	for name, form := range map[string]url.Values{
		"zero stall timeout":     {"stall-timeout": {"0"}},
		"below -1 stall timeout": {"stall-timeout": {"-2"}},
		"non-numeric stall":      {"stall-timeout": {"soon"}},
		"zero stall progress":    {"stall-min-progress": {"0"}},
		"no changes":             {},
		"unknown delete":         {"delete": {"target"}},
		"invalid schedule":       {"schedule": {"not a schedule"}},
		"negative retry":         {"retry": {"-1"}},
		"empty datastore":        {"delete": {"store"}},
		"bad retry interval":     {"retry-interval": {"0"}},
	} {
		if _, err := apply(form); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

const (
	testBackupID      = "backup-1"
	testMissingBackup = "missing-backup"
	testBackupBatchA  = "nightly"
	testBackupBatchB  = "weekly"
)

type backupEditPayload struct {
	ID                string `json:"id"`
	Store             string `json:"store"`
	NotificationBatch string `json:"notification-batch"`
}

func newBackupSingleTestApp(t *testing.T) *application.Runtime {
	t.Helper()

	ctx := context.Background()
	cdb, err := coredb.Initialize(ctx, filepath.Join(t.TempDir(), "core.db"))
	if err != nil {
		t.Fatalf("initialize coredb: %v", err)
	}
	t.Cleanup(func() { _ = cdb.Close() })

	if err := cdb.CreateTarget(nil, coredb.Target{
		Name:   "local-src",
		Type:   coredb.TargetTypeFilesystem,
		Access: coredb.FilesystemAccessLocal,
		Path:   t.TempDir(),
	}); err != nil {
		t.Fatalf("create target: %v", err)
	}

	backupJob := coredb.Backup{
		ID:      testBackupID,
		Store:   "store-a",
		Target:  coredb.Target{Name: "local-src"},
		Comment: "initial",
	}
	if err := cdb.CreateBackup(nil, backupJob); err != nil {
		t.Fatalf("create backup: %v", err)
	}

	if err := cdb.CreateNotificationBatchWithJobs(
		coredb.NotificationBatch{Name: testBackupBatchA},
		[]coredb.NotificationBatchJob{{JobType: backupJobType, JobID: testBackupID}},
	); err != nil {
		t.Fatalf("create nightly batch: %v", err)
	}
	if err := cdb.CreateNotificationBatchWithJobs(
		coredb.NotificationBatch{Name: testBackupBatchB},
		nil,
	); err != nil {
		t.Fatalf("create weekly batch: %v", err)
	}

	return &application.Runtime{
		Ctx:    ctx,
		CoreDB: cdb,
		Backup: application.NewBackupService(cdb),
	}
}

func TestExtJsBackupSingleGetReturnsFlattenedDataWithNotificationBatch(t *testing.T) {
	app := newBackupSingleTestApp(t)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api2/extjs/config/d2d-backup/"+testBackupID, nil)
	req.SetPathValue(backupJobType, base64.RawURLEncoding.EncodeToString([]byte(testBackupID)))
	rec := httptest.NewRecorder()

	ExtJsBackupSingleHandler(app)(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, http.StatusOK, rec.Body.String())
	}

	var envelope struct {
		Success bool              `json:"success"`
		Status  int               `json:"status"`
		Data    backupEditPayload `json:"data"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&envelope); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if !envelope.Success || envelope.Status != http.StatusOK {
		t.Fatalf("unexpected envelope: %+v", envelope)
	}
	if envelope.Data.ID != testBackupID {
		t.Fatalf("data.id = %q, want %q", envelope.Data.ID, testBackupID)
	}
	if envelope.Data.Store != "store-a" {
		t.Fatalf("data.store = %q, want %q", envelope.Data.Store, "store-a")
	}
	if envelope.Data.NotificationBatch != testBackupBatchA {
		t.Fatalf("data.%s = %q, want %q", notificationBatchField, envelope.Data.NotificationBatch, testBackupBatchA)
	}
}

func TestExtJsBackupSingleGetReturnsNotFoundForMissingJob(t *testing.T) {
	app := newBackupSingleTestApp(t)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api2/extjs/config/d2d-backup/"+testMissingBackup, nil)
	req.SetPathValue(backupJobType, base64.RawURLEncoding.EncodeToString([]byte(testMissingBackup)))
	rec := httptest.NewRecorder()

	ExtJsBackupSingleHandler(app)(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, http.StatusNotFound, rec.Body.String())
	}
}

func TestExtJsBackupSinglePutUpdatesBackupAndNotificationBatch(t *testing.T) {
	app := newBackupSingleTestApp(t)
	form := url.Values{
		"comment":              {"updated comment"},
		notificationBatchField: {testBackupBatchB},
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/api2/extjs/config/d2d-backup/"+testBackupID, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetPathValue(backupJobType, base64.RawURLEncoding.EncodeToString([]byte(testBackupID)))
	rec := httptest.NewRecorder()

	ExtJsBackupSingleHandler(app)(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, http.StatusOK, rec.Body.String())
	}

	got, err := app.Backup.GetBackup(testBackupID)
	if err != nil {
		t.Fatalf("get updated backup: %v", err)
	}
	if got.Comment != "updated comment" {
		t.Fatalf("comment = %q, want %q", got.Comment, "updated comment")
	}

	batch, err := app.CoreDB.GetBatchForJob(backupJobType, testBackupID)
	if err != nil {
		t.Fatalf("get batch for job: %v", err)
	}
	if batch.Name != testBackupBatchB {
		t.Fatalf("batch name = %q, want %q", batch.Name, testBackupBatchB)
	}
}

func TestExtJsBackupSinglePutReturnsNotFoundForMissingJob(t *testing.T) {
	app := newBackupSingleTestApp(t)
	form := url.Values{
		"comment":              {"updated comment"},
		notificationBatchField: {testBackupBatchB},
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/api2/extjs/config/d2d-backup/"+testMissingBackup, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetPathValue(backupJobType, base64.RawURLEncoding.EncodeToString([]byte(testMissingBackup)))
	rec := httptest.NewRecorder()

	ExtJsBackupSingleHandler(app)(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, http.StatusNotFound, rec.Body.String())
	}
	batch, err := app.CoreDB.GetBatchForJob(backupJobType, testMissingBackup)
	if err != nil {
		t.Fatalf("get batch for missing job: %v", err)
	}
	if batch.Name != "" {
		t.Fatalf("batch name = %q, want empty when PUT fails", batch.Name)
	}
}

func TestExtJsBackupSinglePutKeepsNotificationBatchWhenUpdateFails(t *testing.T) {
	app := newBackupSingleTestApp(t)
	form := url.Values{
		"delete":               {"store"},
		notificationBatchField: {testBackupBatchB},
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/api2/extjs/config/d2d-backup/"+testBackupID, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetPathValue(backupJobType, base64.RawURLEncoding.EncodeToString([]byte(testBackupID)))
	rec := httptest.NewRecorder()

	ExtJsBackupSingleHandler(app)(rec, req)

	if rec.Code == http.StatusOK {
		t.Fatalf("status = %d, want non-200 when UpdateBackup fails (body: %s)", rec.Code, rec.Body.String())
	}
	batch, err := app.CoreDB.GetBatchForJob(backupJobType, testBackupID)
	if err != nil {
		t.Fatalf("get batch for job: %v", err)
	}
	if batch.Name != testBackupBatchA {
		t.Fatalf("batch name = %q, want %q unchanged when UpdateBackup fails", batch.Name, testBackupBatchA)
	}
}

func TestExtJsBackupSingleDeleteRemovesJob(t *testing.T) {
	app := newBackupSingleTestApp(t)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/api2/extjs/config/d2d-backup/"+testBackupID, nil)
	req.SetPathValue(backupJobType, base64.RawURLEncoding.EncodeToString([]byte(testBackupID)))
	rec := httptest.NewRecorder()

	ExtJsBackupSingleHandler(app)(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, http.StatusOK, rec.Body.String())
	}
	_, err := app.Backup.GetBackup(testBackupID)
	if !errors.Is(err, coredb.ErrBackupNotFound) {
		t.Fatalf("GetBackup error = %v, want ErrBackupNotFound", err)
	}
}

func TestExtJsBackupSingleDeleteReturnsNotFoundForMissingJob(t *testing.T) {
	app := newBackupSingleTestApp(t)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/api2/extjs/config/d2d-backup/"+testMissingBackup, nil)
	req.SetPathValue(backupJobType, base64.RawURLEncoding.EncodeToString([]byte(testMissingBackup)))
	rec := httptest.NewRecorder()

	ExtJsBackupSingleHandler(app)(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, http.StatusNotFound, rec.Body.String())
	}
}
