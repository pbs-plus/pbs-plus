//go:build linux

package notificationapi

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
)

func TestApplyAlertSettingFormRejectsInvalidValues(t *testing.T) {
	tests := []struct {
		name string
		form url.Values
	}{
		{"invalid threshold", url.Values{"threshold": {"abc"}}},
		{"invalid cooldown-minutes", url.Values{"cooldown-minutes": {"nope"}}},
		{"invalid quiet-days", url.Values{"quiet-days": {"not-json"}}},
		{"invalid schedule-window-minutes", url.Values{"schedule-window-minutes": {"xyz"}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/", strings.NewReader(tt.form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			if err := req.ParseForm(); err != nil {
				t.Fatal(err)
			}
			var setting coredb.AlertSetting
			if err := applyAlertSettingForm(&setting, req); err == nil {
				t.Fatalf("applyAlertSettingForm(%v) succeeded, want error", tt.form)
			}
		})
	}
}

func TestAlertSettingsHandlerRejectsInvalidFormWithoutMutatingSetting(t *testing.T) {
	app := newTestBatchApp(t)
	initial := coredb.AlertSetting{
		Name:                  "disk-full",
		Enabled:               true,
		Threshold:             80,
		Severity:              "warning",
		Comment:               "initial",
		CooldownMinutes:       15,
		QuietDays:             []string{"sun"},
		ScheduleWindowMinutes: 30,
	}
	if err := app.CoreDB.UpsertAlertSetting(t.Context(), initial); err != nil {
		t.Fatalf("seed alert setting: %v", err)
	}

	form := url.Values{
		"name":      {"disk-full"},
		"enabled":   {"0"},
		"threshold": {"not-an-int"},
	}
	rec := doBatchForm(t, AlertSettingsHandler(app), http.MethodPost, "/api2/extjs/config/d2d-alert-settings", form)
	assertErrorEnvelope(t, rec, http.StatusBadRequest)

	got, err := app.CoreDB.GetAlertSetting(t.Context(), "disk-full")
	if err != nil {
		t.Fatalf("GetAlertSetting: %v", err)
	}
	if !got.Enabled || got.Threshold != 80 || got.Comment != "initial" {
		t.Fatalf("setting mutated after 400: got %+v, want enabled=true threshold=80 comment=initial", got)
	}
}

func TestAlertSettingSingleHandlerRejectsInvalidFormWithoutMutatingSetting(t *testing.T) {
	app := newTestBatchApp(t)
	initial := coredb.AlertSetting{
		Name:                  "disk-full",
		Enabled:               true,
		Threshold:             80,
		Severity:              "warning",
		Comment:               "initial",
		CooldownMinutes:       15,
		QuietDays:             []string{"sun"},
		ScheduleWindowMinutes: 30,
	}
	if err := app.CoreDB.UpsertAlertSetting(t.Context(), initial); err != nil {
		t.Fatalf("seed alert setting: %v", err)
	}

	form := url.Values{
		"enabled":   {"0"},
		"threshold": {"not-an-int"},
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/api2/extjs/config/d2d-alert-settings/disk-full", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetPathValue("name", "disk-full")
	rec := httptest.NewRecorder()
	AlertSettingSingleHandler(app)(rec, req)
	assertErrorEnvelope(t, rec, http.StatusBadRequest)

	got, err := app.CoreDB.GetAlertSetting(t.Context(), "disk-full")
	if err != nil {
		t.Fatalf("GetAlertSetting: %v", err)
	}
	if !got.Enabled || got.Threshold != 80 || got.Comment != "initial" {
		t.Fatalf("setting mutated after 400: got %+v, want enabled=true threshold=80 comment=initial", got)
	}
}

func TestAlertExclusionHandlersReturn400OnInvalidInput(t *testing.T) {
	app := &application.Runtime{}

	postRec := doBatchForm(t, AlertExclusionsHandler(app), http.MethodPost, "/api2/extjs/config/d2d-alert-exclusions", url.Values{
		"alert-type": {"disk-full"},
	})
	assertErrorEnvelope(t, postRec, http.StatusBadRequest)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api2/extjs/config/d2d-alert-exclusions/not-an-int", nil)
	req.SetPathValue("id", "not-an-int")
	singleRec := httptest.NewRecorder()
	AlertExclusionSingleHandler(app)(singleRec, req)
	assertErrorEnvelope(t, singleRec, http.StatusBadRequest)
}
