package notificationapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"

	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
)

type alertDataResponse struct {
	Data    any  `json:"data,omitempty"`
	Success bool `json:"success"`
	Status  int  `json:"status,omitempty"`
}

func applyAlertSettingForm(setting *coredb.AlertSetting, r *http.Request) error {
	if v := r.FormValue("enabled"); v != "" {
		setting.Enabled = v == "1"
	}
	if v := r.FormValue("threshold"); v != "" {
		i, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("invalid threshold %q: %w", v, err)
		}
		setting.Threshold = i
	}
	if v := r.FormValue("severity"); v != "" {
		setting.Severity = v
	}
	if v := r.FormValue("comment"); v != "" {
		setting.Comment = v
	}
	if v := r.FormValue("cooldown-minutes"); v != "" {
		i, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("invalid cooldown-minutes %q: %w", v, err)
		}
		setting.CooldownMinutes = i
	}
	if v := r.FormValue("quiet-days"); v != "" {
		var days []string
		if err := json.Unmarshal([]byte(v), &days); err != nil {
			return fmt.Errorf("invalid quiet-days: %w", err)
		}
		setting.QuietDays = days
	}
	if v := r.FormValue("skip-unscheduled"); v != "" {
		setting.SkipUnscheduled = v == "1"
	}
	if v := r.FormValue("schedule-time"); v != "" {
		setting.ScheduleTime = v
	} else {
		setting.ScheduleTime = ""
	}
	if v := r.FormValue("schedule-window-minutes"); v != "" {
		i, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("invalid schedule-window-minutes %q: %w", v, err)
		}
		setting.ScheduleWindowMinutes = i
	}
	return nil
}

func AlertSettingsHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			settings, err := app.CoreDB.ListAlertSettings(r.Context())
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}
			respond.JSON(w, http.StatusOK, alertDataResponse{
				Data:    settings,
				Success: true,
				Status:  http.StatusOK,
			})
			return
		}

		if r.Method == http.MethodPost || r.Method == http.MethodPut {
			if err := r.ParseForm(); err != nil {
				respond.Error(w, http.StatusBadRequest, err)
				return
			}

			name := r.FormValue("name")
			if name == "" {
				respond.BadRequest(w, "name is required")
				return
			}

			updateAlertSetting(w, r, app, name)
			return
		}

		respond.MethodNotAllowed(w, r)
	}
}

func updateAlertSetting(w http.ResponseWriter, r *http.Request, app *application.Runtime, name string) {
	setting, err := app.CoreDB.GetAlertSetting(r.Context(), name)
	if err != nil {
		respond.WriteErrorResponse(w, fmt.Errorf("alert setting not found: %w", err))
		return
	}

	if err := applyAlertSettingForm(&setting, r); err != nil {
		respond.Error(w, http.StatusBadRequest, err)
		return
	}

	if err := app.CoreDB.UpsertAlertSetting(r.Context(), setting); err != nil {
		respond.WriteErrorResponse(w, err)
		return
	}

	respond.JSON(w, http.StatusOK, alertDataResponse{
		Success: true,
		Status:  http.StatusOK,
	})
}

func AlertSettingSingleHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		name := r.PathValue("name")
		if name == "" {
			respond.BadRequest(w, "name is required")
			return
		}

		if r.Method == http.MethodGet {
			setting, err := app.CoreDB.GetAlertSetting(r.Context(), name)
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}
			respond.JSON(w, http.StatusOK, alertDataResponse{
				Data:    setting,
				Success: true,
				Status:  http.StatusOK,
			})
			return
		}

		if r.Method == http.MethodPut {
			if err := r.ParseForm(); err != nil {
				respond.Error(w, http.StatusBadRequest, err)
				return
			}

			updateAlertSetting(w, r, app, name)
			return
		}

		respond.MethodNotAllowed(w, r)
	}
}

func AlertExclusionsHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			alertType := r.URL.Query().Get("type")
			var exclusions []coredb.AlertExclusion
			var err error

			if alertType != "" {
				exclusions, err = app.CoreDB.ListAlertExclusions(r.Context(), alertType)
			} else {
				exclusions, err = app.CoreDB.ListAllAlertExclusions(r.Context())
			}

			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			respond.JSON(w, http.StatusOK, alertDataResponse{
				Data:    exclusions,
				Success: true,
			})
			return
		}

		if r.Method == http.MethodPost {
			if err := r.ParseForm(); err != nil {
				respond.Error(w, http.StatusBadRequest, err)
				return
			}

			alertType := r.FormValue("alert-type")
			excludeType := r.FormValue("exclude-type")
			excludeValue := r.FormValue("exclude-value")
			comment := r.FormValue("comment")

			if alertType == "" || excludeType == "" || excludeValue == "" {
				respond.BadRequest(w, "alert-type, exclude-type, and exclude-value are required")
				return
			}

			if err := app.CoreDB.CreateAlertExclusion(r.Context(), alertType, excludeType, excludeValue, comment); err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			respond.JSON(w, http.StatusOK, alertDataResponse{
				Success: true,
			})
			return
		}

		respond.MethodNotAllowed(w, r)
	}
}

func AlertExclusionSingleHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		idStr := r.PathValue("id")
		if idStr == "" {
			respond.BadRequest(w, "id is required")
			return
		}

		id, err := strconv.ParseInt(idStr, 10, 64)
		if err != nil {
			respond.BadRequest(w, "invalid id")
			return
		}

		if r.Method == http.MethodDelete {
			if err := app.CoreDB.DeleteAlertExclusion(r.Context(), id); err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			respond.JSON(w, http.StatusOK, alertDataResponse{
				Success: true,
			})
			return
		}

		if r.Method == http.MethodGet {
			exclusion, err := app.CoreDB.GetAlertExclusion(r.Context(), id)
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			respond.JSON(w, http.StatusOK, alertDataResponse{
				Data:    exclusion,
				Success: true,
			})
			return
		}

		respond.MethodNotAllowed(w, r)
	}
}
