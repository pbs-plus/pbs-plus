//go:build linux

package tokenapi

import (
	"net/http"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"

	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"

	"github.com/pbs-plus/pbs-plus/internal/validate"
)

func D2DTokenHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}

		all, err := app.Token.GetAllTokens()
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		respond.DigestEnvelope(w, all)
	}
}

func ExtJsTokenHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		response := TokenConfigResponse{}
		if r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}

		err := r.ParseForm()
		if err != nil {
			respond.Error(w, http.StatusBadRequest, err)
			return
		}

		newToken := coredb.AgentToken{
			Comment: r.FormValue("comment"),
		}

		duration := time.Hour * 24
		durationStr := strings.TrimSpace(r.FormValue("duration"))
		if durationStr != "" {
			duration, err = time.ParseDuration(durationStr)
			if err != nil {
				respond.Error(w, http.StatusBadRequest, err)
				return
			}
			if duration < 0 {
				respond.BadRequest(w, "duration value cannot be negative")
				return
			}
		}

		err = app.Token.CreateToken(duration, newToken.Comment)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		response.Status = http.StatusOK
		response.Success = true
		respond.JSON(w, http.StatusOK, response)
	}
}

func ExtJsTokenSingleHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		response := TokenConfigResponse{}
		if r.Method != http.MethodPut && r.Method != http.MethodGet && r.Method != http.MethodDelete {
			respond.MethodNotAllowed(w, r)
			return
		}

		if r.Method == http.MethodGet {
			token, err := app.Token.GetToken(validate.DecodePath(r.PathValue("token")))
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			response.Status = http.StatusOK
			response.Success = true
			response.Data = token
			respond.JSON(w, http.StatusOK, response)

			return
		}

		if r.Method == http.MethodDelete {
			token, err := app.Token.GetToken(validate.DecodePath(r.PathValue("token")))
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			err = app.Token.RevokeToken(token)
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			response.Status = http.StatusOK
			response.Success = true
			respond.JSON(w, http.StatusOK, response)
			return
		}
	}
}

type TokenConfigResponse struct {
	Errors  map[string]string `json:"errors"`
	Message string            `json:"message"`
	Data    coredb.AgentToken `json:"data"`
	Status  int               `json:"status"`
	Success bool              `json:"success"`
}
