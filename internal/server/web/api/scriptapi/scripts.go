//go:build linux

package scriptapi

import (
	"fmt"
	"net/http"
	"os"

	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"

	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/validate"
)

func D2DScriptHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}

		all, err := app.Script.GetAllScripts()
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		respond.DigestEnvelope(w, all)
	}
}

const scriptDescriptionField = "description"

func ExtJsScriptHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}

		err := r.ParseForm()
		if err != nil {
			respond.Error(w, http.StatusBadRequest, err)
			return
		}

		scriptValue := r.FormValue("script")
		if !validate.IsValidShellScriptWithShebang(scriptValue) {
			respond.BadRequest(w, "invalid script, no shebang detected")
			return
		}

		path, err := validate.SaveScriptToFile(scriptValue)
		if err != nil {
			respond.WriteErrorResponse(w, fmt.Errorf("failed to save script to file: %w", err))
			return
		}

		newScript := coredb.Script{
			Path:        path,
			Description: r.FormValue("description"),
		}

		respond.ExtJSResult[coredb.Script](w, app.Script.CreateScript(newScript))
	}
}

func ExtJsScriptSingleHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut && r.Method != http.MethodGet && r.Method != http.MethodDelete {
			respond.MethodNotAllowed(w, r)
			return
		}

		currentPath := validate.DecodePath(r.PathValue("path"))

		if r.Method == http.MethodPut {
			err := r.ParseForm()
			if err != nil {
				respond.Error(w, http.StatusBadRequest, err)
				return
			}

			if currentPath == "" {
				respond.BadRequest(w, "path is empty")
				return
			}

			scriptValue := r.FormValue("script")
			if !validate.IsValidShellScriptWithShebang(scriptValue) {
				respond.BadRequest(w, "invalid script, no shebang detected")
				return
			}

			script, err := app.Script.GetScript(currentPath)
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			err = validate.UpdateScriptContentToFile(script.Path, scriptValue)
			if err != nil {
				respond.WriteErrorResponse(w, fmt.Errorf("failed to save script to file: %w", err))
				return
			}

			script.Description = r.FormValue("description")

			if delArr, ok := r.Form["delete"]; ok {
				for _, attr := range delArr {
					if attr == scriptDescriptionField {
						script.Description = ""
					}
				}
			}

			respond.ExtJSResult[coredb.Script](w, app.Script.UpdateScript(script))
			return
		}

		if r.Method == http.MethodGet {
			script, err := app.Script.GetScript(currentPath)
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			scriptContent, err := validate.ReadScriptContentFromFile(currentPath)
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			script.Script = scriptContent

			respond.ExtJSOK(w, script)
			return
		}

		if r.Method == http.MethodDelete {
			respond.ExtJSUpdateResult[coredb.Script](w, app.Script.DeleteScript(currentPath), func() {
				if err := os.Remove(currentPath); err != nil && !os.IsNotExist(err) {
					log.Error(err, "")
				}
			})
			return
		}
	}
}
