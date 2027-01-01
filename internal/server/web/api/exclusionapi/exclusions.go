//go:build linux

package exclusionapi

import (
	"net/http"
	"net/url"
	"strings"

	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"

	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"

	"github.com/pbs-plus/pbs-plus/internal/validate"
)

func D2DExclusionHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}

		if r.Method == http.MethodGet {
			all, err := app.Exclusion.GetAllGlobalExclusions()
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			respond.DigestEnvelope(w, all)
			return
		}
	}
}

func ExtJsExclusionHandler(app *application.Runtime) http.HandlerFunc {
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

		path := strings.TrimSpace(r.FormValue("path"))
		comment := strings.TrimSpace(r.FormValue("comment"))

		if err := validate.ValidateExclusionPath(path); err != nil {
			respond.Error(w, http.StatusBadRequest, err)
			return
		}

		if len(comment) > 1024 {
			respond.BadRequest(w, "comment exceeds maximum length")
			return
		}

		newExclusion := coredb.Exclusion{
			Path:    path,
			Comment: comment,
		}

		respond.ExtJSResult[*coredb.Exclusion](w, app.Exclusion.CreateExclusion(newExclusion))
	}
}

func ExtJsExclusionSingleHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut && r.Method != http.MethodGet && r.Method != http.MethodDelete {
			respond.MethodNotAllowed(w, r)
			return
		}

		pathDecoded, err := url.QueryUnescape(validate.DecodePath(r.PathValue("exclusion")))
		if err != nil {
			respond.Error(w, http.StatusBadRequest, err)
			return
		}

		if err := validate.ValidateExclusionPath(pathDecoded); err != nil {
			respond.Error(w, http.StatusBadRequest, err)
			return
		}

		if r.Method == http.MethodPut {
			err := r.ParseForm()
			if err != nil {
				respond.Error(w, http.StatusBadRequest, err)
				return
			}

			exclusion, err := app.Exclusion.GetExclusion(pathDecoded)
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			newPath := strings.TrimSpace(r.FormValue("path"))
			newComment := strings.TrimSpace(r.FormValue("comment"))

			if newPath != "" {
				if err := validate.ValidateExclusionPath(newPath); err != nil {
					respond.Error(w, http.StatusBadRequest, err)
					return
				}
				exclusion.Path = newPath
			}

			if newComment != "" {
				if len(newComment) > 1024 {
					respond.BadRequest(w, "comment exceeds maximum length")
					return
				}
				exclusion.Comment = newComment
			}

			if delArr, ok := r.Form["delete"]; ok {
				for _, attr := range delArr {
					switch attr {
					case "path":
						exclusion.Path = ""
					case "comment":
						exclusion.Comment = ""
					}
				}
			}

			respond.ExtJSResult[*coredb.Exclusion](w, app.Exclusion.UpdateExclusion(*exclusion))
			return
		}

		if r.Method == http.MethodGet {
			exclusion, err := app.Exclusion.GetExclusion(pathDecoded)
			if err != nil {
				respond.WriteErrorResponse(w, err)
				return
			}

			respond.ExtJSOK(w, exclusion)
			return
		}

		if r.Method == http.MethodDelete {
			respond.ExtJSResult[*coredb.Exclusion](w, app.Exclusion.DeleteExclusion(pathDecoded))
			return
		}
	}
}
