//go:build linux

package v1api

import (
	_ "embed"
	"net/http"

	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"
)

//go:embed openapi.json
var openAPISpec []byte

// OpenAPIHandler serves GET /api/v1/openapi.json.
func (a *API) OpenAPIHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			respond.MethodNotAllowed(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(openAPISpec)
	}
}
