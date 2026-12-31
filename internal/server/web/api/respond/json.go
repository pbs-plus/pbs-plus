//go:build linux

package respond

import (
	"encoding/json"
	"net/http"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/web/api/digest"
)

func JSON(w http.ResponseWriter, status int, v any) {
	if status <= 0 {
		status = http.StatusOK
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Error(err, "")
	}
}

type digestEnvelope struct {
	Data    any    `json:"data"`
	Digest  string `json:"digest"`
	Success bool   `json:"success"`
}

func DigestEnvelope(w http.ResponseWriter, data any) {
	d, err := digest.Calculate(data)
	if err != nil {
		WriteErrorResponse(w, err)
		return
	}
	JSON(w, http.StatusOK, digestEnvelope{
		Data:    data,
		Digest:  d,
		Success: true,
	})
}
