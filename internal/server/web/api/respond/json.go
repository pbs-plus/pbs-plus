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

type ExtJSResponse[T any] struct {
	Errors  map[string]string `json:"errors"`
	Message string            `json:"message"`
	Data    T                 `json:"data"`
	Status  int               `json:"status"`
	Success bool              `json:"success"`
}

func ExtJSOK[T any](w http.ResponseWriter, data T) {
	JSON(w, http.StatusOK, ExtJSResponse[T]{
		Data:    data,
		Status:  http.StatusOK,
		Success: true,
	})
}

func extJSEmptyOK[T any](w http.ResponseWriter) {
	var zero T
	ExtJSOK(w, zero)
}

func ExtJSResult[T any](w http.ResponseWriter, err error) {
	if err != nil {
		WriteErrorResponse(w, err)
		return
	}
	extJSEmptyOK[T](w)
}

func ExtJSUpdateResult[T any](w http.ResponseWriter, err error, after func()) {
	if err != nil {
		WriteErrorResponse(w, err)
		return
	}
	after()
	extJSEmptyOK[T](w)
}

func ExtJSGetForEdit[T any](w http.ResponseWriter, fetch func() (T, error), flatten func(T) map[string]any, batchField string, getBatch func(T) string) {
	item, err := fetch()
	if err != nil {
		WriteErrorResponse(w, err)
		return
	}
	flat := flatten(item)
	flat[batchField] = getBatch(item)
	ExtJSOK(w, flat)
}
