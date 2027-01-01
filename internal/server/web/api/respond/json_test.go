//go:build linux

package respond

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
)

type sampleExtJSPayload struct {
	Name string `json:"name"`
}

func TestExtJSResultWritesNullDataWireFormat(t *testing.T) {
	rec := httptest.NewRecorder()

	ExtJSResult[any](rec, nil)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	want := `{"errors":null,"message":"","data":null,"status":200,"success":true}`
	if got := strings.TrimSpace(rec.Body.String()); got != want {
		t.Fatalf("body = %s, want %s", got, want)
	}
}

func TestExtJSResultWritesTypedZeroStructData(t *testing.T) {
	rec := httptest.NewRecorder()

	ExtJSResult[sampleExtJSPayload](rec, nil)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	want := `{"errors":null,"message":"","data":{"name":""},"status":200,"success":true}`
	if got := strings.TrimSpace(rec.Body.String()); got != want {
		t.Fatalf("body = %s, want %s", got, want)
	}
}

func TestExtJSResultWritesErrorOnFailure(t *testing.T) {
	rec := httptest.NewRecorder()

	ExtJSResult[any](rec, coredb.ErrBackupNotFound)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusNotFound)
	}
}

func TestExtJSUpdateResultRunsAfterBeforeWritingResponse(t *testing.T) {
	rec := httptest.NewRecorder()
	afterCalled := false
	bodyLenDuringAfter := -1

	ExtJSUpdateResult[any](rec, nil, func() {
		afterCalled = true
		bodyLenDuringAfter = rec.Body.Len()
	})

	if !afterCalled {
		t.Fatalf("after callback was not called on nil error")
	}
	if bodyLenDuringAfter != 0 {
		t.Fatalf("response body len during after = %d, want 0 (after must run before writing response)", bodyLenDuringAfter)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	want := `{"errors":null,"message":"","data":null,"status":200,"success":true}`
	if got := strings.TrimSpace(rec.Body.String()); got != want {
		t.Fatalf("body = %s, want %s", got, want)
	}
}

func TestExtJSUpdateResultSkipsAfterOnError(t *testing.T) {
	rec := httptest.NewRecorder()
	afterCalled := false

	ExtJSUpdateResult[any](rec, coredb.ErrBackupNotFound, func() {
		afterCalled = true
	})

	if afterCalled {
		t.Fatalf("after callback should not run when update returns an error")
	}
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusNotFound)
	}
}

func TestExtJSGetForEditAttachesBatchAndWritesWireFormat(t *testing.T) {
	rec := httptest.NewRecorder()

	ExtJSGetForEdit(rec,
		func() (string, error) { return "job-1", nil },
		func(id string) map[string]any { return map[string]any{"id": id} },
		"notification-batch",
		func(id string) string { return "nightly-" + id },
	)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	want := `{"errors":null,"message":"","data":{"id":"job-1","notification-batch":"nightly-job-1"},"status":200,"success":true}`
	if got := strings.TrimSpace(rec.Body.String()); got != want {
		t.Fatalf("body = %s, want %s", got, want)
	}
}

func TestExtJSGetForEditWritesErrorWhenFetchFails(t *testing.T) {
	rec := httptest.NewRecorder()
	flattenCalled := false

	ExtJSGetForEdit(rec,
		func() (string, error) { return "", coredb.ErrRestoreNotFound },
		func(string) map[string]any {
			flattenCalled = true
			return map[string]any{}
		},
		"notification-batch",
		func(string) string { return "unused" },
	)

	if flattenCalled {
		t.Fatalf("flatten should not run when fetch fails")
	}
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusNotFound)
	}
}
