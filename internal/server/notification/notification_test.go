//go:build linux

package notification

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWriteSpoolFile_PublishesCompleteJSONOnly(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "n1.json")

	if err := writeSpoolFile(path, []byte(`{"ok":true}`)); err != nil {
		t.Fatalf("writeSpoolFile: %v", err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected only the published file, got %d entries", len(entries))
	}
	if entries[0].Name() != "n1.json" {
		t.Fatalf("expected n1.json, got %q", entries[0].Name())
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var v map[string]any
	if err := json.Unmarshal(data, &v); err != nil {
		t.Fatalf("published spool file is not valid JSON: %v", err)
	}
}

func TestWriteSpoolFile_LeavesNoTempOnFailure(t *testing.T) {
	dir := t.TempDir()
	if err := writeSpoolFile(filepath.Join(dir, "missing", "n.json"), []byte("{}")); err == nil {
		t.Fatal("expected an error writing into a nonexistent directory")
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tmp") {
			t.Fatalf("leaked temp spool file %q", e.Name())
		}
	}
}

func TestNormalizeSeverity_ClampsUnknownValues(t *testing.T) {
	for _, valid := range []string{"info", "notice", "warning", "error", "unknown"} {
		if got := normalizeSeverity(valid); got != valid {
			t.Errorf("normalizeSeverity(%q) = %q, want unchanged", valid, got)
		}
	}
	if got := normalizeSeverity("critical"); got != "info" {
		t.Errorf("normalizeSeverity(%q) = %q, want %q", "critical", got, "info")
	}
	if got := normalizeSeverity(""); got != "info" {
		t.Errorf("normalizeSeverity(%q) = %q, want %q", "", got, "info")
	}
}

func TestBuildTemplateNotification_WrapsTemplateMetadataAndUUID(t *testing.T) {
	fields := map[string]string{
		"type":   "d2d-backup",
		"job-id": "job-1",
	}
	tmplData := map[string]any{
		"job-id": "job-1",
		"count":  2,
	}

	n, err := buildTemplateNotification("d2d-backup-ok", tmplData, "info", 1700000000, fields)
	if err != nil {
		t.Fatalf("buildTemplateNotification returned unexpected error: %v", err)
	}
	if n.ID == "" {
		t.Fatal("expected non-empty notification ID")
	}
	if n.Metadata.Severity != "info" {
		t.Errorf("Metadata.Severity = %q, want %q", n.Metadata.Severity, "info")
	}
	if n.Metadata.Timestamp != 1700000000 {
		t.Errorf("Metadata.Timestamp = %d, want %d", n.Metadata.Timestamp, 1700000000)
	}
	if n.Metadata.AdditionalFields["type"] != "d2d-backup" || n.Metadata.AdditionalFields["job-id"] != "job-1" {
		t.Errorf("Metadata.AdditionalFields = %v, want %v", n.Metadata.AdditionalFields, fields)
	}

	var wrapped map[string]templateContent
	if err := json.Unmarshal(n.Content, &wrapped); err != nil {
		t.Fatalf("unmarshal wrapped content: %v", err)
	}
	tc, ok := wrapped["template"]
	if !ok {
		t.Fatalf("wrapped content missing %q key: %s", "template", string(n.Content))
	}
	if tc.TemplateName != "d2d-backup-ok" {
		t.Errorf("TemplateName = %q, want %q", tc.TemplateName, "d2d-backup-ok")
	}

	var decodedData map[string]any
	if err := json.Unmarshal(tc.Data, &decodedData); err != nil {
		t.Fatalf("unmarshal template data: %v", err)
	}
	if decodedData["job-id"] != "job-1" {
		t.Errorf("decoded data job-id = %v, want %q", decodedData["job-id"], "job-1")
	}
	if decodedData["count"] != float64(2) {
		t.Errorf("decoded data count = %v, want %v", decodedData["count"], float64(2))
	}

	other, err := buildTemplateNotification("d2d-backup-ok", tmplData, "info", 1700000000, fields)
	if err != nil {
		t.Fatalf("second buildTemplateNotification returned unexpected error: %v", err)
	}
	if other.ID == n.ID {
		t.Errorf("expected distinct notification IDs, both were %q", n.ID)
	}
}

func TestBuildTemplateNotification_ReturnsErrorOnUnmarshalableData(t *testing.T) {
	n, err := buildTemplateNotification("d2d-backup-ok", map[string]any{"bad": make(chan int)}, "error", 1700000000, nil)
	if err == nil {
		t.Fatal("expected error for unmarshalable template data, got nil")
	}
	if len(n.Content) != 0 {
		t.Errorf("expected empty Content on error, got %q", string(n.Content))
	}
	if n.ID != "" {
		t.Errorf("expected empty ID on error, got %q", n.ID)
	}
}
