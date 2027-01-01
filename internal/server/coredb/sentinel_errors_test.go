//go:build linux

package coredb

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

func openTestCoreStore(t *testing.T) *Store {
	t.Helper()
	db, err := Initialize(context.Background(), filepath.Join(t.TempDir(), "core.db"))
	if err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}
	t.Cleanup(func() {
		_ = db.Close()
	})
	return db
}

func TestDeleteAgentHostMissingReturnsErrAgentHostNotFound(t *testing.T) {
	db := openTestCoreStore(t)
	err := db.DeleteAgentHost(nil, "missing-host")
	if !errors.Is(err, ErrAgentHostNotFound) {
		t.Fatalf("DeleteAgentHost(missing) = %v, want ErrAgentHostNotFound", err)
	}
}

func TestExclusionMissingReturnsErrNotFound(t *testing.T) {
	db := openTestCoreStore(t)

	if _, err := db.GetExclusion("/no/such/path"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetExclusion(missing) = %v, want ErrNotFound", err)
	}

	err := db.UpdateExclusion(nil, Exclusion{Path: "/no/such/path", Comment: "updated"})
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("UpdateExclusion(missing) = %v, want ErrNotFound", err)
	}
}

func TestScriptMissingReturnsErrNotFound(t *testing.T) {
	db := openTestCoreStore(t)

	if _, err := db.GetScript("/no/such/script.sh"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetScript(missing) = %v, want ErrNotFound", err)
	}

	if err := db.DeleteScript(nil, "/no/such/script.sh"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("DeleteScript(missing) = %v, want ErrNotFound", err)
	}
}
