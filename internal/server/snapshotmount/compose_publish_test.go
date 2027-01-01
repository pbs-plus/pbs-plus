//go:build linux

package snapshotmount

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pbs-plus/pxar/datastore"

	"github.com/pbs-plus/pbs-plus/internal/server/pbspublish"
)

func TestComposePublicationCleansUnfinishedSnapshot(t *testing.T) {
	root := t.TempDir()
	locks := t.TempDir()
	active := t.TempDir()
	restoreDirs := pbspublish.SetRuntimeDirs(locks, active)
	defer restoreDirs()

	if err := os.Mkdir(filepath.Join(root, ".chunks"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, ".lock"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	sourceTime := time.Date(2026, 8, 28, 17, 0, 0, 0, time.UTC)
	sourceDir := filepath.Join(root, "host", "source", DirTime(sourceTime))
	if err := os.MkdirAll(sourceDir, 0o755); err != nil {
		t.Fatal(err)
	}

	publication, err := beginComposePublication(
		"store", root,
		"", "host", "source", sourceTime,
		"target", "host", "composed", "pbs-plus@pbs!local",
	)
	if err != nil {
		t.Fatal(err)
	}
	snapshotDir := publication.SnapshotDir
	groupDir := publication.GroupDir
	if _, err := os.Stat(filepath.Join(groupDir, "owner")); err != nil {
		t.Fatal(err)
	}
	if err := publication.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(snapshotDir); !os.IsNotExist(err) {
		t.Fatal("unfinished snapshot directory remains")
	}
	if _, err := os.Stat(groupDir); !os.IsNotExist(err) {
		t.Fatal("new empty target group remains")
	}
	data, err := os.ReadFile(filepath.Join(active, "store"))
	if err != nil {
		t.Fatal(err)
	}
	var operations []pbspublish.TaskOperations
	if err := json.Unmarshal(data, &operations); err != nil {
		t.Fatal(err)
	}
	if len(operations) != 1 || operations[0].ActiveOperations.Write != 0 {
		t.Fatalf("unexpected active operations: %+v", operations)
	}
}

func TestComposePublicationBeforeSnapshotFailureCleansUp(t *testing.T) {
	root := t.TempDir()
	locks := t.TempDir()
	active := t.TempDir()
	restoreDirs := pbspublish.SetRuntimeDirs(locks, active)
	defer restoreDirs()

	if err := os.Mkdir(filepath.Join(root, ".chunks"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, ".lock"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	sourceTime := time.Date(2026, 8, 28, 17, 0, 0, 0, time.UTC)
	sourceDir := filepath.Join(root, "host", "source", DirTime(sourceTime))
	if err := os.MkdirAll(sourceDir, 0o755); err != nil {
		t.Fatal(err)
	}

	sourceLock, err := pbspublish.AcquireBackupLock(
		"store",
		"",
		filepath.Join("host", "source", DirTime(sourceTime)),
		sourceDir,
		pbspublish.LockExclusive,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sourceLock.Close() }()

	publication, err := beginComposePublication(
		"store", root,
		"", "host", "source", sourceTime,
		"target", "host", "composed", "pbs-plus@pbs!local",
	)
	if err == nil {
		_ = publication.Close()
		t.Fatal("expected beginComposePublication to fail while source snapshot is exclusively locked")
	}
	if !strings.Contains(err.Error(), "lock source snapshot") {
		t.Fatalf("expected error to contain %q, got %v", "lock source snapshot", err)
	}

	targetGroupDir := groupParentDir(root, "target", "host", "composed")
	if _, err := os.Stat(targetGroupDir); !os.IsNotExist(err) {
		t.Fatalf("expected no new target group at %s after BeforeSnapshot failure, stat err=%v", targetGroupDir, err)
	}

	data, err := os.ReadFile(filepath.Join(active, "store"))
	if err != nil {
		t.Fatal(err)
	}
	var operations []pbspublish.TaskOperations
	if err := json.Unmarshal(data, &operations); err != nil {
		t.Fatal(err)
	}
	if len(operations) != 1 || operations[0].ActiveOperations.Write != 0 {
		t.Fatalf("expected zero active writes after BeforeSnapshot failure, got %+v", operations)
	}
}

func TestVerifyComposeSource(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "source.ppxar.didx")
	index := datastore.NewDynamicIndexWriter(0)
	digest := sha256.Sum256([]byte("payload"))
	index.Add(7, digest)
	raw, err := index.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	csum := index.Csum()
	manifest := &datastore.Manifest{
		BackupType: "host",
		BackupID:   "source",
		BackupTime: 1787936400,
		Files: []datastore.BackupFileInfo{{
			Filename:  filepath.Base(path),
			CryptMode: string(datastore.CryptModeNone),
			CSum:      hex.EncodeToString(csum[:]),
			Size:      7,
		}},
	}
	manifestJSON, err := manifest.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	blob, err := datastore.EncodeBlob(nil, manifestJSON)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "index.json.blob"), blob, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := verifyComposeSource(dir, "host", "source", 1787936400, path); err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1]++
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := verifyComposeSource(dir, "host", "source", 1787936400, path); err == nil {
		t.Fatal("corrupt source index was accepted")
	}
}
