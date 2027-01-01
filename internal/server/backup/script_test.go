//go:build linux

package backup

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/proxmox/tasklog"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
)

func newPostScriptTestRuntime(t *testing.T, job coredb.Backup) (*application.Runtime, *coredb.Store) {
	t.Helper()

	t.Cleanup(tasklog.UseTaskDir(t.TempDir()))

	db, err := coredb.Initialize(t.Context(), filepath.Join(t.TempDir(), "core.db"))
	if err != nil {
		t.Fatalf("init coredb: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	if err := db.CreateTarget(nil, job.Target); err != nil {
		t.Fatalf("create target: %v", err)
	}
	if err := db.CreateBackup(nil, job); err != nil {
		t.Fatalf("create backup: %v", err)
	}

	return &application.Runtime{Ctx: t.Context(), CoreDB: db}, db
}

func newPostScriptTestJob(t *testing.T, id, scriptPath string) coredb.Backup {
	t.Helper()

	return coredb.Backup{
		ID:         id,
		Store:      "store",
		PostScript: scriptPath,
		Target: coredb.Target{
			Name:   "local-" + id,
			Type:   coredb.TargetTypeFilesystem,
			Access: coredb.FilesystemAccessLocal,
			Path:   t.TempDir(),
		},
	}
}

func TestRunPostScriptRunsWhenJobContextCanceled(t *testing.T) {
	dir := t.TempDir()
	markerPath := filepath.Join(dir, "ran.txt")
	scriptPath := filepath.Join(dir, "post.sh")
	script := "#!/bin/sh\nprintf ran > " + markerPath + "\n"
	if err := os.WriteFile(scriptPath, []byte(script), 0o700); err != nil {
		t.Fatalf("write post script: %v", err)
	}

	job := newPostScriptTestJob(t, "post-job-canceled", scriptPath)
	app, db := newPostScriptTestRuntime(t, job)

	jobCtx, jobCancel := context.WithCancel(context.Background())
	jobCancel()

	b := &backupJob{
		logger:   log.NewDiscard(),
		job:      job,
		workerID: "host/test/post-job-canceled",
		app:      app,
	}

	b.runPostScript(jobCtx, true, 0)

	got, err := os.ReadFile(markerPath)
	if err != nil {
		t.Fatalf("expected post-script marker file to exist when job ctx is canceled: %v", err)
	}
	if string(got) != "ran" {
		t.Fatalf("marker content = %q, want %q", string(got), "ran")
	}

	stored, err := db.GetBackup(job.ID)
	if err != nil {
		t.Fatalf("get backup after post-script: %v", err)
	}
	if stored.History.LastRunUpid == "" {
		t.Fatal("expected post-script task UPID to be recorded in backup history")
	}
}

func TestRunPostScriptRunsWhenAppIsNil(t *testing.T) {
	t.Cleanup(tasklog.UseTaskDir(t.TempDir()))

	dir := t.TempDir()
	markerPath := filepath.Join(dir, "ran.txt")
	scriptPath := filepath.Join(dir, "post.sh")
	script := "#!/bin/sh\nprintf ran > " + markerPath + "\n"
	if err := os.WriteFile(scriptPath, []byte(script), 0o700); err != nil {
		t.Fatalf("write post script: %v", err)
	}

	jobCtx, jobCancel := context.WithCancel(context.Background())
	jobCancel()

	b := &backupJob{
		logger:   log.NewDiscard(),
		job:      coredb.Backup{ID: "post-nil-app", PostScript: scriptPath},
		workerID: "host/test/post-nil-app",
	}

	b.runPostScript(jobCtx, true, 0)

	got, err := os.ReadFile(markerPath)
	if err != nil {
		t.Fatalf("expected post-script marker file to exist when app is nil and job ctx is canceled: %v", err)
	}
	if string(got) != "ran" {
		t.Fatalf("marker content = %q, want %q", string(got), "ran")
	}
}

func TestRunPostScriptCancelsOnAppContextCancel(t *testing.T) {
	dir := t.TempDir()
	startedPath := filepath.Join(dir, "started")
	startedTmpPath := startedPath + ".tmp"
	scriptPath := filepath.Join(dir, "post.sh")
	script := "#!/bin/sh\nsleep 60 &\necho $! > " + startedTmpPath + "\nmv " + startedTmpPath + " " + startedPath + "\nwait\n"
	if err := os.WriteFile(scriptPath, []byte(script), 0o700); err != nil {
		t.Fatalf("write post script: %v", err)
	}

	appCtx, appCancel := context.WithCancel(context.Background())
	defer appCancel()

	job := newPostScriptTestJob(t, "post-app-canceled", scriptPath)
	app, _ := newPostScriptTestRuntime(t, job)
	app.Ctx = appCtx

	b := &backupJob{
		logger:   log.NewDiscard(),
		job:      job,
		workerID: "host/test/post-app-canceled",
		app:      app,
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runPostScript(context.Background(), true, 0)
	}()

	startDeadline := time.NewTimer(5 * time.Second)
	defer startDeadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		if _, err := os.Stat(startedPath); err == nil {
			break
		}
		select {
		case <-done:
			t.Fatal("runPostScript returned before post-script started")
		case <-startDeadline.C:
			t.Fatal("timed out waiting for post-script to start")
		case <-ticker.C:
		}
	}

	rawPID, err := os.ReadFile(startedPath)
	if err != nil {
		t.Fatalf("read child pid: %v", err)
	}
	childPID, err := strconv.Atoi(strings.TrimSpace(string(rawPID)))
	if err != nil || childPID <= 0 {
		t.Fatalf("invalid child pid %q: %v", string(rawPID), err)
	}
	t.Cleanup(func() { _ = syscall.Kill(childPID, syscall.SIGKILL) })

	appCancel()

	cancelDeadline := time.NewTimer(5 * time.Second)
	defer cancelDeadline.Stop()
	select {
	case <-done:
	case <-cancelDeadline.C:
		t.Fatal("runPostScript did not cancel promptly when app.Ctx was canceled")
	}

	killDeadline := time.NewTimer(2 * time.Second)
	defer killDeadline.Stop()
	killTicker := time.NewTicker(10 * time.Millisecond)
	defer killTicker.Stop()

	for {
		err := syscall.Kill(childPID, 0)
		if errors.Is(err, syscall.ESRCH) {
			break
		}
		select {
		case <-killDeadline.C:
			t.Fatalf("child pid %d still alive after app.Ctx cancel: kill(0) = %v, want ESRCH", childPID, err)
		case <-killTicker.C:
		}
	}
}
