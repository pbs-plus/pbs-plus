//go:build linux

package tasklog

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/pbs-plus/pbs-plus/internal/proxmox"
)

func setupTaskDirs(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("PBS_PLUS_TEST_TASKS", dir)
	origTaskDir, origActive, origArchive, origLock := taskDir, activeTasks, archivePath, lockPath
	taskDir, activeTasks, archivePath, lockPath = dir, filepath.Join(dir, "active"), filepath.Join(dir, "archive"), filepath.Join(dir, ".active.lock")
	t.Cleanup(func() {
		taskDir, activeTasks, archivePath, lockPath = origTaskDir, origActive, origArchive, origLock
	})
}

func TestWorkerTask_Lifecycle(t *testing.T) {
	setupTaskDirs(t)

	wt, err := NewWorkerTask("pbsplus", "test", "abc")
	if err != nil {
		t.Fatal(err)
	}
	upid := wt.UPID()

	active, err := readTaskFile(activeTasks)
	if err != nil {
		t.Fatal(err)
	}
	if len(active) != 1 || active[0].UPID != upid || active[0].State != nil {
		t.Fatalf("active = %#v, want single running %s", active, upid)
	}

	wt.LogString("working")
	wt.CloseErr(fmt.Errorf("boom"))

	active, err = readTaskFile(activeTasks)
	if err != nil {
		t.Fatal(err)
	}
	if len(active) != 0 {
		t.Fatalf("active after close = %#v, want empty", active)
	}

	arch, err := readTaskFile(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(arch) != 1 || arch[0].UPID != upid || arch[0].State == nil || arch[0].State.Status != StatusError {
		t.Fatalf("archive = %#v, want finished error entry for %s", arch, upid)
	}

	state, err := ReadStatusFromLog(upid)
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != StatusError || state.Message != "boom" {
		t.Fatalf("ReadStatusFromLog = %#v, want error boom", state)
	}

	task, err := GetTaskByUPID(t.Context(), upid)
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != "stopped" || task.ExitStatus != "boom" {
		t.Fatalf("GetTaskByUPID = %#v, want stopped/boom", task)
	}
}

func TestReopenWorkerTaskReusesRegisteredTask(t *testing.T) {
	setupTaskDirs(t)

	created, err := NewWorkerTask("pbsplus", "compose", "queued")
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := ReopenWorkerTask(created.UPID())
	if err != nil {
		t.Fatal(err)
	}
	if reopened != created {
		t.Fatal("reopened task did not reuse registered worker")
	}
	reopened.LogString("started")
	reopened.CloseOK()
}

func TestRequestAbortRunsHooks(t *testing.T) {
	setupTaskDirs(t)

	task, err := NewWorkerTask("pbsplus", "compose", "abort")
	if err != nil {
		t.Fatal(err)
	}
	early := make(chan struct{}, 1)
	task.OnAbort(func() { early <- struct{}{} })
	task.RequestAbort()
	select {
	case <-early:
	case <-time.After(3 * time.Second):
		t.Fatal("registered abort hook did not run")
	}

	late := make(chan struct{}, 1)
	task.OnAbort(func() { late <- struct{}{} })
	select {
	case <-late:
	case <-time.After(3 * time.Second):
		t.Fatal("hook registered after abort did not run")
	}
	if !task.AbortRequested() {
		t.Fatal("abort was not recorded")
	}

	found, ok := LookupTask(task.UPID())
	if !ok || found != task {
		t.Fatal("LookupTask did not return the live task")
	}
	task.CloseErr(errors.New("aborted"))
}

func TestQueuedTask_CloseRemovesTaskWithoutArchiving(t *testing.T) {
	setupTaskDirs(t)

	queued, err := NewQueuedTask(t.Context(), "backup", "abc", true)
	if err != nil {
		t.Fatal(err)
	}
	upid := queued.UPID()

	if got := QueuedState(upid); got != "QUEUED: job started from web UI" {
		t.Fatalf("QueuedState = %q, want queued message", got)
	}

	r, ok := ResolveHistoryFields(t.Context(), upid)
	if !ok || r.State != "QUEUED: job started from web UI" {
		t.Fatalf("ResolveHistoryFields = %+v, %v; want queued state", r, ok)
	}

	queued.LogString("pre-start output")
	if got := QueuedState(upid); got != "RUNNING: task output" {
		t.Fatalf("QueuedState after output = %q, want running state", got)
	}
	r, ok = ResolveHistoryFields(t.Context(), upid)
	if !ok || r.State != "RUNNING: task output" {
		t.Fatalf("ResolveHistoryFields after output = %+v, %v; want running state", r, ok)
	}

	queued.SetState("RUNNING: post-backup script")
	if got := QueuedState(upid); got != "RUNNING: post-backup script" {
		t.Fatalf("QueuedState = %q, want running post-script state", got)
	}
	r, ok = ResolveHistoryFields(t.Context(), upid)
	if !ok || r.State != "RUNNING: post-backup script" {
		t.Fatalf("ResolveHistoryFields = %+v, %v; want running post-script state", r, ok)
	}

	active, err := readTaskFile(activeTasks)
	if err != nil {
		t.Fatal(err)
	}
	if len(active) != 1 || active[0].UPID != upid || active[0].State != nil {
		t.Fatalf("active = %#v, want single running %s", active, upid)
	}
	listed, err := ListTasks(true)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 1 || listed[0].UPID != upid || listed[0].State != nil {
		t.Fatalf("ListTasks(true) = %#v, want single running %s", listed, upid)
	}

	queued.Close()

	active, err = readTaskFile(activeTasks)
	if err != nil {
		t.Fatal(err)
	}
	if len(active) != 0 {
		t.Fatalf("active after close = %#v, want empty", active)
	}
	archive, err := readTaskFile(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(archive) != 0 {
		t.Fatalf("archive after close = %#v, want empty", archive)
	}
	path, err := UPIDLogPath(upid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("queued task log still exists: %v", err)
	}
	if got := QueuedState(upid); got != "" {
		t.Fatalf("QueuedState after close = %q, want empty", got)
	}
}

func TestReconcile_FoldsDeadWorkers(t *testing.T) {
	setupTaskDirs(t)

	dead := NewTask("pbsplus", "dead", "x")
	dead.PID = 999999999
	dead.PStart = 1
	upid := dead.GenerateUPID()

	path := filepath.Join(taskDir, fmt.Sprintf("%02X", dead.PStart&0xFF), upid)
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	logLine := time.Now().Add(-time.Minute).Format(time.RFC3339) + ": TASK OK\n"
	if err := os.WriteFile(path, []byte(logLine), 0644); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(activeTasks, []byte(upid+"\n"), 0660); err != nil {
		t.Fatal(err)
	}

	if err := Reconcile(""); err != nil {
		t.Fatal(err)
	}

	active, err := readTaskFile(activeTasks)
	if err != nil {
		t.Fatal(err)
	}
	if len(active) != 0 {
		t.Fatalf("active = %#v, want empty after reconcile", active)
	}
	arch, err := readTaskFile(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(arch) != 1 || arch[0].State == nil || arch[0].State.Status != StatusOK {
		t.Fatalf("archive = %#v, want folded OK entry", arch)
	}
}

func TestReconcileKeepsLiveForeignWorker(t *testing.T) {
	setupTaskDirs(t)

	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestTasklogHelperProcess$")
	cmd.Env = append(os.Environ(), "GO_WANT_TASKLOG_HELPER_PROCESS=1")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	ready, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || ready != "ready\n" {
		t.Fatalf("foreign worker ready = %q, %v", ready, err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})

	pstart, err := processStartTime(cmd.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	task := NewTask("pbs", "backup", "foreign")
	task.PID = cmd.Process.Pid
	task.PStart = pstart
	upid := task.GenerateUPID()

	path, err := UPIDLogPath(upid)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(time.Now().Format(time.RFC3339)+": TASK OK\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(activeTasks, []byte(upid+"\n"), 0660); err != nil {
		t.Fatal(err)
	}

	if err := Reconcile(""); err != nil {
		t.Fatal(err)
	}
	active, err := readTaskFile(activeTasks)
	if err != nil {
		t.Fatal(err)
	}
	if len(active) != 1 || active[0].UPID != upid {
		t.Fatalf("active = %#v, want live foreign task %s retained", active, upid)
	}
	archive, err := readTaskFile(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(archive) != 0 {
		t.Fatalf("archive = %#v, want empty: the owning process archives its own task", archive)
	}

	resolved, err := GetTaskByUPID(t.Context(), upid)
	if err != nil {
		t.Fatal(err)
	}
	if resolved.Status != "stopped" || resolved.ExitStatus != "OK" {
		t.Fatalf("GetTaskByUPID = %#v, want stopped/OK", resolved)
	}
}

func TestTasklogHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_TASKLOG_HELPER_PROCESS") != "1" {
		return
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "unix", controlSocketPath())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	if _, err := fmt.Fprintln(os.Stdout, "ready"); err != nil {
		t.Fatal(err)
	}

	conn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := bufio.NewReader(conn).ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprint(conn, "OK: false\n"); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentInterop_ExternalFlock(t *testing.T) {
	setupTaskDirs(t)

	ext, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0660)
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(ext.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		wt, err := NewWorkerTask("pbsplus", "interop", "z")
		if err != nil {
			done <- err
			return
		}
		wt.CloseOK()
		done <- nil
	}()

	select {
	case err := <-done:
		t.Fatalf("NewWorkerTask finished while external lock held: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	if err := syscall.Flock(int(ext.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("NewWorkerTask never completed after lock release")
	}

	active, err := readTaskFile(activeTasks)
	if err != nil {
		t.Fatal(err)
	}
	if len(active) != 0 {
		t.Fatalf("active = %#v, want empty", active)
	}
}

func TestConcurrentWorkers(t *testing.T) {
	setupTaskDirs(t)

	const n = 16
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			wt, err := NewWorkerTask("pbsplus", "conc", fmt.Sprintf("w%d", i))
			if err != nil {
				errs <- err
				return
			}
			wt.LogString("hello")
			if i%2 == 0 {
				wt.CloseOK()
			} else {
				wt.CloseWarn(2)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	active, err := readTaskFile(activeTasks)
	if err != nil {
		t.Fatal(err)
	}
	if len(active) != 0 {
		t.Fatalf("active = %#v, want empty", active)
	}
	arch, err := readTaskFile(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(arch) != n {
		t.Fatalf("archive entries = %d, want %d", len(arch), n)
	}

	listed, err := ListTasks(false)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != n {
		t.Fatalf("ListTasks = %d, want %d", len(listed), n)
	}
}

func TestEncodeToHexEscapes(t *testing.T) {
	cases := map[string]string{
		"plain":       "plain",
		"has.dots":    "has.dots",
		"under_score": "under_score",
		"a/b":         "a-b",
		":":           "\\x3a",
		"sp ace":      "sp\\x20ace",
		".leading":    "\\x2eleading",
		"mid.dle":     "mid.dle",
		"héllo":       "h\\xc3\\xa9llo",
	}
	for in, want := range cases {
		if got := proxmox.EncodeToHexEscapes(in); got != want {
			t.Errorf("escape(%q) = %q, want %q", in, got, want)
		}
	}
}

// pbsUPIDRegex is PBS's PROXMOX_UPID_REGEX from proxmox-schema/src/upid.rs,
// verbatim, translated to RE2 syntax.
const pbsUPIDRegex = `^UPID:([a-zA-Z0-9]([a-zA-Z0-9\-]*[a-zA-Z0-9])?):([0-9A-Fa-f]{8}):` +
	`([0-9A-Fa-f]{8,9}):([0-9A-Fa-f]{8,16}):([0-9A-Fa-f]{8}):` +
	`([^:\s]+):([^:\s]*):([^:\s]+):$`

func TestPBSRegexAcceptsOurUPIDs(t *testing.T) {
	re := regexp.MustCompile(pbsUPIDRegex)

	wids := []string{
		formatTestWid("ds.store", "backup", "host.example.com"),
		formatTestWid("ds", "mtf-", "id"),
		"mtfscan-abc123",
		"",
	}
	nodes := []string{"pbsplus", "pbsplusgen-queue", "pbsplusgen-ok", "pbsplusgen-error"}
	for _, node := range nodes {
		for _, wid := range wids {
			task := NewTask(node, "backup", wid)
			if !re.MatchString(task.UPID) {
				t.Errorf("PBS regex rejects %q (wid %q)", task.UPID, wid)
			}
		}
	}
}

func formatTestWid(store, prefix, id string) string {
	return proxmox.EncodeToHexEscapes(store) +
		proxmox.EncodeToHexEscapes(":") +
		prefix + proxmox.EncodeToHexEscapes(id)
}

// pbsParseStatusLine is PBS's parse_worker_status_line: splitn(3, ' ').
func pbsParseStatusLine(t *testing.T, line string) (string, *TaskState) {
	t.Helper()
	data := strings.SplitN(line, " ", 3)
	switch len(data) {
	case 1:
		return data[0], nil
	case 3:
		endtime, err := strconv.ParseInt(data[1], 16, 64)
		if err != nil {
			t.Fatal(err)
		}
		st, err := FromEndtimeAndMessage(endtime, data[2])
		if err != nil {
			t.Fatal(err)
		}
		return data[0], &st
	default:
		t.Fatalf("PBS parser rejects line %q", line)
		return "", nil
	}
}

func TestStatusLinePBSInterop(t *testing.T) {
	upid := "UPID:pbsplus:0000ABCD:000000AB:00001234:56789ABC:backup:ds\\x3astore:plus-user@pbs!server:"

	states := []TaskState{
		{Status: StatusOK, EndTime: 0x12345678},
		{Status: StatusWarning, EndTime: 0x12345678, WarnCount: 3},
		{Status: StatusError, EndTime: 0x12345678, Message: "mount failed at /mnt/data: no such file"},
		{Status: StatusUnknown, EndTime: 0x12345678},
	}
	for _, st := range states {
		line := strings.TrimRight(RenderStatusLine(upid, &st), "\n")

		gotUPID, gotState := pbsParseStatusLine(t, line)
		if gotUPID != upid {
			t.Errorf("PBS parser got upid %q, want %q", gotUPID, upid)
		}
		if gotState == nil || gotState.Status != st.Status || gotState.EndTime != st.EndTime ||
			gotState.Message != st.Message || gotState.WarnCount != st.WarnCount {
			t.Errorf("PBS parser roundtrip: got %+v, want %+v (line %q)", gotState, st, line)
		}

		ourUPID, ourState, err := ParseStatusLine(line)
		if err != nil || ourUPID != upid || ourState == nil ||
			ourState.Status != st.Status || ourState.Message != st.Message {
			t.Errorf("our parser: %v %+v for line %q", err, ourState, line)
		}
	}

	upidOnly := strings.TrimRight(RenderStatusLine(upid, nil), "\n")
	got, st := pbsParseStatusLine(t, upidOnly)
	if got != upid || st != nil {
		t.Errorf("running-entry roundtrip failed: %q %+v", got, st)
	}
}

func TestReadStatusFromLogPBSFindMapSemantics(t *testing.T) {
	setupTaskDirs(t)

	wt, err := NewWorkerTask("pbsplus", "findmap", "f")
	if err != nil {
		t.Fatal(err)
	}
	ts := time.Now().Format(time.RFC3339)
	wt.mu.Lock()
	_, _ = wt.file.WriteString(ts + ": TASK WARNINGS: notanumber\n")
	_, _ = wt.file.WriteString(ts + ": TASK ERROR: real failure\n")
	wt.mu.Unlock()

	state, err := ReadStatusFromLog(wt.UPID())
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != StatusError || state.Message != "real failure" {
		t.Fatalf("ReadStatusFromLog = %+v, want error 'real failure'", state)
	}

	unregisterWorker(wt.Task.TaskID)
	task, err := GetTaskByUPID(t.Context(), wt.UPID())
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != "stopped" || task.ExitStatus != "real failure" {
		t.Fatalf("GetTaskByUPID = %+v, want stopped/real failure", task)
	}

	if err := Reconcile(""); err != nil {
		t.Fatal(err)
	}
	archive, err := os.ReadFile(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(archive), wt.UPID()+" ") {
		t.Fatalf("archive = %q, want %q", archive, wt.UPID())
	}
}

func TestControlSocketPBSProtocol(t *testing.T) {
	setupTaskDirs(t)

	wt, err := NewWorkerTask("pbsplus", "ctrl", "c")
	if err != nil {
		t.Fatal(err)
	}

	var dialer net.Dialer
	conn, err := dialer.DialContext(t.Context(), "unix", controlSocketPath())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cerr := conn.Close(); cerr != nil {
			t.Fatal(cerr)
		}
	}()

	send := func(line string) string {
		t.Helper()
		if _, err := conn.Write([]byte(line + "\n")); err != nil {
			t.Fatal(err)
		}
		rd := bufio.NewReader(conn)
		reply, err := rd.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(reply)
	}

	reply := send(`{"command":"worker-task-status","args":{"upid":"` + wt.UPID() + `"}}`)
	if reply != "OK: true" {
		t.Fatalf("status reply = %q, want OK: true", reply)
	}

	reply = send(`{"command":"worker-task-abort","args":{"upid":"` + wt.UPID() + `"}}`)
	if reply != "OK: null" {
		t.Fatalf("abort reply = %q, want OK: null", reply)
	}
	if !wt.AbortRequested() {
		t.Fatal("abort command did not set abort flag")
	}

	foreign := NewTask("pbsplus", "other", "o")
	foreign.PID = os.Getpid() + 1
	reply = send(`{"command":"worker-task-status","args":{"upid":"` + foreign.GenerateUPID() + `"}}`)
	if !strings.HasPrefix(reply, "ERROR:") {
		t.Fatalf("foreign upid reply = %q, want ERROR", reply)
	}
}

func TestFindNewWorkerTask(t *testing.T) {
	setupTaskDirs(t)

	workerID := FormatWorkerID("store", "host-", "node")
	existing, err := NewWorkerTask("pbsplus", "backup", workerID)
	if err != nil {
		t.Fatal(err)
	}
	defer existing.CloseOK()

	before, err := SnapshotWorkerUPIDs("backup", workerID)
	if err != nil {
		t.Fatal(err)
	}

	other, err := NewWorkerTask("pbsplus", "backup", FormatWorkerID("store", "host-", "other"))
	if err != nil {
		t.Fatal(err)
	}
	defer other.CloseOK()

	queued, err := NewQueuedTask(t.Context(), "backup", workerID, false)
	if err != nil {
		t.Fatal(err)
	}
	defer queued.Close()

	created, err := NewWorkerTask("pbsplus", "backup", workerID)
	if err != nil {
		t.Fatal(err)
	}
	defer created.CloseOK()

	task, found, err := FindNewWorkerTask("backup", workerID, before)
	if err != nil {
		t.Fatal(err)
	}
	if !found || task.UPID != created.UPID() {
		t.Fatalf("FindNewWorkerTask = (%#v, %t), want %q", task, found, created.UPID())
	}
}

func TestFindNewWorkerTaskRejectsAmbiguity(t *testing.T) {
	setupTaskDirs(t)

	workerID := FormatWorkerID("store", "host-", "node")
	before, err := SnapshotWorkerUPIDs("backup", workerID)
	if err != nil {
		t.Fatal(err)
	}

	first, err := NewWorkerTask("pbsplus", "backup", workerID)
	if err != nil {
		t.Fatal(err)
	}
	defer first.CloseOK()

	second, err := NewWorkerTask("pbsplus", "backup", workerID)
	if err != nil {
		t.Fatal(err)
	}
	defer second.CloseOK()

	if _, _, err := FindNewWorkerTask("backup", workerID, before); err == nil {
		t.Fatal("FindNewWorkerTask accepted ambiguous tasks")
	}
}

func TestSanitizeMessage(t *testing.T) {
	cases := []struct {
		name, in, want string
	}{
		{name: "passthrough", in: "all good", want: "all good"},
		{name: "utf8 preserved", in: "gr\u00f6\u00dfe 100 \u20ac", want: "gr\u00f6\u00dfe 100 \u20ac"},
		{name: "tab preserved", in: "a\tb", want: "a\tb"},
		{name: "invalid bytes escaped", in: "type=\xdc\xbd\xaf\xca", want: "type=\u073d\\xaf\\xca"},
		{name: "newline escaped", in: "line one\nline two", want: "line one\\x0aline two"},
		{name: "carriage return escaped", in: "a\rb", want: "a\\x0db"},
		{name: "nul escaped", in: "a\x00b", want: "a\\x00b"},
		{name: "del escaped", in: "a\x7fb", want: "a\\x7fb"},
		{name: "empty", in: "", want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := SanitizeMessage(tc.in)
			if got != tc.want {
				t.Fatalf("SanitizeMessage(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}

	long := strings.Repeat("x", maxMessageLen+100)
	got := SanitizeMessage(long)
	if !utf8.ValidString(got) || len(got) > maxMessageLen+len("...[truncated]") {
		t.Fatalf("truncation failed: len=%d valid=%t", len(got), utf8.ValidString(got))
	}
	if !strings.HasSuffix(got, "...[truncated]") {
		t.Fatalf("missing truncation marker: %q", got[len(got)-40:])
	}
	longUTF8 := strings.Repeat("\u00e9", maxMessageLen)
	if got := SanitizeMessage(longUTF8); !utf8.ValidString(got) {
		t.Fatal("rune-boundary truncation produced invalid UTF-8")
	}
}

func TestTaskWriteGuardrails(t *testing.T) {
	setupTaskDirs(t)

	badErr := fmt.Errorf("read TAPE descriptor: mtf: corrupt block header (type=%s): boom\nsecond line", string([]byte{0xdc, 0xbd, 0xaf, 0xca}))

	wt, err := NewWorkerTask("pbsplus", "test", "guard")
	if err != nil {
		t.Fatal(err)
	}
	wt.LogString("progress " + string([]byte{0xff, 0xfe}))
	wt.CloseErr(badErr)

	logPath, err := UPIDLogPath(wt.UPID())
	if err != nil {
		t.Fatal(err)
	}
	logData, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	if !utf8.Valid(logData) {
		t.Fatal("task log contains invalid UTF-8")
	}
	for i, line := range strings.Split(string(logData), "\n") {
		if strings.Contains(line, "\r") {
			t.Fatalf("task log line %d contains bare CR", i)
		}
	}

	arch, err := readTaskFile(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(arch) != 1 || arch[0].State == nil || arch[0].State.Status != StatusError {
		t.Fatalf("archive = %#v, want one error entry", arch)
	}
	msg := arch[0].State.Message
	if !utf8.ValidString(msg) || strings.ContainsAny(msg, "\n\r") {
		t.Fatalf("archived message unsafe: %q", msg)
	}
	if !strings.Contains(msg, "\\xaf\\xca") {
		t.Fatalf("archived message lost escaped bytes: %q", msg)
	}
	if !strings.Contains(msg, "\\x0asecond line") {
		t.Fatalf("archived message lost escaped newline: %q", msg)
	}

	line := RenderStatusLine(arch[0].UPID, arch[0].State)
	upidStr, state, err := ParseStatusLine(strings.TrimRight(line, "\n"))
	if err != nil {
		t.Fatalf("round-trip parse failed: %v (line %q)", err, line)
	}
	if upidStr != arch[0].UPID || state == nil || state.Status != StatusError || state.Message != msg {
		t.Fatalf("round trip = %q, %#v", upidStr, state)
	}

	wt2, err := NewWorkerTask("pbsplus", "test", "guard2")
	if err != nil {
		t.Fatal(err)
	}
	wt2.CloseErr(fmt.Errorf(""))
	line = RenderStatusLine(wt2.UPID(), &TaskState{Status: StatusError, Message: ""})
	if _, state, err := ParseStatusLine(strings.TrimRight(line, "\n")); err != nil || state == nil || state.Message == "" {
		t.Fatalf("empty-message guard failed: line %q err %v state %#v", line, err, state)
	}
}

func TestReopenWorkerTaskCreatesWorldReadableLogFile(t *testing.T) {
	setupTaskDirs(t)
	oldMask := syscall.Umask(0)
	t.Cleanup(func() { syscall.Umask(oldMask) })

	upid := NewTask("pbsplus", "test", "reopen-mode").UPID
	wt, err := ReopenWorkerTask(upid)
	if err != nil {
		t.Fatalf("ReopenWorkerTask: %v", err)
	}
	wt.CloseOK()

	logPath, err := UPIDLogPath(upid)
	if err != nil {
		t.Fatalf("UPIDLogPath: %v", err)
	}
	fileInfo, err := os.Stat(logPath)
	if err != nil {
		t.Fatalf("stat log file: %v", err)
	}
	if got := fileInfo.Mode().Perm(); got != 0o644 {
		t.Fatalf("log file mode = %#o, want 0644", got)
	}
	dirInfo, err := os.Stat(filepath.Dir(logPath))
	if err != nil {
		t.Fatalf("stat log dir: %v", err)
	}
	if got := dirInfo.Mode().Perm(); got != 0o755 {
		t.Fatalf("log dir mode = %#o, want 0755", got)
	}
}

func TestNewWorkerTaskCreatesWorldTraversableDirs(t *testing.T) {
	setupTaskDirs(t)
	dir := filepath.Join(taskDir, "fresh-tasks")
	taskDir, activeTasks, archivePath, lockPath = dir, filepath.Join(dir, "active"), filepath.Join(dir, "archive"), filepath.Join(dir, ".active.lock")

	oldMask := syscall.Umask(0)
	t.Cleanup(func() { syscall.Umask(oldMask) })

	if err := Reconcile(""); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	wt, err := NewWorkerTask("pbsplus", "test", "dir-mode")
	if err != nil {
		t.Fatalf("NewWorkerTask: %v", err)
	}
	upid := wt.UPID()
	wt.CloseOK()

	taskDirInfo, err := os.Stat(taskDir)
	if err != nil {
		t.Fatalf("stat task dir: %v", err)
	}
	if got := taskDirInfo.Mode().Perm(); got != 0o755 {
		t.Fatalf("task dir mode = %#o, want 0755", got)
	}

	logPath, err := UPIDLogPath(upid)
	if err != nil {
		t.Fatalf("UPIDLogPath: %v", err)
	}
	logDirInfo, err := os.Stat(filepath.Dir(logPath))
	if err != nil {
		t.Fatalf("stat log dir: %v", err)
	}
	if got := logDirInfo.Mode().Perm(); got != 0o755 {
		t.Fatalf("log dir mode = %#o, want 0755", got)
	}
}
