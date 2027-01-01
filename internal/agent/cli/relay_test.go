package cli

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/arpc"
)

const forkChildHelperEnvVar = "PBS_PLUS_TEST_FORK_CHILD_HELPER"

func TestMain(m *testing.M) {
	if os.Getenv(forkChildHelperEnvVar) == "1" {
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestRelayLinesReportsLines(t *testing.T) {
	var lines []string
	if err := relayLines(strings.NewReader("a\nb\n"), func(line string) { lines = append(lines, line) }); err != nil {
		t.Fatal(err)
	}
	if strings.Join(lines, ",") != "a,b" {
		t.Fatalf("got %q", lines)
	}
}

func TestRelayLinesDrainsReaderOnOversizedLine(t *testing.T) {
	var input bytes.Buffer
	input.WriteString("first\n")
	input.WriteString(strings.Repeat("x", bufio.MaxScanTokenSize+1))
	input.WriteString("\nlast\n")
	var lines []string
	err := relayLines(&input, func(line string) { lines = append(lines, line) })
	if !errors.Is(err, bufio.ErrTooLong) {
		t.Fatalf("expected ErrTooLong, got %v", err)
	}
	if len(lines) != 1 || lines[0] != "first" {
		t.Fatalf("got %q", lines)
	}
	if input.Len() != 0 {
		t.Fatalf("reader not drained: %d bytes left", input.Len())
	}
}

func TestIsForbiddenRejectionChecksTypedFrame(t *testing.T) {
	forbidden := fmt.Errorf("connect: %w", arpc.RejectionFrame{Code: http.StatusForbidden, Message: "denied"})
	if !isForbiddenRejection(forbidden) {
		t.Fatal("expected wrapped 403 RejectionFrame to be detected as forbidden")
	}
	otherCode := arpc.RejectionFrame{Code: http.StatusUnauthorized, Message: "unauthorized"}
	if isForbiddenRejection(otherCode) {
		t.Fatal("expected 401 RejectionFrame not to be detected as forbidden")
	}
	stringOnly := errors.New("connection rejected: denied (code 403)")
	if isForbiddenRejection(stringOnly) {
		t.Fatal("expected untyped string error not to match forbidden RejectionFrame")
	}
}

func TestRedactTokenArgsHidesTokenValue(t *testing.T) {
	orig := []string{"--cmdMode=outpost", "--listenAddr=127.0.0.1:9000", "--id=node1", "--token=dummy-token-value"}
	redacted := redactTokenArgs(orig)
	got := strings.Join(redacted, " ")
	if strings.Contains(got, "dummy-token-value") {
		t.Fatalf("redacted args leaked token: %q", got)
	}
	want := "--cmdMode=outpost --listenAddr=127.0.0.1:9000 --id=node1 --token=[redacted]"
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	if orig[3] != "--token=dummy-token-value" {
		t.Fatalf("redactTokenArgs mutated input slice: %q", orig[3])
	}
}

func TestRemoveTokenFileIfMatchingPreservesNewerForkToken(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), ".pbs-plus-token-outpost-node-1")
	if err := os.WriteFile(tokenFile, []byte("first-fork-token"), childTokenPerm); err != nil {
		t.Fatalf("write first token: %v", err)
	}
	if err := os.WriteFile(tokenFile, []byte("second-fork-token"), childTokenPerm); err != nil {
		t.Fatalf("write second token: %v", err)
	}

	removeTokenFileIfMatching(tokenFile, "first-fork-token")

	got, err := os.ReadFile(tokenFile)
	if err != nil {
		t.Fatalf("expected newer token file to remain after stale cleanup, got err: %v", err)
	}
	if string(got) != "second-fork-token" {
		t.Fatalf("token file content = %q, want %q", string(got), "second-fork-token")
	}

	removeTokenFileIfMatching(tokenFile, "second-fork-token")

	if _, err := os.Stat(tokenFile); !os.IsNotExist(err) {
		t.Fatalf("expected matching token file to be removed, stat err = %v", err)
	}
}

func TestForkChildLogsRedactedToken(t *testing.T) {
	t.Setenv(forkChildHelperEnvVar, "1")

	origLogChildStart := logChildStart
	var loggedArgs string
	logChildStart = func(_, args string, _ int) {
		loggedArgs = args
	}
	t.Cleanup(func() { logChildStart = origLogChildStart })

	origSchedule := scheduleTokenCleanup
	var cleanups []func()
	scheduleTokenCleanup = func(_ time.Duration, fn func()) {
		cleanups = append(cleanups, fn)
	}
	t.Cleanup(func() { scheduleTokenCleanup = origSchedule })

	id := fmt.Sprintf("redact-test-%d", os.Getpid())
	tokenFile := filepath.Join(os.TempDir(), fmt.Sprintf(".pbs-plus-token-%s-%s", cmdModeOutpost, id))

	child, err := forkChild(cmdModeOutpost, id, "--listenAddr=127.0.0.1:0")
	if err != nil {
		t.Fatalf("forkChild failed: %v", err)
	}
	t.Cleanup(func() {
		_ = child.stdout.Close()
		_ = child.stderr.Close()
		_ = child.cmd.Wait()
		for _, fn := range cleanups {
			fn()
		}
	})

	tokenBytes, err := os.ReadFile(tokenFile)
	if err != nil {
		t.Fatalf("read token file: %v", err)
	}

	if !strings.Contains(loggedArgs, "--token=[redacted]") {
		t.Fatalf("forkChild log args = %q, want redacted token", loggedArgs)
	}
	if strings.Contains(loggedArgs, string(tokenBytes)) {
		t.Fatalf("forkChild log args leaked raw token: %q", loggedArgs)
	}
}

func TestForkChildStaleCleanupPreservesNewerToken(t *testing.T) {
	t.Setenv(forkChildHelperEnvVar, "1")

	origLogChildStart := logChildStart
	logChildStart = func(string, string, int) {}
	t.Cleanup(func() { logChildStart = origLogChildStart })

	origSchedule := scheduleTokenCleanup
	var cleanups []func()
	scheduleTokenCleanup = func(_ time.Duration, fn func()) {
		cleanups = append(cleanups, fn)
	}
	t.Cleanup(func() { scheduleTokenCleanup = origSchedule })

	id := fmt.Sprintf("cleanup-test-%d", os.Getpid())
	tokenFile := filepath.Join(os.TempDir(), fmt.Sprintf(".pbs-plus-token-%s-%s", cmdModeOutpost, id))

	firstChild, err := forkChild(cmdModeOutpost, id, "--listenAddr=127.0.0.1:0")
	if err != nil {
		t.Fatalf("first forkChild failed: %v", err)
	}
	t.Cleanup(func() {
		_ = firstChild.stdout.Close()
		_ = firstChild.stderr.Close()
		_ = firstChild.cmd.Wait()
	})

	firstToken, err := os.ReadFile(tokenFile)
	if err != nil {
		t.Fatalf("read first token file: %v", err)
	}

	secondChild, err := forkChild(cmdModeOutpost, id, "--listenAddr=127.0.0.1:0")
	if err != nil {
		t.Fatalf("second forkChild failed: %v", err)
	}
	t.Cleanup(func() {
		_ = secondChild.stdout.Close()
		_ = secondChild.stderr.Close()
		_ = secondChild.cmd.Wait()
		_ = os.Remove(tokenFile)
	})

	secondToken, err := os.ReadFile(tokenFile)
	if err != nil {
		t.Fatalf("read second token file: %v", err)
	}
	if string(secondToken) == string(firstToken) {
		t.Fatal("expected second forkChild to generate a distinct token")
	}
	if len(cleanups) != 2 {
		t.Fatalf("scheduled cleanups = %d, want 2", len(cleanups))
	}

	cleanups[0]()

	remaining, err := os.ReadFile(tokenFile)
	if err != nil {
		t.Fatalf("expected second token file to survive first cleanup, got err: %v", err)
	}
	if string(remaining) != string(secondToken) {
		t.Fatalf("token file content = %q, want %q", string(remaining), string(secondToken))
	}

	cleanups[1]()

	if _, err := os.Stat(tokenFile); !os.IsNotExist(err) {
		t.Fatalf("expected second cleanup to remove matching token file, stat err = %v", err)
	}
}
