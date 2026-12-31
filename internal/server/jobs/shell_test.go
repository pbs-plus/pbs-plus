package jobs

import (
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
)

func TestScriptOutputStreamsCompleteLines(t *testing.T) {
	var lines []string
	output := &scriptOutput{onLine: func(line string) {
		lines = append(lines, line)
	}}

	first := []byte("first\nsecond")
	if n, err := output.Write(first); err != nil || n != len(first) {
		t.Fatalf("Write = %d, %v", n, err)
	}
	if !slices.Equal(lines, []string{"first"}) {
		t.Fatalf("lines before completion = %q", lines)
	}

	second := []byte(" part\r\nlast")
	if n, err := output.Write(second); err != nil || n != len(second) {
		t.Fatalf("Write = %d, %v", n, err)
	}
	output.Flush()

	wantLines := []string{"first", "second part", "last"}
	if !slices.Equal(lines, wantLines) {
		t.Fatalf("lines = %q, want %q", lines, wantLines)
	}
	if got, want := output.String(), "first\nsecond part\r\nlast"; got != want {
		t.Fatalf("String = %q, want %q", got, want)
	}
}

func TestRunShellScriptWithOutputSucceedsWhenBackgroundChildHoldsIO(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires POSIX shell")
	}

	scriptPath := filepath.Join(t.TempDir(), "bg.sh")
	script := "#!/bin/sh\nsleep 5 &\nexit 0\n"
	if err := os.WriteFile(scriptPath, []byte(script), 0o700); err != nil {
		t.Fatalf("write script: %v", err)
	}

	_, _, err := RunShellScriptWithOutput(t.Context(), scriptPath, nil, nil)
	if err != nil {
		t.Fatalf("RunShellScriptWithOutput returned %v, want nil when script exits 0 and background child holds stdout/stderr", err)
	}
}

func TestRunShellScriptWithOutputFailsWhenBackgroundChildHoldsIOAndExitNonZero(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires POSIX shell")
	}

	scriptPath := filepath.Join(t.TempDir(), "bg_fail.sh")
	script := "#!/bin/sh\nsleep 5 &\nexit 7\n"
	if err := os.WriteFile(scriptPath, []byte(script), 0o700); err != nil {
		t.Fatalf("write script: %v", err)
	}

	_, _, err := RunShellScriptWithOutput(t.Context(), scriptPath, nil, nil)
	if err == nil {
		t.Fatal("RunShellScriptWithOutput returned nil, want error when script exits non-zero and background child holds stdout/stderr")
	}
}
