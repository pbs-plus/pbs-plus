//go:build linux

package tasklog

import (
	"errors"
	"fmt"
	"os"
	"testing"
)

func TestReadTaskLog_PaginationTailAndErrors(t *testing.T) {
	restore := UseTaskDir(t.TempDir())
	defer restore()

	// Missing file -> os.ErrNotExist.
	missingTask := NewTask("node1", "backup", "missing")
	if _, _, err := ReadTaskLog(missingTask.UPID, 1, 10, 0); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing log err = %v, want os.ErrNotExist", err)
	}

	// Invalid UPID -> error.
	if _, _, err := ReadTaskLog("not-a-upid", 1, 10, 0); err == nil {
		t.Fatal("expected error for invalid UPID")
	}

	// Empty task log file -> non-nil empty slice, total 0.
	emptyTask := NewTask("node1", "backup", "empty")
	ef, _, err := CreateTaskLogFile(emptyTask.UPID)
	if err != nil {
		t.Fatal(err)
	}
	_ = ef.Close()

	lines, total, err := ReadTaskLog(emptyTask.UPID, 0, 0, 0)
	if err != nil {
		t.Fatalf("empty file err = %v", err)
	}
	if lines == nil || len(lines) != 0 || total != 0 {
		t.Fatalf("empty file got lines=%#v total=%d", lines, total)
	}

	// Populated file with 10 lines.
	task := NewTask("node1", "backup", "job1")
	f, _, err := CreateTaskLogFile(task.UPID)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 10; i++ {
		_, _ = fmt.Fprintf(f, "line %d\n", i)
	}
	_ = f.Close()

	// Start/limit pagination.
	lines, total, err = ReadTaskLog(task.UPID, 3, 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	if total != 10 {
		t.Fatalf("total = %d, want 10", total)
	}
	if len(lines) != 4 || lines[0] != (LogLine{Line: 3, Text: "line 3"}) || lines[3] != (LogLine{Line: 6, Text: "line 6"}) {
		t.Fatalf("paginated lines = %#v", lines)
	}

	// Start beyond EOF -> non-nil empty slice, accurate total.
	lines, total, err = ReadTaskLog(task.UPID, 99, 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if lines == nil || len(lines) != 0 || total != 10 {
		t.Fatalf("beyond EOF lines=%#v total=%d", lines, total)
	}

	// Tail smaller than total.
	lines, total, err = ReadTaskLog(task.UPID, 0, 0, 3)
	if err != nil {
		t.Fatal(err)
	}
	if total != 10 || len(lines) != 3 || lines[0] != (LogLine{Line: 8, Text: "line 8"}) || lines[2] != (LogLine{Line: 10, Text: "line 10"}) {
		t.Fatalf("tail(3) lines=%#v total=%d", lines, total)
	}

	// Tail larger than total.
	lines, total, err = ReadTaskLog(task.UPID, 0, 0, MaxLogLimit+500)
	if err != nil {
		t.Fatal(err)
	}
	if total != 10 || len(lines) != 10 || lines[0].Line != 1 || lines[9].Line != 10 {
		t.Fatalf("tail(clamped) lines=%#v total=%d", lines, total)
	}
}
