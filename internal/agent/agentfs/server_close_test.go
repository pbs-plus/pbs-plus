package agentfs

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/safemap"
)

func newBusyFileHandle(t *testing.T, dir string) (*Server, *FileHandle, *os.File) {
	t.Helper()
	filePath := filepath.Join(dir, "entry")
	if err := os.WriteFile(filePath, []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(filePath)
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{
		handles:   safemap.New[uint64, *FileHandle](),
		ctxCancel: func() {},
	}
	fh := NewFileHandle(file)
	if !fh.acquireOp() {
		t.Fatal("could not acquire op")
	}
	s.handles.Set(1, fh)
	return s, fh, file
}

func fileClosed(file *os.File) (bool, error) {
	_, err := file.Seek(0, io.SeekCurrent)
	if errors.Is(err, os.ErrClosed) {
		return true, nil
	}
	return false, err
}

func assertStillOpen(t *testing.T, fh *FileHandle) {
	t.Helper()
	if closed, err := fileClosed(fh.file); closed || err != nil {
		t.Fatalf("file released while an operation was in flight: %v", err)
	}
	if fh.acquireOp() {
		fh.releaseOp()
		t.Fatal("closing handle accepted a new operation")
	}
}

func waitForReleased(t *testing.T, file *os.File) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		if closed, _ := fileClosed(file); closed {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("file was not released after in-flight operations drained")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestServerCloseDefersReleaseWhileOpInFlight(t *testing.T) {
	s, fh, file := newBusyFileHandle(t, t.TempDir())

	oldTimeout := serverCloseTimeout
	serverCloseTimeout = 20 * time.Millisecond
	t.Cleanup(func() { serverCloseTimeout = oldTimeout })

	s.Close()

	if got := s.handles.Len(); got != 0 {
		t.Fatalf("handles remaining after Close: %d", got)
	}
	assertStillOpen(t, fh)

	fh.releaseOp()
	waitForReleased(t, file)
}

func TestHandleCloseDefersReleaseWhileOpInFlight(t *testing.T) {
	s, fh, file := newBusyFileHandle(t, t.TempDir())

	oldTimeout := handleCloseTimeout
	handleCloseTimeout = 20 * time.Millisecond
	t.Cleanup(func() { handleCloseTimeout = oldTimeout })

	payload, err := cbor.Marshal(fswire.CloseReq{HandleID: 1})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := s.handleClose(&arpc.Request{Context: context.Background(), Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Status != 200 {
		t.Fatalf("status = %d, want 200", resp.Status)
	}
	if got := s.handles.Len(); got != 0 {
		t.Fatalf("handles remaining after Close: %d", got)
	}
	assertStillOpen(t, fh)

	fh.releaseOp()
	waitForReleased(t, file)
}

func TestReleaseHandleClosesDirectoryOnce(t *testing.T) {
	dir := t.TempDir()
	dirFile, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := NewDirReader(dirFile, dir)
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{}
	fh := &FileHandle{isDir: true, dirReader: reader, file: dirFile}

	s.releaseHandle(fh)
	s.releaseHandle(fh)

	if !reader.closed {
		t.Fatal("directory reader was not closed")
	}
	if closed, err := fileClosed(dirFile); !closed {
		t.Fatalf("directory file was not closed: %v", err)
	}
}

func TestServerCloseLeavesClosingHandleToOwner(t *testing.T) {
	s, fh, file := newBusyFileHandle(t, t.TempDir())

	if !fh.beginClose() {
		t.Fatal("beginClose failed")
	}

	oldTimeout := serverCloseTimeout
	serverCloseTimeout = 20 * time.Millisecond
	t.Cleanup(func() { serverCloseTimeout = oldTimeout })

	s.Close()

	if got := s.handles.Len(); got != 0 {
		t.Fatalf("handles remaining after Close: %d", got)
	}
	assertStillOpen(t, fh)

	fh.releaseOp()
	s.releaseHandleWhenIdle(fh)
	waitForReleased(t, file)
}
