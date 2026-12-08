package agentfs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/safemap"
)

func TestReadDirOnFileHandleIsRejected(t *testing.T) {
	path := filepath.Join(t.TempDir(), "entry")
	if err := os.WriteFile(path, []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
			t.Error(err)
		}
	})
	s := &Server{handles: safemap.New[uint64, *FileHandle]()}
	fh := &FileHandle{file: f}
	s.handles.Set(1, fh)
	payload, err := cbor.Marshal(fswire.ReadDirReq{HandleID: 1})
	if err != nil {
		t.Fatal(err)
	}

	_, err = s.handleReadDir(&arpc.Request{Context: context.Background(), Payload: payload})
	if !errors.Is(err, os.ErrInvalid) {
		t.Fatalf("got %v, want os.ErrInvalid", err)
	}
	if !fh.beginClose() || !fh.waitForOps(time.Second) {
		t.Fatal("rejected directory read retained an active operation")
	}
}

func TestServerCloseReleasesHandles(t *testing.T) {
	dir := t.TempDir()
	filePath := filepath.Join(dir, "entry")
	if err := os.WriteFile(filePath, []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(filePath)
	if err != nil {
		t.Fatal(err)
	}
	dirFile, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := NewDirReader(dirFile, dir)
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{
		handles:   safemap.New[uint64, *FileHandle](),
		ctxCancel: func() {},
	}
	s.handles.Set(1, &FileHandle{file: file})
	s.handles.Set(2, &FileHandle{isDir: true, dirReader: reader})

	s.Close()

	if got := s.handles.Len(); got != 0 {
		t.Fatalf("handles remaining after Close: %d", got)
	}
	if _, err := file.Read(make([]byte, 1)); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("file handle was not closed: %v", err)
	}
	if !reader.closed {
		t.Fatal("directory reader was not closed")
	}
}
