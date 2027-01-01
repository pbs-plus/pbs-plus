//go:build linux

package arpcfs

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bradfitz/gomemcache/memcache"
	"github.com/fxamacker/cbor/v2"
	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/vfs"
	"go.uber.org/goleak"
)

func TestDirStreamFetchesAllBatches(t *testing.T) {
	var calls atomic.Int64
	stream := newFetchDirStream(t.Context(), 100, func(context.Context, fswire.ReadDirEntries) (fswire.ReadDirEntries, error) {
		if calls.Add(1) > 3 {
			return nil, os.ErrProcessDone
		}
		return fswire.ReadDirEntries{{Name: "a"}, {Name: "b"}}, nil
	})

	for stream.HasNext() {
		consumeDirBatch(stream)
	}
	if got := stream.totalReturned.Load(); got != 6 {
		t.Fatalf("returned %d entries, want 6", got)
	}
	if got := calls.Load(); got != 4 {
		t.Fatalf("made %d fetches, want 4", got)
	}
}

func TestDirStreamPrefetchCancellation(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

	started := make(chan struct{})
	canceled := make(chan struct{})
	stream := newFetchDirStream(t.Context(), 100, func(ctx context.Context, _ fswire.ReadDirEntries) (fswire.ReadDirEntries, error) {
		close(started)
		<-ctx.Done()
		close(canceled)
		return nil, ctx.Err()
	})

	stream.startPrefetch()
	<-started
	stream.closed.Store(1)
	stream.stopPrefetch()
	<-canceled
}

func TestDirStreamRespectsMaxEntries(t *testing.T) {
	var calls atomic.Int64
	stream := newFetchDirStream(t.Context(), 3, func(context.Context, fswire.ReadDirEntries) (fswire.ReadDirEntries, error) {
		calls.Add(1)
		return fswire.ReadDirEntries{{Name: "a"}, {Name: "b"}, {Name: "c"}, {Name: "d"}}, nil
	})

	if !stream.HasNext() {
		t.Fatal("expected first batch")
	}
	consumeDirBatch(stream)
	if stream.HasNext() {
		t.Fatal("stream exceeded entry limit")
	}
	if got := stream.totalReturned.Load(); got != 3 {
		t.Fatalf("returned %d entries, want 3", got)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("made %d fetches, want 1", got)
	}
}

func BenchmarkDirStreamBatches(b *testing.B) {
	entries := make(fswire.ReadDirEntries, 1024)
	for i := range entries {
		entries[i].Name = "file"
	}

	b.ReportAllocs()
	for b.Loop() {
		var calls atomic.Int64
		stream := newFetchDirStream(b.Context(), 10000, func(_ context.Context, dst fswire.ReadDirEntries) (fswire.ReadDirEntries, error) {
			time.Sleep(2 * time.Millisecond)
			if calls.Add(1) > 8 {
				return nil, os.ErrProcessDone
			}
			return append(dst[:0], entries...), nil
		})
		for stream.HasNext() {
			time.Sleep(2 * time.Millisecond)
			consumeDirBatch(stream)
		}
	}
}

func newFetchDirStream(ctx context.Context, maxEntries int, fetch func(context.Context, fswire.ReadDirEntries) (fswire.ReadDirEntries, error)) *DirStream {
	return &DirStream{
		fs: &ARPCFS{VFSBase: vfs.InjectBase(vfs.VFSBase{
			Ctx:    ctx,
			Backup: coredb.Backup{MaxDirEntries: maxEntries},
		})},
		fetch: fetch,
	}
}

func consumeDirBatch(stream *DirStream) {
	count := uint64(len(stream.lastResp))
	stream.curIdx.Store(count)
	stream.totalReturned.Add(count)
}

func startStubMemcache(tb testing.TB, onSet func(key string, val []byte)) string {
	tb.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(tb.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				r := bufio.NewReader(c)
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					fields := strings.Fields(line)
					if len(fields) == 0 {
						continue
					}
					switch fields[0] {
					case "set":
						if len(fields) < 5 {
							return
						}
						n, err := strconv.Atoi(fields[4])
						if err != nil {
							return
						}
						if onSet != nil {
							buf := make([]byte, n+2)
							if _, err := io.ReadFull(r, buf); err != nil {
								return
							}
							onSet(fields[1], buf[:n])
						} else if _, err := io.CopyN(io.Discard, r, int64(n)+2); err != nil {
							return
						}
						if _, err := io.WriteString(c, "STORED\r\n"); err != nil {
							return
						}
					default:
						if _, err := io.WriteString(c, "OK\r\n"); err != nil {
							return
						}
					}
				}
			}(conn)
		}
	}()

	return ln.Addr().String()
}

func TestDirStreamNextCachesAttrAndXAttr(t *testing.T) {
	var mu sync.Mutex
	stored := make(map[string][]byte)
	addr := startStubMemcache(t, func(key string, val []byte) {
		mu.Lock()
		stored[key] = val
		mu.Unlock()
	})
	mc := memcache.New(addr)
	t.Cleanup(func() { _ = mc.Close() })

	entry := fswire.AgentFileInfo{
		Name:           "report.txt",
		Size:           1234,
		Mode:           0o640,
		ModTime:        1700000000,
		CreationTime:   1700000010,
		LastAccessTime: 1700000020,
		LastWriteTime:  1700000030,
	}
	base := vfs.InjectBase(vfs.VFSBase{
		Ctx:      t.Context(),
		Backup:   coredb.Backup{MaxDirEntries: 10},
		Memcache: mc,
	})
	stream := &DirStream{
		fs:       &ARPCFS{VFSBase: base},
		path:     "/mnt/source/subdir/",
		lastResp: fswire.ReadDirEntries{entry},
	}

	dirEntry, errno := stream.Next()
	if errno != 0 {
		t.Fatalf("Next() errno = %v, want 0", errno)
	}
	if dirEntry.Name != entry.Name {
		t.Fatalf("Next() name = %q, want %q", dirEntry.Name, entry.Name)
	}

	wantAttrKey := base.GetCacheKey(attrPrefix, "/mnt/source/subdir/report.txt")
	wantXAttrKey := base.GetCacheKey(xattrPrefix, "/mnt/source/subdir/report.txt")

	mu.Lock()
	rawAttr, ok := stored[wantAttrKey]
	rawXAttr, xok := stored[wantXAttrKey]
	mu.Unlock()
	if !ok {
		t.Fatalf("missing attr cache entry for key %q", wantAttrKey)
	}
	var gotAttr fswire.AgentFileInfo
	if err := cbor.Unmarshal(rawAttr, &gotAttr); err != nil {
		t.Fatalf("unmarshal attr: %v", err)
	}
	if gotAttr.Name != entry.Name || gotAttr.Size != entry.Size || gotAttr.Mode != entry.Mode {
		t.Fatalf("cached attr = %+v, want name=%q size=%d mode=%o", gotAttr, entry.Name, entry.Size, entry.Mode)
	}

	if !xok {
		t.Fatalf("missing xattr cache entry for key %q", wantXAttrKey)
	}
	var gotXAttr fswire.AgentFileInfo
	if err := cbor.Unmarshal(rawXAttr, &gotXAttr); err != nil {
		t.Fatalf("unmarshal xattr: %v", err)
	}
	if gotXAttr.CreationTime != entry.CreationTime || gotXAttr.LastWriteTime != entry.LastWriteTime {
		t.Fatalf("cached xattr = %+v, want creation=%d write=%d", gotXAttr, entry.CreationTime, entry.LastWriteTime)
	}
}

func TestDirStreamNextRootPathAndMultiEntry(t *testing.T) {
	var mu sync.Mutex
	stored := make(map[string][]byte)
	addr := startStubMemcache(t, func(key string, val []byte) {
		cp := make([]byte, len(val))
		copy(cp, val)
		mu.Lock()
		stored[key] = cp
		mu.Unlock()
	})
	mc := memcache.New(addr)
	t.Cleanup(func() { _ = mc.Close() })

	entries := fswire.ReadDirEntries{
		{
			Name:           "alpha.txt",
			Size:           512,
			Mode:           0o644,
			ModTime:        1700000100,
			CreationTime:   1700000110,
			LastWriteTime:  1700000120,
			LastAccessTime: 1700000130,
		},
		{
			Name:           "beta_dir",
			Size:           4096,
			Mode:           0o755,
			ModTime:        1700000200,
			IsDir:          true,
			CreationTime:   1700000210,
			LastWriteTime:  1700000220,
			LastAccessTime: 1700000230,
		},
	}
	base := vfs.InjectBase(vfs.VFSBase{
		Ctx:      t.Context(),
		Backup:   coredb.Backup{MaxDirEntries: 10},
		Memcache: mc,
	})
	afs := &ARPCFS{VFSBase: base}
	stream := &DirStream{
		fs:       afs,
		path:     "/",
		lastResp: entries,
	}

	for _, want := range entries {
		dirEntry, errno := stream.Next()
		if errno != 0 {
			t.Fatalf("Next(%q) errno = %v, want 0", want.Name, errno)
		}
		if dirEntry.Name != want.Name {
			t.Fatalf("Next() name = %q, want %q", dirEntry.Name, want.Name)
		}
	}

	if got := afs.FileCount.Value(); got != 1 {
		t.Fatalf("FileCount = %d, want 1", got)
	}
	if got := afs.FolderCount.Value(); got != 1 {
		t.Fatalf("FolderCount = %d, want 1", got)
	}

	for _, want := range entries {
		wantPath := "/" + want.Name
		wantAttrKey := base.GetCacheKey(attrPrefix, wantPath)
		wantXAttrKey := base.GetCacheKey(xattrPrefix, wantPath)

		mu.Lock()
		rawAttr, ok := stored[wantAttrKey]
		rawXAttr, xok := stored[wantXAttrKey]
		mu.Unlock()
		if !ok {
			t.Fatalf("missing attr cache entry for key %q (path %q)", wantAttrKey, wantPath)
		}
		var gotAttr fswire.AgentFileInfo
		if err := cbor.Unmarshal(rawAttr, &gotAttr); err != nil {
			t.Fatalf("unmarshal attr for %q: %v", want.Name, err)
		}
		if gotAttr.Name != want.Name || gotAttr.Size != want.Size || gotAttr.IsDir != want.IsDir {
			t.Fatalf("cached attr for %q = %+v, want name=%q size=%d isDir=%v", want.Name, gotAttr, want.Name, want.Size, want.IsDir)
		}

		if !xok {
			t.Fatalf("missing xattr cache entry for key %q (path %q)", wantXAttrKey, wantPath)
		}
		var gotXAttr fswire.AgentFileInfo
		if err := cbor.Unmarshal(rawXAttr, &gotXAttr); err != nil {
			t.Fatalf("unmarshal xattr for %q: %v", want.Name, err)
		}
		if gotXAttr.CreationTime != want.CreationTime || gotXAttr.LastWriteTime != want.LastWriteTime {
			t.Fatalf("cached xattr for %q = %+v, want creation=%d write=%d", want.Name, gotXAttr, want.CreationTime, want.LastWriteTime)
		}
	}
}

func TestDirStreamHasNextReusesAndClearsBatchSlice(t *testing.T) {
	rawBatches := make([][]byte, 3)
	var err error
	rawBatches[0], err = cbor.Marshal(fswire.ReadDirEntries{
		{
			Name:           "one",
			Size:           1,
			CreationTime:   111,
			Owner:          "root",
			FileAttributes: map[string]bool{"hidden": true},
			PosixACLs:      []fswire.PosixACL{{Tag: "user", Perms: 7}},
		},
		{
			Name:           "two",
			Size:           2,
			CreationTime:   222,
			Owner:          "admin",
			FileAttributes: map[string]bool{"system": true},
			WinACLs:        []fswire.WinACL{{SID: "S-1-5-18", AccessMask: 1}},
		},
		{
			Name: "three",
			Size: 3,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	rawBatches[1], err = cbor.Marshal(fswire.ReadDirEntries{
		{Name: "four", Size: 4},
		{Name: "five", Size: 5},
	})
	if err != nil {
		t.Fatal(err)
	}
	rawBatches[2], err = cbor.Marshal(fswire.ReadDirEntries{
		{Name: "six", Size: 6},
		{Name: "seven", Size: 7},
	})
	if err != nil {
		t.Fatal(err)
	}

	decMode, err := cbor.DecOptions{}.DecMode()
	if err != nil {
		t.Fatal(err)
	}

	var calls atomic.Int64
	var stream *DirStream
	stream = newFetchDirStream(t.Context(), 100, func(_ context.Context, dst fswire.ReadDirEntries) (fswire.ReadDirEntries, error) {
		idx := int(calls.Add(1) - 1)
		if idx >= len(rawBatches) {
			return nil, os.ErrProcessDone
		}
		return stream.decodeBatch(rawBatches[idx], dst)
	})
	stream.cborDec = decMode
	defer stream.stopPrefetch()

	if !stream.HasNext() {
		t.Fatal("expected batch 1")
	}
	firstPtr := &stream.lastResp[0]
	if len(stream.lastResp) != 3 || stream.lastResp[0].FileAttributes["hidden"] != true {
		t.Fatalf("batch 1 = %+v, want 3 entries with attributes", stream.lastResp)
	}
	consumeDirBatch(stream)

	if !stream.HasNext() {
		t.Fatal("expected batch 2")
	}
	if len(stream.lastResp) != 2 || stream.lastResp[0].Name != "four" {
		t.Fatalf("batch 2 = %+v, want [four five]", stream.lastResp)
	}
	consumeDirBatch(stream)

	if !stream.HasNext() {
		t.Fatal("expected batch 3")
	}
	if len(stream.lastResp) != 2 || stream.lastResp[0].Name != "six" || stream.lastResp[1].Name != "seven" {
		t.Fatalf("batch 3 = %+v, want [six seven]", stream.lastResp)
	}
	if &stream.lastResp[0] != firstPtr {
		t.Fatalf("batch 3 did not reuse batch 1 backing array (%p != %p)", &stream.lastResp[0], firstPtr)
	}
	for i, entry := range stream.lastResp {
		if entry.FileAttributes != nil || entry.Owner != "" || entry.CreationTime != 0 || entry.PosixACLs != nil || entry.WinACLs != nil {
			t.Fatalf("batch 3 entry %d leaked stale fields from batch 1: %+v", i, entry)
		}
	}
	consumeDirBatch(stream)

	if stream.HasNext() {
		t.Fatal("expected end of stream after 3 batches")
	}
}

func TestJoinDirEntryMatchesFilepathJoin(t *testing.T) {
	cases := []struct {
		dir  string
		name string
	}{
		{"", "file.txt"},
		{"", ""},
		{"", "."},
		{"", ".."},
		{"", "sub/file.txt"},
		{".", "file.txt"},
		{".", ""},
		{".", "."},
		{".", ".."},
		{".", "sub/file.txt"},
		{"/", "file.txt"},
		{"/", ""},
		{"/", "."},
		{"/", ".."},
		{"/", "sub/file.txt"},
		{"/mnt/sub", "file.txt"},
		{"/mnt/sub", ""},
		{"/mnt/sub", "."},
		{"/mnt/sub", ".."},
		{"/mnt/sub", "sub/file.txt"},
		{"rel/sub", "file.txt"},
		{"rel/sub", "."},
		{"rel/sub", ".."},
		{"..", "file.txt"},
	}

	for _, tc := range cases {
		got := joinDirEntry(tc.dir, tc.name)
		want := filepath.Join(tc.dir, tc.name)
		if got != want {
			t.Errorf("joinDirEntry(%q, %q) = %q, want %q", tc.dir, tc.name, got, want)
		}
	}
}

func BenchmarkDirStreamDecodeBatch(b *testing.B) {
	const batchSize = 256
	entries := make(fswire.ReadDirEntries, batchSize)
	for i := range entries {
		entries[i] = fswire.AgentFileInfo{
			Name:           fmt.Sprintf("file_%04d.dat", i),
			Size:           4096,
			Mode:           0o644,
			ModTime:        1700000000,
			CreationTime:   1700000000,
			LastAccessTime: 1700000001,
			LastWriteTime:  1700000002,
		}
	}
	raw, err := cbor.Marshal(entries)
	if err != nil {
		b.Fatal(err)
	}

	decMode, err := cbor.DecOptions{}.DecMode()
	if err != nil {
		b.Fatal(err)
	}
	stream := &DirStream{cborDec: decMode}

	b.Run("fresh", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			got, err := stream.decodeBatch(raw, nil)
			if err != nil || len(got) != batchSize {
				b.Fatalf("decodeBatch = %d, %v", len(got), err)
			}
		}
	})

	b.Run("reused", func(b *testing.B) {
		var dst fswire.ReadDirEntries
		b.ReportAllocs()
		for b.Loop() {
			got, err := stream.decodeBatch(raw, dst)
			if err != nil || len(got) != batchSize {
				b.Fatalf("decodeBatch = %d, %v", len(got), err)
			}
			clear(got[:cap(got)])
			dst = got[:0]
		}
	})
}

func BenchmarkDirStreamNext(b *testing.B) {
	addr := startStubMemcache(b, nil)
	mc := memcache.New(addr)
	b.Cleanup(func() { _ = mc.Close() })

	const batchSize = 256
	entries := make(fswire.ReadDirEntries, batchSize)
	for i := range entries {
		entries[i] = fswire.AgentFileInfo{
			Name:           fmt.Sprintf("file_%04d.dat", i),
			Size:           4096,
			Mode:           0o644,
			ModTime:        1700000000,
			CreationTime:   1700000000,
			LastAccessTime: 1700000001,
			LastWriteTime:  1700000002,
		}
	}

	stream := &DirStream{
		fs: &ARPCFS{VFSBase: vfs.InjectBase(vfs.VFSBase{
			Ctx:      b.Context(),
			Backup:   coredb.Backup{MaxDirEntries: 1_000_000},
			Memcache: mc,
		})},
		path:     "/mnt/source/subdir",
		lastResp: entries,
	}

	b.ReportAllocs()
	for b.Loop() {
		stream.curIdx.Store(0)
		stream.totalReturned.Store(0)
		for range batchSize {
			_, errno := stream.Next()
			if errno != 0 {
				b.Fatalf("Next() errno = %v", errno)
			}
		}
	}
}
