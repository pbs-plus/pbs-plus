package pxarmount

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"

	"github.com/hanwen/go-fuse/v2/fuse"
	pxar "github.com/pbs-plus/pxar"
	"github.com/pbs-plus/pxar/backupproxy"
	"github.com/pbs-plus/pxar/buzhash"
	"github.com/pbs-plus/pxar/datastore"
	"github.com/pbs-plus/pxar/format"
	"github.com/pbs-plus/pxar/transfer"
	"golang.org/x/sys/unix"
)

type sparseCaptureWriter struct {
	trackingWriter
	data []byte
}

func (w *sparseCaptureWriter) WriteEntryReader(_ *pxar.Entry, reader io.Reader, _ uint64) error {
	data, err := io.ReadAll(reader)
	w.data = data
	return err
}

func TestSparseCopyUpMaterializesWrittenBlockAndFeedsCommit(t *testing.T) {
	store, metaPath, payloadPath := createTestArchive(t)
	pxarFS := openTestArchive(t, store, metaPath, payloadPath)
	root := t.TempDir()
	journalPath := filepath.Join(root, "journal")
	backingPath := filepath.Join(root, "overlay")
	journal, err := OpenJournal(journalPath)
	if err != nil {
		t.Fatal(err)
	}
	mfs := NewMutableFS(pxarFS, journal, backingPath)
	path := "/file_root.txt"
	resolved, status := mfs.resolve(path)
	if status != fuse.OK {
		t.Fatalf("resolve: %s", status)
	}
	if err := mfs.copyUp(resolved); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(mfs.mutablePath(path))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, make([]byte, len("root file content"))) {
		t.Fatalf("copy-up read source payload: %q", raw)
	}
	resolved, status = mfs.resolve(path)
	if status != fuse.OK || !resolved.Node.SparseData || resolved.Node.LowerSize != uint64(len(raw)) {
		t.Fatalf("sparse node = %#v, status = %s", resolved.Node, status)
	}
	fd, err := syscall.Open(mfs.mutablePath(path), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	fh := mfs.registerFh(mfs.newFh(fd, path, resolved.Inode, resolved))
	written, status := mfs.Write(nil, &fuse.WriteIn{
		NodeId: resolved.Inode,
		Fh:     fh,
		Offset: 5,
	}, []byte("PATCH"))
	if status != fuse.OK || written != 5 {
		t.Fatalf("write = %d, %s", written, status)
	}
	if status := mfs.Flush(nil, &fuse.FlushIn{NodeId: resolved.Inode, Fh: fh}); status != fuse.OK {
		t.Fatalf("flush: %s", status)
	}
	readBuffer := make([]byte, len(raw))
	readResult, status := mfs.Read(nil, &fuse.ReadIn{
		NodeId: resolved.Inode,
		Fh:     fh,
	}, readBuffer)
	if status != fuse.OK {
		t.Fatalf("read: %s", status)
	}
	readData, status := readResult.Bytes(readBuffer)
	readResult.Done()
	if status != fuse.OK {
		t.Fatalf("read result: %s", status)
	}
	want := []byte("root PATCHcontent")
	if !bytes.Equal(readData, want) {
		t.Fatalf("mounted content = %q, want %q", readData, want)
	}
	writer := &sparseCaptureWriter{}
	walk := &commitWalkState{
		mfs:          mfs,
		writer:       writer,
		backedHashes: make(map[string]uint64),
	}
	if err := walk.writeBackedFile("file_root.txt", path, pxar.FileMetadata(0o644).Build()); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(writer.data, want) {
		t.Fatalf("commit content = %q, want %q", writer.data, want)
	}
	raw, err = os.ReadFile(mfs.mutablePath(path))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, want) {
		t.Fatalf("materialized block = %q, want %q", raw, want)
	}
	if err := journal.Sync(); err != nil {
		t.Fatal(err)
	}
	mfs.Close()
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	journal, err = OpenJournal(journalPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = journal.Close() }()
	mfs = NewMutableFS(pxarFS, journal, backingPath)
	defer mfs.Close()
	reader, _, err := mfs.openBackedFile(path)
	if err != nil {
		t.Fatal(err)
	}
	restartedData, err := io.ReadAll(reader)
	if closeErr := reader.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(restartedData, want) {
		t.Fatalf("restarted content = %q, want %q", restartedData, want)
	}
}

func TestSparseTruncateRegrowDoesNotRevealLowerTail(t *testing.T) {
	store, metaPath, payloadPath := createTestArchive(t)
	pxarFS := openTestArchive(t, store, metaPath, payloadPath)
	mfs := newTestMFS(t, pxarFS)
	path := "/file_root.txt"
	resolved, status := mfs.resolve(path)
	if status != fuse.OK {
		t.Fatalf("resolve: %s", status)
	}
	setSize := func(size uint64) {
		t.Helper()
		status := mfs.SetAttr(nil, &fuse.SetAttrIn{
			NodeId: resolved.Inode,
			Valid:  fuse.FATTR_SIZE,
			Size:   size}, &fuse.AttrOut{})
		if status != fuse.OK {
			t.Fatalf("truncate to %d: %s", size, status)
		}
	}
	setSize(4)
	setSize(uint64(len("root file content")))
	reader, _, err := mfs.openBackedFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(reader)
	if closeErr := reader.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		t.Fatal(err)
	}
	want := make([]byte, len("root file content"))
	copy(want, "root")
	if !bytes.Equal(data, want) {
		t.Fatalf("truncate/regrow content = %q, want %q", data, want)
	}
}

func openSparseRootFile(t *testing.T) (*MutableFS, *ResolvedEntry, uint64) {
	t.Helper()
	store, metaPath, payloadPath := createTestArchive(t)
	mfs := newTestMFS(t, openTestArchive(t, store, metaPath, payloadPath))
	resolved, status := mfs.resolve("/file_root.txt")
	if status != fuse.OK {
		t.Fatalf("resolve: %s", status)
	}
	if err := mfs.copyUp(resolved); err != nil {
		t.Fatal(err)
	}
	fd, err := syscall.Open(mfs.mutablePath(resolved.Path), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := syscall.Close(fd); err != nil {
			t.Errorf("close backing file: %v", err)
		}
	})
	fh := mfs.registerFh(mfs.newFh(fd, resolved.Path, resolved.Inode, resolved))
	return mfs, resolved, fh
}

func requireMaterializedLowerTail(t *testing.T, mfs *MutableFS, path string) {
	t.Helper()
	raw, err := os.ReadFile(mfs.mutablePath(path))
	if err != nil {
		t.Fatal(err)
	}
	want := []byte("root file content")
	if !bytes.HasPrefix(raw, want) {
		t.Fatalf("backing file starts with %q, want lower content %q before the file grows", raw[:len(want)], want)
	}
}

func TestSparseWritePastEOFMaterializesLowerTail(t *testing.T) {
	mfs, resolved, fh := openSparseRootFile(t)
	if _, status := mfs.Write(nil, &fuse.WriteIn{NodeId: resolved.Inode, Fh: fh, Offset: 1 << 20}, []byte("PATCH")); status != fuse.OK {
		t.Fatalf("write: %s", status)
	}
	requireMaterializedLowerTail(t, mfs, resolved.Path)
}

func TestSparseGrowMaterializesLowerTail(t *testing.T) {
	mfs, resolved, _ := openSparseRootFile(t)
	status := mfs.SetAttr(nil, &fuse.SetAttrIn{NodeId: resolved.Inode, Valid: fuse.FATTR_SIZE, Size: 1 << 20}, &fuse.AttrOut{})
	if status != fuse.OK {
		t.Fatalf("grow: %s", status)
	}
	requireMaterializedLowerTail(t, mfs, resolved.Path)
}

func punchHole(t *testing.T, mfs *MutableFS, inode, fh, offset, length uint64) {
	t.Helper()
	status := mfs.Fallocate(nil, &fuse.FallocateIn{
		NodeId: inode,
		Fh:     fh,
		Offset: offset,
		Length: length,
		Mode:   unix.FALLOC_FL_PUNCH_HOLE | unix.FALLOC_FL_KEEP_SIZE,
	})
	if status != fuse.OK {
		t.Fatalf("punch hole: %s", status)
	}
}

func requireMountedPrefix(t *testing.T, mfs *MutableFS, inode, fh uint64, want []byte) {
	t.Helper()
	buf := make([]byte, len(want))
	result, status := mfs.Read(nil, &fuse.ReadIn{NodeId: inode, Fh: fh, Size: uint32(len(buf))}, buf)
	if status != fuse.OK {
		t.Fatalf("read: %s", status)
	}
	defer result.Done()
	got, status := result.Bytes(buf)
	if status != fuse.OK {
		t.Fatalf("read result: %s", status)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("mounted content = %q, want %q because punched bytes stay zero", got, want)
	}
}

func TestSparseGrowKeepsPunchedZeros(t *testing.T) {
	mfs, resolved, fh := openSparseRootFile(t)
	punchHole(t, mfs, resolved.Inode, fh, 0, 4096)
	status := mfs.SetAttr(nil, &fuse.SetAttrIn{NodeId: resolved.Inode, Valid: fuse.FATTR_SIZE, Size: 1 << 20}, &fuse.AttrOut{})
	if status != fuse.OK {
		t.Fatalf("grow: %s", status)
	}
	requireMountedPrefix(t, mfs, resolved.Inode, fh, make([]byte, len("root file content")))
}

func TestSparseGrowFillsLowerBytesAroundPunchedRange(t *testing.T) {
	mfs, resolved, fh := openSparseRootFile(t)
	punchHole(t, mfs, resolved.Inode, fh, 5, 4)
	status := mfs.SetAttr(nil, &fuse.SetAttrIn{NodeId: resolved.Inode, Valid: fuse.FATTR_SIZE, Size: 1 << 20}, &fuse.AttrOut{})
	if status != fuse.OK {
		t.Fatalf("grow: %s", status)
	}
	requireMountedPrefix(t, mfs, resolved.Inode, fh, []byte("root \x00\x00\x00\x00 content"))
}

func TestSparseWritePastEOFKeepsFlushedPunchedZeros(t *testing.T) {
	mfs, resolved, fh := openSparseRootFile(t)
	punchHole(t, mfs, resolved.Inode, fh, 0, 4096)
	if status := mfs.Flush(nil, &fuse.FlushIn{NodeId: resolved.Inode, Fh: fh}); status != fuse.OK {
		t.Fatalf("flush: %s", status)
	}
	if _, status := mfs.Write(nil, &fuse.WriteIn{NodeId: resolved.Inode, Fh: fh, Offset: 1 << 20}, []byte("PATCH")); status != fuse.OK {
		t.Fatalf("write: %s", status)
	}
	requireMountedPrefix(t, mfs, resolved.Inode, fh, make([]byte, len("root file content")))
}

func copyIntoSparseRootFile(t *testing.T, mfs *MutableFS, inode, fh, offset, length uint64, source []byte) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "source")
	if err := os.WriteFile(path, source, 0o600); err != nil {
		t.Fatal(err)
	}
	fd, err := syscall.Open(path, os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := syscall.Close(fd); err != nil {
			t.Errorf("close source file: %v", err)
		}
	})
	copied, status := mfs.CopyFileRange(nil, &fuse.CopyFileRangeIn{
		FhIn:      mfs.registerFh(&passFh{fd: fd}),
		NodeIdOut: inode,
		FhOut:     fh,
		OffOut:    offset,
		Len:       length,
	})
	if status != fuse.OK || int(copied) != len(source) {
		t.Fatalf("copy = %d, %s, want %d bytes", copied, status, len(source))
	}
}

func TestSparseCopyPastEOFMaterializesLowerTail(t *testing.T) {
	mfs, resolved, fh := openSparseRootFile(t)
	copyIntoSparseRootFile(t, mfs, resolved.Inode, fh, 100, 5, []byte("PATCH"))
	requireMaterializedLowerTail(t, mfs, resolved.Path)
}

func TestSparseCopyFromShortSourceKeepsLowerBytesAfterIt(t *testing.T) {
	mfs, resolved, fh := openSparseRootFile(t)
	copyIntoSparseRootFile(t, mfs, resolved.Inode, fh, 0, 4096, []byte("BOOT"))
	raw, err := os.ReadFile(mfs.mutablePath(resolved.Path))
	if err != nil {
		t.Fatal(err)
	}
	if want := "BOOT file content"; string(raw) != want {
		t.Fatalf("backing file = %q, want %q because the copy ends at the source EOF", raw, want)
	}
}

func TestSparseShrinkMaterializesRetainedPrefix(t *testing.T) {
	mfs, resolved, _ := openSparseRootFile(t)
	status := mfs.SetAttr(nil, &fuse.SetAttrIn{NodeId: resolved.Inode, Valid: fuse.FATTR_SIZE, Size: 4}, &fuse.AttrOut{})
	if status != fuse.OK {
		t.Fatalf("shrink: %s", status)
	}
	raw, err := os.ReadFile(mfs.mutablePath(resolved.Path))
	if err != nil {
		t.Fatal(err)
	}
	if want := "root"; string(raw) != want {
		t.Fatalf("backing file = %q, want the retained lower prefix %q", raw, want)
	}
}

func TestSparseWriteAfterTruncateOnOpenHandleKeepsTruncatedBytesGone(t *testing.T) {
	mfs, resolved, fh := openSparseRootFile(t)
	status := mfs.SetAttr(nil, &fuse.SetAttrIn{NodeId: resolved.Inode, Valid: fuse.FATTR_SIZE}, &fuse.AttrOut{})
	if status != fuse.OK {
		t.Fatalf("truncate: %s", status)
	}
	if _, status := mfs.Write(nil, &fuse.WriteIn{NodeId: resolved.Inode, Fh: fh}, []byte("x\n")); status != fuse.OK {
		t.Fatalf("write: %s", status)
	}
	raw, err := os.ReadFile(mfs.mutablePath(resolved.Path))
	if err != nil {
		t.Fatal(err)
	}
	if want := "x\n"; string(raw) != want {
		t.Fatalf("backing file = %q, want %q because the truncate removed the backup bytes", raw, want)
	}
}

func TestSparseFailedCopyKeepsLowerBytesInDestinationBlock(t *testing.T) {
	mfs, resolved, fh := openSparseRootFile(t)
	fd, err := syscall.Open(filepath.Join(t.TempDir(), "source"), os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := syscall.Close(fd); err != nil {
			t.Errorf("close source file: %v", err)
		}
	})
	if err := syscall.Ftruncate(fd, 5); err != nil {
		t.Fatal(err)
	}
	_, status := mfs.CopyFileRange(nil, &fuse.CopyFileRangeIn{
		FhIn:      mfs.registerFh(&passFh{fd: fd}),
		NodeIdOut: resolved.Inode,
		FhOut:     fh,
		Len:       5,
	})
	if status == fuse.OK {
		t.Fatal("copy from a write-only source succeeded, want a failure that copies nothing")
	}
	requireMaterializedLowerTail(t, mfs, resolved.Path)
}

func openMultiBlockSparseFile(t *testing.T, blocks int) (*MutableFS, *ResolvedEntry, uint64, *passFh, uint64) {
	t.Helper()
	var probeStat syscall.Stat_t
	if err := syscall.Stat(t.TempDir(), &probeStat); err != nil {
		t.Fatal(err)
	}
	blockSize := uint64(probeStat.Blksize)
	if blockSize == 0 {
		t.Fatal("filesystem reported zero block size")
	}
	content := make([]byte, int(blockSize)*blocks)
	for i := range blocks {
		fill := byte('A' + i)
		start := i * int(blockSize)
		for j := start; j < start+int(blockSize); j++ {
			content[j] = fill
		}
	}

	dir := t.TempDir()
	config, _ := buzhash.NewConfig(4096)
	ls, err := backupproxy.NewLocalStore(dir, config, false)
	if err != nil {
		t.Fatal(err)
	}
	sess, err := ls.StartSession(context.Background(), backupproxy.BackupConfig{
		BackupType: datastore.BackupVM,
		BackupID:   "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	writer := transfer.NewSessionWriter(context.Background(), sess, "root.mpxar.didx", "root.ppxar.didx")
	rootMeta := pxar.DirMetadata(0o755).Build()
	if err := writer.Begin(&rootMeta, transfer.Options{Format: format.FormatVersion2}); err != nil {
		t.Fatal(err)
	}
	if err := writer.WriteEntry(&pxar.Entry{
		Path:     "multi.bin",
		Kind:     pxar.KindFile,
		Metadata: pxar.FileMetadata(0o644).Build(),
		FileSize: uint64(len(content)),
	}, content); err != nil {
		t.Fatal(err)
	}
	if err := writer.Finish(); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Finish(context.Background()); err != nil {
		t.Fatal(err)
	}

	pxarFS := openTestArchive(t, dir, filepath.Join(dir, "root.mpxar.didx"), filepath.Join(dir, "root.ppxar.didx"))
	mfs := newTestMFS(t, pxarFS)
	resolved, status := mfs.resolve("/multi.bin")
	if status != fuse.OK {
		t.Fatalf("resolve: %s", status)
	}
	if err := mfs.copyUp(resolved); err != nil {
		t.Fatal(err)
	}
	fd, err := syscall.Open(mfs.mutablePath(resolved.Path), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := syscall.Close(fd); err != nil {
			t.Errorf("close backing file: %v", err)
		}
	})
	dst := mfs.newFh(fd, resolved.Path, resolved.Inode, resolved)
	fh := mfs.registerFh(dst)
	return mfs, resolved, fh, dst, blockSize
}

func TestSparseShortCopyFillsPartialBlocksAndLeavesMiddleHoles(t *testing.T) {
	mfs, resolved, _, dst, blockSize := openMultiBlockSparseFile(t, 4)
	const offOut, copied, reqTail = 100, 200, 300
	reqEnd := 3*blockSize + reqTail

	gotBlockSize, err := mfs.fillSparseMargins(dst, offOut, reqEnd)
	if err != nil {
		t.Fatalf("fillSparseMargins: %v", err)
	}
	if gotBlockSize != blockSize {
		t.Fatalf("blockSize = %d, want %d", gotBlockSize, blockSize)
	}
	copiedBytes := bytes.Repeat([]byte{'X'}, copied)
	if _, err := syscall.Pwrite(dst.fd, copiedBytes, offOut); err != nil {
		t.Fatalf("pwrite short copy: %v", err)
	}
	mfs.recordCopy(resolved.Inode, offOut, copied, true)

	if err := mfs.fillUncopied(dst, offOut+copied, reqEnd, blockSize); err != nil {
		t.Fatalf("fillUncopied: %v", err)
	}

	raw, err := os.ReadFile(mfs.mutablePath(resolved.Path))
	if err != nil {
		t.Fatal(err)
	}
	wantBlock0 := bytes.Repeat([]byte{'A'}, int(blockSize))
	copy(wantBlock0[offOut:offOut+copied], copiedBytes)
	if !bytes.Equal(raw[:blockSize], wantBlock0) {
		t.Fatalf("block 0 did not preserve copied bytes and lower tail")
	}
	wantBlock3 := bytes.Repeat([]byte{'D'}, int(blockSize))
	if !bytes.Equal(raw[3*blockSize:4*blockSize], wantBlock3) {
		t.Fatalf("block 3 head was not filled from lower layer")
	}
	for _, blockIdx := range []uint64{1, 2} {
		hole, err := blockIsHole(dst.fd, blockIdx*blockSize, blockSize)
		if err != nil {
			t.Fatalf("blockIsHole(%d): %v", blockIdx, err)
		}
		if !hole {
			t.Fatalf("middle block %d was materialized, want hole", blockIdx)
		}
	}
}

func TestSparseFailedMultiBlockCopyLeavesMiddleBlocksAsHoles(t *testing.T) {
	mfs, resolved, fh, dst, blockSize := openMultiBlockSparseFile(t, 4)
	const offOut, reqTail = 100, 300
	copyLen := 3*blockSize + reqTail - offOut

	srcFd, err := syscall.Open(filepath.Join(t.TempDir(), "source"), os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := syscall.Close(srcFd); err != nil {
			t.Errorf("close source file: %v", err)
		}
	})
	if err := syscall.Ftruncate(srcFd, int64(copyLen)); err != nil {
		t.Fatal(err)
	}

	_, status := mfs.CopyFileRange(nil, &fuse.CopyFileRangeIn{
		FhIn:      mfs.registerFh(&passFh{fd: srcFd}),
		NodeIdOut: resolved.Inode,
		FhOut:     fh,
		OffOut:    offOut,
		Len:       copyLen,
	})
	if status == fuse.OK {
		t.Fatal("copy from write-only source succeeded, want failure")
	}

	raw, err := os.ReadFile(mfs.mutablePath(resolved.Path))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw[:blockSize], bytes.Repeat([]byte{'A'}, int(blockSize))) {
		t.Fatalf("block 0 did not retain lower content after failed copy")
	}
	if !bytes.Equal(raw[3*blockSize:4*blockSize], bytes.Repeat([]byte{'D'}, int(blockSize))) {
		t.Fatalf("block 3 did not retain lower content after failed copy")
	}
	for _, blockIdx := range []uint64{1, 2} {
		hole, err := blockIsHole(dst.fd, blockIdx*blockSize, blockSize)
		if err != nil {
			t.Fatalf("blockIsHole(%d): %v", blockIdx, err)
		}
		if !hole {
			t.Fatalf("middle block %d was materialized on failed copy, want hole", blockIdx)
		}
	}
}

func TestUncopiedBlockSpans(t *testing.T) {
	const blockSize = 4096
	cases := []struct {
		name      string
		copyEnd   uint64
		reqEnd    uint64
		blockSize uint64
		want      [2][2]uint64
	}{
		{
			name:      "same block clamps to reqEnd without duplicate tail",
			copyEnd:   100,
			reqEnd:    500,
			blockSize: blockSize,
			want:      [2][2]uint64{{100, 500}, {0, 0}},
		},
		{
			name:      "same block to aligned end",
			copyEnd:   100,
			reqEnd:    blockSize,
			blockSize: blockSize,
			want:      [2][2]uint64{{100, blockSize}, {0, 0}},
		},
		{
			name:      "cross multiple blocks leaves middle unmaterialized",
			copyEnd:   100,
			reqEnd:    3*blockSize + 300,
			blockSize: blockSize,
			want:      [2][2]uint64{{100, blockSize}, {3 * blockSize, 3*blockSize + 300}},
		},
		{
			name:      "aligned copyEnd fills only trailing partial block",
			copyEnd:   blockSize,
			reqEnd:    2*blockSize + 300,
			blockSize: blockSize,
			want:      [2][2]uint64{{0, 0}, {2 * blockSize, 2*blockSize + 300}},
		},
		{
			name:      "empty range returns no spans",
			copyEnd:   500,
			reqEnd:    500,
			blockSize: blockSize,
			want:      [2][2]uint64{},
		},
		{
			name:      "zero block size returns no spans",
			copyEnd:   100,
			reqEnd:    500,
			blockSize: 0,
			want:      [2][2]uint64{},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := uncopiedBlockSpans(tc.copyEnd, tc.reqEnd, tc.blockSize)
			if got != tc.want {
				t.Fatalf("uncopiedBlockSpans(%d, %d, %d) = %v, want %v", tc.copyEnd, tc.reqEnd, tc.blockSize, got, tc.want)
			}
		})
	}
}

func TestSparseFailedCopyPreservesErrnoWhenFillFails(t *testing.T) {
	mfs, resolved, fh := openSparseRootFile(t)
	dst := mfs.getFh(fh)
	if _, err := syscall.Pwrite(dst.fd, []byte("Z"), 10); err != nil {
		t.Fatalf("pre-allocate block 0: %v", err)
	}
	mfs.pxar.readerMu.Lock()
	mfs.pxar.readerAt = nil
	mfs.pxar.readerMu.Unlock()

	srcFd, err := syscall.Open(filepath.Join(t.TempDir(), "source"), os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := syscall.Close(srcFd); err != nil {
			t.Errorf("close source file: %v", err)
		}
	})
	if err := syscall.Ftruncate(srcFd, 5); err != nil {
		t.Fatal(err)
	}

	_, status := mfs.CopyFileRange(nil, &fuse.CopyFileRangeIn{
		FhIn:      mfs.registerFh(&passFh{fd: srcFd}),
		NodeIdOut: resolved.Inode,
		FhOut:     fh,
		Len:       5,
	})
	if status != fuse.EBADF {
		t.Fatalf("CopyFileRange status = %v, want %v", status, fuse.EBADF)
	}
}

func TestSparseReadsDuringExtendingWritesAreRaceFree(t *testing.T) {
	mfs, resolved, fh := openSparseRootFile(t)
	header := fuse.InHeader{NodeId: resolved.Inode}
	const blocks, blockSize = 200, 4096
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range uint64(blocks) {
			if _, status := mfs.Write(nil, &fuse.WriteIn{InHeader: header, Fh: fh, Offset: i * blockSize}, []byte("PATCH")); status != fuse.OK {
				t.Errorf("write block %d: %s", i, status)
			}
		}
	})
	wg.Go(func() {
		buf := make([]byte, blockSize)
		for range blocks {
			if _, status := mfs.Read(nil, &fuse.ReadIn{InHeader: header, Fh: fh, Size: blockSize}, buf); status != fuse.OK {
				t.Errorf("read: %s", status)
			}
		}
	})
	wg.Wait()
}

func TestDataExtentsMergeAndTrim(t *testing.T) {
	extents := addDataExtent(nil, 20, 30)
	extents = addDataExtent(extents, 0, 10)
	extents = addDataExtent(extents, 10, 20)
	extents = addDataExtent(extents, 40, 50)
	want := []dataExtent{{Start: 0, End: 30}, {Start: 40, End: 50}}
	if len(extents) != len(want) || extents[0] != want[0] || extents[1] != want[1] {
		t.Fatalf("merged extents = %#v, want %#v", extents, want)
	}
	extents = trimDataExtents(extents, 45)
	want[1].End = 45
	if len(extents) != len(want) || extents[0] != want[0] || extents[1] != want[1] {
		t.Fatalf("trimmed extents = %#v, want %#v", extents, want)
	}
}

func TestSparseNodeCodecBackwardCompatibility(t *testing.T) {
	node := &GraphNode{
		ID:          7,
		Kind:        NodeFile,
		HasData:     true,
		SparseData:  true,
		LowerSize:   1024,
		DataExtents: []dataExtent{{Start: 4, End: 12}, {Start: 20, End: 32}},
	}
	decoded := decodeNode(encodeNode(node), node.ID)
	if !decoded.SparseData || decoded.LowerSize != node.LowerSize || len(decoded.DataExtents) != 2 || decoded.DataExtents[1] != node.DataExtents[1] {
		t.Fatalf("decoded sparse node = %#v", decoded)
	}
	legacy := encodeNode(&GraphNode{Kind: NodeFile, HasData: true})
	legacy = legacy[:len(legacy)-13]
	decoded = decodeNode(legacy, node.ID)
	if decoded.SparseData || len(decoded.DataExtents) != 0 {
		t.Fatalf("legacy node decoded as sparse: %#v", decoded)
	}
}
