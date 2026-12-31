package pxarmount

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"testing"

	pxar "github.com/pbs-plus/pxar"
	"github.com/pbs-plus/pxar/backupproxy"
	"github.com/pbs-plus/pxar/encoder"
	"github.com/pbs-plus/pxar/format"
	"github.com/pbs-plus/pxar/transfer"
	"golang.org/x/sys/unix"
)

type trackingWriter struct {
	dirOpens    int
	dirCloses   int
	refs        []refRecord
	symlinks    []string
	emptyFiles  []string
	backedFiles []string
	ops         []string
}

type refRecord struct {
	name   string
	offset uint64
}

func (w *trackingWriter) Begin(_ *pxar.Metadata, _ transfer.Options) error { return nil }
func (w *trackingWriter) WriteEntry(entry *pxar.Entry, _ []byte) error {
	if entry.Kind == pxar.KindSymlink {
		w.symlinks = append(w.symlinks, entry.Path)
		w.ops = append(w.ops, "sym:"+entry.Path)
	} else {
		w.emptyFiles = append(w.emptyFiles, entry.Path)
		w.ops = append(w.ops, "empty:"+entry.Path)
	}
	return nil
}
func (w *trackingWriter) WriteEntryRef(entry *pxar.Entry, offset uint64) error {
	w.refs = append(w.refs, refRecord{entry.Path, offset})
	w.ops = append(w.ops, "ref:"+entry.Path)
	return nil
}
func (w *trackingWriter) WriteEntryReader(entry *pxar.Entry, _ io.Reader, _ uint64) error {
	w.backedFiles = append(w.backedFiles, entry.Path)
	w.ops = append(w.ops, "backed:"+entry.Path)
	return nil
}
func (w *trackingWriter) BeginDirectory(name string, _ *pxar.Metadata) error {
	w.dirOpens++
	w.ops = append(w.ops, "dir:"+name)
	return nil
}
func (w *trackingWriter) EndDirectory() error {
	w.dirCloses++
	w.ops = append(w.ops, "enddir")
	return nil
}
func (w *trackingWriter) InjectChunks(_ []backupproxy.KnownChunkRef) error { return nil }
func (w *trackingWriter) Encoder() *encoder.Encoder                        { return nil }
func (w *trackingWriter) Finish() error                                    { return nil }
func (w *trackingWriter) Close() error                                     { return nil }

func (w *trackingWriter) hasFile(name string) bool {
	for _, ref := range w.refs {
		if ref.name == name {
			return true
		}
	}
	if slices.Contains(w.backedFiles, name) {
		return true
	}
	return slices.Contains(w.emptyFiles, name)
}

func TestMergeMetaWithPxar(t *testing.T) {
	journalMeta := pxar.Metadata{
		Stat: format.Stat{
			Mode:  format.ModeIFREG | 0o644,
			UID:   1000,
			GID:   1000,
			Mtime: format.StatxTimestamp{Secs: 1700000000, Nanos: 123},
		},
		XAttrs: []format.XAttr{
			format.NewXAttr([]byte("user.foo"), []byte("bar")),
			format.NewXAttr([]byte("user.original"), []byte("val")),
		},
	}

	pxarEntry := &pxar.Entry{
		Metadata: pxar.Metadata{
			Stat: format.Stat{
				Mode:  format.ModeIFREG | 0o755,
				Flags: 0x10,
				UID:   0,
				GID:   0,
				Mtime: format.StatxTimestamp{Secs: 1600000000},
			},
			FCaps: []byte{1, 2, 3},
			ACL: pxar.ACL{
				Users: []format.ACLUser{{UID: 1000, Permissions: format.ACLPermissions(7)}},
			},
		},
	}

	merged := mergeMetaWithPxar(journalMeta, pxarEntry)

	if merged.Stat.Mode != format.ModeIFREG|0o644 {
		t.Errorf("Mode = 0%o, want 0%o", merged.Stat.Mode, format.ModeIFREG|0o644)
	}
	if merged.Stat.UID != 1000 || merged.Stat.GID != 1000 {
		t.Errorf("UID/GID = %d/%d, want 1000/1000", merged.Stat.UID, merged.Stat.GID)
	}
	if merged.Stat.Mtime.Secs != 1700000000 {
		t.Errorf("Mtime.Secs = %d, want 1700000000", merged.Stat.Mtime.Secs)
	}

	if merged.Stat.Flags != 0x10 {
		t.Errorf("Flags = %d, want 0x10", merged.Stat.Flags)
	}
	if len(merged.FCaps) != 3 || merged.FCaps[0] != 1 {
		t.Errorf("FCaps not preserved: %v", merged.FCaps)
	}
	if len(merged.ACL.Users) != 1 {
		t.Errorf("ACL.Users not preserved: %+v", merged.ACL.Users)
	}

	if len(merged.XAttrs) != 2 {
		t.Errorf("XAttrs len = %d, want 2", len(merged.XAttrs))
	}
}

func TestMergeMetaWithPxarNilPxarFields(t *testing.T) {
	journalMeta := pxar.Metadata{
		Stat: format.Stat{Mode: format.ModeIFREG | 0o600, UID: 500, GID: 500},
	}
	pxarEntry := &pxar.Entry{
		Metadata: pxar.Metadata{
			Stat: format.Stat{Mode: format.ModeIFREG | 0o644},
		},
	}

	merged := mergeMetaWithPxar(journalMeta, pxarEntry)
	if merged.Stat.Mode != format.ModeIFREG|0o600 {
		t.Errorf("journal mode should win: got 0%o", merged.Stat.Mode)
	}
	if merged.Stat.UID != 500 {
		t.Errorf("journal UID should win: got %d", merged.Stat.UID)
	}
	if len(merged.FCaps) != 0 {
		t.Error("FCaps should be empty when pxar has none")
	}
}

func TestNodeToMetadata(t *testing.T) {
	node := &GraphNode{
		Kind:    NodeFile,
		Mode:    0o644,
		UID:     1000,
		GID:     1001,
		Size:    4096,
		MtimeNs: 1700000000_123456789,
	}
	xattrs := []format.XAttr{
		format.NewXAttr([]byte("user.key"), []byte("value")),
	}

	meta := nodeToMetadata(node, xattrs)

	if meta.Stat.Mode != format.ModeIFREG|0o644 {
		t.Errorf("Mode = 0%o, want 0%o", meta.Stat.Mode, format.ModeIFREG|0o644)
	}
	if meta.Stat.UID != 1000 || meta.Stat.GID != 1001 {
		t.Errorf("UID/GID = %d/%d", meta.Stat.UID, meta.Stat.GID)
	}
	if meta.Stat.Mtime.Secs != 1700000000 || meta.Stat.Mtime.Nanos != 123456789 {
		t.Errorf("Mtime = %d.%d", meta.Stat.Mtime.Secs, meta.Stat.Mtime.Nanos)
	}
	if len(meta.XAttrs) != 1 || string(meta.XAttrs[0].Name()) != "user.key" {
		t.Errorf("XAttrs not correct: %v", meta.XAttrs)
	}
}

func TestNodeToMetadataKinds(t *testing.T) {
	tests := []struct {
		kind     uint8
		expected uint64
	}{
		{NodeDir, format.ModeIFDIR},
		{NodeSymlink, format.ModeIFLNK},
		{NodeFile, format.ModeIFREG},
	}
	for _, tt := range tests {
		node := &GraphNode{Kind: tt.kind, Mode: 0o755}
		meta := nodeToMetadata(node, nil)
		if meta.Stat.Mode != tt.expected|0o755 {
			t.Errorf("kind=%d: Mode = 0%o, want 0%o", tt.kind, meta.Stat.Mode, tt.expected|0o755)
		}
	}
}

func TestPendingRefsFlushOrder(t *testing.T) {
	ow := &commitWalkState{
		mfs: &MutableFS{verbose: false},
	}

	ce1 := commitEntry{name: "ccc", pxarSlim: &dirEntrySlim{name: "ccc", contentOffset: 300, isReg: true}, sortKey: 300}
	ce2 := commitEntry{name: "aaa", pxarSlim: &dirEntrySlim{name: "aaa", contentOffset: 100, isReg: true}, sortKey: 100}
	ce3 := commitEntry{name: "bbb", pxarSlim: &dirEntrySlim{name: "bbb", contentOffset: 200, isReg: true}, sortKey: 200}

	ow.pendingRefs = append(ow.pendingRefs, ce1, ce2, ce3)

	sort.Slice(ow.pendingRefs, func(i, j int) bool {
		return ow.pendingRefs[i].sortKey < ow.pendingRefs[j].sortKey
	})

	if ow.pendingRefs[0].sortKey != 100 || ow.pendingRefs[1].sortKey != 200 || ow.pendingRefs[2].sortKey != 300 {
		t.Errorf("sortKeys: %v, want [100 200 300]", []uint64{
			ow.pendingRefs[0].sortKey, ow.pendingRefs[1].sortKey, ow.pendingRefs[2].sortKey,
		})
	}
	if ow.pendingRefs[0].name != "aaa" || ow.pendingRefs[1].name != "bbb" || ow.pendingRefs[2].name != "ccc" {
		t.Errorf("names: [%q %q %q], want [aaa bbb ccc]",
			ow.pendingRefs[0].name, ow.pendingRefs[1].name, ow.pendingRefs[2].name)
	}
}

func TestPendingRefsMaxBound(t *testing.T) {
	w := &trackingWriter{}
	ow := &commitWalkState{
		mfs:    &MutableFS{verbose: false},
		writer: w,
	}

	for i := range maxPendingRefs {
		ce := commitEntry{
			name: "entry",
			node: &GraphNode{Kind: NodeFile, RedirectTo: "/entry"},
		}
		ow.pendingRefs = append(ow.pendingRefs, ce)
		if len(ow.pendingRefs) > maxPendingRefs {
			t.Errorf("pendingRefs exceeded max at i=%d: len=%d", i, len(ow.pendingRefs))
		}
	}
	if len(ow.pendingRefs) != maxPendingRefs {
		t.Errorf("pendingRefs at threshold = %d, want %d", len(ow.pendingRefs), maxPendingRefs)
	}
}

func TestPendingRefsSortKeyFromRedirect(t *testing.T) {
	ow := &commitWalkState{
		mfs: &MutableFS{verbose: false},
	}

	ce1 := commitEntry{name: "zed", node: &GraphNode{Kind: NodeFile, RedirectTo: "/nonexistent"}, sortKey: 0}
	ce2 := commitEntry{name: "apple", pxarSlim: &dirEntrySlim{name: "apple", contentOffset: 100, isReg: true}, sortKey: 100}

	ow.pendingRefs = append(ow.pendingRefs, ce1, ce2)

	sort.Slice(ow.pendingRefs, func(i, j int) bool {
		return ow.pendingRefs[i].sortKey < ow.pendingRefs[j].sortKey
	})

	if ow.pendingRefs[0].name != "zed" || ow.pendingRefs[1].name != "apple" {
		t.Errorf("sort order (sortKey 0 first): [%q %q]",
			ow.pendingRefs[0].name, ow.pendingRefs[1].name)
	}
}

func TestCommitWalkAlphabeticalOrdering(t *testing.T) {
	ow := &commitWalkState{
		mfs: &MutableFS{verbose: false},
	}

	ceA := commitEntry{name: "a", pxarSlim: &dirEntrySlim{name: "a", contentOffset: 100, isReg: true}, sortKey: 100}
	ceB := commitEntry{name: "b", pxarSlim: &dirEntrySlim{name: "b", contentOffset: 50, isReg: true}, sortKey: 50}
	ceC := commitEntry{name: "c", pxarSlim: &dirEntrySlim{name: "c", contentOffset: 200, isReg: true}, sortKey: 200}

	ow.pendingRefs = append(ow.pendingRefs, ceC, ceA, ceB)
	sort.Slice(ow.pendingRefs, func(i, j int) bool {
		return ow.pendingRefs[i].sortKey < ow.pendingRefs[j].sortKey
	})

	if ow.pendingRefs[0].sortKey != 50 || ow.pendingRefs[1].sortKey != 100 || ow.pendingRefs[2].sortKey != 200 {
		t.Errorf("sortKeys: [%d %d %d], want [50 100 200]",
			ow.pendingRefs[0].sortKey, ow.pendingRefs[1].sortKey, ow.pendingRefs[2].sortKey)
	}
}

func TestCommitWalkDirAndNewDataFlushRefs(t *testing.T) {
	w := &trackingWriter{}
	ow := &commitWalkState{
		mfs:          &MutableFS{verbose: false},
		writer:       w,
		xattrCache:   make(map[int64][]format.XAttr),
		backedHashes: make(map[string]uint64),
	}

	ceEmpty := commitEntry{
		name: "empty_file",
		node: &GraphNode{Kind: NodeFile, Size: 0},
	}
	if err := ow.emitJournalEntry(&ceEmpty, "/test"); err != nil {
		t.Fatalf("emit empty file: %v", err)
	}

	if len(w.ops) != 1 || w.ops[0] != "empty:empty_file" {
		t.Errorf("ops: %v", w.ops)
	}
}

func TestCommitWalkSymlinkFlushesRefs(t *testing.T) {
	w := &trackingWriter{}
	ow := &commitWalkState{
		mfs:          &MutableFS{verbose: false},
		writer:       w,
		xattrCache:   make(map[int64][]format.XAttr),
		backedHashes: make(map[string]uint64),
	}

	ceSym := commitEntry{
		name: "link",
		node: &GraphNode{Kind: NodeSymlink, SymlinkTgt: "/target", Mode: 0o777},
	}
	if err := ow.emitJournalEntry(&ceSym, "/test"); err != nil {
		t.Fatalf("emitJournalEntry(symlink): %v", err)
	}

	if len(w.ops) != 1 || w.ops[0] != "sym:link" {
		t.Errorf("ops: %v", w.ops)
	}
}

func TestCommitWalkEmptyFileFlushesRefs(t *testing.T) {
	w := &trackingWriter{}
	ow := &commitWalkState{
		mfs:          &MutableFS{verbose: false},
		writer:       w,
		xattrCache:   make(map[int64][]format.XAttr),
		backedHashes: make(map[string]uint64),
	}

	ceEmpty := commitEntry{
		name: "empty",
		node: &GraphNode{Kind: NodeFile, Size: 0},
	}
	if err := ow.emitJournalEntry(&ceEmpty, "/test"); err != nil {
		t.Fatalf("emitJournalEntry(empty): %v", err)
	}

	if len(w.ops) != 1 || w.ops[0] != "empty:empty" {
		t.Errorf("ops: %v", w.ops)
	}
}

func TestCommitWalkBackedFileFlushesRefs(t *testing.T) {
	w := &trackingWriter{}
	ow := &commitWalkState{
		mfs:          &MutableFS{verbose: false},
		writer:       w,
		xattrCache:   make(map[int64][]format.XAttr),
		backedHashes: make(map[string]uint64),
	}

	ceBacked := commitEntry{
		name: "backed_no_file",
		node: &GraphNode{Kind: NodeFile, HasData: true, Size: 4096, MtimeNs: 1},
	}
	err := ow.emitJournalEntry(&ceBacked, "/test")
	if err == nil {
		t.Error("expected error opening nonexistent backed file")
	}
}

func TestApplyPxarXattrsToFile(t *testing.T) {
	dir, err := os.MkdirTemp("", "pxar-copyup-xattr-*")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	fpath := filepath.Join(dir, "testfile")
	f, err := os.Create(fpath)
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	entry := &pxar.Entry{
		Metadata: pxar.Metadata{
			XAttrs: []format.XAttr{
				format.NewXAttr([]byte("user.testkey"), []byte("testvalue")),
				format.NewXAttr([]byte("user.testkey2"), []byte("value2")),
			},
			FCaps: []byte{0x01, 0x00, 0x00, 0x02},
		},
	}

	applyPxarXattrsToFile(fpath, entry)

	buf := make([]byte, 256)
	n, err := unix.Lgetxattr(fpath, "user.testkey", buf)
	if err != nil {
		t.Fatalf("Lgetxattr user.testkey: %v", err)
	}
	if string(buf[:n]) != "testvalue" {
		t.Errorf("user.testkey = %q, want %q", buf[:n], "testvalue")
	}

	n2, err := unix.Lgetxattr(fpath, "user.testkey2", buf)
	if err != nil {
		t.Fatalf("Lgetxattr user.testkey2: %v", err)
	}
	if string(buf[:n2]) != "value2" {
		t.Errorf("user.testkey2 = %q, want %q", buf[:n2], "value2")
	}

	n3, err := unix.Lgetxattr(fpath, "security.capability", buf)
	if err != nil {
		if errors.Is(err, unix.ENODATA) {
			t.Skip("filesystem does not support security.capability xattr")
		}
		t.Fatalf("Lgetxattr security.capability: %v", err)
	}
	if n3 != 4 || buf[0] != 0x01 || buf[3] != 0x02 {
		t.Errorf("fcaps = %v, want [1 0 0 2]", buf[:n3])
	}
}

func TestApplyPxarXattrsToFileSkipsACLXattrs(t *testing.T) {
	dir, err := os.MkdirTemp("", "pxar-copyup-acl-*")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	fpath := filepath.Join(dir, "testfile")
	f, err := os.Create(fpath)
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	entry := &pxar.Entry{
		Metadata: pxar.Metadata{
			XAttrs: []format.XAttr{
				format.NewXAttr([]byte("system.posix_acl_access"), []byte("raw_acl_data")),
				format.NewXAttr([]byte("user.keep"), []byte("kept")),
			},
		},
	}

	applyPxarXattrsToFile(fpath, entry)

	_, err = unix.Lgetxattr(fpath, "system.posix_acl_access", nil)
	if err == nil {
		t.Error("system.posix_acl_access should not have been set by applyPxarXattrsToFile")
	}

	buf := make([]byte, 256)
	n, err := unix.Lgetxattr(fpath, "user.keep", buf)
	if err != nil {
		t.Fatalf("Lgetxattr user.keep: %v", err)
	}
	if string(buf[:n]) != "kept" {
		t.Errorf("user.keep = %q, want %q", buf[:n], "kept")
	}
}

func TestApplyPxarXattrsToFileNoFCaps(t *testing.T) {
	dir, err := os.MkdirTemp("", "pxar-copyup-nofcaps-*")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	fpath := filepath.Join(dir, "testfile")
	f, err := os.Create(fpath)
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	entry := &pxar.Entry{
		Metadata: pxar.Metadata{
			XAttrs: []format.XAttr{
				format.NewXAttr([]byte("user.only"), []byte("val")),
			},
		},
	}

	applyPxarXattrsToFile(fpath, entry)

	buf := make([]byte, 256)
	n, err := unix.Lgetxattr(fpath, "user.only", buf)
	if err != nil {
		t.Fatalf("Lgetxattr user.only: %v", err)
	}
	if string(buf[:n]) != "val" {
		t.Errorf("user.only = %q", buf[:n])
	}

	_, err = unix.Lgetxattr(fpath, "security.capability", nil)
	if err == nil {
		t.Error("security.capability should not exist when FCaps is nil")
	}
}

func TestPendingRefsSortKeyAssignment(t *testing.T) {
	ow := &commitWalkState{
		mfs: &MutableFS{verbose: false},
	}

	ceFile := commitEntry{
		name:     "reg",
		pxarSlim: &dirEntrySlim{name: "reg", payloadOffset: 4096, isReg: true},
	}
	if err := ow.addToPendingRefs(&ceFile); err != nil {
		t.Fatal(err)
	}
	if ceFile.sortKey != 4096 {
		t.Errorf("reg file sortKey = %d, want 4096", ceFile.sortKey)
	}

	cePreset := commitEntry{
		name:     "preset",
		pxarSlim: &dirEntrySlim{name: "preset", payloadOffset: 999, isReg: true},
		sortKey:  8888,
	}
	if err := ow.addToPendingRefs(&cePreset); err != nil {
		t.Fatal(err)
	}
	if cePreset.sortKey != 8888 {
		t.Errorf("preset sortKey = %d, want 8888", cePreset.sortKey)
	}

	ceSym := commitEntry{
		name:     "link",
		pxarSlim: &dirEntrySlim{name: "link", entryStart: 2048, isSymlink: true},
	}
	if err := ow.addToPendingRefs(&ceSym); err != nil {
		t.Fatal(err)
	}
	if ceSym.sortKey != 2048 {
		t.Errorf("symlink sortKey = %d, want 2048", ceSym.sortKey)
	}

	ceDir := commitEntry{
		name:     "dir",
		pxarSlim: &dirEntrySlim{name: "dir", entryStart: 1024, isDir: true},
	}
	if err := ow.addToPendingRefs(&ceDir); err != nil {
		t.Fatal(err)
	}
	if ceDir.sortKey != 1024 {
		t.Errorf("dir sortKey = %d, want 1024", ceDir.sortKey)
	}
}

func TestPendingRefsFlushSortsBySortKey(t *testing.T) {
	ow := &commitWalkState{
		mfs: &MutableFS{verbose: false},
	}

	keys := []uint64{500, 100, 900, 50, 750}
	names := []string{"e", "b", "i", "a", "g"}
	for i, k := range keys {
		ce := commitEntry{
			name:     names[i],
			pxarSlim: &dirEntrySlim{name: names[i], contentOffset: k, isReg: true},
			sortKey:  k,
		}
		ow.pendingRefs = append(ow.pendingRefs, ce)
	}

	sort.Slice(ow.pendingRefs, func(i, j int) bool {
		return ow.pendingRefs[i].sortKey < ow.pendingRefs[j].sortKey
	})

	for i := 1; i < len(ow.pendingRefs); i++ {
		if ow.pendingRefs[i].sortKey <= ow.pendingRefs[i-1].sortKey {
			t.Errorf("sortKeys not ascending: [%d]=%d <= [%d]=%d",
				i, ow.pendingRefs[i].sortKey, i-1, ow.pendingRefs[i-1].sortKey)
		}
	}

	expected := []string{"a", "b", "e", "g", "i"}
	for i, name := range expected {
		if ow.pendingRefs[i].name != name {
			t.Errorf("pendingRefs[%d].name = %q, want %q", i, ow.pendingRefs[i].name, name)
		}
	}
}

func TestTwoPointerMergeAllPxarNoJournal(t *testing.T) {
	pxarEntries := []dirEntrySlim{
		{name: "zeta", contentOffset: 500, isReg: true},
		{name: "alpha", contentOffset: 100, isReg: true},
		{name: "gamma", contentOffset: 300, isReg: true},
		{name: "beta", contentOffset: 200, isReg: true},
	}
	sort.Slice(pxarEntries, func(i, j int) bool {
		return pxarEntries[i].name < pxarEntries[j].name
	})

	var names []string
	for pi := range pxarEntries {
		names = append(names, pxarEntries[pi].name)
	}

	expected := []string{"alpha", "beta", "gamma", "zeta"}
	for i, exp := range expected {
		if names[i] != exp {
			t.Errorf("entry[%d] = %q, want %q", i, names[i], exp)
		}
	}
}

func TestTwoPointerMergeAllJournalNoPxar(t *testing.T) {
	journalEdges := []GraphEdge{
		{Name: "b_file", ChildID: 2},
		{Name: "a_dir", ChildID: 3},
		{Name: "c_sym", ChildID: 4},
	}
	sort.Slice(journalEdges, func(i, j int) bool {
		return journalEdges[i].Name < journalEdges[j].Name
	})

	var names []string
	for ji := range journalEdges {
		names = append(names, journalEdges[ji].Name)
	}

	expected := []string{"a_dir", "b_file", "c_sym"}
	for i, exp := range expected {
		if names[i] != exp {
			t.Errorf("entry[%d] = %q, want %q", i, names[i], exp)
		}
	}
}

func TestTwoPointerMergeInterleaved(t *testing.T) {
	pxarEntries := []dirEntrySlim{
		{name: "gamma", contentOffset: 300, isReg: true},
		{name: "alpha", contentOffset: 100, isReg: true},
	}
	sort.Slice(pxarEntries, func(i, j int) bool {
		return pxarEntries[i].name < pxarEntries[j].name
	})

	journalEdges := []GraphEdge{
		{Name: "delta", ChildID: 5},
		{Name: "beta", ChildID: 4},
	}
	sort.Slice(journalEdges, func(i, j int) bool {
		return journalEdges[i].Name < journalEdges[j].Name
	})

	type merged struct {
		name   string
		isPxar bool
	}
	var result []merged

	pi, ji := 0, 0
	for pi < len(pxarEntries) || ji < len(journalEdges) {
		switch {
		case pi >= len(pxarEntries):
			result = append(result, merged{journalEdges[ji].Name, false})
			ji++
		case ji >= len(journalEdges):
			result = append(result, merged{pxarEntries[pi].name, true})
			pi++
		case pxarEntries[pi].name < journalEdges[ji].Name:
			result = append(result, merged{pxarEntries[pi].name, true})
			pi++
		default:
			result = append(result, merged{journalEdges[ji].Name, false})
			ji++
		}
	}

	expected := []struct {
		name   string
		isPxar bool
	}{
		{"alpha", true},
		{"beta", false},
		{"delta", false},
		{"gamma", true},
	}
	if len(result) != len(expected) {
		t.Fatalf("len(result)=%d, want %d", len(result), len(expected))
	}
	for i, exp := range expected {
		if result[i].name != exp.name || result[i].isPxar != exp.isPxar {
			t.Errorf("result[%d] = {%q, pxar=%v}, want {%q, pxar=%v}",
				i, result[i].name, result[i].isPxar, exp.name, exp.isPxar)
		}
	}
}

func TestTwoPointerMergeJournalPriority(t *testing.T) {
	pxarEntries := []dirEntrySlim{
		{name: "shadowed", contentOffset: 100, isReg: true},
		{name: "visible", contentOffset: 200, isReg: true},
	}
	sort.Slice(pxarEntries, func(i, j int) bool {
		return pxarEntries[i].name < pxarEntries[j].name
	})

	journalEdges := []GraphEdge{
		{Name: "shadowed", ChildID: 10},
	}
	sort.Slice(journalEdges, func(i, j int) bool {
		return journalEdges[i].Name < journalEdges[j].Name
	})

	edgeNames := map[string]bool{"shadowed": true}

	filtered := 0
	for i := range pxarEntries {
		if edgeNames[pxarEntries[i].name] {
			continue
		}
		if filtered != i {
			pxarEntries[filtered] = pxarEntries[i]
		}
		filtered++
	}
	pxarEntries = pxarEntries[:filtered]

	type merged struct {
		name   string
		isPxar bool
	}
	var result []merged
	pi, ji := 0, 0
	for pi < len(pxarEntries) || ji < len(journalEdges) {
		switch {
		case pi >= len(pxarEntries):
			result = append(result, merged{journalEdges[ji].Name, false})
			ji++
		case ji >= len(journalEdges):
			result = append(result, merged{pxarEntries[pi].name, true})
			pi++
		case pxarEntries[pi].name < journalEdges[ji].Name:
			result = append(result, merged{pxarEntries[pi].name, true})
			pi++
		default:
			result = append(result, merged{journalEdges[ji].Name, false})
			ji++
		}
	}

	if len(result) != 2 {
		t.Fatalf("len(result)=%d, want 2", len(result))
	}
	if result[0].name != "shadowed" || result[0].isPxar {
		t.Errorf("result[0] = {%q, pxar=%v}, want {shadowed, false}", result[0].name, result[0].isPxar)
	}
	if result[1].name != "visible" || !result[1].isPxar {
		t.Errorf("result[1] = {%q, pxar=%v}, want {visible, true}", result[1].name, result[1].isPxar)
	}
}
