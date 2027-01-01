package pxarmount

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"

	pebblev1 "github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	vfsv1 "github.com/cockroachdb/pebble/vfs"
)

type legacyJournalCase struct {
	name    string
	format  pebblev1.FormatMajorVersion
	flushed bool
}

func legacyJournalWrites() []pebbleSet {
	root := encodeNode(&GraphNode{ID: 1, Kind: NodeDir, Mode: 16877, RedirectTo: "/"})
	file := encodeNode(&GraphNode{ID: 2, Kind: NodeFile, Mode: 0o100644, HasData: true})
	return []pebbleSet{
		{key: metaKey("schema_version"), value: fmt.Append(nil, schemaVersion)},
		{key: nextNodeIDKey(), value: encodeInt64(3)},
		{key: nodeKey(1), value: root},
		{key: checksumKey(1), value: encodeUint32(fnv32(root))},
		{key: edgeKey(1, "legacy.bin"), value: encodeInt64(2)},
		{key: nodeKey(2), value: file},
		{key: checksumKey(2), value: encodeUint32(fnv32(file))},
		{key: xattrKey(2, "user.legacy"), value: []byte("kept")},
		{key: metaKey("legacy_sample"), value: []byte("legacy-value")},
	}
}

func writePebbleV1Journal(t *testing.T, dir string, format pebblev1.FormatMajorVersion, flush bool) {
	t.Helper()
	db, err := pebblev1.Open(dir, &pebblev1.Options{FS: vfsv1.Default, FormatMajorVersion: format, MemTableSize: 4 << 20})
	if err != nil {
		t.Fatalf("pebble v1 open: %v", err)
	}
	for _, w := range legacyJournalWrites() {
		if err := db.Set(w.key, w.value, pebblev1.Sync); err != nil {
			t.Fatalf("pebble v1 set %q: %v", w.key, err)
		}
	}
	if flush {
		if err := db.Flush(); err != nil {
			t.Fatalf("pebble v1 flush: %v", err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("pebble v1 close: %v", err)
	}
}

func pebbleV1Value(t *testing.T, db *pebblev1.DB, key []byte) []byte {
	t.Helper()
	val, closer, err := db.Get(key)
	if err != nil {
		t.Fatalf("pebble v1 get %q: %v", key, err)
	}
	if err := closer.Close(); err != nil {
		t.Fatalf("pebble v1 close %q: %v", key, err)
	}
	return val
}

func pebbleV2Value(t *testing.T, db *pebble.DB, key []byte) []byte {
	t.Helper()
	val, closer, err := db.Get(key)
	if err != nil {
		t.Fatalf("pebble v2 get %q: %v", key, err)
	}
	if err := closer.Close(); err != nil {
		t.Fatalf("pebble v2 close %q: %v", key, err)
	}
	return val
}

func assertPebbleRows(t *testing.T, want []pebbleSet, get func([]byte) []byte) {
	t.Helper()
	for _, w := range want {
		if got := get(w.key); !bytes.Equal(got, w.value) {
			t.Fatalf("key %q = %x, want %x", w.key, got, w.value)
		}
	}
}

func assertPebbleV1Format(t *testing.T, dir string, want uint64) {
	t.Helper()
	desc, err := pebblev1.Peek(dir, vfsv1.Default)
	if err != nil || !desc.Exists {
		t.Fatalf("pebble v1 peek: desc = %+v, err = %v", desc, err)
	}
	if uint64(desc.FormatMajorVersion) != want {
		t.Fatalf("pebble v1 format = %s, want %d", desc.FormatMajorVersion, want)
	}
}

func assertOnDiskFormat(t *testing.T, dir string, want uint64) {
	t.Helper()
	assertPebbleV1Format(t, dir, want)
	desc, err := pebble.Peek(dir, vfs.Default)
	if err != nil || !desc.Exists {
		t.Fatalf("pebble v2 peek: desc = %+v, err = %v", desc, err)
	}
	if uint64(desc.FormatMajorVersion) != want {
		t.Fatalf("pebble v2 format = %s, want %d", desc.FormatMajorVersion, want)
	}
}

func assertSSTables(t *testing.T, dir string, want bool) {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, "*.sst"))
	if err != nil {
		t.Fatal(err)
	}
	if (len(matches) > 0) != want {
		t.Fatalf("sstables in %s = %v, want present = %v", dir, matches, want)
	}
}

func assertLegacyJournalGraph(t *testing.T, j *Journal) {
	t.Helper()
	assertPebbleRows(t, legacyJournalWrites(), func(key []byte) []byte {
		return pebbleV2Value(t, j.db, key)
	})
	root, err := j.GetNode(1)
	if err != nil || root == nil || root.Kind != NodeDir || root.RedirectTo != "/" {
		t.Fatalf("root = %+v, err = %v", root, err)
	}
	file, err := j.GetNode(2)
	if err != nil || file == nil || file.Kind != NodeFile || !file.HasData {
		t.Fatalf("legacy node = %+v, err = %v", file, err)
	}
	if id, _, _, _, err := j.ResolvePath("/legacy.bin"); err != nil || id != 2 {
		t.Fatalf("ResolvePath(/legacy.bin) = %d, err = %v", id, err)
	}
	edges, err := j.ListEdges(1)
	if err != nil || len(edges) != 1 || edges[0].Name != "legacy.bin" || edges[0].ChildID != 2 {
		t.Fatalf("ListEdges(1) = %+v, err = %v", edges, err)
	}
	if val, err := j.GetXAttr(2, "user.legacy"); err != nil || string(val) != "kept" {
		t.Fatalf("GetXAttr(2, user.legacy) = %q, err = %v", val, err)
	}
	if got := j.nextNodeID.Load(); got != 3 {
		t.Fatalf("nextNodeID = %d, want 3", got)
	}
	if err := j.verifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity: %v", err)
	}
}

func TestOpenJournalMigratesLegacyStore(t *testing.T) {
	cases := []legacyJournalCase{
		{name: "wal_only", format: pebblev1.FormatMostCompatible},
		{name: "flushed", format: pebblev1.FormatMostCompatible, flushed: true},
		{name: "partially_upgraded", format: pebblev1.FormatSplitUserKeysMarkedCompacted, flushed: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "journal")
			writePebbleV1Journal(t, dir, tc.format, tc.flushed)
			assertPebbleV1Format(t, dir, uint64(tc.format))
			assertSSTables(t, dir, tc.flushed)

			for open := 1; open <= 2; open++ {
				j, err := OpenJournal(dir)
				if err != nil {
					t.Fatalf("OpenJournal #%d: %v", open, err)
				}
				if got := j.db.FormatMajorVersion(); got != journalFormatMajorVersion {
					t.Fatalf("format = %s, want %s", got, journalFormatMajorVersion)
				}
				assertLegacyJournalGraph(t, j)
				if err := j.Close(); err != nil {
					t.Fatalf("Close #%d: %v", open, err)
				}
			}

			assertOnDiskFormat(t, dir, uint64(journalFormatMajorVersion))
		})
	}
}

func TestOpenJournalRollbackToPebbleV1(t *testing.T) {
	t.Run("v2_store_opens_with_v1", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "journal")
		j, err := OpenJournal(dir)
		if err != nil {
			t.Fatal(err)
		}
		node := &GraphNode{Kind: NodeFile, Mode: 0o100644, HasData: true}
		id, err := j.CreateNodeEdgeAndWhiteout(1, "rollback.bin", node, false)
		if err != nil {
			t.Fatal(err)
		}
		if err := j.SetXAttr(id, "user.rollback", []byte("value")); err != nil {
			t.Fatal(err)
		}
		if err := j.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := j.Close(); err != nil {
			t.Fatal(err)
		}
		assertSSTables(t, dir, false)

		db, err := pebblev1.Open(dir, &pebblev1.Options{FS: vfsv1.Default})
		if err != nil {
			t.Fatalf("pebble v1 open: %v", err)
		}
		defer func() { _ = db.Close() }()
		if got := db.FormatMajorVersion(); got != pebblev1.FormatPrePebblev1MarkedCompacted {
			t.Fatalf("format = %s, want %s", got, pebblev1.FormatPrePebblev1MarkedCompacted)
		}
		nodeEnc := encodeNode(node)
		assertPebbleRows(t, []pebbleSet{
			{key: metaKey("schema_version"), value: fmt.Append(nil, schemaVersion)},
			{key: nextNodeIDKey(), value: encodeInt64(id + 1)},
			{key: edgeKey(1, "rollback.bin"), value: encodeInt64(id)},
			{key: nodeKey(id), value: nodeEnc},
			{key: xattrKey(id, "user.rollback"), value: []byte("value")},
		}, func(key []byte) []byte {
			return pebbleV1Value(t, db, key)
		})
	})

	t.Run("v1_wal_replayed_by_v2", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "journal")
		writePebbleV1Journal(t, dir, pebblev1.FormatPrePebblev1MarkedCompacted, false)
		assertSSTables(t, dir, false)

		j, err := OpenJournal(dir)
		if err != nil {
			t.Fatal(err)
		}
		assertLegacyJournalGraph(t, j)
		if err := j.Close(); err != nil {
			t.Fatal(err)
		}
		assertOnDiskFormat(t, dir, uint64(journalFormatMajorVersion))
	})
}

func TestOpenJournalCreatesStoreAtPinnedFormat(t *testing.T) {
	cases := []struct {
		name string
		dir  func(t *testing.T) string
	}{
		{name: "missing_dir", dir: func(t *testing.T) string { return filepath.Join(t.TempDir(), "journal") }},
		{name: "empty_dir", dir: func(t *testing.T) string { return t.TempDir() }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := tc.dir(t)
			j, err := OpenJournal(dir)
			if err != nil {
				t.Fatal(err)
			}
			if got := j.db.FormatMajorVersion(); got != journalFormatMajorVersion {
				t.Fatalf("format = %s, want %s", got, journalFormatMajorVersion)
			}
			if err := j.Close(); err != nil {
				t.Fatal(err)
			}
			assertOnDiskFormat(t, dir, uint64(journalFormatMajorVersion))
		})
	}
}

func TestPebbleFormatVersionsAlign(t *testing.T) {
	if uint64(pebblev1.FormatFlushableIngest) != uint64(pebble.FormatFlushableIngest) {
		t.Fatalf("FormatFlushableIngest: pebble v1 = %d, pebble v2 = %d", pebblev1.FormatFlushableIngest, pebble.FormatFlushableIngest)
	}
	if uint64(pebblev1.FormatPrePebblev1MarkedCompacted) != uint64(journalFormatMajorVersion) {
		t.Fatalf("FormatPrePebblev1MarkedCompacted: pebble v1 = %d, pebble v2 = %d", pebblev1.FormatPrePebblev1MarkedCompacted, pebble.FormatPrePebblev1MarkedCompacted)
	}
	if journalFormatMajorVersion < pebble.FormatMinSupported || journalFormatMajorVersion > pebble.FormatNewest {
		t.Fatalf("journal format %s is outside the pebble v2 range [%s, %s]", journalFormatMajorVersion, pebble.FormatMinSupported, pebble.FormatNewest)
	}
	if uint64(journalFormatMajorVersion) > uint64(pebblev1.FormatNewest) {
		t.Fatalf("journal format %s is above the pebble v1 newest %s", journalFormatMajorVersion, pebblev1.FormatNewest)
	}
}
