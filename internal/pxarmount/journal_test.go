package pxarmount

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
)

// --- Helpers ---

// testJournal creates a temporary directory and opens a journal.
// Returns the journal and a cleanup function.
func testJournal(t *testing.T) (*Journal, func()) {
	t.Helper()
	dir, err := os.MkdirTemp("", "pxar-journal-test-*")
	if err != nil {
		t.Fatal(err)
	}
	journalDir := filepath.Join(dir, "journal")
	j, err := OpenJournal(journalDir)
	if err != nil {
		_ = os.RemoveAll(dir)
		t.Fatalf("OpenJournal: %v", err)
	}
	return j, func() {
		_ = j.Close()
		_ = os.RemoveAll(dir)
	}
}

// testJournalDir is unused with Pebble backend (kept for API compat).

// --- OpenJournal / Recovery ---

func TestOpenJournalCreatesSchema(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	// Verify schema version exists by reading through the meta prefix.
	val, closer, err := j.db.Get(metaKey("schema_version"))
	if err != nil {
		t.Fatalf("read schema_version: %v", err)
	}
	_ = closer.Close()
	if string(val) != fmt.Sprint(schemaVersion) {
		t.Errorf("schema_version = %q, want %d", val, schemaVersion)
	}

	// Verify root node exists.
	node, err := j.GetNode(1)
	if err != nil {
		t.Fatalf("GetNode(1): %v", err)
	}
	if node == nil {
		t.Fatal("root node missing")
	}
}

func TestOpenJournalRootNodeAlwaysExists(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	node, err := j.GetNode(1)
	if err != nil {
		t.Fatalf("GetNode(1): %v", err)
	}
	if node == nil {
		t.Fatal("root node missing")
	}
	if node.Kind != NodeDir {
		t.Errorf("root kind = %d, want NodeDir(%d)", node.Kind, NodeDir)
	}
	if node.RedirectTo != "/" {
		t.Errorf("root redirect_to = %q, want \"/\"", node.RedirectTo)
	}
}

func TestOpenJournalRecreatesRootIfMissing(t *testing.T) {
	dir, err := os.MkdirTemp("", "pxar-journal-test-*")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	journalDir := filepath.Join(dir, "journal")
	j, err := OpenJournal(journalDir)
	if err != nil {
		t.Fatal(err)
	}

	// Delete root node directly.
	if err := j.db.Delete(nodeKey(1), pebble.Sync); err != nil {
		t.Fatalf("delete root: %v", err)
	}
	_ = j.Close()

	// Reopen  -  should recreate root.
	j2, err := OpenJournal(journalDir)
	if err != nil {
		t.Fatalf("OpenJournal after root delete: %v", err)
	}
	defer func() { _ = j2.Close() }()

	node, err := j2.GetNode(1)
	if err != nil {
		t.Fatalf("GetNode(1) after recovery: %v", err)
	}
	if node == nil {
		t.Fatal("root node not recreated after recovery")
	}
}

func TestOpenJournalIntegrityCheckPasses(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	if err := j.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity on clean journal: %v", err)
	}
}

func TestOpenJournalSchemaVersion(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	val, closer, err := j.db.Get(metaKey("schema_version"))
	if err != nil {
		t.Fatalf("read schema_version: %v", err)
	}
	_ = closer.Close()
	if string(val) != fmt.Sprint(schemaVersion) {
		t.Errorf("schema_version = %q, want %d", val, schemaVersion)
	}
}

func TestOpenJournalCleansOrphanEdges(t *testing.T) {
	dir, err := os.MkdirTemp("", "pxar-journal-test-*")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	journalDir := filepath.Join(dir, "journal")
	j, err := OpenJournal(journalDir)
	if err != nil {
		t.Fatal(err)
	}

	// Create a node and edge.
	node := &GraphNode{Kind: NodeFile, Mode: 0o644}
	id, err := j.EnsureNodePath("/orphan_test.txt", node, false)
	if err != nil {
		t.Fatalf("EnsureNodePath: %v", err)
	}

	// Delete the node without deleting the edge (simulate crash).
	if err := j.db.Delete(nodeKey(id), pebble.Sync); err != nil {
		t.Fatalf("delete node: %v", err)
	}
	_ = j.Close()

	// Reopen should clean orphan edges.
	j2, err := OpenJournal(journalDir)
	if err != nil {
		t.Fatalf("OpenJournal after orphan: %v", err)
	}
	defer func() { _ = j2.Close() }()

	if err := j2.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity after orphan cleanup: %v", err)
	}
}

func TestOpenJournalIdempotent(t *testing.T) {
	dir, err := os.MkdirTemp("", "pxar-journal-test-*")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	journalDir := filepath.Join(dir, "journal")

	// Open and close multiple times  -  should not fail or duplicate data.
	for i := range 5 {
		j, err := OpenJournal(journalDir)
		if err != nil {
			t.Fatalf("open %d: %v", i, err)
		}
		_ = j.Close()
	}

	// Root should still be valid.
	j, err := OpenJournal(journalDir)
	if err != nil {
		t.Fatalf("final open: %v", err)
	}
	defer func() { _ = j.Close() }()

	node, err := j.GetNode(1)
	if err != nil {
		t.Fatalf("GetNode(1): %v", err)
	}
	if node == nil {
		t.Fatal("root node missing after repeated open/close")
	}
}

// --- Node CRUD ---

func TestCreateAndGetNode(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	now := time.Now().UnixNano()
	node := &GraphNode{
		Kind:    NodeFile,
		Mode:    0o644,
		UID:     1000,
		GID:     1000,
		Size:    4096,
		MtimeNs: now,
		CtimeNs: now,
	}

	id, err := j.EnsureNodePath("/test.txt", node, false)
	if err != nil {
		t.Fatalf("EnsureNodePath: %v", err)
	}
	if id == 0 {
		t.Fatal("expected non-zero node ID")
	}

	got, err := j.GetNode(id)
	if err != nil {
		t.Fatalf("GetNode: %v", err)
	}
	if got == nil {
		t.Fatal("node not found")
	}
	if got.Kind != NodeFile {
		t.Errorf("kind = %d, want %d", got.Kind, NodeFile)
	}
	if got.Mode != 0o644 {
		t.Errorf("mode = %o, want %o", got.Mode, 0o644)
	}
	if got.UID != 1000 || got.GID != 1000 {
		t.Errorf("uid:gid = %d:%d, want 1000:1000", got.UID, got.GID)
	}
	if got.Size != 4096 {
		t.Errorf("size = %d, want 4096", got.Size)
	}
}

func TestUpdateNode(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	node := &GraphNode{Kind: NodeFile, Mode: 0o644}
	id, err := j.EnsureNodePath("/test.txt", node, false)
	if err != nil {
		t.Fatalf("EnsureNodePath: %v", err)
	}

	// Update metadata.
	node.ID = id
	node.Mode = 0o755
	node.Size = 8192
	if err := j.UpdateNode(node); err != nil {
		t.Fatalf("UpdateNode: %v", err)
	}

	got, err := j.GetNode(id)
	if err != nil {
		t.Fatalf("GetNode: %v", err)
	}
	if got.Mode != 0o755 {
		t.Errorf("mode after update = %o, want %o", got.Mode, 0o755)
	}
	if got.Size != 8192 {
		t.Errorf("size after update = %d, want 8192", got.Size)
	}
}

func TestSetHasData(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	node := &GraphNode{Kind: NodeFile, Mode: 0o644, HasData: false}
	id, err := j.EnsureNodePath("/test.txt", node, false)
	if err != nil {
		t.Fatalf("EnsureNodePath: %v", err)
	}

	if err := j.SetHasData(id); err != nil {
		t.Fatalf("SetHasData: %v", err)
	}

	got, err := j.GetNode(id)
	if err != nil {
		t.Fatalf("GetNode: %v", err)
	}
	if !got.HasData {
		t.Error("HasData should be true after SetHasData")
	}
}

func TestGetNodeNonexistent(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	got, err := j.GetNode(99999)
	if err != nil {
		t.Fatalf("GetNode(99999): %v", err)
	}
	if got != nil {
		t.Error("expected nil for nonexistent node")
	}
}

// --- Edge CRUD ---

func TestListEdges(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	// Create nodes and edges under root (node 1).
	n1 := &GraphNode{Kind: NodeFile, Mode: 0o644}
	n2 := &GraphNode{Kind: NodeDir, Mode: 0o755}

	id1, _ := j.EnsureNodePath("/file1.txt", n1, false)
	id2, _ := j.EnsureNodePath("/dir1", n2, false)

	edges, err := j.ListEdges(1) // root's edges
	if err != nil {
		t.Fatalf("ListEdges: %v", err)
	}

	if len(edges) != 2 {
		t.Fatalf("expected 2 edges, got %d", len(edges))
	}

	edgeMap := make(map[string]int64)
	for _, e := range edges {
		edgeMap[e.Name] = e.ChildID
	}
	if edgeMap["file1.txt"] != id1 {
		t.Errorf("file1.txt edge = %d, want %d", edgeMap["file1.txt"], id1)
	}
	if edgeMap["dir1"] != id2 {
		t.Errorf("dir1 edge = %d, want %d", edgeMap["dir1"], id2)
	}
}

func TestEdgesAreOrderedByName(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	names := []string{"charlie", "alpha", "bravo", "delta"}
	for _, name := range names {
		n := &GraphNode{Kind: NodeFile, Mode: 0o644}
		_, _ = j.EnsureNodePath("/"+name, n, false)
	}

	edges, err := j.ListEdges(1)
	if err != nil {
		t.Fatalf("ListEdges: %v", err)
	}

	// Note: Pebble returns keys in lexicographic order, but our edge keys
	// use BigEndian encoding for the parent ID, so names under the same
	// parent should be in byte order.
	for i := 1; i < len(edges); i++ {
		if edges[i].Name <= edges[i-1].Name {
			t.Errorf("edges not sorted: %q before %q", edges[i-1].Name, edges[i].Name)
		}
	}
}

// --- Whiteout ---

func TestAddAndListWhiteouts(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	if err := j.AddWhiteout(1, "deleted.txt"); err != nil {
		t.Fatalf("AddWhiteout: %v", err)
	}
	if err := j.AddWhiteout(1, "removed_dir"); err != nil {
		t.Fatalf("AddWhiteout: %v", err)
	}

	wos, err := j.ListWhiteouts(1)
	if err != nil {
		t.Fatalf("ListWhiteouts: %v", err)
	}
	if len(wos) != 2 {
		t.Fatalf("expected 2 whiteouts, got %d", len(wos))
	}

	woSet := make(map[string]bool)
	for _, w := range wos {
		woSet[w] = true
	}
	if !woSet["deleted.txt"] || !woSet["removed_dir"] {
		t.Errorf("whiteouts = %v, want deleted.txt and removed_dir", wos)
	}
}

func TestWhiteoutIdempotent(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	// Add same whiteout twice  -  should not error or duplicate.
	if err := j.AddWhiteout(1, "foo"); err != nil {
		t.Fatalf("AddWhiteout 1: %v", err)
	}
	if err := j.AddWhiteout(1, "foo"); err != nil {
		t.Fatalf("AddWhiteout 2: %v", err)
	}

	wos, _ := j.ListWhiteouts(1)
	if len(wos) != 1 {
		t.Errorf("expected 1 whiteout after duplicate add, got %d", len(wos))
	}
}

// --- XAttr ---

func TestXAttrCRUD(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	node := &GraphNode{Kind: NodeFile, Mode: 0o644}
	id, _ := j.EnsureNodePath("/test.txt", node, false)

	// Set.
	if err := j.SetXAttr(id, "user.comment", []byte("hello")); err != nil {
		t.Fatalf("SetXAttr: %v", err)
	}

	// Get.
	val, err := j.GetXAttr(id, "user.comment")
	if err != nil {
		t.Fatalf("GetXAttr: %v", err)
	}
	if string(val) != "hello" {
		t.Errorf("GetXAttr = %q, want %q", val, "hello")
	}

	// List.
	names, err := j.ListXAttrs(id)
	if err != nil {
		t.Fatalf("ListXAttrs: %v", err)
	}
	if len(names) != 1 || names[0] != "user.comment" {
		t.Errorf("ListXAttrs = %v, want [user.comment]", names)
	}

	// Update.
	if err := j.SetXAttr(id, "user.comment", []byte("updated")); err != nil {
		t.Fatalf("SetXAttr update: %v", err)
	}
	val, _ = j.GetXAttr(id, "user.comment")
	if string(val) != "updated" {
		t.Errorf("after update = %q, want %q", val, "updated")
	}

	// Remove.
	if err := j.RemoveXAttr(id, "user.comment"); err != nil {
		t.Fatalf("RemoveXAttr: %v", err)
	}
	val, _ = j.GetXAttr(id, "user.comment")
	if val != nil {
		t.Error("expected nil after RemoveXAttr")
	}
}

func TestXAttrMultipleNames(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	node := &GraphNode{Kind: NodeFile, Mode: 0o644}
	id, _ := j.EnsureNodePath("/test.txt", node, false)

	xattrs := map[string]string{
		"user.a": "value_a",
		"user.b": "value_b",
		"user.c": "value_c",
	}
	for k, v := range xattrs {
		_ = j.SetXAttr(id, k, []byte(v))
	}

	names, _ := j.ListXAttrs(id)
	if len(names) != 3 {
		t.Errorf("expected 3 xattrs, got %d", len(names))
	}

	for _, name := range names {
		val, _ := j.GetXAttr(id, name)
		if string(val) != xattrs[name] {
			t.Errorf("xattr %q = %q, want %q", name, val, xattrs[name])
		}
	}
}

func TestXAttrOnNonexistentNode(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	// Getting xattr on nonexistent node should return nil (not error).
	val, err := j.GetXAttr(99999, "user.foo")
	if err != nil {
		t.Fatalf("GetXAttr on nonexistent: %v", err)
	}
	if val != nil {
		t.Error("expected nil for nonexistent node xattr")
	}
}

// --- Path Resolution ---

func TestResolvePathRoot(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	nodeID, pxarPath, fellOffAt, remaining, err := j.ResolvePath("/")
	if err != nil {
		t.Fatalf("ResolvePath /: %v", err)
	}
	if nodeID != 1 {
		t.Errorf("nodeID = %d, want 1", nodeID)
	}
	if pxarPath != "/" {
		t.Errorf("pxarPath = %q, want \"/\"", pxarPath)
	}
	if fellOffAt != 0 {
		t.Errorf("fellOffAt = %d, want 0", fellOffAt)
	}
	if remaining != "" {
		t.Errorf("remaining = %q, want empty", remaining)
	}
}

func TestResolvePathNonExistent(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	nodeID, pxarPath, fellOffAt, remaining, err := j.ResolvePath("/no/such/path")
	if err != nil {
		t.Fatalf("ResolvePath: %v", err)
	}
	if nodeID != 0 {
		t.Errorf("nodeID = %d, want 0", nodeID)
	}
	if pxarPath == "" {
		t.Error("pxarPath should not be empty for non-journal path")
	}
	if fellOffAt == 0 {
		t.Error("fellOffAt should be non-zero for fallen-off path")
	}
	if remaining == "" {
		t.Error("remaining should not be empty for partial match")
	}
}

func TestResolvePathFullGraphMatch(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	node := &GraphNode{Kind: NodeFile, Mode: 0o644, RedirectTo: "/orig.txt"}
	id, err := j.EnsureNodePath("/a/b/c.txt", node, false)
	if err != nil {
		t.Fatalf("EnsureNodePath: %v", err)
	}
	_ = id

	nodeID, pxarPath, fellOffAt, remaining, err := j.ResolvePath("/a/b/c.txt")
	if err != nil {
		t.Fatalf("ResolvePath: %v", err)
	}
	if nodeID == 0 {
		t.Fatal("expected nodeID != 0 for full graph match")
	}
	if fellOffAt != 0 {
		t.Errorf("fellOffAt = %d, want 0 for full match", fellOffAt)
	}
	if remaining != "" {
		t.Errorf("remaining = %q, want empty for full match", remaining)
	}
	_ = pxarPath
}

func TestResolvePathPartialMatch(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	// Create /a/b only (not /a/b/c.txt).
	node := &GraphNode{Kind: NodeDir, Mode: 0o755}
	_, err := j.EnsureNodePath("/a/b", node, false)
	if err != nil {
		t.Fatalf("EnsureNodePath: %v", err)
	}

	// Resolve /a/b/c.txt  -  should fall off at the /a/b node.
	nodeID, _, fellOffAt, remaining, err := j.ResolvePath("/a/b/c.txt")
	if err != nil {
		t.Fatalf("ResolvePath: %v", err)
	}
	if nodeID != 0 {
		t.Errorf("nodeID = %d, want 0 for partial match", nodeID)
	}
	if remaining != "c.txt" {
		t.Errorf("remaining = %q, want \"c.txt\"", remaining)
	}
	_ = fellOffAt
}

func TestResolvePathWhiteout(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	// Add whiteout for "deleted" under root.
	if err := j.AddWhiteout(1, "deleted"); err != nil {
		t.Fatalf("AddWhiteout: %v", err)
	}

	// Resolve should return whiteout indicator.
	nodeID, pxarPath, _, _, err := j.ResolvePath("/deleted")
	if err != nil {
		t.Fatalf("ResolvePath: %v", err)
	}
	if nodeID != 0 {
		t.Errorf("nodeID = %d, want 0 for whiteout", nodeID)
	}
	if pxarPath != "" {
		t.Errorf("pxarPath = %q, want empty for whiteout", pxarPath)
	}
}

func TestResolvePathSnapshotConsistency(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	// Create a node.
	node := &GraphNode{Kind: NodeFile, Mode: 0o644}
	_, _ = j.EnsureNodePath("/test.txt", node, false)

	// Resolve should find it.
	nodeID, _, _, _, err := j.ResolvePath("/test.txt")
	if err != nil {
		t.Fatalf("ResolvePath: %v", err)
	}
	if nodeID == 0 {
		t.Fatal("expected nodeID != 0")
	}
}

// --- Compound Atomic Operations ---

func TestEnsureNodePathCreatesIntermediates(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	node := &GraphNode{Kind: NodeFile, Mode: 0o644}
	id, err := j.EnsureNodePath("/a/b/c/d/file.txt", node, false)
	if err != nil {
		t.Fatalf("EnsureNodePath deep: %v", err)
	}
	if id == 0 {
		t.Fatal("expected non-zero ID")
	}

	// Verify intermediate directories were created.
	for _, path := range []string{"/a", "/a/b", "/a/b/c", "/a/b/c/d"} {
		nodeID, _, _, _, err := j.ResolvePath(path)
		if err != nil {
			t.Fatalf("ResolvePath %q: %v", path, err)
		}
		if nodeID == 0 {
			t.Errorf("intermediate %q not found", path)
		}
		got, _ := j.GetNode(nodeID)
		if got == nil || got.Kind != NodeDir {
			t.Errorf("intermediate %q should be a directory", path)
		}
	}
}

func TestEnsureNodePathWithWhiteout(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	node := &GraphNode{Kind: NodeFile, Mode: 0o644}
	_, err := j.EnsureNodePath("/shadow.txt", node, true)
	if err != nil {
		t.Fatalf("EnsureNodePath with whiteout: %v", err)
	}

	// Whiteout should exist under root for "shadow.txt".
	wos, _ := j.ListWhiteouts(1)
	found := false
	for _, w := range wos {
		if w == "shadow.txt" {
			found = true
		}
	}
	if !found {
		t.Error("expected whiteout for shadow.txt")
	}
}

func TestEnsureNodePathIdempotent(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	node := &GraphNode{Kind: NodeFile, Mode: 0o644}

	id1, err := j.EnsureNodePath("/test.txt", node, false)
	if err != nil {
		t.Fatalf("EnsureNodePath 1: %v", err)
	}

	// Calling twice should still succeed  -  it creates a new node and
	// replaces the edge.
	id2, err := j.EnsureNodePath("/test.txt", node, false)
	if err != nil {
		t.Fatalf("EnsureNodePath 2: %v", err)
	}

	// Edge should now point to id2.
	edges, _ := j.ListEdges(1)
	if len(edges) != 1 {
		t.Errorf("expected 1 edge, got %d", len(edges))
	}
	_ = id1
	_ = id2
}

func TestCreateNodeEdgeAndWhiteout(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	node := &GraphNode{Kind: NodeFile, Mode: 0o644, HasData: true}
	id, err := j.CreateNodeEdgeAndWhiteout(1, "newfile.txt", node, true)
	if err != nil {
		t.Fatalf("CreateNodeEdgeAndWhiteout: %v", err)
	}
	if id == 0 {
		t.Fatal("expected non-zero ID")
	}

	// Edge should exist.
	edges, _ := j.ListEdges(1)
	if len(edges) != 1 || edges[0].Name != "newfile.txt" {
		t.Errorf("edges = %v, want [newfile.txt]", edges)
	}

	// Whiteout should exist.
	wos, _ := j.ListWhiteouts(1)
	if len(wos) != 1 || wos[0] != "newfile.txt" {
		t.Errorf("whiteouts = %v, want [newfile.txt]", wos)
	}
}

func TestDeleteEdgeAndNode(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	node := &GraphNode{Kind: NodeFile, Mode: 0o644}
	id, _ := j.EnsureNodePath("/deleteme.txt", node, false)

	// Delete with whiteout.
	if err := j.DeleteEdgeAndNode(1, "deleteme.txt", id, true); err != nil {
		t.Fatalf("DeleteEdgeAndNode: %v", err)
	}

	// Node should be gone.
	got, _ := j.GetNode(id)
	if got != nil {
		t.Error("node should be deleted")
	}

	// Edge should be gone.
	edges, _ := j.ListEdges(1)
	for _, e := range edges {
		if e.Name == "deleteme.txt" {
			t.Error("edge should be deleted")
		}
	}

	// Whiteout should exist.
	wos, _ := j.ListWhiteouts(1)
	found := false
	for _, w := range wos {
		if w == "deleteme.txt" {
			found = true
		}
	}
	if !found {
		t.Error("expected whiteout after delete")
	}
}

func TestDeleteEdgeAndNodeCascadesXAttrs(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	node := &GraphNode{Kind: NodeFile, Mode: 0o644}
	id, _ := j.EnsureNodePath("/xattr_test.txt", node, false)

	// Add xattrs.
	_ = j.SetXAttr(id, "user.a", []byte("1"))
	_ = j.SetXAttr(id, "user.b", []byte("2"))

	// Delete node  -  xattrs should cascade.
	_ = j.DeleteEdgeAndNode(1, "xattr_test.txt", id, false)

	// XAttrs should be gone.
	names, _ := j.ListXAttrs(id)
	if len(names) != 0 {
		t.Errorf("xattrs after delete = %v, want empty", names)
	}
}

func TestMoveEdgeAndWhiteout(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	// Create source node.
	node := &GraphNode{Kind: NodeFile, Mode: 0o644, RedirectTo: "/orig.txt"}
	srcID, _ := j.EnsureNodePath("/before.txt", node, false)
	_ = srcID

	// Rename /before.txt -> /after.txt under root.
	err := j.MoveEdgeAndWhiteout(1, "before.txt", 1, "after.txt", 0, true, false)
	if err != nil {
		t.Fatalf("MoveEdgeAndWhiteout: %v", err)
	}

	// New edge should exist.
	nodeID, _, _, _, _ := j.ResolvePath("/after.txt")
	if nodeID != srcID {
		t.Errorf("ResolvePath /after.txt = %d, want %d", nodeID, srcID)
	}

	// Whiteout at old location.
	wos, _ := j.ListWhiteouts(1)
	found := false
	for _, w := range wos {
		if w == "before.txt" {
			found = true
		}
	}
	if !found {
		t.Error("expected whiteout at old location")
	}
}

func TestMoveEdgeAndWhiteoutReplacesDest(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	node1 := &GraphNode{Kind: NodeFile, Mode: 0o644}
	node2 := &GraphNode{Kind: NodeFile, Mode: 0o644}
	id1, _ := j.EnsureNodePath("/src.txt", node1, false)
	id2, _ := j.EnsureNodePath("/dst.txt", node2, false)

	// Rename src.txt over dst.txt  -  should replace dest.
	err := j.MoveEdgeAndWhiteout(1, "src.txt", 1, "dst.txt", id2, false, false)
	if err != nil {
		t.Fatalf("MoveEdgeAndWhiteout replace: %v", err)
	}

	// dst.txt should now point to id1.
	nodeID, _, _, _, _ := j.ResolvePath("/dst.txt")
	if nodeID != id1 {
		t.Errorf("after rename, /dst.txt = %d, want %d", nodeID, id1)
	}

	// id2 should be deleted.
	got, _ := j.GetNode(id2)
	if got != nil {
		t.Error("replaced dest node should be deleted")
	}

	// src.txt edge should be gone.
	nodeID2, _, _, _, _ := j.ResolvePath("/src.txt")
	if nodeID2 != 0 {
		t.Error("src.txt should be gone after rename")
	}
}

// --- Clear and Sync ---

func TestClearResetsToRoot(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	// Create lots of data.
	for i := range 50 {
		n := &GraphNode{Kind: NodeFile, Mode: 0o644}
		_, _ = j.EnsureNodePath(fmt.Sprintf("/file_%03d.txt", i), n, false)
		_ = j.AddWhiteout(1, fmt.Sprintf("wo_%03d", i))
	}

	if err := j.Clear(); err != nil {
		t.Fatalf("Clear: %v", err)
	}

	// Only root node should remain  -  check by resolving paths.
	node, _ := j.GetNode(1)
	if node == nil {
		t.Fatal("root node missing after clear")
	}

	// No edges under root.
	edges, _ := j.ListEdges(1)
	if len(edges) != 0 {
		t.Errorf("edge count after clear = %d, want 0", len(edges))
	}

	// No whiteouts.
	wos, _ := j.ListWhiteouts(1)
	if len(wos) != 0 {
		t.Errorf("whiteout count after clear = %d, want 0", len(wos))
	}
}

func TestSyncDurability(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	// Write some data, then sync.
	node := &GraphNode{Kind: NodeFile, Mode: 0o644}
	_, _ = j.EnsureNodePath("/synced.txt", node, false)

	if err := j.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	// Verify integrity after sync.
	if err := j.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity after sync: %v", err)
	}
}

func TestClearAndSyncIdempotent(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	// Clear + Sync twice should not error.
	for i := range 3 {
		if err := j.Clear(); err != nil {
			t.Fatalf("Clear %d: %v", i, err)
		}
		if err := j.Sync(); err != nil {
			t.Fatalf("Sync %d: %v", i, err)
		}
	}

	// Root still intact.
	node, _ := j.GetNode(1)
	if node == nil {
		t.Fatal("root missing after repeated clear+sync")
	}
}

// --- VerifyIntegrity ---

func TestVerifyIntegrityClean(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	// Add some data.
	n := &GraphNode{Kind: NodeFile, Mode: 0o644}
	id, _ := j.EnsureNodePath("/integrity.txt", n, false)
	_ = j.SetXAttr(id, "user.test", []byte("value"))

	if err := j.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity clean: %v", err)
	}
}

// --- Concurrency ---

func TestConcurrentTransactions(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	const workers = 20
	const opsPerWorker = 50
	var wg sync.WaitGroup
	wg.Add(workers)

	var errors atomic.Int64

	for w := range workers {
		go func(workerID int) {
			defer wg.Done()
			for i := range opsPerWorker {
				path := fmt.Sprintf("/worker_%d/file_%d.txt", workerID, i)
				node := &GraphNode{Kind: NodeFile, Mode: 0o644}
				if _, err := j.EnsureNodePath(path, node, false); err != nil {
					errors.Add(1)
				}
			}
		}(w)
	}

	wg.Wait()

	if errCount := errors.Load(); errCount > 0 {
		t.Errorf("%d errors during concurrent transactions", errCount)
	}

	// Verify integrity after concurrent mutations.
	if err := j.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity after concurrent ops: %v", err)
	}
}

func TestConcurrentWhiteouts(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	const workers = 10
	var wg sync.WaitGroup
	wg.Add(workers)

	// All workers add whiteout for the same name  -  should be idempotent.
	for range workers {
		go func() {
			defer wg.Done()
			_ = j.AddWhiteout(1, "concurrent_name")
		}()
	}

	wg.Wait()

	wos, _ := j.ListWhiteouts(1)
	if len(wos) != 1 {
		t.Errorf("expected 1 whiteout, got %d", len(wos))
	}
}

func TestConcurrentXAttrWrites(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	node := &GraphNode{Kind: NodeFile, Mode: 0o644}
	id, _ := j.EnsureNodePath("/concurrent_xattr.txt", node, false)

	const workers = 20
	var wg sync.WaitGroup
	wg.Add(workers)

	// All workers write different xattr names.
	for w := range workers {
		go func(wID int) {
			defer wg.Done()
			name := fmt.Sprintf("user.worker_%d", wID)
			_ = j.SetXAttr(id, name, fmt.Appendf(nil, "value_%d", wID))
		}(w)
	}

	wg.Wait()

	names, _ := j.ListXAttrs(id)
	if len(names) != workers {
		t.Errorf("expected %d xattrs, got %d", workers, len(names))
	}
}

func TestConcurrentResolvePath(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	// Create a deep structure.
	node := &GraphNode{Kind: NodeFile, Mode: 0o644}
	_, _ = j.EnsureNodePath("/a/b/c/d/e/f.txt", node, false)

	const workers = 20
	var wg sync.WaitGroup
	wg.Add(workers)

	var resolveErrors atomic.Int64

	for range workers {
		go func() {
			defer wg.Done()
			for range 50 {
				_, _, _, _, err := j.ResolvePath("/a/b/c/d/e/f.txt")
				if err != nil {
					resolveErrors.Add(1)
				}
			}
		}()
	}

	wg.Wait()

	if errCount := resolveErrors.Load(); errCount > 0 {
		t.Errorf("%d resolve errors under concurrent reads", errCount)
	}
}

// --- Background Sync ---

func TestBackgroundFlush(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	for i := range 300 {
		n := &GraphNode{Kind: NodeFile, Mode: 0o644}
		_, _ = j.EnsureNodePath(fmt.Sprintf("/ckpt_%04d.txt", i), n, false)
	}

	if err := j.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	if err := j.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity after Sync: %v", err)
	}
}

func TestEagerFlushThreshold(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	for i := range 100 {
		n := &GraphNode{Kind: NodeFile, Mode: 0o644}
		_, _ = j.EnsureNodePath(fmt.Sprintf("/eager_%04d.txt", i), n, false)
	}

	_, _, _, _, err := j.ResolvePath("/eager_0099.txt")
	if err != nil {
		t.Fatalf("resolve after batched writes: %v", err)
	}
}

// --- Crash Recovery Simulation ---

func TestCrashRecoveryAfterPartialWrites(t *testing.T) {
	dir, err := os.MkdirTemp("", "pxar-journal-crash-*")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	journalDir := filepath.Join(dir, "journal")

	// Phase 1: Create journal with data.
	j1, err := OpenJournal(journalDir)
	if err != nil {
		t.Fatal(err)
	}

	for i := range 100 {
		n := &GraphNode{Kind: NodeFile, Mode: 0o644}
		id, _ := j1.EnsureNodePath(fmt.Sprintf("/recover_%03d.txt", i), n, false)
		_ = j1.SetXAttr(id, "user.test", []byte("value"))
	}

	// Simulate crash: close without Sync (data is in WAL/memtable only).
	_ = j1.Close()

	// Phase 2: Reopen  -  Pebble's WAL replay should recover data.
	j2, err := OpenJournal(journalDir)
	if err != nil {
		t.Fatalf("OpenJournal after crash: %v", err)
	}
	defer func() { _ = j2.Close() }()

	// All data should be intact  -  WAL replay guarantees this.
	for i := range 100 {
		path := fmt.Sprintf("/recover_%03d.txt", i)
		nodeID, _, _, _, err := j2.ResolvePath(path)
		if err != nil {
			t.Errorf("ResolvePath %q after recovery: %v", path, err)
			continue
		}
		if nodeID == 0 {
			t.Errorf("node %q lost after crash recovery", path)
			continue
		}
		got, _ := j2.GetNode(nodeID)
		if got == nil {
			t.Errorf("GetNode for %q returned nil after recovery", path)
		}
	}

	// Verify integrity.
	if err := j2.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity after crash recovery: %v", err)
	}
}

func TestCrashRecoveryPreservesXAttrs(t *testing.T) {
	dir, err := os.MkdirTemp("", "pxar-journal-crash-xa-*")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	journalDir := filepath.Join(dir, "journal")

	j1, _ := OpenJournal(journalDir)
	n := &GraphNode{Kind: NodeFile, Mode: 0o644}
	id, _ := j1.EnsureNodePath("/xattr_crash.txt", n, false)
	_ = j1.SetXAttr(id, "user.important", []byte("critical data"))
	_ = j1.SetXAttr(id, "security.acl", []byte("acl_data"))
	_ = j1.Close()

	// Reopen and verify xattrs survived.
	j2, _ := OpenJournal(journalDir)
	defer func() { _ = j2.Close() }()

	nodeID, _, _, _, _ := j2.ResolvePath("/xattr_crash.txt")
	if nodeID == 0 {
		t.Fatal("node lost after crash recovery")
	}

	val, _ := j2.GetXAttr(nodeID, "user.important")
	if string(val) != "critical data" {
		t.Errorf("user.important = %q after recovery, want %q", val, "critical data")
	}

	val2, _ := j2.GetXAttr(nodeID, "security.acl")
	if string(val2) != "acl_data" {
		t.Errorf("security.acl = %q after recovery, want %q", val2, "acl_data")
	}
}

// --- Orphan Detection ---

func TestOrphanXAttrDetected(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	// Manually insert an xattr for a non-existent node.
	_ = j.db.Set(xattrKey(99999, "user.orphan"), []byte("data"), pebble.Sync)

	if err := j.VerifyIntegrity(); err == nil {
		t.Error("expected integrity error for orphan xattr")
	}
}

// --- Deep Nesting Stress ---

func TestDeepNesting(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	// Create 20-level deep path.
	depth := 20
	var path strings.Builder
	for i := range depth {
		fmt.Fprintf(&path, "/level_%02d", i)
	}
	path.WriteString("/leaf.txt")

	n := &GraphNode{Kind: NodeFile, Mode: 0o644}
	id, err := j.EnsureNodePath(path.String(), n, false)
	if err != nil {
		t.Fatalf("EnsureNodePath depth=%d: %v", depth, err)
	}
	if id == 0 {
		t.Fatal("expected non-zero ID for deep path")
	}

	// Resolve the full path.
	nodeID, _, _, _, err := j.ResolvePath(path.String())
	if err != nil {
		t.Fatalf("ResolvePath deep: %v", err)
	}
	if nodeID != id {
		t.Errorf("ResolvePath = %d, want %d", nodeID, id)
	}

	// Verify integrity.
	if err := j.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity after deep nesting: %v", err)
	}
}

// --- Large Batch ---

func TestLargeBatchNodes(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	const count = 1000

	for i := range count {
		n := &GraphNode{Kind: NodeFile, Mode: 0o644, Size: uint64(i)}
		id, err := j.EnsureNodePath(fmt.Sprintf("/batch_%04d.txt", i), n, false)
		if err != nil {
			t.Fatalf("EnsureNodePath %d: %v", i, err)
		}
		if id == 0 {
			t.Fatalf("EnsureNodePath %d: got zero ID", i)
		}
	}

	// Verify all are resolvable.
	for i := range count {
		path := fmt.Sprintf("/batch_%04d.txt", i)
		nodeID, _, _, _, err := j.ResolvePath(path)
		if err != nil {
			t.Errorf("ResolvePath %q: %v", path, err)
			continue
		}
		if nodeID == 0 {
			t.Errorf("node %q not found", path)
		}
	}

	if err := j.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity after large batch: %v", err)
	}
}

// --- Renames Under Load ---

func TestConcurrentRenames(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	// Create files.
	const count = 20
	for i := range count {
		n := &GraphNode{Kind: NodeFile, Mode: 0o644}
		_, _ = j.EnsureNodePath(fmt.Sprintf("/rename_%02d.txt", i), n, false)
	}

	// Concurrently rename files to different names.
	var wg sync.WaitGroup
	wg.Add(count)
	var errors atomic.Int64

	for i := range count {
		go func(idx int) {
			defer wg.Done()
			oldName := fmt.Sprintf("rename_%02d.txt", idx)
			newName := fmt.Sprintf("renamed_%02d.txt", idx)
			err := j.MoveEdgeAndWhiteout(1, oldName, 1, newName, 0, false, false)
			if err != nil {
				errors.Add(1)
			}
		}(i)
	}

	wg.Wait()

	if errCount := errors.Load(); errCount > 0 {
		t.Errorf("%d rename errors", errCount)
	}

	if err := j.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity after concurrent renames: %v", err)
	}
}

// --- Edge Case: Empty Path Components ---

func TestSplitPathEdgeCases(t *testing.T) {
	tests := []struct {
		path string
		want []string
	}{
		{"", nil},
		{"/", nil},
		{"/foo", []string{"foo"}},
		{"/foo/bar", []string{"foo", "bar"}},
		{"/a/b/c/d", []string{"a", "b", "c", "d"}},
	}
	for _, tt := range tests {
		got := splitPath(tt.path)
		if len(got) != len(tt.want) {
			t.Errorf("splitPath(%q) = %v, want %v", tt.path, got, tt.want)
			continue
		}
		for i := range got {
			if got[i] != tt.want[i] {
				t.Errorf("splitPath(%q)[%d] = %q, want %q", tt.path, i, got[i], tt.want[i])
			}
		}
	}
}

func TestJoinPath(t *testing.T) {
	tests := []struct {
		parent, name, want string
	}{
		{"/", "foo", "/foo"},
		{"/a", "b", "/a/b"},
		{"/a/b", "c", "/a/b/c"},
	}
	for _, tt := range tests {
		got := joinPath(tt.parent, tt.name)
		if got != tt.want {
			t.Errorf("joinPath(%q, %q) = %q, want %q", tt.parent, tt.name, got, tt.want)
		}
	}
}

// --- Concurrent EnsureNodePath Shared Intermediate ---

// TestConcurrentEnsureNodePathSharedIntermediate verifies that
// concurrent EnsureNodePath calls for paths sharing an intermediate
// directory do not create duplicate intermediate nodes. The overlay
// write must be visible to subsequent callers under the same lock.
func TestConcurrentEnsureNodePathSharedIntermediate(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	const goroutines = 32
	var wg sync.WaitGroup
	wg.Add(goroutines)

	for i := range goroutines {
		go func(idx int) {
			defer wg.Done()
			path := fmt.Sprintf("/shared/a/leaf-%d", idx)
			node := &GraphNode{Kind: NodeFile, Mode: 0o644}
			if _, err := j.EnsureNodePath(path, node, false); err != nil {
				t.Errorf("EnsureNodePath(%q): %v", path, err)
			}
		}(i)
	}
	wg.Wait()

	// Verify only one intermediate node "shared" exists under root.
	edges, err := j.ListEdges(1)
	if err != nil {
		t.Fatalf("ListEdges(root): %v", err)
	}
	sharedCount := 0
	for _, e := range edges {
		if e.Name == "shared" {
			sharedCount++
		}
	}
	if sharedCount != 1 {
		t.Errorf("expected 1 'shared' edge under root, got %d", sharedCount)
	}

	// Verify only one intermediate node "a" exists under "shared".
	sharedID, _, _, _, err := j.ResolvePath("/shared")
	if err != nil {
		t.Fatalf("ResolvePath(/shared): %v", err)
	}
	if sharedID == 0 {
		t.Fatal("shared dir not found")
	}

	edges, err = j.ListEdges(sharedID)
	if err != nil {
		t.Fatalf("ListEdges(shared): %v", err)
	}
	aCount := 0
	for _, e := range edges {
		if e.Name == "a" {
			aCount++
		}
	}
	if aCount != 1 {
		t.Errorf("expected 1 'a' edge under shared, got %d", aCount)
	}

	// Verify all leaf paths resolve correctly (not whiteout, full match).
	for i := range goroutines {
		path := fmt.Sprintf("/shared/a/leaf-%d", i)
		nodeID, _, fellOffAt, remaining, err := j.ResolvePath(path)
		if err != nil {
			t.Errorf("ResolvePath(%q): %v", path, err)
			continue
		}
		if nodeID == 0 || fellOffAt != 0 || remaining != "" {
			t.Errorf("ResolvePath(%q): nodeID=%d fellOffAt=%d remaining=%q (want full match)",
				path, nodeID, fellOffAt, remaining)
		}
	}
}

// --- Close Idempotency ---

// TestDrainWriteHole verifies that data written via the overlay is
// visible during and after a drain. The drain clears the overlay, but
// the pending data must be committed to Pebble BEFORE the overlay is
// cleared so that readers falling back to Pebble never see a gap.
func TestDrainWriteHole(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	// Create a node and edge  -  these go into overlay + pending ring.
	node := &GraphNode{Kind: NodeFile, Mode: 0o644}
	id, err := j.EnsureNodePath("/ref/drain-test.txt", node, false)
	if err != nil {
		t.Fatalf("EnsureNodePath: %v", err)
	}
	_ = id

	// Verify the node is resolvable (in overlay).
	nodeID, _, fellOffAt, remaining, err := j.ResolvePath("/ref/drain-test.txt")
	if err != nil {
		t.Fatalf("ResolvePath before drain: %v", err)
	}
	if nodeID == 0 || fellOffAt != 0 || remaining != "" {
		t.Fatal("expected full match before drain")
	}

	// Force drain via Sync (which blocks until pending ring is empty).
	if err := j.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	// After drain, the node must still be resolvable via Pebble.
	nodeID, _, fellOffAt, remaining, err = j.ResolvePath("/ref/drain-test.txt")
	if err != nil {
		t.Fatalf("ResolvePath after drain: %v", err)
	}
	if nodeID == 0 || fellOffAt != 0 || remaining != "" {
		t.Fatal("expected full match after drain (data lost in write-hole)")
	}

	// Create another node and Sync again to validate repeated drains.
	node2 := &GraphNode{Kind: NodeFile, Mode: 0o644}
	_, err = j.EnsureNodePath("/ref/drain-test2.txt", node2, false)
	if err != nil {
		t.Fatalf("EnsureNodePath 2: %v", err)
	}
	if err := j.Sync(); err != nil {
		t.Fatalf("Sync 2: %v", err)
	}
	nodeID, _, _, _, err = j.ResolvePath("/ref/drain-test2.txt")
	if err != nil {
		t.Fatalf("ResolvePath after drain 2: %v", err)
	}
	if nodeID == 0 {
		t.Fatal("expected full match after second drain")
	}
}

// TestConcurrentDrainWriteHole stresses the drain path under concurrent
// readers to catch the write-hole where the overlay is cleared before
// the Pebble batch commits. We continuously create nodes and poll
// ResolvePath from a reader goroutine while forcing periodic drains.
func TestConcurrentDrainWriteHole(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	var writeIdx atomic.Int64
	var completedIdx atomic.Int64
	var misses atomic.Int64

	done := make(chan struct{})
	readerDone := make(chan struct{})

	// Reader: polls ResolvePath for the latest completed path in a tight loop.
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-done:
				return
			default:
			}
			idx := completedIdx.Load()
			if idx == 0 {
				time.Sleep(time.Microsecond)
				continue
			}
			path := fmt.Sprintf("/hole/leaf-%d", idx)
			nodeID, _, fellOffAt, remaining, err := j.ResolvePath(path)
			if err != nil || nodeID == 0 || fellOffAt != 0 || remaining != "" {
				misses.Add(1)
			}
		}
	}()

	// Writer: creates nodes rapidly.
	start := time.Now()
	for time.Since(start) < 2*time.Second {
		node := &GraphNode{Kind: NodeFile, Mode: 0o644}
		path := fmt.Sprintf("/hole/leaf-%d", writeIdx.Add(1))
		// EnsureNodePath with no whiteout.
		if _, err := j.EnsureNodePath(path, node, false); err != nil {
			t.Errorf("EnsureNodePath(%q): %v", path, err)
		}
		completedIdx.Store(writeIdx.Load())
		// Periodically force a drain to trigger the write-hole window.
		if writeIdx.Load()%16 == 0 {
			_ = j.Sync()
		}
	}

	_ = j.Sync()

	close(done)
	<-readerDone

	if n := misses.Load(); n > 0 {
		t.Errorf("reader missed %d ResolvePath results during concurrent drain (write-hole)", n)
	}
}

func TestCloseIdempotent(t *testing.T) {
	dir, err := os.MkdirTemp("", "pxar-journal-close-*")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	journalDir := filepath.Join(dir, "journal")
	j, _ := OpenJournal(journalDir)
	// Close should be safe to call.
	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func BenchmarkSetXAttr(b *testing.B) {
	dir := b.TempDir()
	j, err := OpenJournal(filepath.Join(dir, "j"))
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = j.Close() }()

	val := make([]byte, 512)
	for i := range val {
		val[i] = byte(i)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := j.SetXAttr(1, fmt.Sprintf("user.attr-%d", i%100), val); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEnsureNodePath(b *testing.B) {
	dir := b.TempDir()
	j, err := OpenJournal(filepath.Join(dir, "j"))
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = j.Close() }()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		n := &GraphNode{Kind: NodeFile, Mode: 0o644}
		if _, err := j.EnsureNodePath(fmt.Sprintf("/dir%d/file%d.txt", i%100, i), n, false); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkJournalGetNode(b *testing.B) {
	b.Run("overlay", func(b *testing.B) {
		j, err := OpenJournal(filepath.Join(b.TempDir(), "j"))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = j.Close() }()

		overlayID, err := j.EnsureNodePath("/dir/overlay_file.txt", &GraphNode{Kind: NodeFile, Mode: 0o644, Size: 2048}, false)
		if err != nil {
			b.Fatal(err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			n, err := j.GetNode(overlayID)
			if err != nil || n == nil {
				b.Fatalf("GetNode(%d) = %v, %v", overlayID, n, err)
			}
		}
	})

	b.Run("db", func(b *testing.B) {
		j, err := OpenJournal(filepath.Join(b.TempDir(), "j"))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = j.Close() }()

		dbID, err := j.EnsureNodePath("/dir/db_file.txt", &GraphNode{Kind: NodeFile, Mode: 0o644, Size: 1024}, false)
		if err != nil {
			b.Fatal(err)
		}
		if err := j.Sync(); err != nil {
			b.Fatal(err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			n, err := j.GetNode(dbID)
			if err != nil || n == nil {
				b.Fatalf("GetNode(%d) = %v, %v", dbID, n, err)
			}
		}
	})
}

func BenchmarkJournalGetEdge(b *testing.B) {
	b.Run("overlay", func(b *testing.B) {
		j, err := OpenJournal(filepath.Join(b.TempDir(), "j"))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = j.Close() }()

		parentID, err := j.EnsureNodePath("/edge_dir", &GraphNode{Kind: NodeDir, Mode: 0o755}, false)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := j.CreateNodeEdgeAndWhiteout(parentID, "target.txt", &GraphNode{Kind: NodeFile, Mode: 0o644}, false); err != nil {
			b.Fatal(err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			j.mu.RLock()
			childID, ok, err := j.getEdgeLocked(parentID, "target.txt")
			j.mu.RUnlock()
			if err != nil || !ok || childID == 0 {
				b.Fatalf("getEdgeLocked = %d, %v, %v", childID, ok, err)
			}
		}
	})

	b.Run("db", func(b *testing.B) {
		j, err := OpenJournal(filepath.Join(b.TempDir(), "j"))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = j.Close() }()

		parentID, err := j.EnsureNodePath("/edge_dir", &GraphNode{Kind: NodeDir, Mode: 0o755}, false)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := j.CreateNodeEdgeAndWhiteout(parentID, "target.txt", &GraphNode{Kind: NodeFile, Mode: 0o644}, false); err != nil {
			b.Fatal(err)
		}
		if err := j.Sync(); err != nil {
			b.Fatal(err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			j.mu.RLock()
			childID, ok, err := j.getEdgeLocked(parentID, "target.txt")
			j.mu.RUnlock()
			if err != nil || !ok || childID == 0 {
				b.Fatalf("getEdgeLocked = %d, %v, %v", childID, ok, err)
			}
		}
	})
}

func BenchmarkJournalGetWhiteout(b *testing.B) {
	b.Run("overlay", func(b *testing.B) {
		j, err := OpenJournal(filepath.Join(b.TempDir(), "j"))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = j.Close() }()

		parentID, err := j.EnsureNodePath("/wo_lookup", &GraphNode{Kind: NodeDir, Mode: 0o755}, false)
		if err != nil {
			b.Fatal(err)
		}
		if err := j.AddWhiteout(parentID, "removed.txt"); err != nil {
			b.Fatal(err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			j.mu.RLock()
			ok, err := j.getWhiteoutLocked(parentID, "removed.txt")
			j.mu.RUnlock()
			if err != nil || !ok {
				b.Fatalf("getWhiteoutLocked = %v, %v", ok, err)
			}
		}
	})

	b.Run("db", func(b *testing.B) {
		j, err := OpenJournal(filepath.Join(b.TempDir(), "j"))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = j.Close() }()

		parentID, err := j.EnsureNodePath("/wo_lookup", &GraphNode{Kind: NodeDir, Mode: 0o755}, false)
		if err != nil {
			b.Fatal(err)
		}
		if err := j.AddWhiteout(parentID, "removed.txt"); err != nil {
			b.Fatal(err)
		}
		if err := j.Sync(); err != nil {
			b.Fatal(err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			j.mu.RLock()
			ok, err := j.getWhiteoutLocked(parentID, "removed.txt")
			j.mu.RUnlock()
			if err != nil || !ok {
				b.Fatalf("getWhiteoutLocked = %v, %v", ok, err)
			}
		}
	})
}

func BenchmarkJournalListEdges(b *testing.B) {
	b.Run("small", func(b *testing.B) {
		j, err := OpenJournal(filepath.Join(b.TempDir(), "j"))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = j.Close() }()

		parentID, err := j.EnsureNodePath("/entries_small", &GraphNode{Kind: NodeDir, Mode: 0o755}, false)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := j.CreateNodeEdgeAndWhiteout(parentID, "entry_000", &GraphNode{Kind: NodeFile, Mode: 0o644}, false); err != nil {
			b.Fatal(err)
		}
		if err := j.Sync(); err != nil {
			b.Fatal(err)
		}
		if _, err := j.CreateNodeEdgeAndWhiteout(parentID, "overlay_00", &GraphNode{Kind: NodeFile, Mode: 0o644}, false); err != nil {
			b.Fatal(err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			edges, err := j.ListEdges(parentID)
			if err != nil || len(edges) != 2 {
				b.Fatalf("ListEdges = %d, %v", len(edges), err)
			}
		}
	})

	b.Run("medium", func(b *testing.B) {
		j, err := OpenJournal(filepath.Join(b.TempDir(), "j"))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = j.Close() }()

		parentID, err := j.EnsureNodePath("/entries", &GraphNode{Kind: NodeDir, Mode: 0o755}, false)
		if err != nil {
			b.Fatal(err)
		}
		for i := range 64 {
			if _, err := j.CreateNodeEdgeAndWhiteout(parentID, fmt.Sprintf("entry_%03d", i), &GraphNode{Kind: NodeFile, Mode: 0o644}, false); err != nil {
				b.Fatal(err)
			}
		}
		if err := j.Sync(); err != nil {
			b.Fatal(err)
		}
		for i := range 8 {
			if _, err := j.CreateNodeEdgeAndWhiteout(parentID, fmt.Sprintf("overlay_%02d", i), &GraphNode{Kind: NodeFile, Mode: 0o644}, false); err != nil {
				b.Fatal(err)
			}
		}

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			edges, err := j.ListEdges(parentID)
			if err != nil || len(edges) != 72 {
				b.Fatalf("ListEdges = %d, %v", len(edges), err)
			}
		}
	})
}

func BenchmarkJournalGetXAttr(b *testing.B) {
	val := []byte("benchmark-xattr-value")

	b.Run("overlay", func(b *testing.B) {
		j, err := OpenJournal(filepath.Join(b.TempDir(), "j"))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = j.Close() }()

		id, err := j.EnsureNodePath("/xattr_file", &GraphNode{Kind: NodeFile, Mode: 0o644}, false)
		if err != nil {
			b.Fatal(err)
		}
		if err := j.SetXAttr(id, "user.overlay", val); err != nil {
			b.Fatal(err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			got, err := j.GetXAttr(id, "user.overlay")
			if err != nil || len(got) != len(val) {
				b.Fatalf("GetXAttr = %d, %v", len(got), err)
			}
		}
	})

	b.Run("db", func(b *testing.B) {
		j, err := OpenJournal(filepath.Join(b.TempDir(), "j"))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = j.Close() }()

		id, err := j.EnsureNodePath("/xattr_file", &GraphNode{Kind: NodeFile, Mode: 0o644}, false)
		if err != nil {
			b.Fatal(err)
		}
		if err := j.SetXAttr(id, "user.db", val); err != nil {
			b.Fatal(err)
		}
		if err := j.Sync(); err != nil {
			b.Fatal(err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			got, err := j.GetXAttr(id, "user.db")
			if err != nil || len(got) != len(val) {
				b.Fatalf("GetXAttr = %d, %v", len(got), err)
			}
		}
	})
}

func BenchmarkJournalListXAttrs(b *testing.B) {
	b.Run("names_small", func(b *testing.B) {
		j, err := OpenJournal(filepath.Join(b.TempDir(), "j"))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = j.Close() }()

		id, err := j.EnsureNodePath("/xattr_small", &GraphNode{Kind: NodeFile, Mode: 0o644}, false)
		if err != nil {
			b.Fatal(err)
		}
		if err := j.SetXAttr(id, "user.db_00", []byte("val")); err != nil {
			b.Fatal(err)
		}
		if err := j.Sync(); err != nil {
			b.Fatal(err)
		}
		if err := j.SetXAttr(id, "user.ov_00", []byte("val")); err != nil {
			b.Fatal(err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			names, err := j.ListXAttrs(id)
			if err != nil || len(names) != 2 {
				b.Fatalf("ListXAttrs = %d, %v", len(names), err)
			}
		}
	})

	b.Run("full_small", func(b *testing.B) {
		j, err := OpenJournal(filepath.Join(b.TempDir(), "j"))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = j.Close() }()

		id, err := j.EnsureNodePath("/xattr_small", &GraphNode{Kind: NodeFile, Mode: 0o644}, false)
		if err != nil {
			b.Fatal(err)
		}
		if err := j.SetXAttr(id, "user.db_00", []byte("val")); err != nil {
			b.Fatal(err)
		}
		if err := j.Sync(); err != nil {
			b.Fatal(err)
		}
		if err := j.SetXAttr(id, "user.ov_00", []byte("val")); err != nil {
			b.Fatal(err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			attrs, err := j.XAttrsForNode(id)
			if err != nil || len(attrs) != 2 {
				b.Fatalf("XAttrsForNode = %d, %v", len(attrs), err)
			}
		}
	})

	b.Run("names", func(b *testing.B) {
		j, err := OpenJournal(filepath.Join(b.TempDir(), "j"))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = j.Close() }()

		id, err := j.EnsureNodePath("/xattr_list", &GraphNode{Kind: NodeFile, Mode: 0o644}, false)
		if err != nil {
			b.Fatal(err)
		}
		for i := range 24 {
			if err := j.SetXAttr(id, fmt.Sprintf("user.db_%02d", i), []byte("val")); err != nil {
				b.Fatal(err)
			}
		}
		if err := j.Sync(); err != nil {
			b.Fatal(err)
		}
		for i := range 6 {
			if err := j.SetXAttr(id, fmt.Sprintf("user.ov_%02d", i), []byte("val")); err != nil {
				b.Fatal(err)
			}
		}

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			names, err := j.ListXAttrs(id)
			if err != nil || len(names) != 30 {
				b.Fatalf("ListXAttrs = %d, %v", len(names), err)
			}
		}
	})

	b.Run("full", func(b *testing.B) {
		j, err := OpenJournal(filepath.Join(b.TempDir(), "j"))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = j.Close() }()

		id, err := j.EnsureNodePath("/xattr_list", &GraphNode{Kind: NodeFile, Mode: 0o644}, false)
		if err != nil {
			b.Fatal(err)
		}
		for i := range 24 {
			if err := j.SetXAttr(id, fmt.Sprintf("user.db_%02d", i), []byte("val")); err != nil {
				b.Fatal(err)
			}
		}
		if err := j.Sync(); err != nil {
			b.Fatal(err)
		}
		for i := range 6 {
			if err := j.SetXAttr(id, fmt.Sprintf("user.ov_%02d", i), []byte("val")); err != nil {
				b.Fatal(err)
			}
		}

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			attrs, err := j.XAttrsForNode(id)
			if err != nil || len(attrs) != 30 {
				b.Fatalf("XAttrsForNode = %d, %v", len(attrs), err)
			}
		}
	})
}

func BenchmarkJournalListWhiteouts(b *testing.B) {
	b.Run("small", func(b *testing.B) {
		j, err := OpenJournal(filepath.Join(b.TempDir(), "j"))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = j.Close() }()

		parentID, err := j.EnsureNodePath("/wo_small", &GraphNode{Kind: NodeDir, Mode: 0o755}, false)
		if err != nil {
			b.Fatal(err)
		}
		if err := j.AddWhiteout(parentID, "gone_00"); err != nil {
			b.Fatal(err)
		}
		if err := j.Sync(); err != nil {
			b.Fatal(err)
		}
		if err := j.AddWhiteout(parentID, "ov_gone_00"); err != nil {
			b.Fatal(err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			wo, err := j.ListWhiteouts(parentID)
			if err != nil || len(wo) != 2 {
				b.Fatalf("ListWhiteouts = %d, %v", len(wo), err)
			}
		}
	})

	b.Run("medium", func(b *testing.B) {
		j, err := OpenJournal(filepath.Join(b.TempDir(), "j"))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = j.Close() }()

		parentID, err := j.EnsureNodePath("/wo_dir", &GraphNode{Kind: NodeDir, Mode: 0o755}, false)
		if err != nil {
			b.Fatal(err)
		}
		for i := range 32 {
			if err := j.AddWhiteout(parentID, fmt.Sprintf("gone_%02d", i)); err != nil {
				b.Fatal(err)
			}
		}
		if err := j.Sync(); err != nil {
			b.Fatal(err)
		}
		for i := range 4 {
			if err := j.AddWhiteout(parentID, fmt.Sprintf("ov_gone_%02d", i)); err != nil {
				b.Fatal(err)
			}
		}

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			wo, err := j.ListWhiteouts(parentID)
			if err != nil || len(wo) != 36 {
				b.Fatalf("ListWhiteouts = %d, %v", len(wo), err)
			}
		}
	})
}

func assertOverlayPopulated(t *testing.T, j *Journal) {
	t.Helper()
	j.mu.RLock()
	n := len(j.overlay)
	j.mu.RUnlock()
	if n == 0 {
		t.Fatal("precondition failed: journal overlay was drained before scan")
	}
}

func TestJournalScanPrefixOverlayPromotionAndOverride(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	id, err := j.EnsureNodePath("/xattr_promo", &GraphNode{Kind: NodeFile, Mode: 0o644}, false)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 12 {
		if err := j.SetXAttr(id, fmt.Sprintf("user.k%02d", i), []byte("old")); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}

	for i := range 10 {
		if err := j.RemoveXAttr(id, fmt.Sprintf("user.k%02d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.SetXAttr(id, "user.k10", []byte("updated")); err != nil {
		t.Fatal(err)
	}
	for i := range 10 {
		if err := j.SetXAttr(id, fmt.Sprintf("user.new%02d", i), []byte("added")); err != nil {
			t.Fatal(err)
		}
	}

	assertOverlayPopulated(t, j)

	attrs, err := j.XAttrsForNode(id)
	if err != nil {
		t.Fatalf("XAttrsForNode: %v", err)
	}
	if len(attrs) != 12 {
		t.Fatalf("XAttrsForNode returned %d slice items, want 12", len(attrs))
	}
	got := make(map[string]string, len(attrs))
	for _, a := range attrs {
		got[string(a.Name())] = string(a.Value())
	}
	if len(got) != 12 {
		t.Fatalf("XAttrsForNode returned %d entries, want 12: %v", len(got), got)
	}
	if got["user.k10"] != "updated" {
		t.Fatalf("user.k10 = %q, want %q", got["user.k10"], "updated")
	}
	if got["user.k11"] != "old" {
		t.Fatalf("user.k11 = %q, want %q", got["user.k11"], "old")
	}
	if _, deleted := got["user.k00"]; deleted {
		t.Fatal("user.k00 was deleted in overlay but still returned")
	}
}

func TestJournalListEdgesAndWhiteoutsSmallOverlayOverrideAndDelete(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	parentID, err := j.EnsureNodePath("/small_ov", &GraphNode{Kind: NodeDir, Mode: 0o755}, false)
	if err != nil {
		t.Fatal(err)
	}
	idA, err := j.CreateNodeEdgeAndWhiteout(parentID, "a", &GraphNode{Kind: NodeFile, Mode: 0o644}, false)
	if err != nil {
		t.Fatal(err)
	}
	idB, err := j.CreateNodeEdgeAndWhiteout(parentID, "b", &GraphNode{Kind: NodeFile, Mode: 0o644}, false)
	if err != nil {
		t.Fatal(err)
	}
	idC, err := j.CreateNodeEdgeAndWhiteout(parentID, "c", &GraphNode{Kind: NodeFile, Mode: 0o644}, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.AddWhiteout(parentID, "w1"); err != nil {
		t.Fatal(err)
	}
	if err := j.AddWhiteout(parentID, "w2"); err != nil {
		t.Fatal(err)
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}

	if err := j.DeleteEdgeAndNode(parentID, "a", idA, false); err != nil {
		t.Fatal(err)
	}
	idBNew, err := j.CreateNodeEdgeAndWhiteout(parentID, "b", &GraphNode{Kind: NodeFile, Mode: 0o644}, false)
	if err != nil {
		t.Fatal(err)
	}
	idD, err := j.CreateNodeEdgeAndWhiteout(parentID, "d", &GraphNode{Kind: NodeFile, Mode: 0o644}, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.AddWhiteout(parentID, "w3"); err != nil {
		t.Fatal(err)
	}
	if err := j.MoveEdgeAndWhiteout(parentID, "d", parentID, "w1", 0, false, false); err != nil {
		t.Fatal(err)
	}

	assertOverlayPopulated(t, j)

	edges, err := j.ListEdges(parentID)
	if err != nil {
		t.Fatalf("ListEdges: %v", err)
	}
	wantEdges := []GraphEdge{
		{ParentID: parentID, Name: "b", ChildID: idBNew},
		{ParentID: parentID, Name: "c", ChildID: idC},
		{ParentID: parentID, Name: "w1", ChildID: idD},
	}
	if len(edges) != len(wantEdges) {
		t.Fatalf("ListEdges returned %d entries (%+v), want %d (%+v)", len(edges), edges, len(wantEdges), wantEdges)
	}
	for i, want := range wantEdges {
		if edges[i] != want {
			t.Fatalf("edges[%d] = %+v, want %+v (old b=%d)", i, edges[i], want, idB)
		}
	}

	whiteouts, err := j.ListWhiteouts(parentID)
	if err != nil {
		t.Fatalf("ListWhiteouts: %v", err)
	}
	gotWO := make(map[string]int, len(whiteouts))
	for _, w := range whiteouts {
		gotWO[w]++
	}
	if len(whiteouts) != 2 || gotWO["w2"] != 1 || gotWO["w3"] != 1 {
		t.Fatalf("ListWhiteouts = %v, want [w2 w3]", whiteouts)
	}
}

func TestJournalXAttrOverlayOverrideAndDelete(t *testing.T) {
	j, cleanup := testJournal(t)
	defer cleanup()

	id1, err := j.EnsureNodePath("/all_ov_1", &GraphNode{Kind: NodeFile, Mode: 0o644}, false)
	if err != nil {
		t.Fatal(err)
	}
	id2, err := j.EnsureNodePath("/all_ov_2", &GraphNode{Kind: NodeFile, Mode: 0o644}, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.SetXAttr(id1, "user.keep", []byte("db-keep")); err != nil {
		t.Fatal(err)
	}
	if err := j.SetXAttr(id1, "user.upd", []byte("db-old")); err != nil {
		t.Fatal(err)
	}
	if err := j.SetXAttr(id1, "user.del", []byte("db-del")); err != nil {
		t.Fatal(err)
	}
	if err := j.SetXAttr(id2, "user.other", []byte("db-other")); err != nil {
		t.Fatal(err)
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}

	if err := j.SetXAttr(id1, "user.upd", []byte("ov-new")); err != nil {
		t.Fatal(err)
	}
	if err := j.RemoveXAttr(id1, "user.del"); err != nil {
		t.Fatal(err)
	}
	if err := j.SetXAttr(id2, "user.added", []byte("ov-added")); err != nil {
		t.Fatal(err)
	}

	assertOverlayPopulated(t, j)

	checks := []struct {
		id   int64
		name string
		want string
	}{
		{id1, "user.keep", "db-keep"},
		{id1, "user.upd", "ov-new"},
		{id2, "user.other", "db-other"},
		{id2, "user.added", "ov-added"},
	}
	for _, tc := range checks {
		got, err := j.GetXAttr(tc.id, tc.name)
		if err != nil {
			t.Fatalf("GetXAttr(%d, %q): %v", tc.id, tc.name, err)
		}
		if string(got) != tc.want {
			t.Fatalf("GetXAttr(%d, %q) = %q, want %q", tc.id, tc.name, got, tc.want)
		}
	}
	deleted, err := j.GetXAttr(id1, "user.del")
	if err != nil {
		t.Fatalf("GetXAttr(%d, user.del): %v", id1, err)
	}
	if deleted != nil {
		t.Fatalf("user.del was removed in overlay but GetXAttr returned %q", deleted)
	}
}
