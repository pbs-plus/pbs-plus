//go:build linux

package sessions

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/server/vfs"
)

func useTempStatsDir(t *testing.T) {
	t.Helper()
	prev := statsDir
	statsDir = t.TempDir()
	t.Cleanup(func() { statsDir = prev })
}

func TestPublishedStatsRoundTrip(t *testing.T) {
	useTempStatsDir(t)
	id := "AKA|AKA-F-1"
	want := vfs.VFSStats{ByteReadSpeed: 125e6, FilesAccessed: 42, TotalBytes: 1 << 40}
	if err := writeStats(id, want); err != nil {
		t.Fatal(err)
	}
	got, ok := PublishedStats(id)
	if !ok || got != want {
		t.Fatalf("PublishedStats = %+v, %v; want %+v, true", got, ok, want)
	}
	if _, ok := PublishedStats("other|job"); ok {
		t.Fatal("unexpected stats for unpublished connID")
	}
}

func TestPublishedStatsIgnoresStaleSnapshot(t *testing.T) {
	useTempStatsDir(t)
	id := "AKA|AKA-F-1"
	if err := writeStats(id, vfs.VFSStats{FilesAccessed: 1}); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-2 * statsFreshness)
	if err := os.Chtimes(statsPath(id), old, old); err != nil {
		t.Fatal(err)
	}
	if _, ok := PublishedStats(id); ok {
		t.Fatal("stale snapshot was reported as live")
	}
}

func TestDisconnectRemovesPublishedStats(t *testing.T) {
	useTempStatsDir(t)
	m, err := ReserveMount(context.Background(), t.Name(), "owner")
	if err != nil {
		t.Fatal(err)
	}
	m.FinishSetup()
	if err := writeStats(t.Name(), vfs.VFSStats{FilesAccessed: 1}); err != nil {
		t.Fatal(err)
	}
	if err := m.Disconnect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(statsPath(t.Name())); !os.IsNotExist(err) {
		t.Fatalf("stats file still present after disconnect: %v", err)
	}
	if err := m.publishStats(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(statsPath(t.Name())); !os.IsNotExist(err) {
		t.Fatal("closed mount republished stats")
	}
}
