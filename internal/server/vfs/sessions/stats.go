//go:build linux

package sessions

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/server/vfs"
)

// statsDir lets a reloaded daemon report progress for mounts its draining predecessor still owns.
var statsDir = conf.SessionStatsDir

// statsFreshness marks older snapshots as left behind by a dead process.
const statsFreshness = 6 * sessionProbeInterval

func statsPath(connID string) string {
	return filepath.Join(statsDir, hex.EncodeToString([]byte(connID))+".json")
}

func (m *FSMount) currentStats() (vfs.VFSStats, bool) {
	registerMu.Lock()
	a, s := m.arpcfs, m.s3fs
	registerMu.Unlock()
	switch {
	case a != nil:
		return a.GetStats(), true
	case s != nil:
		return s.GetStats(), true
	}
	return vfs.VFSStats{}, false
}

func (m *FSMount) publishStats() error {
	select {
	case <-m.closed:
		return nil
	default:
	}
	st, ok := m.currentStats()
	if !ok {
		return nil
	}
	return writeStats(m.id, st)
}

func writeStats(connID string, st vfs.VFSStats) error {
	if err := os.MkdirAll(statsDir, 0o700); err != nil {
		return err
	}
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(statsDir, ".stats-*")
	if err != nil {
		return err
	}
	if _, err := tmp.Write(b); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	return os.Rename(tmp.Name(), statsPath(connID))
}

func removeStats(connID string) { _ = os.Remove(statsPath(connID)) }

// PublishedStats returns the latest fresh stats any process published for connID.
func PublishedStats(connID string) (vfs.VFSStats, bool) {
	p := statsPath(connID)
	info, err := os.Stat(p)
	if err != nil || time.Since(info.ModTime()) > statsFreshness {
		return vfs.VFSStats{}, false
	}
	b, err := os.ReadFile(p)
	if err != nil {
		return vfs.VFSStats{}, false
	}
	var st vfs.VFSStats
	if err := json.Unmarshal(b, &st); err != nil {
		return vfs.VFSStats{}, false
	}
	return st, true
}
