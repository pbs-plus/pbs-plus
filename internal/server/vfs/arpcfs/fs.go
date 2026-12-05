//go:build linux

package arpcfs

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bradfitz/gomemcache/memcache"
	"github.com/fxamacker/cbor/v2"
	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/vfs"
)

const attrPrefix = "attr:"
const xattrPrefix = "xattr:"

// maxLoggedPaths caps the per-mount suppression set, which is otherwise one
// retained map entry per failing path for the life of the mount.
const maxLoggedPaths = 4096

// ErrSessionLost reports that the agent transport failed to answer, as opposed
// to the agent answering that an entry is absent. Callers must surface EIO for
// it: reporting ENOENT makes proxmox-backup-client treat the entry as a file
// that vanished mid-run and omit it from the snapshot without failing the job.
var ErrSessionLost = errors.New("arpc session lost")

// sessionLost latches the outage so it is logged once per outage, not once per
// FUSE call, and returns the error callers must propagate.
func (fs *ARPCFS) sessionLost(err error) error {
	if !fs.sessionDown.Swap(true) {
		log.Error(err,
			"arpc session is nil",
			"backupID", fs.Backup.ID, "hostname", fs.Hostname)
	}
	if errors.Is(err, ErrSessionLost) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrSessionLost, err)
}

// sessionRestored clears the latch so a later loss is logged again.
func (fs *ARPCFS) sessionRestored() {
	if fs.sessionDown.Swap(false) {
		log.Info("arpc session restored",
			"backupID", fs.Backup.ID, "hostname", fs.Hostname)
	}
}

// path are suppressed to avoid noisy duplicate entries in task logs.
func (fs *ARPCFS) logOnce(path string, err error, op string) {
	if isIgnoredPath(path) {
		return
	}
	if fs.loggedPathCount.Load() >= maxLoggedPaths {
		return
	}
	if _, loaded := fs.loggedPaths.LoadOrStore(path, struct{}{}); loaded {
		return
	}
	fs.loggedPathCount.Add(1)
	if fs.errLog != nil {
		fs.errLog.Error(err,
			"FUSE "+op+" failed",
			"path", path)
		return
	}
	log.Error(err,
		"FUSE "+op+" failed",
		"path", path)

}

// skipWarn lists a skipped or cut-short file in the task log, where it counts as a warning.
func (fs *ARPCFS) skipWarn(path string, err error, msg string, args ...any) {
	if fs.skippedCount.Load() > maxLoggedPaths {
		return
	}
	if _, loaded := fs.skippedPaths.LoadOrStore(path, struct{}{}); loaded {
		return
	}
	l := fs.jobLog
	if l == nil {
		l = log.L
	}
	switch n := fs.skippedCount.Add(1); {
	case n <= maxLoggedPaths:
		l.Warn(msg, append(args, "path", path, "error", err.Error())...)
	case n == maxLoggedPaths+1:
		l.Warn("too many unreadable files, the rest are skipped without a listing", "limit", maxLoggedPaths)
	}
}

func skippableReadErr(err error) bool {
	return !errors.Is(err, ErrSessionLost) &&
		!errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded)
}

func isIgnoredPath(p string) bool {
	base := p
	if idx := strings.LastIndexAny(p, "/\\"); idx >= 0 {
		base = p[idx+1:]
	}
	switch base {
	case ".pxarexclude", ".pxarexclude-cli":
		return true
	}
	return false
}

func NewARPCFS(ctx context.Context, agentManager *arpc.AgentsManager, sessionId string, hostname string, backup coredb.Backup, backupMode string) *ARPCFS {
	log.Debug("newARPCFS called",

		"backupMode", backupMode, "backupID", backup.ID, "hostname", hostname)

	ctxFs, cancel := context.WithCancel(ctx)

	memcachePath := filepath.Join(conf.MemcachedSocketPath,
		fmt.Sprintf("%s-%d.sock", backup.ID, vfs.NextMemcachedInstance()))
	log.Debug("starting local memcached",

		"backupID", backup.ID, "socketPath", memcachePath)

	stopMemLocal, err := vfs.StartMemcachedOnUnixSocket(ctxFs, vfs.MemcachedConfig{
		SocketPath:     memcachePath,
		MemoryMB:       1024,
		MaxConnections: 0,
	})
	if err != nil {
		log.Error(err, "failed to run memcached server")
		cancel()
		return nil
	}

	fs := &ARPCFS{
		VFSBase: vfs.InjectBase(vfs.VFSBase{
			BasePath: "/",
			Ctx:      ctxFs,
			Cancel:   cancel,
			Backup:   backup,
			Memcache: memcache.New(memcachePath),
		}),
		Hostname:         hostname,
		backupMode:       backupMode,
		expandArchives:   backup.ExpandArchives,
		expandZip:        backup.ExpandZip,
		expandSevenZip:   backup.ExpandSevenZip,
		expandMaxDepth:   backup.ExpandMaxDepth,
		expandMaxEntries: backup.ExpandMaxEntries,
		agentManager:     agentManager,
		sessionId:        sessionId,
		jobLog:           log.WithScope(log.Scope{JobID: backup.ID}),
	}
	log.Debug("aRPCFS initialized",

		"basePath", fs.BasePath, "hostname", fs.Hostname, "backupID", fs.Backup.ID)

	fs.cleanupDone = make(chan struct{})
	go func() {
		defer close(fs.cleanupDone)
		<-ctxFs.Done()
		log.Debug("context done, cleaning up memcache and memlocal",
			"backupID", fs.Backup.ID)

		if err := fs.Memcache.DeleteAll(); err != nil {
			log.Error(err, "failed to flush the attribute cache", "backupID", fs.Backup.ID)
		}
		if err := fs.Memcache.Close(); err != nil {
			log.Error(err, "failed to close the attribute cache", "backupID", fs.Backup.ID)
		}

		fs.TotalBytes.Reset()
		fs.FolderCount.Reset()
		fs.FileCount.Reset()
		fs.StatCacheHits.Reset()
		if err := stopMemLocal(); err != nil {
			log.Error(err, "failed to stop the attribute cache process", "backupID", fs.Backup.ID)
		}
	}()

	return fs
}

// SessionGrace is how long a mount may keep a missing transport before its
// owner tears it down. It only needs to outlast a legitimate agent reconnect:
// proxmox-backup-client aborts on the first EIO anyway, so a longer window
// buys nothing and just keeps a dead mount attached.
const SessionGrace = 2 * time.Minute

// SessionConnected reports whether the mount's agent transport is live.
func (fs *ARPCFS) SessionConnected() bool {
	_, exists := fs.agentManager.GetStreamPipe(fs.sessionId)
	return exists
}

// Done is closed once the filesystem has been torn down.
func (fs *ARPCFS) Done() <-chan struct{} { return fs.Ctx.Done() }

// ShutDown reports whether the filesystem has been torn down.
func (fs *ARPCFS) ShutDown() bool { return fs.Ctx.Err() != nil }

func (fs *ARPCFS) getPipe(ctx context.Context) (*arpc.StreamPipe, error) {
	if err := fs.Ctx.Err(); err != nil {
		return nil, fmt.Errorf("%w: filesystem shut down: %w", ErrSessionLost, err)
	}

	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	pipeCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	primaryUpCount := 0

	for {
		session, exists := fs.agentManager.GetStreamPipe(fs.sessionId)
		if exists {
			fs.sessionRestored()
			return session, nil
		}

		if _, exists := fs.agentManager.GetStreamPipe(fs.Hostname); exists {
			primaryUpCount++
			if primaryUpCount > 4 {
				return nil, fmt.Errorf("%w: primary agent for %s is reachable but the backup session is severed; agent crashed without graceful exit", ErrSessionLost, fs.Hostname)
			}
		}

		select {
		case <-pipeCtx.Done():
			return nil, fmt.Errorf("%w: %w", ErrSessionLost, pipeCtx.Err())
		case <-ticker.C:
			continue
		}
	}
}

func (fs *ARPCFS) Context() context.Context { return fs.Ctx }

func (fs *ARPCFS) GetBackupMode() string {
	log.Debug("getBackupMode called",

		"backupMode", fs.backupMode, "backupID", fs.Backup.ID)

	return fs.backupMode
}

func (fs *ARPCFS) Open(ctx context.Context, filename string) (*ARPCFile, error) {
	log.Debug("open called",

		"backupID", fs.Backup.ID, "path", filename)

	return fs.OpenFile(ctx, filename, os.O_RDONLY, 0)
}

func (fs *ARPCFS) OpenFile(ctx context.Context, filename string, flag int, perm os.FileMode) (*ARPCFile, error) {
	if fs.expandArchives {
		if f, ok := fs.zipOpen(ctx, filename); ok {
			return f, nil
		}
	}
	pipe, err := fs.getPipe(ctx)
	if err != nil {
		return nil, fs.sessionLost(err)
	}
	log.Debug("openFile called",

		"backupID", fs.Backup.ID, "perm", perm, "flag", flag, "path", filename)

	var resp fswire.FileHandleID
	req := fswire.OpenFileReq{
		Path: filename,
		Flag: flag,
		Perm: int(perm),
	}

	ctxN, cancelN := context.WithTimeout(ctx, 1*time.Minute)
	defer cancelN()

	raw, err := pipe.CallData(ctxN, "OpenFile", &req)
	if err != nil {
		return nil, fmt.Errorf("open: %w", err)
	}

	err = cbor.Unmarshal(raw, &resp)
	if err != nil {
		return nil, fmt.Errorf("open decode: %w", err)
	}
	log.Debug("openFile succeeded",

		"backupID", fs.Backup.ID, "handleID", resp, "path", filename)

	return &ARPCFile{
		fs:       fs,
		name:     filename,
		handleID: resp,
		backupID: fs.Backup.ID,
	}, nil
}

func (fs *ARPCFS) Attr(ctx context.Context, filename string, isLookup bool) (fswire.AgentFileInfo, error) {
	log.Debug("attr called",

		"backupID", fs.Backup.ID, "isLookup", isLookup, "path", filename)

	if fs.expandArchives && fs.zipHidden(filename) {
		return fswire.AgentFileInfo{}, syscall.ENOENT
	}

	var fi fswire.AgentFileInfo
	pipe, err := fs.getPipe(ctx)
	if err != nil {
		if fs.expandArchives {
			if fi, errno, ok := fs.zipAttr(filename); ok {
				return fi, errno
			}
		}
		return fswire.AgentFileInfo{}, fs.sessionLost(err)
	}

	cacheKey := fs.GetCacheKey(attrPrefix, filename)

	ctxN, cancelN := context.WithTimeout(ctx, 1*time.Minute)
	defer cancelN()

	req := fswire.StatReq{Path: filename}

	var raw []byte
	cached, err := fs.Memcache.Get(cacheKey)
	if err == nil {
		fs.StatCacheHits.Add(1)
		raw = cached.Value
		log.Debug("attr cache hit",

			"backupID", fs.Backup.ID, "path", filename)

	} else {
		log.Debug("attr cache miss, issuing RPC",

			"backupID", fs.Backup.ID, "path", filename)

		raw, err = pipe.CallData(ctxN, "Attr", &req)
		if err != nil {
			if fs.expandArchives {
				if fi, errno, ok := fs.zipAttr(filename); ok {
					return fi, errno
				}
			}
			return fswire.AgentFileInfo{}, fmt.Errorf("stat: %w", err)
		}
		if isLookup {
			if mcErr := fs.Memcache.Set(&memcache.Item{Key: cacheKey, Value: raw, Expiration: 0}); mcErr != nil {
				log.Debug("attr cache set failed",

					"error", mcErr.Error(), "path", filename)

			}
		}
	}

	err = cbor.Unmarshal(raw, &fi)
	if err != nil {
		return fswire.AgentFileInfo{}, fmt.Errorf("stat decode: %w", err)
	}

	if fs.expandArchives {
		fs.zipMarkShadowed(filename)
	}

	if !isLookup {
		if !fi.IsDir {
			if err := fs.Memcache.Delete(cacheKey); err != nil && !errors.Is(err, memcache.ErrCacheMiss) {
				log.Error(err, "failed to evict a cached attribute", "cacheKey", cacheKey)
			}
			log.Debug("attr counted file and cleared cache",

				"fileCount", fs.FileCount.Value(), "path", filename)

		}
	}

	if fs.expandArchives && !fi.IsDir && fs.archiveEnabled(filename) && fi.Size >= zipMinSize {
		if fs.zipProbe(ctx, filename, fi.Size) {
			return fswire.AgentFileInfo{}, syscall.ENOENT
		}
	}

	return fi, nil
}

func (fs *ARPCFS) ListXattr(ctx context.Context, filename string) (fswire.AgentFileInfo, error) {
	log.Debug("listXattr called",

		"backupID", fs.Backup.ID, "path", filename)

	if !fs.Backup.IncludeXattr {
		log.Debug("xattr disabled by backup",

			"backupID", fs.Backup.ID, "path", filename)

		return fswire.AgentFileInfo{}, syscall.ENOTSUP
	}

	if fi, errno, virt := fs.zipAttr(filename); virt {
		if errno != nil {
			return fswire.AgentFileInfo{}, errno
		}
		return fi, nil
	}

	ctxN, cancelN := context.WithTimeout(ctx, 1*time.Minute)
	defer cancelN()

	cacheKey := fs.GetCacheKey(xattrPrefix, filename)

	var fi fswire.AgentFileInfo
	pipe, err := fs.getPipe(ctx)
	if err != nil {
		return fswire.AgentFileInfo{}, fs.sessionLost(err)
	}

	var fiCached fswire.AgentFileInfo
	req := fswire.StatReq{Path: filename}

	rawCached, err := fs.Memcache.Get(cacheKey)
	if err == nil {
		req.AclOnly = true
		if err := cbor.Unmarshal(rawCached.Value, &fiCached); err != nil {
			log.Error(err, "failed to decode a cached attribute", "cacheKey", cacheKey)
		}
		log.Debug("xattr cache hit for metadata",

			"backupID", fs.Backup.ID, "path", filename)

	}

	raw, err := pipe.CallData(ctxN, "Xattr", &req)
	if err != nil {
		fs.logOnce(req.Path, err, "Xattr")
		return fswire.AgentFileInfo{}, syscall.ENOTSUP
	}

	err = cbor.Unmarshal(raw, &fi)
	if err != nil {
		fs.logOnce(req.Path, err, "Xattr")
		return fswire.AgentFileInfo{}, syscall.ENOTSUP
	}

	if req.AclOnly {
		fi.CreationTime = fiCached.CreationTime
		fi.LastWriteTime = fiCached.LastWriteTime
		fi.LastAccessTime = fiCached.LastAccessTime
		fi.FileAttributes = fiCached.FileAttributes
		log.Debug("xattr merged cached timestamps/attributes",

			"backupID", fs.Backup.ID, "path", filename)

	}

	xattrBytes, err := cbor.Marshal(fi)
	if err != nil {
		return fswire.AgentFileInfo{}, syscall.ENOTSUP
	}

	if err := fs.Memcache.Set(&memcache.Item{Key: cacheKey, Value: xattrBytes, Expiration: 5}); err != nil {
		log.Error(err, "failed to cache extended attributes", "cacheKey", cacheKey)
	}

	return fi, nil
}

func (fs *ARPCFS) Xattr(ctx context.Context, filename string, attr string) (fswire.AgentFileInfo, error) {
	log.Debug("xattr called",

		"backupID", fs.Backup.ID, "attr", attr, "path", filename)

	if !fs.Backup.IncludeXattr {
		log.Debug("xattr disabled by backup",

			"backupID", fs.Backup.ID, "path", filename)

		return fswire.AgentFileInfo{}, syscall.ENOTSUP
	}

	cacheKey := fs.GetCacheKey(xattrPrefix, filename)

	var fiCached fswire.AgentFileInfo
	rawCached, err := fs.Memcache.Get(cacheKey)
	if err != nil {
		return fs.ListXattr(ctx, filename)
	}

	err = cbor.Unmarshal(rawCached.Value, &fiCached)
	if err != nil {
		fs.logOnce(filename, err, "Xattr")
		return fswire.AgentFileInfo{}, syscall.ENODATA
	}

	return fiCached, nil
}

func (fs *ARPCFS) StatFS(ctx context.Context) (fswire.StatFS, error) {
	log.Debug("statFS called",
		"backupID", fs.Backup.ID)

	ctxN, cancelN := context.WithTimeout(ctx, 1*time.Minute)
	defer cancelN()

	pipe, err := fs.getPipe(ctx)
	if err != nil {
		return fswire.StatFS{}, fs.sessionLost(err)
	}

	var fsStat fswire.StatFS
	raw, err := pipe.CallData(ctxN, "StatFS", nil)
	if err != nil {
		log.Error(err, "failed to read filesystem statistics from the agent", "backupID", fs.Backup.ID)

		return fswire.StatFS{}, syscall.ENOENT
	}

	err = cbor.Unmarshal(raw, &fsStat)
	if err != nil {
		log.Error(err,
			"failed to handle statfs decode")

		return fswire.StatFS{}, syscall.ENOENT
	}
	log.Debug("statFS completed",
		"backupID", fs.Backup.ID)

	return fsStat, nil
}

func (fs *ARPCFS) ReadDir(ctx context.Context, path string) (DirStream, error) {
	log.Debug("readDir called",

		"backupID", fs.Backup.ID, "path", path)

	ctxN, cancelN := context.WithTimeout(ctx, 1*time.Minute)
	defer cancelN()

	cacheKey := fs.GetCacheKey(attrPrefix, path)

	pipe, err := fs.getPipe(ctx)
	if err != nil {
		return DirStream{}, fs.sessionLost(err)
	}

	var handleId fswire.FileHandleID
	openReq := fswire.OpenFileReq{Path: path}
	raw, err := pipe.CallData(ctxN, "OpenFile", &openReq)
	if err != nil {
		return DirStream{}, fmt.Errorf("readdir open: %w", err)
	}
	err = cbor.Unmarshal(raw, &handleId)
	if err != nil {
		return DirStream{}, fmt.Errorf("readdir decode: %w", err)
	}

	if err := fs.Memcache.Delete(cacheKey); err != nil && !errors.Is(err, memcache.ErrCacheMiss) {
		log.Error(err, "failed to evict a cached directory listing", "cacheKey", cacheKey)
	}
	log.Debug("readDir opened directory",

		"handleId", handleId, "path", path)

	decOpts := cbor.DecOptions{
		MaxArrayElements: math.MaxInt32,
	}
	defaultDec, err := decOpts.DecMode()
	if err != nil {
		log.Error(err,
			"failed to build the ReadDir decoder",
			"path", path)

		return DirStream{}, syscall.ENOENT
	}

	return DirStream{
		fs:       fs,
		path:     path,
		handleId: handleId,
		lastResp: fswire.ReadDirEntries{},
		cborDec:  defaultDec,
	}, nil
}

func (fs *ARPCFS) Root() string {
	log.Debug("root called",

		"backupID", fs.Backup.ID, "basePath", fs.BasePath)

	return fs.BasePath
}

// Unmount serializes teardown and allows a failed detach to be retried.
func (fs *ARPCFS) Unmount(ctx context.Context) error {
	fs.unmountMu.Lock()
	defer fs.unmountMu.Unlock()
	if fs.unmounted {
		return nil
	}
	fs.Cancel()
	if err := vfs.ForceUnmount(ctx, fs.mountpoint); err != nil {
		return err
	}
	fs.zipShutdown(ctx)
	if fs.agentManager != nil {
		if pipe, exists := fs.agentManager.GetStreamPipe(fs.sessionId); exists && pipe != nil {
			pipe.Close()
		}
	}
	if fs.cleanupDone != nil {
		select {
		case <-fs.cleanupDone:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	fs.unmounted = true
	return nil
}

type ARPCFS struct {
	*vfs.VFSBase

	agentManager *arpc.AgentsManager
	sessionId    string
	Hostname     string
	backupMode   string

	mountpoint      string
	unmountMu       sync.Mutex
	unmounted       bool
	cleanupDone     chan struct{}
	sessionDown     atomic.Bool
	loggedPaths     sync.Map
	loggedPathCount atomic.Int64
	jobLog          *log.Logger
	errLog          *log.Logger
	ForwardBytes    atomic.Int64
	skippedPaths    sync.Map
	skippedCount    atomic.Int64
	sourceGone      atomic.Bool
	sourceStat      func(ctx context.Context, root string) error
	remoteReadAt    func(ctx context.Context, handle fswire.FileHandleID, p []byte, off int64) (int, error)
	remoteClose     func(ctx context.Context, handle fswire.FileHandleID) error

	expandArchives   bool
	expandZip        bool
	expandSevenZip   bool
	expandMaxDepth   int
	expandMaxEntries int
	zipActive        atomic.Bool
	zipMu            sync.RWMutex
	zipOverlays      map[string]*zipOverlay
	zipSkipped       map[string]struct{}
	zipShadowed      map[string]struct{}
	zipAnchors       map[string][]*zipOverlay
	zipBytes         int64
}
