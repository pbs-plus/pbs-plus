//go:build linux

package arpcfs

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bradfitz/gomemcache/memcache"
	"github.com/fxamacker/cbor/v2"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/vfs"
)

var errDirStreamIndex = errors.New("directory stream index out of bounds")

const dirReadBufSize = 4 << 20

var bufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, dirReadBufSize)
		return &buf
	},
}

func (s *DirStream) HasNext() bool {
	log.Debug("hasNext called",

		"maxDirEntries", s.fs.Backup.MaxDirEntries, "entriesReturned", s.totalReturned.Load(), "curIdx", s.curIdx.Load(), "closed", s.closed.Load(), "path", s.path)

	if s.closed.Load() != 0 {
		log.Debug("hasNext early return: stream closed",
			"path", s.path)

		return false
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.totalReturned.Load() >= uint64(s.fs.Backup.MaxDirEntries) {
		if s.maxedOut.Swap(1) == 0 {
			log.Warn("maximum directory entries limit reached - stopping enumeration for this directory",

				"maxDirEntries", s.fs.Backup.MaxDirEntries, "entriesReturned", s.totalReturned.Load(), "path", s.path)

		}
		return false
	}

	curIdx := s.curIdx.Load()
	if int(curIdx) < len(s.lastResp) {
		log.Debug("hasNext hit in-memory entries",

			"lastRespLen", len(s.lastResp), "curIdx", curIdx, "path", s.path)

		return true
	}
	log.Debug("hasNext needs new batch - issuing ReadDir RPC",

		"handleId", s.handleID, "path", s.path)

	entries, err := s.nextBatch()
	log.Debug("hasNext RPC completed",

		"path", s.path, "error", err)

	if err != nil {
		if errors.Is(err, os.ErrProcessDone) {
			log.Debug("directory stream reached the end, closing it",

				"entriesReturned", s.totalReturned.Load(), "path", s.path)

		} else {
			log.Error(err,
				"directory stream request failed, closing it",

				"entriesReturned", s.totalReturned.Load(), "handleId", s.handleID, "path", s.path)

		}
		return false
	}

	prev := s.lastResp
	oldLen := len(prev)
	s.lastResp = entries
	if cap(prev) > 0 {
		clear(prev[:cap(prev)])
		s.spareResp = prev[:0]
	}
	log.Debug("decoding a new directory batch",

		"oldBatchLen", oldLen, "path", s.path)

	newBatchLen := len(s.lastResp)
	log.Debug("hasNext decoded batch",

		"path", s.path, "entries", newBatchLen)

	if newBatchLen == 0 {
		log.Debug("received an empty directory batch, end of directory",

			"totalEntriesReturned", s.totalReturned.Load(), "path", s.path)

		return false
	}

	currentReturned := s.totalReturned.Load()
	maxEntries := uint64(s.fs.Backup.MaxDirEntries)

	if currentReturned+uint64(newBatchLen) > maxEntries {
		allowedCount := maxEntries - currentReturned
		s.lastResp = s.lastResp[:allowedCount]
		log.Warn("truncated a directory batch to fit the per-directory limit",

			"entriesSkipped", newBatchLen-int(allowedCount), "maxDirEntries", maxEntries, "currentReturned", currentReturned, "truncatedBatchSize", allowedCount, "originalBatchSize", newBatchLen, "path", s.path)

		newBatchLen = int(allowedCount)
	}

	s.curIdx.Store(0)
	if currentReturned+uint64(newBatchLen) < maxEntries {
		s.startPrefetch()
	}
	log.Debug("serving a new directory batch",

		"curIdx", s.curIdx.Load(), "batchSize", newBatchLen, "path", s.path)

	return newBatchLen > 0
}

func (s *DirStream) decodeBatch(raw []byte, dst fswire.ReadDirEntries) (fswire.ReadDirEntries, error) {
	entries := dst[:0]
	if err := s.cborDec.Unmarshal(raw, &entries); err != nil {
		return nil, err
	}
	return entries, nil
}

func (s *DirStream) fetchBatch(ctx context.Context, dst fswire.ReadDirEntries) (fswire.ReadDirEntries, error) {
	if s.fetch != nil {
		return s.fetch(ctx, dst)
	}

	req := fswire.ReadDirReq{HandleID: s.handleID}
	bufPtr, ok := bufPool.Get().(*[]byte)
	if !ok {
		b := make([]byte, dirReadBufSize)
		bufPtr = &b
	}
	defer bufPool.Put(bufPtr)
	readBuf := *bufPtr

	pipe, err := s.fs.getPipe(ctx)
	if err != nil {
		return nil, err
	}

	bytesRead, err := pipe.CallBinary(ctx, "ReadDir", &req, readBuf)
	if err != nil {
		return nil, err
	}
	if bytesRead == 0 {
		return nil, os.ErrProcessDone
	}

	return s.decodeBatch(readBuf[:bytesRead], dst)
}

func (s *DirStream) nextBatch() (fswire.ReadDirEntries, error) {
	s.prefetchMu.Lock()
	resultCh := s.prefetch
	cancel := s.prefetchCancel
	s.prefetch = nil
	s.prefetchCancel = nil
	s.prefetchMu.Unlock()

	if resultCh == nil {
		dst := s.spareResp
		s.spareResp = nil
		return s.fetchBatch(s.fs.Ctx, dst)
	}
	defer cancel()
	result := <-resultCh
	return result.entries, result.err
}

func (s *DirStream) startPrefetch() {
	s.prefetchMu.Lock()
	defer s.prefetchMu.Unlock()
	if s.closed.Load() != 0 || s.maxedOut.Load() != 0 || s.prefetch != nil {
		return
	}

	dst := s.spareResp
	s.spareResp = nil
	ctx, cancel := context.WithCancel(s.fs.Ctx)
	resultCh := make(chan dirBatchResult, 1)
	s.prefetch = resultCh
	s.prefetchCancel = cancel
	s.prefetchWG.Go(func() {
		entries, err := s.fetchBatch(ctx, dst)
		resultCh <- dirBatchResult{entries: entries, err: err}
		close(resultCh)
	})
}

func (s *DirStream) stopPrefetch() {
	s.prefetchMu.Lock()
	if s.prefetchCancel != nil {
		s.prefetchCancel()
	}
	s.prefetch = nil
	s.prefetchCancel = nil
	s.prefetchMu.Unlock()
	s.prefetchWG.Wait()
}

func joinDirEntry(dir, name string) string {
	if name == "" || name == "." || name == ".." || strings.ContainsRune(name, '/') {
		return filepath.Join(dir, name)
	}
	if dir == "" || dir == "." {
		return name
	}
	if dir == "/" {
		return "/" + name
	}
	return dir + "/" + name
}

func (s *DirStream) encodeFileInfo(v *fswire.AgentFileInfo) ([]byte, error) {
	if s.cborEnc == nil {
		s.cborEnc = cbor.NewEncoder(&s.encBuf)
	}
	s.encBuf.Reset()
	if err := s.cborEnc.Encode(v); err != nil {
		return nil, err
	}
	return s.encBuf.Bytes(), nil
}

func (s *DirStream) Next() (fuse.DirEntry, syscall.Errno) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed.Load() != 0 {
		log.Debug("next called on closed stream",
			"path", s.path)

		return fuse.DirEntry{}, syscall.EBADF
	}

	if s.maxedOut.Load() != 0 {
		log.Debug("next called on maxed out stream",

			"entriesReturned", s.totalReturned.Load(), "path", s.path)

		return fuse.DirEntry{}, syscall.EBADF
	}

	curIdxVal := s.curIdx.Load()

	if int(curIdxVal) >= len(s.lastResp) {
		log.Error(errDirStreamIndex, "directory stream index is out of bounds", "lastRespLen", len(s.lastResp), "curIdx", curIdxVal, "path", s.path)

		return fuse.DirEntry{}, syscall.EBADF
	}

	curr := &s.lastResp[curIdxVal]
	modeBits := fuseMode(curr.Mode, curr.IsDir) & syscall.S_IFMT

	if !s.cleanPathInit {
		if s.path != "" {
			s.cleanPath = filepath.Clean(s.path)
		}
		s.cleanPathInit = true
	}
	fullPath := joinDirEntry(s.cleanPath, curr.Name)
	pathKey := vfs.Key(fullPath)
	attrKey := attrPrefix + pathKey
	xattrKey := xattrPrefix + pathKey

	currAttr := fswire.AgentFileInfo{
		Name:    curr.Name,
		Size:    curr.Size,
		Mode:    curr.Mode,
		ModTime: curr.ModTime,
		IsDir:   curr.IsDir,
	}

	if attrBytes, err := s.encodeFileInfo(&currAttr); err == nil {
		if !currAttr.IsDir {
			s.fs.FileCount.Add(1)
		} else {
			s.fs.FolderCount.Add(1)
		}
		s.mcItem.Key = attrKey
		s.mcItem.Value = attrBytes
		s.mcItem.Expiration = 0
		if mcErr := s.fs.Memcache.Set(&s.mcItem); mcErr != nil {
			log.Debug("memcache set attr failed",

				"error", mcErr.Error(), "path", fullPath)

		}
	} else {
		log.Debug("encode attr failed",

			"error", err.Error(), "path", fullPath)

	}

	currXAttr := fswire.AgentFileInfo{
		CreationTime:   curr.CreationTime,
		LastAccessTime: curr.LastAccessTime,
		LastWriteTime:  curr.LastWriteTime,
		FileAttributes: curr.FileAttributes,
	}

	if xattrBytes, err := s.encodeFileInfo(&currXAttr); err == nil {
		s.mcItem.Key = xattrKey
		s.mcItem.Value = xattrBytes
		s.mcItem.Expiration = 0
		if mcErr := s.fs.Memcache.Set(&s.mcItem); mcErr != nil {
			log.Debug("memcache set xattr failed",

				"error", mcErr.Error(), "path", fullPath)

		}
	} else {
		log.Debug("encode xattr failed",

			"error", err.Error(), "path", fullPath)

	}

	s.curIdx.Add(1)
	s.totalReturned.Add(1)

	return fuse.DirEntry{
		Name: curr.Name,
		Mode: modeBits,
	}, 0
}

func (s *DirStream) Close() {
	if s.closed.Swap(1) != 0 {
		log.Debug("close called on already closed stream",

			"handleId", s.handleID, "path", s.path)

		return
	}
	s.stopPrefetch()
	log.Debug("closing DirStream",

		"totalEntriesReturned", s.totalReturned.Load(), "handleId", s.handleID, "path", s.path)

	ctxN, cancelN := context.WithTimeout(context.Background(), 1*time.Minute)
	defer cancelN()

	closeReq := fswire.CloseReq{HandleID: s.handleID}
	pipe, err := s.fs.getPipe(s.fs.Ctx)
	if err != nil {
		_ = s.fs.sessionLost(err)
		return
	}

	_, err = pipe.CallData(ctxN, "Close", &closeReq)
	if err != nil && !errors.Is(err, os.ErrProcessDone) {
		log.Error(err,
			"failed to close the directory stream on the agent",

			"handleId", s.handleID, "path", s.path)

	} else {
		log.Debug("dirStream closed successfully",

			"totalEntriesReturned", s.totalReturned.Load(), "handleId", s.handleID, "path", s.path)

	}
}

type dirBatchResult struct {
	entries fswire.ReadDirEntries
	err     error
}

type DirStream struct {
	fs             *ARPCFS
	path           string
	cleanPath      string
	cleanPathInit  bool
	handleID       fswire.FileHandleID
	closed         atomic.Int32
	maxedOut       atomic.Int32
	mu             sync.Mutex
	lastResp       fswire.ReadDirEntries
	spareResp      fswire.ReadDirEntries
	curIdx         atomic.Uint64
	totalReturned  atomic.Uint64
	cborDec        cbor.DecMode
	cborEnc        *cbor.Encoder
	encBuf         bytes.Buffer
	mcItem         memcache.Item
	fetch          func(context.Context, fswire.ReadDirEntries) (fswire.ReadDirEntries, error)
	prefetchMu     sync.Mutex
	prefetchWG     sync.WaitGroup
	prefetch       <-chan dirBatchResult
	prefetchCancel context.CancelFunc
}
