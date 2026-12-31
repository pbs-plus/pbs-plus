//go:build linux

package pbspublish

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"github.com/pbs-plus/pbs-plus/internal/proxmox"
)

const (
	defaultLocksDir            = "/run/proxmox-backup/locks"
	defaultActiveOperationsDir = "/run/proxmox-backup/active-operations"
	defaultOldLockingMarker    = "/run/proxmox-backup/old-locking"
	maxLockNameLength          = 255
	hashedLockEdgeLength       = 80
	procStatStartTimeField     = 19
)

type LockMode int

const (
	LockExclusive LockMode = iota
	LockShared
)

type lockTarget int

const (
	lockFileOnly lockTarget = iota
	lockAllowDir
)

var runtimeDirs = struct {
	sync.RWMutex
	locks            string
	activeOperations string
	oldLockingMarker string
}{
	locks:            defaultLocksDir,
	activeOperations: defaultActiveOperationsDir,
	oldLockingMarker: defaultOldLockingMarker,
}

func SetRuntimeDirs(locksDir, activeOperationsDir string) func() {
	runtimeDirs.Lock()
	previousLocks, previousActive := runtimeDirs.locks, runtimeDirs.activeOperations
	runtimeDirs.locks, runtimeDirs.activeOperations = locksDir, activeOperationsDir
	runtimeDirs.Unlock()
	return func() {
		runtimeDirs.Lock()
		runtimeDirs.locks, runtimeDirs.activeOperations = previousLocks, previousActive
		runtimeDirs.Unlock()
	}
}

func currentLocksDir() string {
	runtimeDirs.RLock()
	defer runtimeDirs.RUnlock()
	return runtimeDirs.locks
}

func currentActiveOperationsDir() string {
	runtimeDirs.RLock()
	defer runtimeDirs.RUnlock()
	return runtimeDirs.activeOperations
}

func currentOldLockingMarker() string {
	runtimeDirs.RLock()
	defer runtimeDirs.RUnlock()
	return runtimeDirs.oldLockingMarker
}

func UniqueSnapshotTime(groupDir string, now time.Time) int64 {
	backupTime := now.UTC().Unix()
	for {
		name := time.Unix(backupTime, 0).UTC().Format(time.RFC3339)
		if _, err := os.Stat(filepath.Join(groupDir, name)); err != nil {
			return backupTime
		}
		backupTime++
	}
}

func EnsureGroupOwner(groupDir, owner string, createdGroup bool) error {
	ownerPath := filepath.Join(groupDir, "owner")
	if !createdGroup {
		data, err := os.ReadFile(ownerPath)
		if err != nil {
			return fmt.Errorf("read backup group owner: %w", err)
		}
		if existing := strings.TrimSpace(string(data)); existing != owner {
			return fmt.Errorf("backup owner check failed (%s != %s)", owner, existing)
		}
		return nil
	}
	file, err := os.OpenFile(ownerPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return fmt.Errorf("create backup group owner: %w", err)
	}
	if err := proxmox.ChownBackupUser(ownerPath); err != nil {
		_ = file.Close()
		return fmt.Errorf("chown backup group owner: %w", err)
	}
	if _, err := fmt.Fprintln(file, owner); err != nil {
		_ = file.Close()
		return fmt.Errorf("write backup group owner: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close backup group owner: %w", err)
	}
	return nil
}

type heldFileLock struct {
	file *os.File
}

func (l *heldFileLock) Close() error {
	if l.file == nil {
		return nil
	}
	err := unix.Flock(int(l.file.Fd()), unix.LOCK_UN)
	err = errors.Join(err, l.file.Close())
	l.file = nil
	return err
}

func AcquireBackupLock(storeName, namespace, relativePath, datastorePath string, mode LockMode) (io.Closer, error) {
	if _, err := os.Stat(currentOldLockingMarker()); err == nil {
		return flockPath(datastorePath, mode, lockAllowDir)
	}
	path := backupLockPath(storeName, namespace, relativePath)
	if err := ensureLockDir(filepath.Dir(path)); err != nil {
		return nil, err
	}
	return flockPath(path, mode, lockAllowDir)
}

func ensureLockDir(path string) error {
	locksDir := currentLocksDir()
	rel, err := filepath.Rel(locksDir, path)
	if err != nil {
		return fmt.Errorf("resolve lock directory %q: %w", path, err)
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("lock directory %q is outside %q", path, locksDir)
	}
	if err := os.MkdirAll(path, 0o755); err != nil {
		return err
	}
	for dir := path; ; dir = filepath.Dir(dir) {
		if err := proxmox.ChownBackupUser(dir); err != nil {
			return fmt.Errorf("chown lock directory %q: %w", dir, err)
		}
		if dir == locksDir {
			return nil
		}
	}
}

func flockPath(path string, mode LockMode, target lockTarget) (*heldFileLock, error) {
	flags := os.O_RDWR | os.O_CREATE
	if target == lockAllowDir {
		if info, err := os.Stat(path); err == nil && info.IsDir() {
			flags = os.O_RDONLY
		}
	}
	file, err := os.OpenFile(path, flags, 0o660) //nolint:gosec
	if err != nil {
		return nil, err
	}
	if flags&os.O_CREATE != 0 {
		_ = file.Chmod(0o660)
		if err := proxmox.ChownBackupUser(path); err != nil {
			_ = file.Close()
			return nil, err
		}
	}
	operation := unix.LOCK_EX | unix.LOCK_NB
	if mode == LockShared {
		operation = unix.LOCK_SH | unix.LOCK_NB
	}
	if err := unix.Flock(int(file.Fd()), operation); err != nil {
		_ = file.Close()
		return nil, err
	}
	fileInfo, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	pathInfo, err := os.Stat(path)
	if err != nil || !os.SameFile(fileInfo, pathInfo) {
		_ = file.Close()
		return nil, errors.New("lock file changed while acquiring it")
	}
	return &heldFileLock{file: file}, nil
}

func backupLockPath(storeName, namespace, relativePath string) string {
	dir := filepath.Join(currentLocksDir(), storeName)
	if namespace != "" {
		dir = filepath.Join(dir, strings.ReplaceAll(namespace, "/", ":"))
	}
	escaped := escapeSystemdPath(relativePath)
	if len(escaped) < maxLockNameLength {
		return filepath.Join(dir, escaped)
	}
	sum := sha256.Sum256([]byte(relativePath))
	return filepath.Join(
		dir,
		"hashed",
		escaped[:hashedLockEdgeLength]+"..."+escaped[len(escaped)-hashedLockEdgeLength:]+"-"+hex.EncodeToString(sum[:]),
	)
}

func escapeSystemdPath(path string) string {
	var builder strings.Builder
	for _, char := range []byte(path) {
		switch {
		case char == '/':
			builder.WriteByte('-')
		case char >= 'a' && char <= 'z', char >= 'A' && char <= 'Z', char >= '0' && char <= '9', char == '_', char == '.':
			builder.WriteByte(char)
		default:
			fmt.Fprintf(&builder, `\x%02x`, char)
		}
	}
	return builder.String()
}

var chunkLocks = struct {
	sync.Mutex
	refs map[string]*chunkLock
}{refs: make(map[string]*chunkLock)}

type chunkLock struct {
	file *os.File
	refs int
}

func AcquireChunkLock(storeRoot string) (func() error, error) {
	root, err := filepath.EvalSymlinks(storeRoot)
	if err != nil {
		return nil, err
	}
	chunkLocks.Lock()
	defer chunkLocks.Unlock()
	if held := chunkLocks.refs[root]; held != nil {
		held.refs++
		return func() error { return releaseChunkLock(root) }, nil
	}
	file, err := os.OpenFile(filepath.Join(root, ".lock"), os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	lock := unix.Flock_t{Type: unix.F_RDLCK, Whence: io.SeekStart}
	if err := unix.FcntlFlock(file.Fd(), unix.F_SETLK, &lock); err != nil {
		_ = file.Close()
		return nil, err
	}
	chunkLocks.refs[root] = &chunkLock{file: file, refs: 1}
	return func() error { return releaseChunkLock(root) }, nil
}

func releaseChunkLock(root string) error {
	chunkLocks.Lock()
	defer chunkLocks.Unlock()
	held := chunkLocks.refs[root]
	if held == nil {
		return nil
	}
	held.refs--
	if held.refs > 0 {
		return nil
	}
	delete(chunkLocks.refs, root)
	lock := unix.Flock_t{Type: unix.F_UNLCK, Whence: io.SeekStart}
	err := unix.FcntlFlock(held.file.Fd(), unix.F_SETLKW, &lock)
	return errors.Join(err, held.file.Close())
}

type ActiveOperationStats struct {
	Read  int64 `json:"read"`
	Write int64 `json:"write"`
}

type TaskOperations struct {
	PID              uint32               `json:"pid"`
	StartTime        uint64               `json:"starttime"`
	ActiveOperations ActiveOperationStats `json:"active_operations"`
}

func BeginActiveWrite(storeName string) (func() error, error) {
	if err := updateActiveWrites(storeName, 1); err != nil {
		return nil, err
	}
	var once sync.Once
	var releaseErr error
	return func() error {
		once.Do(func() { releaseErr = updateActiveWrites(storeName, -1) })
		return releaseErr
	}, nil
}

func updateActiveWrites(storeName string, delta int64) error {
	activeDir := currentActiveOperationsDir()
	if err := os.MkdirAll(activeDir, 0o755); err != nil {
		return err
	}
	lock, err := flockPath(filepath.Join(activeDir, storeName+".lock"), LockExclusive, lockFileOnly)
	if err != nil {
		return err
	}
	defer func() { _ = lock.Close() }()

	path := filepath.Join(activeDir, storeName)
	var entries []TaskOperations
	if data, err := os.ReadFile(path); err == nil {
		if err := json.Unmarshal(data, &entries); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	pid := uint32(os.Getpid())
	startTime, err := processStartTime(pid)
	if err != nil {
		return err
	}
	found := false
	alive := entries[:0]
	for _, entry := range entries {
		actual, err := processStartTime(entry.PID)
		if err != nil || actual != entry.StartTime {
			continue
		}
		if entry.PID == pid {
			entry.ActiveOperations.Write += delta
			if entry.ActiveOperations.Write < 0 {
				return errors.New("active datastore write count underflow")
			}
			found = true
		}
		alive = append(alive, entry)
	}
	if !found {
		if delta < 0 {
			return errors.New("active datastore write entry is missing")
		}
		alive = append(alive, TaskOperations{
			PID:              pid,
			StartTime:        startTime,
			ActiveOperations: ActiveOperationStats{Write: delta},
		})
	}
	data, err := json.Marshal(alive)
	if err != nil {
		return err
	}
	return ReplaceOwnedFile(path, data, 0o660)
}

func processStartTime(pid uint32) (uint64, error) {
	data, err := os.ReadFile(filepath.Join("/proc", strconv.FormatUint(uint64(pid), 10), "stat"))
	if err != nil {
		return 0, err
	}
	return parseProcessStartTime(data)
}

func parseProcessStartTime(data []byte) (uint64, error) {
	closeParen := strings.LastIndexByte(string(data), ')')
	if closeParen < 0 {
		return 0, errors.New("invalid process stat")
	}
	fields := strings.Fields(string(data[closeParen+1:]))
	if len(fields) <= procStatStartTimeField {
		return 0, errors.New("process stat has no start time")
	}
	return strconv.ParseUint(fields[procStatStartTimeField], 10, 64)
}

func ReplaceOwnedFile(path string, data []byte, mode os.FileMode) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".pbspublish-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chown(proxmox.BackupUID, proxmox.BackupGID); err != nil && os.Geteuid() == 0 {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

type SnapshotOptions struct {
	StoreName      string
	StoreRoot      string
	Namespace      string
	BackupType     string
	BackupID       string
	Owner          string
	Now            time.Time
	BeforeSnapshot func(*Publication) error
}

type Publication struct {
	SnapshotDir   string
	GroupDir      string
	BackupTime    int64
	createdGroup  bool
	committed     bool
	locks         []io.Closer
	releaseChunk  func() error
	releaseActive func() error
}

func BeginPublication(opts SnapshotOptions) (_ *Publication, err error) {
	p := &Publication{}
	defer func() {
		if err != nil {
			_ = p.Close()
		}
	}()

	p.releaseActive, err = BeginActiveWrite(opts.StoreName)
	if err != nil {
		return nil, fmt.Errorf("register active datastore write: %w", err)
	}

	p.GroupDir = filepath.Join(proxmox.NamespacePath(opts.StoreRoot, opts.Namespace), opts.BackupType, opts.BackupID)
	if err := proxmox.EnsureGroupPath(opts.StoreRoot, opts.Namespace, opts.BackupType, ""); err != nil {
		return nil, fmt.Errorf("ensure backup group parent: %w", err)
	}
	if err := os.Mkdir(p.GroupDir, 0o755); err == nil {
		p.createdGroup = true
		if err := proxmox.ChownBackupUser(p.GroupDir); err != nil {
			return nil, fmt.Errorf("chown backup group: %w", err)
		}
	} else if !os.IsExist(err) {
		return nil, fmt.Errorf("create backup group: %w", err)
	}

	groupLock, err := AcquireBackupLock(
		opts.StoreName,
		opts.Namespace,
		filepath.Join(opts.BackupType, opts.BackupID),
		p.GroupDir,
		LockExclusive,
	)
	if err != nil {
		return nil, fmt.Errorf("lock backup group: %w", err)
	}
	p.locks = append(p.locks, groupLock)
	if err := EnsureGroupOwner(p.GroupDir, opts.Owner, p.createdGroup); err != nil {
		return nil, err
	}

	if opts.BeforeSnapshot != nil {
		if err := opts.BeforeSnapshot(p); err != nil {
			return nil, err
		}
	}

	p.BackupTime = UniqueSnapshotTime(p.GroupDir, opts.Now)
	p.SnapshotDir = filepath.Join(p.GroupDir, time.Unix(p.BackupTime, 0).UTC().Format(time.RFC3339))
	if err := os.Mkdir(p.SnapshotDir, 0o755); err != nil {
		return nil, fmt.Errorf("create backup snapshot: %w", err)
	}
	if err := proxmox.ChownBackupUser(p.SnapshotDir); err != nil {
		return nil, fmt.Errorf("chown backup snapshot: %w", err)
	}
	snapshotLock, err := AcquireBackupLock(
		opts.StoreName,
		opts.Namespace,
		filepath.Join(opts.BackupType, opts.BackupID, filepath.Base(p.SnapshotDir)),
		p.SnapshotDir,
		LockExclusive,
	)
	if err != nil {
		return nil, fmt.Errorf("lock backup snapshot: %w", err)
	}
	p.locks = append(p.locks, snapshotLock)

	p.releaseChunk, err = AcquireChunkLock(opts.StoreRoot)
	if err != nil {
		return nil, fmt.Errorf("lock datastore against garbage collection: %w", err)
	}
	return p, nil
}

func (p *Publication) AddLock(lock io.Closer) {
	p.locks = append(p.locks, lock)
}

func (p *Publication) Commit() {
	p.committed = true
}

func (p *Publication) Close() error {
	var closeErr error
	if !p.committed && p.SnapshotDir != "" {
		if err := os.RemoveAll(p.SnapshotDir); err != nil && !os.IsNotExist(err) {
			closeErr = errors.Join(closeErr, err)
		}
	}
	if p.releaseChunk != nil {
		closeErr = errors.Join(closeErr, p.releaseChunk())
		p.releaseChunk = nil
	}
	if !p.committed && p.createdGroup && p.GroupDir != "" {
		_ = os.Remove(filepath.Join(p.GroupDir, "owner"))
		_ = os.Remove(p.GroupDir)
	}
	for _, lock := range slices.Backward(p.locks) {
		closeErr = errors.Join(closeErr, lock.Close())
	}
	p.locks = nil
	if p.releaseActive != nil {
		closeErr = errors.Join(closeErr, p.releaseActive())
		p.releaseActive = nil
	}
	return closeErr
}
