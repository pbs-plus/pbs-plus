//go:build linux

package vfs

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

// MountLock holds an advisory kernel flock on a per-mount lock file so a
// freshly started daemon never tears down active FUSE mounts owned by a
// draining predecessor process.
type MountLock struct {
	path string
	file *os.File
	once sync.Once
}

func mountLockPath(lockDir, name string) (string, error) {
	clean := filepath.Base(name)
	if clean == "" || clean == "." || clean == ".." {
		return "", fmt.Errorf("invalid mount lock name %q", name)
	}
	return filepath.Join(lockDir, clean+".lock"), nil
}

// AcquireMountLock acquires an exclusive non-blocking flock for name in lockDir.
func AcquireMountLock(lockDir, name string) (*MountLock, error) {
	if lockDir == "" {
		return nil, errors.New("mount lock directory is required")
	}
	lockPath, err := mountLockPath(lockDir, name)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(lockDir, 0o700); err != nil {
		return nil, fmt.Errorf("create mount lock dir: %w", err)
	}

	for range 3 {
		f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			return nil, fmt.Errorf("open mount lock %s: %w", lockPath, err)
		}
		if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			_ = f.Close()
			if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
				return nil, fmt.Errorf("mount %q is already locked by another process: %w", name, err)
			}
			return nil, fmt.Errorf("lock mount %s: %w", lockPath, err)
		}

		fdInfo, statErr := f.Stat()
		pathInfo, pathErr := os.Stat(lockPath)
		if statErr == nil && pathErr == nil && os.SameFile(fdInfo, pathInfo) {
			return &MountLock{path: lockPath, file: f}, nil
		}
		// Unlinked concurrently between open and flock; retry cleanly.
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}

	return nil, fmt.Errorf("acquire mount lock %s: lock file replaced concurrently", lockPath)
}

// Release removes the lock file and unlocks/closes the file descriptor.
func (l *MountLock) Release() error {
	if l == nil {
		return nil
	}
	var releaseErr error
	l.once.Do(func() {
		if l.file != nil {
			if fdInfo, err := l.file.Stat(); err == nil {
				if pathInfo, perr := os.Stat(l.path); perr == nil && os.SameFile(fdInfo, pathInfo) {
					if rerr := os.Remove(l.path); rerr != nil && !os.IsNotExist(rerr) {
						releaseErr = errors.Join(releaseErr, fmt.Errorf("remove mount lock %s: %w", l.path, rerr))
					}
				}
			}
			if err := syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN); err != nil {
				releaseErr = errors.Join(releaseErr, fmt.Errorf("unlock mount %s: %w", l.path, err))
			}
			if err := l.file.Close(); err != nil {
				releaseErr = errors.Join(releaseErr, fmt.Errorf("close mount lock %s: %w", l.path, err))
			}
			l.file = nil
		}
	})
	return releaseErr
}

// IsMountLocked reports whether another open file description currently holds
// an exclusive flock on name in lockDir.
func IsMountLocked(lockDir, name string) bool {
	if lockDir == "" {
		return false
	}
	lockPath, err := mountLockPath(lockDir, name)
	if err != nil {
		return false
	}
	f, err := os.OpenFile(lockPath, os.O_RDONLY, 0)
	if err != nil {
		return false
	}
	defer func() { _ = f.Close() }()

	err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if err != nil {
		return errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN)
	}
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	return false
}
