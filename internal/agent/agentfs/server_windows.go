//go:build windows

package agentfs

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"unsafe"

	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"golang.org/x/sys/windows"
)

func (s *Server) abs(filename string) string {
	path := Join(s.snapshot.Path, filename)
	if strings.HasPrefix(path, `\\?\`) || strings.HasPrefix(path, `\??\`) {
		return path
	}

	if !filepath.IsAbs(path) {
		wd, err := os.Getwd()
		if err == nil {
			path = Join(wd, path)
		}
	}

	if len(path) >= 2 && path[1] == ':' {
		return `\\?\` + path
	}
	if strings.HasPrefix(path, `\\`) {
		return `\\?\UNC\` + path[2:]
	}
	return `\\?\` + path
}

func (s *Server) platformOpen(path string) (*FileHandle, error) {
	pathUTF16, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	raw, err := windows.CreateFile(pathUTF16, windows.GENERIC_READ, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(raw), path)
	var std fileStandardInfo
	if err := getFileStandardInfoByHandle(windows.Handle(f.Fd()), &std); err != nil {
		_ = f.Close()
		return nil, err
	}
	fh := NewFileHandle(f)
	fh.fileSize = std.EndOfFile
	fh.isDir = std.Directory != 0
	if fh.isDir {
		reader, err := NewDirReader(f, path)
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		fh.dirReader = reader
	}
	return fh, nil
}

func (s *Server) platformStat(path string) (fswire.AgentFileInfo, error) {
	h, err := openForAttrs(path)
	if err != nil {
		return fswire.AgentFileInfo{}, err
	}
	defer func() { _ = windows.CloseHandle(h) }()
	var nfo fileNetworkOpenInformation
	if err := ntQueryFileNetworkOpenInformation(h, &nfo); err != nil {
		return fswire.AgentFileInfo{}, err
	}
	bs := s.statFs.Bsize
	if bs == 0 {
		bs = 4096
	}
	alloc := max(nfo.AllocationSize, 0)
	return fswire.AgentFileInfo{
		Name: filepath.Base(filepath.Clean(path)),
		Size: nfo.EndOfFile,
		Mode: windowsFileModeFromHandle(h, nfo.FileAttributes),
		ModTime: filetimeToUnix(windows.Filetime{
			LowDateTime:  uint32(uint64(nfo.LastWriteTime) & 0xFFFFFFFF),
			HighDateTime: uint32(uint64(nfo.LastWriteTime) >> 32),
		}),
		IsDir:  (nfo.FileAttributes & windows.FILE_ATTRIBUTE_DIRECTORY) != 0,
		Blocks: uint64((alloc + int64(bs) - 1) / int64(bs)),
	}, nil
}

func (s *Server) platformXstat(path string, aclOnly bool) (fswire.AgentFileInfo, error) {
	h, err := openForAttrs(path)
	if err != nil {
		return fswire.AgentFileInfo{}, err
	}
	defer func() { _ = windows.CloseHandle(h) }()
	info := fswire.AgentFileInfo{}
	if !aclOnly {
		var nfo fileNetworkOpenInformation
		if err := ntQueryFileNetworkOpenInformation(h, &nfo); err == nil {
			info.CreationTime = filetimeToUnix(windows.Filetime{
				LowDateTime:  uint32(uint64(nfo.CreationTime) & 0xFFFFFFFF),
				HighDateTime: uint32(uint64(nfo.CreationTime) >> 32),
			})
			info.LastAccessTime = filetimeToUnix(windows.Filetime{
				LowDateTime:  uint32(uint64(nfo.LastAccessTime) & 0xFFFFFFFF),
				HighDateTime: uint32(uint64(nfo.LastAccessTime) >> 32),
			})
			info.LastWriteTime = filetimeToUnix(windows.Filetime{
				LowDateTime:  uint32(uint64(nfo.LastWriteTime) & 0xFFFFFFFF),
				HighDateTime: uint32(uint64(nfo.LastWriteTime) >> 32),
			})
			info.FileAttributes = parseFileAttributes(nfo.FileAttributes)
		}
	}
	o, g, a, err := GetWinACLsHandle(h)
	if err == nil {
		info.Owner = o
		info.Group = g
		info.WinACLs = a
	}
	return info, nil
}

func (s *Server) platformMmap(fh *FileHandle, off int64, length int) ([]byte, func(), bool) {
	aligned, diff, size := s.alignForMmap(off, length)

	h, err := windows.CreateFileMapping(windows.Handle(fh.file.Fd()), nil, windows.PAGE_READONLY, 0, 0, nil)
	if err != nil {
		return nil, nil, false
	}
	defer func() {
		if err := windows.CloseHandle(h); err != nil {
			log.Error(err, "agentfs: closing file mapping handle failed")
		}
	}()

	addr, err := windows.MapViewOfFile(h, windows.FILE_MAP_READ,
		uint32(uint64(aligned)>>32), uint32(uint64(aligned)), uintptr(size))
	if err != nil {
		return nil, nil, false
	}

	data := unsafe.Slice((*byte)(unsafe.Pointer(addr)), size) //nolint:gosec,govet
	return data[diff : diff+length], func() {
		if err := windows.UnmapViewOfFile(addr); err != nil {
			log.Error(err, "agentfs: unmapping file view failed")
		}
	}, true
}

func (s *Server) platformLseek(fh *FileHandle, off int64, whence int) (int64, error) {
	var std fileStandardInfo
	if err := getFileStandardInfoByHandle(windows.Handle(fh.file.Fd()), &std); err != nil {
		return 0, err
	}
	fSize := std.EndOfFile
	var next int64
	switch whence {
	case io.SeekStart:
		next = off
	case io.SeekCurrent:
		next = fh.logicalOffset + off
	case io.SeekEnd:
		next = fSize + off
	case SeekData, SeekHole:
		return sparseSeekAllocatedRanges(windows.Handle(fh.file.Fd()), off, whence, fSize)
	default:
		return 0, os.ErrInvalid
	}
	if next < 0 || next > fSize {
		return 0, os.ErrInvalid
	}
	return next, nil
}

func (s *Server) platformCloseResources(*FileHandle) {}

func (s *Server) initializeStatFS() error {
	if s.snapshot.SourcePath == "" {
		return nil
	}
	drive := s.snapshot.SourcePath[:1]
	stat, err := getStatFS(drive)
	if err == nil {
		s.statFs = stat
	}
	return err
}
