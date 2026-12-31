//go:build linux

package arpcfs

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/pxar"
)

func newRoot(fs *ARPCFS) fs.InodeEmbedder {
	rootNode := &Node{}
	rootNode.fs = fs
	rootNode.name = ""
	rootNode.parent = nil
	return rootNode
}

func MountFuse(mountpoint string, fsName string, afs *ARPCFS) (*fuse.Server, error) {
	server, err := fs.Mount(mountpoint, newRoot(afs), mountOptions(fsName))
	if err != nil {
		return nil, err
	}
	return server, nil
}

func mountOptions(fsName string) *fs.Options {
	timeout := 2 * time.Second
	return &fs.Options{
		Debug:              false,
		FsName:             fsName,
		Name:               "pbsagent",
		AllowOther:         true,
		DisableXAttrs:      false,
		DisableReadDirPlus: true,
		Options: []string{
			"ro",
			"allow_other",
			"noatime",
		},
		EntryTimeout: &timeout,
		AttrTimeout:  &timeout,
	}
}

type Node struct {
	fs.Inode
	fs     *ARPCFS
	name   string
	parent *Node
}

func (n *Node) getPath() string {
	path := n.Path(nil)
	if path == "" {
		return "/"
	}
	return "/" + path
}

var _ = (fs.NodeGetattrer)((*Node)(nil))
var _ = (fs.NodeListxattrer)((*Node)(nil))
var _ = (fs.NodeGetxattrer)((*Node)(nil))
var _ = (fs.NodeLookuper)((*Node)(nil))
var _ = (fs.NodeReaddirer)((*Node)(nil))
var _ = (fs.NodeReadlinker)((*Node)(nil))
var _ = (fs.NodeOpener)((*Node)(nil))
var _ = (fs.NodeStatfser)((*Node)(nil))
var _ = (fs.NodeAccesser)((*Node)(nil))
var _ = (fs.NodeReleaser)((*Node)(nil))
var _ = (fs.NodeStatxer)((*Node)(nil))

func (n *Node) Access(ctx context.Context, mask uint32) syscall.Errno {
	if mask&2 != 0 {
		return syscall.EROFS
	}

	return 0
}

func (n *Node) Release(ctx context.Context, f fs.FileHandle) syscall.Errno {
	if fh, ok := f.(fs.FileReleaser); ok {
		return fh.Release(ctx)
	}

	return 0
}

func (n *Node) Statx(ctx context.Context, f fs.FileHandle, flags uint32, mask uint32, out *fuse.StatxOut) syscall.Errno {
	var attrOut fuse.AttrOut
	errno := n.Getattr(ctx, f, &attrOut)
	if errno != 0 {
		return errno
	}

	// Use actual STATX mask values
	// These values come from Linux's statx flags in <linux/stat.h>
	const (
		statxType  = 0x00000001
		statxMode  = 0x00000002
		statxNlink = 0x00000004
		statxSize  = 0x00000200
		statxMtime = 0x00000020
	)

	out.Mask = statxType | statxMode | statxNlink | statxSize
	out.Mode = uint16(attrOut.Mode)
	out.Size = attrOut.Size
	out.Nlink = attrOut.Nlink

	if mask&statxMtime != 0 {
		out.Mask |= statxMtime
		out.Mtime.Sec = attrOut.Mtime
		out.Mtime.Nsec = attrOut.Mtimensec
	}

	return 0
}

// errnoFor keeps a dead transport from masquerading as a missing or unreadable
// entry. proxmox-backup-client skips an ENOENT as a vanished file and records
// the snapshot as successful, so transport loss must surface as EIO.
func errnoFor(err error, fallback syscall.Errno) syscall.Errno {
	if errors.Is(err, ErrSessionLost) {
		return syscall.EIO
	}
	return fallback
}

func fuseMode(agentMode uint32, isDir bool) uint32 {
	fm := os.FileMode(agentMode)
	var typ uint32
	switch {
	case isDir || fm.IsDir():
		typ = syscall.S_IFDIR
	case fm&os.ModeSymlink != 0:
		typ = syscall.S_IFLNK
	case fm&os.ModeNamedPipe != 0:
		typ = syscall.S_IFIFO
	case fm&os.ModeSocket != 0:
		typ = syscall.S_IFSOCK
	case fm&os.ModeCharDevice != 0:
		typ = syscall.S_IFCHR
	case fm&os.ModeDevice != 0:
		typ = syscall.S_IFBLK
	default:
		typ = syscall.S_IFREG
	}
	return agentMode&0o7777 | typ
}

func (n *Node) Getattr(ctx context.Context, fh fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	fi, err := n.fs.Attr(ctx, n.getPath(), false)
	if err != nil {
		n.fs.noteMissing(ctx, n.getPath(), err)
		return errnoFor(err, syscall.ESTALE)
	}

	mode := fuseMode(fi.Mode, fi.IsDir)

	out.Mode = mode
	out.Size = uint64(fi.Size)
	out.Blocks = fi.Blocks

	atime := time.Unix(fi.LastAccessTime, 0)
	mtime := time.Unix(fi.LastWriteTime, 0)
	ctime := time.Unix(fi.CreationTime, 0)
	out.SetTimes(&atime, &mtime, &ctime)

	return 0
}

func (n *Node) Getxattr(ctx context.Context, attr string, dest []byte) (uint32, syscall.Errno) {
	if n.fs.Backup.LegacyXattr {
		return n.legacyGetxattr(ctx, attr, dest)
	}

	fi, err := n.fs.Xattr(ctx, n.getPath(), attr)
	if err != nil {
		n.fs.noteMissing(ctx, n.getPath(), err)
		return 0, syscall.ENODATA
	}

	var data []byte
	switch attr {
	case pxar.XAttrCreationTime:
		data = []byte(strconv.FormatInt(fi.CreationTime, 10))
	case pxar.XAttrOwner:
		data = []byte(fi.Owner)
	case pxar.XAttrFileAttributes:
		d, err := cbor.Marshal(fi.FileAttributes)
		if err != nil {
			log.Error(err, "failed to encode file attributes", "path", n.getPath())
		}
		data = d
	case pxar.XAttrACLs:
		switch {
		case fi.PosixACLs != nil:
			d, err := cbor.Marshal(fi.PosixACLs)
			if err != nil {
				log.Error(err, "failed to encode POSIX ACLs", "path", n.getPath())
			}
			data = d
		case fi.WinACLs != nil:
			d, err := cbor.Marshal(fi.WinACLs)
			if err != nil {
				log.Error(err, "failed to encode Windows ACLs", "path", n.getPath())
			}
			data = d
		default:
			return 0, syscall.ENODATA
		}
	default:
		return 0, syscall.ENODATA
	}

	if data == nil {
		return 0, syscall.ENODATA
	}

	if dest == nil {
		return uint32(len(data)), 0
	}

	if len(dest) < len(data) {
		return uint32(len(data)), syscall.ERANGE
	}

	nCopied := copy(dest, data)
	return uint32(nCopied), 0
}

func (n *Node) Listxattr(ctx context.Context, dest []byte) (uint32, syscall.Errno) {
	if n.fs.Backup.LegacyXattr {
		return n.legacyListxattr(ctx, dest)
	}

	fi, err := n.fs.ListXattr(ctx, n.getPath())
	if err != nil {
		n.fs.noteMissing(ctx, n.getPath(), err)
		return 0, 0
	}

	attrs := []string{
		pxar.XAttrCreationTime,
		pxar.XAttrLastAccessTime,
		pxar.XAttrLastWriteTime,
		pxar.XAttrOwner,
		pxar.XAttrGroup,
		pxar.XAttrFileAttributes,
	}

	if fi.PosixACLs != nil || fi.WinACLs != nil {
		attrs = append(attrs, pxar.XAttrACLs)
	}

	var totalLen int
	for _, a := range attrs {
		totalLen += len(a) + 1
	}

	if dest == nil {
		return uint32(totalLen), 0
	}
	if len(dest) < totalLen {
		return uint32(totalLen), syscall.ERANGE
	}

	offset := 0
	for _, a := range attrs {
		offset += copy(dest[offset:], a)
		dest[offset] = 0
		offset++
	}

	return uint32(totalLen), 0
}

func (n *Node) legacyGetxattr(ctx context.Context, attr string, dest []byte) (uint32, syscall.Errno) {
	fi, err := n.fs.Xattr(ctx, n.getPath(), attr)
	if err != nil {
		n.fs.noteMissing(ctx, n.getPath(), err)
		return 0, syscall.ENODATA
	}

	if fi.FileAttributes == nil {
		fi.FileAttributes = make(map[string]bool, 0)
	}

	var data []byte
	switch attr {
	case pxar.XAttrCreationTime:
		data = strconv.AppendInt(data, fi.CreationTime, 10)
	case pxar.XAttrLastAccessTime:
		data = strconv.AppendInt(data, fi.LastAccessTime, 10)
	case pxar.XAttrLastWriteTime:
		data = strconv.AppendInt(data, fi.LastWriteTime, 10)
	case pxar.XAttrOwner:
		data = append(data, fi.Owner...)
	case pxar.XAttrGroup:
		data = append(data, fi.Group...)
	case pxar.XAttrFileAttributes:
		data, err = json.Marshal(fi.FileAttributes)
		if err != nil {
			return 0, syscall.ENODATA
		}
	case pxar.XAttrACLs:
		if fi.PosixACLs == nil {
			fi.PosixACLs = make([]fswire.PosixACL, 0)
		}

		data, err = json.Marshal(fi.PosixACLs)
		if err != nil {
			return 0, syscall.ENODATA
		}
	default:
		return 0, syscall.ENODATA
	}

	length := uint32(len(data))

	if dest == nil {
		return length, 0
	}

	if len(dest) < len(data) {
		return length, syscall.E2BIG
	}

	copy(dest, data)
	return length, 0
}

func (n *Node) legacyListxattr(ctx context.Context, dest []byte) (uint32, syscall.Errno) {
	fi, err := n.fs.ListXattr(ctx, n.getPath())
	if err != nil {
		n.fs.noteMissing(ctx, n.getPath(), err)
		return 0, 0
	}

	attrs := []string{
		pxar.XAttrCreationTime,
		pxar.XAttrLastAccessTime,
		pxar.XAttrLastWriteTime,
		pxar.XAttrOwner,
		pxar.XAttrGroup,
		pxar.XAttrFileAttributes,
	}

	if fi.PosixACLs == nil {
		fi.PosixACLs = make([]fswire.PosixACL, 0)
	}

	if fi.PosixACLs != nil || fi.WinACLs != nil {
		attrs = append(attrs, pxar.XAttrACLs)
	}

	var list []byte
	for _, attr := range attrs {
		list = append(list, attr...)
		list = append(list, 0)
	}

	length := uint32(len(list))

	if dest == nil {
		return length, 0
	}

	if len(dest) < len(list) {
		return length, syscall.E2BIG
	}

	copy(dest, list)
	return length, 0
}

func (n *Node) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	fullPath := path.Join(n.getPath(), name)

	fi, err := n.fs.Attr(ctx, fullPath, true)
	if err != nil {
		n.fs.noteMissing(ctx, fullPath, err)
		return nil, errnoFor(err, syscall.ENOENT)
	}

	childNode := &Node{
		fs:     n.fs,
		name:   name,
		parent: n,
	}

	mode := fuseMode(fi.Mode, fi.IsDir)

	stable := fs.StableAttr{Mode: mode}
	child := n.NewInode(ctx, childNode, stable)

	out.Mode = mode
	out.Size = uint64(fi.Size)
	mtime := time.Unix(0, fi.ModTime)
	out.SetTimes(nil, &mtime, nil)

	return child, 0
}

func (n *Node) Readlink(ctx context.Context) ([]byte, syscall.Errno) {
	target, ok, err := n.fs.zipReadlink(ctx, n.getPath())
	if !ok {
		return nil, syscall.ENOENT
	}
	if err != nil {
		n.fs.logOnce(n.getPath(), err, "Readlink")
		return nil, syscall.EIO
	}
	return target, 0
}

func (n *Node) Readdir(ctx context.Context) (fs.DirStream, syscall.Errno) {
	if n.fs.expandArchives {
		if zs, ok := n.fs.zipReaddir(ctx, n.getPath()); ok {
			return zs, 0
		}
	}
	entries, err := n.fs.ReadDir(ctx, n.getPath())
	if err != nil {
		n.fs.noteMissing(ctx, n.getPath(), err)
		n.fs.logOnce(n.getPath(), err, "Readdir")
		return nil, errnoFor(err, syscall.EIO)
	}

	return &entries, 0
}

func (n *Node) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	file, err := n.fs.OpenFile(ctx, n.getPath(), int(flags), 0)
	if err != nil {
		n.fs.noteMissing(ctx, n.getPath(), err)
		n.fs.logOnce(n.getPath(), err, "Open")
		return nil, 0, errnoFor(err, syscall.ESTALE)
	}
	if err := file.precheck(ctx); err != nil {
		p := n.getPath()
		if cerr := file.Close(context.WithoutCancel(ctx)); cerr != nil {
			log.Debug("FUSE Release failed", "error", cerr, "path", p)
		}
		if !skippableReadErr(err) {
			n.fs.logOnce(p, err, "Open")
			return nil, 0, syscall.EIO
		}
		n.fs.skipWarn(p, err, "skipped unreadable file")
		return nil, 0, syscall.EACCES
	}

	return newFileHandle(n.fs, file), 0, 0
}

func (n *Node) Statfs(ctx context.Context, out *fuse.StatfsOut) syscall.Errno {
	stat, err := n.fs.StatFS(ctx)
	if err != nil {
		return errnoFor(err, 0)
	}

	out.Blocks = stat.Blocks
	out.Bfree = stat.Bfree
	out.Bavail = stat.Bavail
	out.Files = stat.Files
	out.Ffree = stat.Ffree
	out.Bsize = uint32(stat.Bsize)
	out.NameLen = uint32(stat.NameLen)
	out.Frsize = uint32(stat.Bsize)

	return 0
}

type FileHandle struct {
	fs   *ARPCFS
	file *ARPCFile
	ra   readahead
	cut  atomic.Int64
	hw   atomic.Int64
}

func newFileHandle(fs *ARPCFS, file *ARPCFile) *FileHandle {
	fh := &FileHandle{fs: fs, file: file}
	if file.zs == nil {
		fh.ra.init(file)
	}
	return fh
}

func (fh *FileHandle) readFile(ctx context.Context, dest []byte, offset int64) (int, error) {
	if n, ok := fh.ra.read(dest, offset); ok {
		if n < len(dest) {
			return n, io.EOF
		}
		return n, nil
	}
	return fh.file.ReadAt(ctx, dest, offset)
}

func (fh *FileHandle) advance(end int64) {
	for {
		h := fh.hw.Load()
		if end <= h {
			return
		}
		if fh.hw.CompareAndSwap(h, end) {
			fh.fs.ForwardBytes.Add(end - h)
			return
		}
	}
}

func (fh *FileHandle) cutAt(end int64) {
	for {
		c := fh.cut.Load()
		if c != 0 && c-1 <= end {
			return
		}
		if fh.cut.CompareAndSwap(c, end+1) {
			return
		}
	}
}

var _ = (fs.FileReader)((*FileHandle)(nil))
var _ = (fs.FileReleaser)((*FileHandle)(nil))
var _ = (fs.FileLseeker)((*FileHandle)(nil))

func (fh *FileHandle) Read(ctx context.Context, dest []byte, offset int64) (fuse.ReadResult, syscall.Errno) {
	if c := fh.cut.Load(); c != 0 && offset >= c-1 {
		return fuse.ReadResultData(nil), 0
	}
	n, err := fh.readFile(ctx, dest, offset)
	if err != nil && !errors.Is(err, io.EOF) {
		if !skippableReadErr(err) {
			fh.fs.logOnce(fh.file.name, err, "Read")
			return nil, errnoFor(err, syscall.EIO)
		}
		end := offset + int64(n)
		fh.advance(end)
		fh.cutAt(end)
		fh.fs.skipWarn(fh.file.name, err, "unreadable file cut short, remainder zero-padded", "offset", end)
		return fuse.ReadResultData(dest[:n]), 0
	}
	fh.advance(offset + int64(n))
	return fuse.ReadResultData(dest[:n]), 0
}

func (fh *FileHandle) Lseek(ctx context.Context, off uint64, whence uint32) (uint64, syscall.Errno) {
	n, err := fh.file.Lseek(ctx, int64(off), int(whence))
	if err != nil && !errors.Is(err, io.EOF) {
		fh.fs.logOnce(fh.file.name, err, "Lseek")
		return off, errnoFor(err, 0)
	}

	return n, 0
}

func (fh *FileHandle) Release(ctx context.Context) syscall.Errno {
	fh.ra.close()
	if err := fh.file.Close(context.WithoutCancel(ctx)); err != nil {
		log.Debug("FUSE Release failed", "error", err, "path", fh.file.name, "backup", fh.file.backupID)
	}
	return 0
}
