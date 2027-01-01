//go:build unix

package pxar

import (
	"path/filepath"
	"syscall"
)

type filesystemCapabilities struct {
	supportsACLs           bool
	supportsPersistentACLs bool
	supportsXAttrs         bool
	supportsChown          bool
	prefersSequentialOps   bool
}

func getFilesystemCapabilities(path string) filesystemCapabilities {
	absPath, err := filepath.Abs(path)
	if err != nil {
		return filesystemCapabilities{}
	}

	var stat syscall.Statfs_t
	if err := syscall.Statfs(absPath, &stat); err != nil {
		return filesystemCapabilities{}
	}

	fsType := getFsType(&stat)

	fsCap := filesystemCapabilities{}

	switch fsType {
	case "ext2", "ext3", "ext4":
		fsCap.supportsACLs = true
		fsCap.supportsPersistentACLs = true
		fsCap.supportsXAttrs = true
		fsCap.supportsChown = true

	case "xfs", "btrfs", "zfs":
		fsCap.supportsACLs = true
		fsCap.supportsPersistentACLs = true
		fsCap.supportsXAttrs = true
		fsCap.supportsChown = true

	case "tmpfs":
		fsCap.supportsACLs = true
		fsCap.supportsPersistentACLs = false
		fsCap.supportsXAttrs = true
		fsCap.supportsChown = true

	case "vfat", "exfat", "msdos":
		fsCap.supportsACLs = false
		fsCap.supportsPersistentACLs = false
		fsCap.supportsXAttrs = false
		fsCap.supportsChown = false

	case "ntfs", "fuseblk":
		fsCap.supportsACLs = false
		fsCap.supportsPersistentACLs = false
		fsCap.supportsXAttrs = true
		fsCap.supportsChown = false

	case "nfs", "nfs4":
		fsCap.supportsACLs = true
		fsCap.supportsPersistentACLs = true
		fsCap.supportsXAttrs = false
		fsCap.supportsChown = true

	case "cifs", "smb", "smbfs":
		fsCap.supportsACLs = false
		fsCap.supportsPersistentACLs = false
		fsCap.supportsXAttrs = false
		fsCap.supportsChown = false

	default:
		fsCap.supportsACLs = false
		fsCap.supportsPersistentACLs = false
		fsCap.supportsXAttrs = false
		fsCap.supportsChown = true
		fsCap.prefersSequentialOps = true
	}

	return fsCap
}

func getFsType(stat *syscall.Statfs_t) string {
	return getFsTypeFromMagic(stat)
}
