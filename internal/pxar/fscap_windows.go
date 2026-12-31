//go:build windows

package pxar

import (
	"path/filepath"

	"golang.org/x/sys/windows"
)

type filesystemCapabilities struct {
	supportsACLs           bool
	supportsPersistentACLs bool
	supportsXAttrs         bool
	prefersSequentialOps   bool
}

func getFilesystemCapabilities(path string) filesystemCapabilities {
	absPath, err := filepath.Abs(path)
	if err != nil {
		return filesystemCapabilities{}
	}

	rootPath := filepath.VolumeName(absPath) + string(filepath.Separator)

	caps := filesystemCapabilities{}

	rootPathPtr := windows.StringToUTF16Ptr(rootPath)
	var fsFlags uint32
	var fsName [windows.MAX_PATH + 1]uint16

	err = windows.GetVolumeInformation(
		rootPathPtr,
		nil, 0,
		nil,
		nil,
		&fsFlags,
		&fsName[0], uint32(len(fsName)),
	)

	if err == nil {
		fs := windows.UTF16ToString(fsName[:])

		caps.supportsACLs = (fsFlags & windows.FILE_PERSISTENT_ACLS) != 0
		caps.supportsPersistentACLs = caps.supportsACLs
		caps.supportsXAttrs = true

		switch fs {
		case "FAT", "FAT32", "exFAT":
			caps.supportsACLs = false
			caps.supportsPersistentACLs = false
			caps.prefersSequentialOps = true
		}
	}

	return caps
}
