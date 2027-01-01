//go:build unix

package agentfs

import (
	"encoding/binary"
	"fmt"

	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"golang.org/x/sys/unix"
)

const (
	aclUndefinedTag = 0x00
	aclUserObj      = 0x01
	aclUser         = 0x02
	aclGroupObj     = 0x04
	aclGroup        = 0x08
	aclMask         = 0x10
	aclOther        = 0x20

	xattrNameACLAccess  = "system.posix_acl_access"
	xattrNameACLDefault = "system.posix_acl_default"

	aclEAVersion = 0x0002
)

func GetUnixACLs(path string, fd int) ([]fswire.PosixACL, error) {
	access, err := getACL(path, fd, xattrNameACLAccess, false)
	if err != nil && !isNoAttr(err) {
		return nil, err
	}

	defaultACL, err := getACL(path, fd, xattrNameACLDefault, true)
	if err != nil && !isNoAttr(err) {
		return nil, err
	}

	return append(access, defaultACL...), nil
}
func getACL(path string, fd int, attr string, isDefault bool) ([]fswire.PosixACL, error) {
	var size int
	var err error
	if fd > 0 {
		size, err = unix.Fgetxattr(fd, attr, nil)
	} else {
		size, err = unix.Lgetxattr(path, attr, nil)
	}

	if err != nil || size == 0 {
		return nil, err
	}

	buf := make([]byte, size)
	if fd > 0 {
		_, err = unix.Fgetxattr(fd, attr, buf)
	} else {
		_, err = unix.Lgetxattr(path, attr, buf)
	}
	if err != nil {
		return nil, err
	}

	return parseUnixACL(buf, isDefault)
}
func parseUnixACL(buf []byte, isDefault bool) ([]fswire.PosixACL, error) {
	if len(buf) < 4 {
		return nil, fmt.Errorf("ACL too short")
	}

	version := binary.LittleEndian.Uint32(buf[0:4])
	if version != aclEAVersion {
		return nil, fmt.Errorf("unsupported ACL version: %d", version)
	}

	buf = buf[4:]
	if len(buf)%8 != 0 {
		return nil, fmt.Errorf("malformed ACL entries")
	}

	count := len(buf) / 8
	result := make([]fswire.PosixACL, 0, count)

	for i := range count {
		off := i * 8
		tag := binary.LittleEndian.Uint16(buf[off : off+2])
		perms := binary.LittleEndian.Uint16(buf[off+2 : off+4])
		id := int32(binary.LittleEndian.Uint32(buf[off+4 : off+8]))

		var tagStr string
		switch tag {
		case aclUserObj:
			tagStr = "user_obj"
		case aclUser:
			tagStr = "user"
		case aclGroupObj:
			tagStr = "group_obj"
		case aclGroup:
			tagStr = "group"
		case aclMask:
			tagStr = "mask"
		case aclOther:
			tagStr = "other"
		default:
			continue
		}

		result = append(result, fswire.PosixACL{
			Tag:       tagStr,
			ID:        id,
			Perms:     uint8(perms),
			IsDefault: isDefault,
		})
	}

	return result, nil
}
