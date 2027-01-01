//go:build unix && !freebsd

package agentfs

import (
	"errors"

	"golang.org/x/sys/unix"
)

func isNoAttr(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, unix.ENODATA) || errors.Is(err, unix.EOPNOTSUPP)
}
