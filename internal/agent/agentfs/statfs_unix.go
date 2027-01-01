//go:build unix && !linux

package agentfs

import "golang.org/x/sys/unix"

func getNameLenPlatform(statfs unix.Statfs_t) uint64 {
	// FreeBSD doesn't provide Namelen in statfs
	return 255
}

func statMode(st unix.Stat_t) uint32 {
	return uint32(st.Mode)
}

func statfsBavail(st unix.Statfs_t) uint64 {
	return uint64(st.Bavail)
}

func statfsFfree(st unix.Statfs_t) uint64 {
	return uint64(st.Ffree)
}
