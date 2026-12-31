//go:build linux

package agentfs

import "golang.org/x/sys/unix"

func getNameLenPlatform(statfs unix.Statfs_t) uint64 {
	return uint64(statfs.Namelen)
}

func statMode(st unix.Stat_t) uint32 {
	return st.Mode
}

func statfsBavail(st unix.Statfs_t) uint64 {
	return st.Bavail
}

func statfsFfree(st unix.Statfs_t) uint64 {
	return st.Ffree
}
