//go:build linux

package arpcfs

import (
	"os"
	"syscall"
	"testing"
)

func TestFuseModeKeepsSpecialFileTypes(t *testing.T) {
	cases := []struct {
		name  string
		mode  os.FileMode
		isDir bool
		want  uint32
	}{
		{"regular", 0o644, false, syscall.S_IFREG | 0o644},
		{"dir", os.ModeDir | 0o755, true, syscall.S_IFDIR | 0o755},
		{"symlink", os.ModeSymlink | 0o777, false, syscall.S_IFLNK | 0o777},
		{"fifo", os.ModeNamedPipe | 0o622, false, syscall.S_IFIFO | 0o622},
		{"socket", os.ModeSocket | 0o755, false, syscall.S_IFSOCK | 0o755},
		{"chardev", os.ModeDevice | os.ModeCharDevice | 0o666, false, syscall.S_IFCHR | 0o666},
		{"blockdev", os.ModeDevice | 0o660, false, syscall.S_IFBLK | 0o660},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := fuseMode(uint32(tc.mode), tc.isDir); got != tc.want {
				t.Fatalf("fuseMode(%v) = %o, want %o", tc.mode, got, tc.want)
			}
		})
	}
}
