//go:build linux

package vfs

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func fakeProc(t *testing.T, root string, pid, ppid int, comm string, args ...string) {
	t.Helper()
	dir := filepath.Join(root, strconv.Itoa(pid))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{
		"cmdline": strings.Join(args, "\x00") + "\x00",
		"stat":    strconv.Itoa(pid) + " (" + comm + ") S " + strconv.Itoa(ppid) + " 0 0",
		"comm":    comm + "\n",
	}
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestIsOrphanedMemcached(t *testing.T) {
	root := t.TempDir()
	prefix := "/var/run/pbs_plus_memcached/"
	fakeProc(t, root, 100, 1, "systemd", "/sbin/init")
	fakeProc(t, root, 200, 1, "pbs-plus", "/usr/bin/pbs-plus")
	fakeProc(t, root, 300, 1, "memcached", "memcached", "-s", prefix+"JOB-1.sock", "-p", "0")
	fakeProc(t, root, 301, 200, "memcached", "memcached", "-s", prefix+"JOB-2.sock", "-p", "0")
	fakeProc(t, root, 302, 1, "memcached", "/usr/bin/memcached", "-m", "64", "-p", "11211")
	fakeProc(t, root, 303, 999, "memcached", "memcached", "-s", prefix+"JOB-3.sock")

	cases := map[int]bool{300: true, 301: false, 302: false, 303: true}
	for pid, want := range cases {
		if got := isOrphanedMemcached(root, pid, prefix); got != want {
			t.Errorf("pid %d: orphaned = %v, want %v", pid, got, want)
		}
	}
}
