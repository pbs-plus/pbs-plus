//go:build unix

package agentfs

import (
	"os"
	"path/filepath"
	"testing"
)

func TestGetUnixACLsWithoutDefaultACL(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	cases := map[string]struct {
		path    string
		fd      int
		regular bool
	}{
		"dir":        {path: dir, fd: -1},
		"file":       {path: file, fd: -1, regular: true},
		"file-by-fd": {fd: int(f.Fd()), regular: true},
	}
	for name, tc := range cases {
		acls, err := GetUnixACLs(tc.path, tc.fd)
		if err != nil {
			t.Fatalf("%s: GetUnixACLs: %v", name, err)
		}
		if !tc.regular {
			continue
		}
		for _, acl := range acls {
			if acl.IsDefault {
				t.Errorf("%s: unexpected default acl entry %+v", name, acl)
			}
		}
	}
}
