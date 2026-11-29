package allowedroots

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestParse(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	nested := filepath.Join(base, "nested")
	if err := os.Mkdir(nested, 0o755); err != nil {
		t.Fatal(err)
	}
	roots, err := Parse("  " + base + " ,\n" + nested + "\n")
	if err != nil || len(roots) != 2 || roots[0] != base || roots[1] != nested {
		t.Fatalf("Parse() = %q, %v", roots, err)
	}
	if roots, err := Parse("   "); err != nil || len(roots) != 0 {
		t.Fatalf("Parse(blank) = %q, %v", roots, err)
	}
	if _, err := Parse("relative/path"); err == nil || !strings.Contains(err.Error(), "absolute") {
		t.Fatalf("Parse(relative) err = %v", err)
	}
	if _, err := Parse(filepath.Join(base, "missing")); err == nil {
		t.Fatal("Parse(missing) succeeded")
	}
}

func TestCheckDefaultIsUnrestricted(t *testing.T) {
	Activate(nil)
	if Configured() || Check("/definitely/not/allowed") != nil {
		t.Fatal("default must be unrestricted")
	}
	Activate([]string{})
	if !Configured() || Check(t.TempDir()) == nil || !errors.Is(Check("/"), ErrOutsideRoots) {
		t.Fatal("empty roots must deny everything")
	}
	t.Cleanup(func() { Activate(nil) })
}

func TestCheckRespectsRootsAndSymlinks(t *testing.T) {
	base := t.TempDir()
	allowed := filepath.Join(base, "allowed")
	outside := filepath.Join(base, "outside")
	for _, dir := range []string{allowed, outside, filepath.Join(allowed, "sub")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(outside, "secret"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	roots, err := Parse(allowed)
	if err != nil {
		t.Fatal(err)
	}
	Activate(roots)
	t.Cleanup(func() { Activate(nil) })

	if err := Check(filepath.Join(allowed, "sub", "file.txt")); err != nil {
		t.Fatalf("missing file inside root rejected: %v", err)
	}
	if err := Check(allowed); err != nil {
		t.Fatalf("root itself rejected: %v", err)
	}
	if err := Check(allowed + "-sibling/file"); err == nil {
		t.Fatal("prefix sibling accepted")
	}
	if err := Check(filepath.Join(outside, "secret")); err == nil {
		t.Fatal("outside path accepted")
	}
	if err := Check(filepath.Join(allowed, "sub", "..", "..", "outside", "secret")); err == nil {
		t.Fatal("dot-dot escape accepted")
	}

	escape := filepath.Join(allowed, "escape")
	if runtime.GOOS == "windows" {
		if err := copyFile(filepath.Join(outside, "secret"), escape); err != nil {
			t.Skip("symlinks unavailable:", err)
		}
	} else if err := os.Symlink(outside, escape); err != nil {
		t.Fatal(err)
	}
	if err := Check(filepath.Join(escape, "secret")); err == nil {
		t.Fatal("symlink escape accepted")
	}
	if err := Check(filepath.Join(escape, "missing", "deep")); err == nil {
		t.Fatal("symlink escape with missing leaf accepted")
	}

	pointingIn := filepath.Join(outside, "pointing-in")
	if err := os.Symlink(allowed, pointingIn); err == nil {
		if err := Check(filepath.Join(pointingIn, "sub")); err != nil {
			t.Fatalf("symlink into the root rejected: %v", err)
		}
	}
}

func TestTrimExtendedPrefix(t *testing.T) {
	for in, want := range map[string]string{
		`\\?\C:\data\file.txt`: `C:\data\file.txt`,
		`\??\C:\data`:          `C:\data`,
		`\\?\UNC\nas\share`:    `\\nas\share`,
		`/plain/path`:          `/plain/path`,
	} {
		if got := trimExtendedPrefix(in); got != want {
			t.Errorf("trimExtendedPrefix(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestWindowsExtendedPathsResolveInsideRoots(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("windows extended-length paths")
	}
	base := t.TempDir()
	root := filepath.Join(base, "allowed")
	if err := os.Mkdir(root, 0o755); err != nil {
		t.Fatal(err)
	}
	Activate([]string{root})
	t.Cleanup(func() { Activate(nil) })
	if err := Check(`\\?\` + filepath.Join(root, "file.txt")); err != nil {
		t.Fatalf("extended-length path inside the root denied: %v", err)
	}
	if err := Check(`\\?\` + filepath.Join(base, "outside.txt")); err == nil {
		t.Fatal("extended-length path outside the root allowed")
	}
}

func TestLoadAndRefreshFromConfig(t *testing.T) {
	base := t.TempDir()
	t.Cleanup(func() { Activate(nil) })
	value := ""
	set := false
	var readErr error
	restore := SetConfigSource(func() (string, bool, error) { return value, set, readErr })
	defer restore()

	if err := Load(); err != nil || Configured() {
		t.Fatalf("Load(unset) err = %v, configured = %v", err, Configured())
	}
	value, set = "relative/path", true
	if err := Load(); err == nil || !Configured() || Check(base) == nil {
		t.Fatalf("Load(invalid) err = %v, configured = %v; want deny-all", err, Configured())
	}
	value, set = base, true
	if err := Refresh(); err != nil || Check(filepath.Join(base, "missing-file")) != nil {
		t.Fatalf("Refresh(valid) err = %v, check = %v", err, Check(base))
	}
	value = "another/relative"
	if err := Refresh(); err == nil || Check(base) != nil {
		t.Fatalf("Refresh(invalid) must keep the previous restriction: err = %v", err)
	}
	readErr = errors.New("registry locked")
	if err := Refresh(); err == nil || !Configured() {
		t.Fatalf("Refresh(read error) err = %v, configured = %v", err, Configured())
	}
	readErr, value, set = nil, "", false
	if err := Refresh(); err != nil || Configured() {
		t.Fatalf("Refresh(unset) err = %v, configured = %v", err, Configured())
	}
}

func copyFile(src, dst string) error {
	data, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	return os.WriteFile(dst, data, 0o600)
}
