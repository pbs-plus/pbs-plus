// Package allowedroots restricts which host paths the agent may touch; no roots configured means unrestricted, the default.
package allowedroots

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"

	"github.com/pbs-plus/pbs-plus/internal/agent/registry"
)

// ConfigKey is the registry entry holding comma or newline separated absolute paths.
const ConfigKey = "AllowedRoots"

// ErrOutsideRoots reports a path outside every allowed root.
var ErrOutsideRoots = errors.New("path is outside the agent's allowed roots")

// active holds the resolved roots; nil means unrestricted, an empty slice denies everything.
var active atomic.Pointer[[]string]

// readConfig reads the registry entry; tests replace it to avoid touching a host registry.
var readConfig = func() (string, bool, error) {
	entry, err := registry.GetEntry(registry.CONFIG, ConfigKey, false)
	if err != nil {
		if strings.Contains(err.Error(), "not found") {
			return "", false, nil
		}
		return "", false, err
	}
	return entry.Value, true, nil
}

// SetConfigSource replaces the registry reader and returns a function restoring it.
func SetConfigSource(read func() (string, bool, error)) func() {
	previous := readConfig
	readConfig = read
	return func() { readConfig = previous }
}

// Load activates the restriction from the registry; an unset entry lifts it, an invalid one denies everything.
func Load() error {
	value, set, err := readConfig()
	if err != nil {
		return err
	}
	if !set {
		Activate(nil)
		return nil
	}
	roots, err := Parse(value)
	if err != nil {
		Activate([]string{})
		return err
	}
	Activate(roots)
	return nil
}

// Refresh reloads the registry and reports invalid configuration without lifting an existing restriction.
func Refresh() error {
	previous := active.Load()
	value, set, err := readConfig()
	if err != nil {
		return err
	}
	if !set {
		Activate(nil)
		return nil
	}
	roots, err := Parse(value)
	if err != nil {
		if previous == nil {
			Activate([]string{})
		}
		return err
	}
	Activate(roots)
	return nil
}

// Parse validates the configured list: every entry must be an existing absolute path; symlinks are resolved.
func Parse(value string) ([]string, error) {
	var roots []string
	for _, raw := range strings.FieldsFunc(value, func(r rune) bool { return r == ',' || r == '\n' }) {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if !filepath.IsAbs(raw) {
			return nil, fmt.Errorf("%s entry %q must be an absolute path", ConfigKey, raw)
		}
		resolved, err := filepath.EvalSymlinks(trimExtendedPrefix(raw))
		if err != nil {
			return nil, fmt.Errorf("%s entry %q: %w", ConfigKey, raw, err)
		}
		roots = append(roots, filepath.Clean(trimExtendedPrefix(resolved)))
	}
	return roots, nil
}

// trimExtendedPrefix drops the Windows extended-length markers so roots and checked paths compare alike.
func trimExtendedPrefix(path string) string {
	if after, ok := strings.CutPrefix(path, `\\?\UNC\`); ok {
		return `\\` + after
	}
	if strings.HasPrefix(path, `\\?\`) || strings.HasPrefix(path, `\??\`) {
		return path[4:]
	}
	return path
}

// Activate installs roots: nil lifts the restriction, an empty slice denies every path.
func Activate(roots []string) {
	if roots == nil {
		active.Store(nil)
		return
	}
	normalized := make([]string, 0, len(roots))
	for _, root := range roots {
		root = filepath.Clean(trimExtendedPrefix(root))
		if resolved, err := filepath.EvalSymlinks(root); err == nil {
			root = filepath.Clean(trimExtendedPrefix(resolved))
		}
		normalized = append(normalized, root)
	}
	active.Store(&normalized)
}

// Configured reports whether a restriction is active.
func Configured() bool {
	return active.Load() != nil
}

// Check returns an error wrapping ErrOutsideRoots when a restriction is active and path resolves outside every root.
func Check(path string) error {
	roots := active.Load()
	if roots == nil {
		return nil
	}
	resolved, err := Resolve(path)
	if err != nil {
		return fmt.Errorf("%w: %s", ErrOutsideRoots, path)
	}
	for _, root := range *roots {
		if within(root, resolved) {
			return nil
		}
	}
	return fmt.Errorf("%w: %s", ErrOutsideRoots, path)
}

// Resolve maps path onto its real location via the deepest existing ancestor, so a missing leaf inherits its directory's identity.
func Resolve(path string) (string, error) {
	abs, err := filepath.Abs(trimExtendedPrefix(path))
	if err != nil {
		return "", err
	}
	current, rest := abs, ""
	for {
		resolved, err := filepath.EvalSymlinks(current)
		if err == nil {
			if rest == "" {
				return resolved, nil
			}
			return filepath.Join(resolved, rest), nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return "", err
		}
		parent := filepath.Dir(current)
		if parent == current {
			return "", err
		}
		rest = filepath.Join(filepath.Base(current), rest)
		current = parent
	}
}

func within(root, path string) bool {
	sep := string(filepath.Separator)
	if runtime.GOOS == "windows" {
		root, path = strings.ToLower(root), strings.ToLower(path)
	}
	if strings.HasSuffix(root, sep) {
		return strings.HasPrefix(path, root)
	}
	return path == root || strings.HasPrefix(path, root+sep)
}
