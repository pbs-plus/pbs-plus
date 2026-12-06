//go:build linux

package web

import (
	"bytes"
	"embed"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/web/ui"
)

//go:embed all:views/pre
var preJsFS embed.FS

//go:embed views/vendor/codemirror
var vendorFS embed.FS

// vendoredAssets are served locally so the script editor keeps syntax
// highlighting on hosts without internet access.
var vendoredAssets = map[string]string{
	"views/vendor/codemirror/codemirror.min.js":       "pbs-plus-codemirror.js",
	"views/vendor/codemirror/codemirror.min.css":      "pbs-plus-codemirror.css",
	"views/vendor/codemirror/shell.min.js":            "pbs-plus-codemirror-shell.js",
	"views/vendor/codemirror/material-darker.min.css": "pbs-plus-codemirror-dark.css",
	"views/vendor/codemirror/LICENSE":                 "pbs-plus-codemirror.license.txt",
}

var backupDir = conf.StatePrefix + "/backups"

var legacyJSPaths = []string{
	"/usr/share/javascript/proxmox-backup/js/proxmox-backup-gui.js",
	"/usr/share/javascript/proxmox-widget-toolkit/proxmoxlib.js",
}

func compileJS(embedded *embed.FS) []byte {
	parts, err := sortedWalk(*embedded, ".")
	if err != nil {
		log.Error(err, "")
		return nil
	}
	return bytes.Join(parts, []byte("\n"))
}

func sortedWalk(embedded fs.FS, root string) ([][]byte, error) {
	var filePaths []string
	err := fs.WalkDir(embedded, root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			filePaths = append(filePaths, path)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(filePaths)
	var results [][]byte
	for _, p := range filePaths {
		data, err := fs.ReadFile(embedded, p)
		if err != nil {
			return nil, err
		}
		results = append(results, data)
	}
	return results, nil
}

func restoreLegacyFiles() error {
	var restoredAny bool

	for _, jsPath := range legacyJSPaths {
		backupPath := filepath.Join(backupDir, fmt.Sprintf("%s.original", filepath.Base(jsPath)))

		if _, err := os.Stat(backupPath); os.IsNotExist(err) {
			continue
		}

		if _, err := os.Stat(jsPath); os.IsNotExist(err) {
			continue
		}

		currentContent, err := os.ReadFile(jsPath)
		if err != nil {
			log.Error(err, fmt.Sprintf("Failed to read current file %s", jsPath))
			continue
		}

		backupContent, err := os.ReadFile(backupPath)
		if err != nil {
			log.Error(err, fmt.Sprintf("Failed to read backup file %s", backupPath))
			continue
		}

		if !bytes.Equal(currentContent, backupContent) {
			if err := restoreBackup(jsPath, backupPath); err != nil {
				log.Error(err, fmt.Sprintf("Failed to restore legacy file %s", jsPath))
				continue
			}
			log.Info(fmt.Sprintf("Restored legacy modified file %s to original state", jsPath))

			restoredAny = true
		}
	}

	if restoredAny {
		log.Info("legacy JavaScript modifications have been cleaned up")
	} else {
		log.Info("no legacy JavaScript modifications found to clean up")
	}

	return nil
}

func writeJSFiles(jsDir string) error {
	if err := os.MkdirAll(jsDir, 0755); err != nil {
		return fmt.Errorf("failed to create JS directory: %w", err)
	}

	preJS := compileJS(&preJsFS)
	if len(preJS) > 0 {
		preJSPath := filepath.Join(jsDir, "pbs-plus-pre.js")
		if err := os.WriteFile(preJSPath, preJS, 0644); err != nil {
			return fmt.Errorf("failed to write pre JS file: %w", err)
		}
		log.Info(fmt.Sprintf("Pre JS file written to %s", preJSPath))

	}

	for embedded, name := range vendoredAssets {
		data, err := vendorFS.ReadFile(embedded)
		if err != nil {
			return fmt.Errorf("failed to read vendored asset %s: %w", embedded, err)
		}
		if err := os.WriteFile(filepath.Join(jsDir, name), data, 0644); err != nil {
			return fmt.Errorf("failed to write vendored asset %s: %w", name, err)
		}
	}

	customJS := ui.Render()
	if len(customJS) > 0 {
		customJSPath := filepath.Join(jsDir, "pbs-plus-custom.js")
		if err := os.WriteFile(customJSPath, customJS, 0644); err != nil {
			return fmt.Errorf("failed to write custom JS file: %w", err)
		}
		log.Info(fmt.Sprintf("Custom JS file written to %s", customJSPath))

	}

	return nil
}

func modifyHBS(original []byte) []byte {
	content := string(original)

	mainScriptLine := `<script type="text/javascript" src="/js/proxmox-backup-gui.js"></script>`

	if !strings.Contains(content, mainScriptLine) {
		log.Error(fmt.Errorf("main script line not found in HBS template"), "")
		return original
	}

	if strings.Contains(content, "pbs-plus-pre.js") && strings.Contains(content, "pbs-plus-custom.js") {
		log.Info("hBS template already contains PBS-Plus modifications")
		return original
	}

	preScriptTag := `<script type="text/javascript" src="/js/pbs-plus-pre.js"></script>`
	customScriptTag := `<script type="text/javascript" src="/js/pbs-plus-custom.js"></script>`

	newScriptSection := fmt.Sprintf("%s\n%s\n%s", preScriptTag, mainScriptLine, customScriptTag)

	modifiedContent := strings.Replace(content, mainScriptLine, newScriptSection, 1)

	return []byte(modifiedContent)
}

func createOriginalBackup(targetPath string, force bool) (string, error) {
	backupPath := filepath.Join(backupDir, fmt.Sprintf("%s.original", filepath.Base(targetPath)))

	if !force {
		if _, err := os.Stat(backupPath); err == nil {
			return backupPath, nil
		}
	}

	content, err := os.ReadFile(targetPath)
	if err != nil {
		return "", fmt.Errorf("failed to read file for original backup: %w", err)
	}

	if err := os.WriteFile(backupPath, content, 0644); err != nil {
		return "", fmt.Errorf("failed to write original backup: %w", err)
	}

	return backupPath, nil
}

func atomicReplaceFile(targetPath string, newContent []byte) error {
	info, err := os.Stat(targetPath)
	if err != nil {
		return fmt.Errorf("failed to get file metadata: %w", err)
	}

	dir := filepath.Dir(targetPath)
	tmpFile, err := os.CreateTemp(dir, "tmp")
	if err != nil {
		return fmt.Errorf("failed to create temporary file: %w", err)
	}
	tempName := tmpFile.Name()

	if _, err := tmpFile.Write(newContent); err != nil {
		if err := tmpFile.Close(); err != nil {
			log.Error(err, "")
		}
		return fmt.Errorf("failed to write temporary file: %w", err)
	}

	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("failed to close temporary file: %w", err)
	}

	if err := os.Chmod(tempName, info.Mode()); err != nil {
		return fmt.Errorf("failed to set permissions for temporary file: %w", err)
	}

	if err := os.Rename(tempName, targetPath); err != nil {
		return fmt.Errorf("failed to rename temporary file: %w", err)
	}

	return nil
}

func restoreBackup(targetPath, backupPath string) error {
	backupContent, err := os.ReadFile(backupPath)
	if err != nil {
		return fmt.Errorf("failed to read backup file: %w", err)
	}

	if err := os.WriteFile(targetPath, backupContent, 0644); err != nil {
		return fmt.Errorf("failed to restore file: %w", err)
	}
	log.Info(fmt.Sprintf("Restored original file %s from backup.", targetPath))

	return nil
}

func cleanupJSFiles(jsDir string) {
	preJSPath := filepath.Join(jsDir, "pbs-plus-pre.js")
	customJSPath := filepath.Join(jsDir, "pbs-plus-custom.js")

	if err := os.Remove(preJSPath); err != nil && !os.IsNotExist(err) {
		log.Error(err, "Failed to remove pre JS file")
	} else if err == nil {
		log.Info("pre JS file removed")
	}

	if err := os.Remove(customJSPath); err != nil && !os.IsNotExist(err) {
		log.Error(err, "Failed to remove custom JS file")
	} else if err == nil {
		log.Info("custom JS file removed")
	}
}

// HandlebarsHandle manages the watcher and files installed into the Proxmox
// Backup Server web UI directory. Reload calls StopWatching so the replacement
// process keeps serving the patched UI; Shutdown calls Cleanup to restore files.
type HandlebarsHandle struct {
	hbsPath        string
	jsDir          string
	originalBackup string
	watcher        *fsnotify.Watcher
	stopOnce       sync.Once
	cleanupOnce    sync.Once
}

// StopWatching closes the HBS file watcher without reverting template or JS files.
func (h *HandlebarsHandle) StopWatching() {
	if h == nil {
		return
	}
	h.stopOnce.Do(func() {
		if h.watcher != nil {
			if err := h.watcher.Close(); err != nil {
				log.Error(err, "")
			}
		}
	})
}

// Cleanup stops watching and restores original Proxmox Backup Server web assets.
func (h *HandlebarsHandle) Cleanup() {
	if h == nil {
		return
	}
	h.cleanupOnce.Do(func() {
		h.StopWatching()
		if h.originalBackup != "" {
			if err := restoreBackup(h.hbsPath, h.originalBackup); err != nil {
				log.Error(err, "")
			}
		}
		cleanupJSFiles(h.jsDir)
	})
}

func ModifyPBSHandlebars(hbsPath, jsDir string) (*HandlebarsHandle, error) {
	if err := os.MkdirAll(backupDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create backup directory: %w", err)
	}
	log.Info("checking for legacy JavaScript modifications to clean up...")
	if err := restoreLegacyFiles(); err != nil {
		return nil, fmt.Errorf("failed to restore legacy files: %w", err)
	}

	if err := writeJSFiles(jsDir); err != nil {
		return nil, fmt.Errorf("failed to write JS files: %w", err)
	}

	originalBackup, err := createOriginalBackup(hbsPath, false)
	if err != nil {
		return nil, fmt.Errorf("original backup error: %w", err)
	}

	watcher, err := watchAndReplaceHBS(hbsPath, modifyHBS)
	if err != nil {
		return nil, err
	}

	return &HandlebarsHandle{
		hbsPath:        hbsPath,
		jsDir:          jsDir,
		originalBackup: originalBackup,
		watcher:        watcher,
	}, nil
}

func watchAndReplaceHBS(targetPath string, modifyFunc func([]byte) []byte) (*fsnotify.Watcher, error) {
	content, err := os.ReadFile(targetPath)
	if err != nil {
		return nil, fmt.Errorf("failed to read target file: %w", err)
	}

	modifiedContent := modifyFunc(content)
	if !bytes.Equal(content, modifiedContent) {
		if err := atomicReplaceFile(targetPath, modifiedContent); err != nil {
			return nil, fmt.Errorf("failed to apply initial modification: %w", err)
		}
		log.Info(fmt.Sprintf("HBS template %s modified with JS file references.", targetPath))

	} else {
		log.Info(fmt.Sprintf("HBS template %s already up to date.", targetPath))

	}

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("failed to create watcher: %w", err)
	}

	if err := watcher.Add(targetPath); err != nil {
		if err := watcher.Close(); err != nil {
			log.Error(err, "")
		}
		return nil, fmt.Errorf("failed to add file to watcher: %w", err)
	}
	log.Info(fmt.Sprintf("Watching HBS template: %s", targetPath))

	go func() {
		for {
			select {
			case event, ok := <-watcher.Events:
				if !ok {
					return
				}

				if event.Op&(fsnotify.Write|fsnotify.Create) != 0 {
					time.Sleep(100 * time.Millisecond)

					content, err := os.ReadFile(targetPath)
					if err != nil {
						log.Error(err, "")
						continue
					}

					modifiedContent := modifyFunc(content)
					if !bytes.Equal(content, modifiedContent) {
						if err := atomicReplaceFile(targetPath, modifiedContent); err != nil {
							log.Error(err, "")
							continue
						}
						log.Info(fmt.Sprintf("HBS template %s updated with modifications.", targetPath))

					}
				}

			case err, ok := <-watcher.Errors:
				if !ok {
					return
				}
				log.Error(err, "")
			}
		}
	}()

	return watcher, nil
}
