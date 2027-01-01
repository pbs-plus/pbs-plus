package backup

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/pbs-plus/pbs-plus/internal/log"
)

var connectionFailedPattern = []byte("connection failed")

// clientFailureMarkers are ordered most specific first so the recorded line names the root cause, not the connection teardown it triggers.
var clientFailureMarkers = []string{
	"update atime failed",
	"panicked at",
	"sending on a closed channel",
	"Error: upload failed:",
	"upload failed:",
}

func firstClientFailure(chunk []byte) string {
	for _, marker := range clientFailureMarkers {
		for line := range strings.SplitSeq(string(chunk), "\n") {
			line = strings.TrimSpace(line)
			if line != "" && strings.Contains(line, marker) {
				return line
			}
		}
	}
	return ""
}

func monitorPBSClientLogs(ctx context.Context, filePath string, cmd *exec.Cmd, logger *log.Logger, record func(string)) {
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		logger.Error(err, "failed to create watcher")
		return
	}
	defer func() {
		if err := watcher.Close(); err != nil {
			logger.Error(err, "failed to close the client log watcher")
		}
	}()

	file, err := os.Open(filePath)
	if err != nil {
		logger.Error(err, "failed to open file")
		return
	}
	defer func() {
		if err := file.Close(); err != nil {
			logger.Error(err, "failed to close the client log file")
		}
	}()

	offset, err := file.Seek(0, io.SeekEnd)
	if err != nil {
		logger.Error(err, "failed to seek file")
		return
	}

	if err := watcher.Add(filePath); err != nil {
		logger.Error(err, "failed to add file to watcher")
		return
	}

	buf := make([]byte, 32*1024)

	var debounceTimer *time.Timer
	defer func() {
		if debounceTimer != nil {
			debounceTimer.Stop()
		}
	}()

	resetDebounce := func() <-chan time.Time {
		if debounceTimer != nil {
			debounceTimer.Stop()
			select {
			case <-debounceTimer.C:
			default:
			}
		}
		debounceTimer = time.NewTimer(100 * time.Millisecond)
		return debounceTimer.C
	}

	var debounceC <-chan time.Time

	for {
		select {
		case event, ok := <-watcher.Events:
			if !ok {
				_, _ = processFileBuffer(file, offset, buf, cmd, logger, record)
				return
			}
			if event.Op&fsnotify.Write == fsnotify.Write {
				debounceC = resetDebounce()
			}

		case err, ok := <-watcher.Errors:
			if !ok {
				_, _ = processFileBuffer(file, offset, buf, cmd, logger, record)
				return
			}
			logger.Error(err, "watcher error")

		case <-debounceC:
			debounceC = nil
			newOffset, errored := processFileBuffer(file, offset, buf, cmd, logger, record)
			offset = newOffset
			if errored {
				return
			}

		case <-ctx.Done():
			_, _ = processFileBuffer(file, offset, buf, cmd, logger, record)
			return
		}
	}
}

func processFileBuffer(
	file *os.File,
	offset int64,
	buf []byte,
	cmd *exec.Cmd,
	logger *log.Logger,
	record func(string),
) (int64, bool) {
	currentPos, err := file.Seek(offset, io.SeekStart)
	if err != nil {
		logger.Error(err, "seek error")
		return offset, false
	}

	n, err := file.Read(buf)
	if err != nil && !errors.Is(err, io.EOF) {
		logger.Error(err, "read error")
		return currentPos, false
	}

	if n == 0 {
		return currentPos, false
	}

	if record != nil {
		if failure := firstClientFailure(buf[:n]); failure != "" {
			record(failure)
		}
	}

	if bytes.Contains(buf[:n], connectionFailedPattern) {
		if cmd.Process != nil {
			if err := cmd.Process.Kill(); err != nil {
				logger.Error(err, "failed to kill proxmox-backup-client after a connection failure", "pid", cmd.Process.Pid)
			}
		}
		return currentPos + int64(n), true
	}

	return currentPos + int64(n), false
}
