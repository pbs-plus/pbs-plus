package jobsync

import (
	"errors"
	"os"
	"runtime"
	"syscall"
	"time"

	"github.com/containers/winquit/pkg/winquit"

	"github.com/pbs-plus/pbs-plus/internal/log"
)

const jobQuitTimeout = 5 * time.Second

func stopJobProcess(id string, pid int) {
	if runtime.GOOS == "windows" {
		err := winquit.QuitProcess(pid, jobQuitTimeout)
		if err != nil && !errors.Is(err, os.ErrProcessDone) {
			log.Error(err, "failed to send signal for graceful shutdown", "id", id, "pid", pid)
			if err := killJobProcess(pid); err != nil {
				log.Error(err, "failed to kill child process", "id", id, "pid", pid)
				return
			}
		}
		activePids.Del(id)
		return
	}
	process, err := os.FindProcess(pid)
	if err != nil {
		log.Error(err, "failed to find child process", "id", id, "pid", pid)
		activePids.Del(id)
		return
	}
	err = process.Signal(syscall.SIGTERM)
	if err != nil && !errors.Is(err, os.ErrProcessDone) {
		log.Error(err, "failed to send SIGTERM", "id", id, "pid", pid)
		if err := process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			log.Error(err, "failed to kill child process", "id", id, "pid", pid)
			return
		}
	}
	activePids.Del(id)
}

func killJobProcess(pid int) error {
	process, err := os.FindProcess(pid)
	if err != nil {
		log.Error(err, "failed to find child process", "pid", pid)
		return nil
	}
	if err := process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return err
	}
	return nil
}
