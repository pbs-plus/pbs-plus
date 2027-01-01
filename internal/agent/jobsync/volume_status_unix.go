//go:build !windows

package jobsync

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/pbs-plus/pbs-plus/internal/agent/allowedroots"
	"github.com/pbs-plus/pbs-plus/internal/agent/cli"
	"github.com/pbs-plus/pbs-plus/internal/log"
)

func isVolumeLocked(drive string) (bool, error) {
	f, err := os.Open("/proc/mounts")
	if err != nil {
		return false, nil
	}
	defer func() {
		if err := f.Close(); err != nil {
			log.Error(err, "")
		}
	}()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) >= 2 {
			if fields[0] == drive || fields[1] == drive {
				return false, nil
			}
		}
	}

	return false, nil
}

// driveRoot maps the server's drive name onto a host path.
func driveRoot(drive string) string {
	return cli.DriveRoot(drive)
}

func CheckDriveStatus(drive string, subpath string) (TargetStatus, error) {
	fullPath := filepath.Join(driveRoot(drive), subpath)
	if err := allowedroots.Check(fullPath); err != nil {
		return TargetStatus{IsReachable: false, Message: err.Error()}, nil //nolint:nilerr
	}

	locked, err := isVolumeLocked(fullPath)
	if err != nil {
		return TargetStatus{}, fmt.Errorf("platform check failed: %w", err)
	}

	if locked {
		return TargetStatus{
			IsReachable: false,
			IsLocked:    true,
			Message:     "volume is encrypted and locked",
		}, nil
	}

	_, err = os.Stat(fullPath)
	switch {
	case err == nil:
		return TargetStatus{IsReachable: true, Message: "ok"}, nil
	case os.IsNotExist(err):
		return TargetStatus{IsReachable: false, Message: err.Error()}, err
	default:
		log.Debug("volume stat failed", "path", fullPath, "error", err)
		return TargetStatus{IsReachable: false, Message: err.Error()}, err
	}
}
