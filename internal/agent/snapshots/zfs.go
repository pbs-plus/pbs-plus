package snapshots

import (
	"context"
	"fmt"
	"os/exec"
	"runtime"
	"strings"
	"time"
)

type ZFSSnapshotHandler struct{}

func (z *ZFSSnapshotHandler) CreateSnapshot(jobID string, sourcePath string) (Snapshot, error) {
	if !z.IsSupported(sourcePath) {
		return Snapshot{}, fmt.Errorf("source path %q is not on a ZFS filesystem", sourcePath)
	}

	snapshotName := fmt.Sprintf("%s@%s", sourcePath, jobID)
	timeStarted := time.Now()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	cmd := exec.CommandContext(ctx, "zfs", "snapshot", snapshotName)
	if output, err := cmd.CombinedOutput(); err != nil {
		return Snapshot{}, fmt.Errorf("failed to create ZFS snapshot: %s, %w", string(output), err)
	}

	return Snapshot{
		Path:        snapshotName,
		TimeStarted: timeStarted,
		SourcePath:  sourcePath,
		Handler:     z,
	}, nil
}

func (z *ZFSSnapshotHandler) DeleteSnapshot(snapshot Snapshot) error {
	cmd := exec.CommandContext(context.Background(), "zfs", "destroy", snapshot.Path)
	if output, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("failed to delete ZFS snapshot: %s, %w", string(output), err)
	}
	return nil
}

func (z *ZFSSnapshotHandler) IsSupported(sourcePath string) bool {
	if runtime.GOOS == "windows" {
		return false
	}

	cmd := exec.CommandContext(context.Background(), "zfs", "list", "-H", "-o", "name", sourcePath)
	output, err := cmd.Output()
	if err != nil {
		return false
	}
	return strings.TrimSpace(string(output)) != ""
}
