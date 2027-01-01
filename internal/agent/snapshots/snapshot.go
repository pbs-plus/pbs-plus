package snapshots

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
)

type Snapshot struct {
	Path        string          `json:"path"`
	TimeStarted time.Time       `json:"time_started"`
	SourcePath  string          `json:"source_path"`
	Direct      bool            `json:"direct"`
	Handler     SnapshotHandler `json:"-"`
}

type SnapshotHandler interface {
	CreateSnapshot(jobID string, sourcePath string) (Snapshot, error)
	DeleteSnapshot(snapshot Snapshot) error
	IsSupported(sourcePath string) bool
}

var (
	ErrSnapshotTimeout  = errors.New("timeout waiting for in-progress snapshot")
	ErrSnapshotCreation = errors.New("failed to create snapshot")
	ErrInvalidSnapshot  = errors.New("invalid snapshot")
)

func reregisterVSSWritersWith(ctx context.Context, run func(ctx context.Context, action, svc string) error) error {
	services := []string{
		"Winmgmt",
		"VSS",
		"swprv",
	}

	opCtx := context.WithoutCancel(ctx)
	stopped := make([]string, 0, len(services))
	var stopErr error
	for _, svc := range services {
		if err := ctx.Err(); err != nil {
			stopErr = err
			break
		}
		if err := run(opCtx, "stop", svc); err != nil {
			stopErr = fmt.Errorf("failed to stop service %s: %w", svc, err)
			break
		}
		stopped = append(stopped, svc)
	}

	var startErr error
	for _, service := range slices.Backward(stopped) {
		if err := run(opCtx, "start", service); err != nil {
			startErr = errors.Join(startErr, fmt.Errorf("failed to start service %s: %w", service, err))
		}
	}

	return errors.Join(stopErr, startErr)
}
