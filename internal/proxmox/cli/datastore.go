//go:build linux

package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"

	"github.com/pbs-plus/pbs-plus/internal/proxmox"
)

type DatastoreInfo struct {
	Name             string `json:"name"`
	Path             string `json:"path"`
	Comment          string `json:"comment"`
	NotificationMode string `json:"notification-mode"`
	MaintenanceMode  string `json:"maintenance-mode"`
	Tuning           string `json:"tuning"`
}

func GetDatastoreInfoContext(ctx context.Context, datastoreName string) (DatastoreInfo, error) {
	cmd := exec.CommandContext(
		ctx,
		"proxmox-backup-manager",
		"datastore", "show",
		datastoreName,
		"--output-format", "json",
	)
	output, err := cmd.CombinedOutput()
	if err != nil {
		return DatastoreInfo{}, fmt.Errorf("%w: %s", err, output)
	}
	var info DatastoreInfo
	if err := json.Unmarshal(output, &info); err != nil {
		return DatastoreInfo{}, err
	}
	return info, nil
}

func EnsureNamespace(ctx context.Context, datastore, namespace string) error {
	ds, err := GetDatastoreInfoContext(ctx, datastore)
	if err != nil {
		return fmt.Errorf("get datastore info for %q: %w", datastore, err)
	}
	return proxmox.EnsureNamespacePath(ds.Path, namespace)
}
