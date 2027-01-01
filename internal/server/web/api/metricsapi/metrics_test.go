//go:build linux

package metricsapi

import (
	"slices"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestNewMetricsRegistersExpectedFamilies(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := newMetrics(reg)

	backupLabels := prometheus.Labels{
		"backup_id": "b1",
		"target":    "t1",
		"store":     "s1",
		"mode":      "full",
		"schedule":  "daily",
	}
	targetVolumeLabels := prometheus.Labels{
		"target_name": "t1",
		"volume_name": "vol1",
		"volume_type": "ntfs",
		"volume_fs":   "ntfs",
		"os":          "windows",
	}
	targetNameLabels := prometheus.Labels{
		"target_name": "t1",
	}
	targetInfoLabels := prometheus.Labels{
		"target_name": "t1",
		"path":        "C:\\",
		"volume_type": "ntfs",
		"volume_name": "vol1",
		"volume_fs":   "ntfs",
		"os":          "windows",
		"is_agent":    "true",
		"is_s3":       "false",
	}

	m.backupsTotal.Set(1)
	m.backupLastRunSuccess.With(backupLabels).Set(1)
	m.backupLastRunTimestamp.With(backupLabels).Set(1)
	m.backupLastSuccessfulTimestamp.With(backupLabels).Set(1)
	m.backupNextRunTimestamp.With(backupLabels).Set(1)
	m.backupDuration.With(backupLabels).Set(1)
	m.backupRunning.With(backupLabels).Set(1)
	m.backupQueued.With(backupLabels).Set(1)
	m.backupExpectedSize.With(backupLabels).Set(1)
	m.backupCurrentBytesTotal.With(backupLabels).Set(1)
	m.backupCurrentBytesSpeed.With(backupLabels).Set(1)
	m.backupCurrentFilesSpeed.With(backupLabels).Set(1)
	m.backupCurrentFileCount.With(backupLabels).Set(1)
	m.backupCurrentFolderCount.With(backupLabels).Set(1)
	m.backupTimeSinceLastSuccess.With(backupLabels).Set(1)
	m.backupLatestSnapshotSize.With(backupLabels).Set(1)
	m.backupsRunningTotal.Set(1)
	m.backupsQueuedTotal.Set(1)
	m.backupsLastRunFailedTotal.Set(1)
	m.backupsLastRunSuccessTotal.Set(1)
	m.targetsTotal.Set(1)
	m.targetVolumeTotalBytes.With(targetVolumeLabels).Set(1)
	m.targetVolumeUsedBytes.With(targetVolumeLabels).Set(1)
	m.targetVolumeFreeBytes.With(targetVolumeLabels).Set(1)
	m.targetVolumeUsagePercent.With(targetVolumeLabels).Set(1)
	m.targetBackupCount.With(targetNameLabels).Set(1)
	m.targetInfo.With(targetInfoLabels).Set(1)
	m.targetsAgentTotal.Set(1)
	m.targetsS3Total.Set(1)
	m.targetsLocalTotal.Set(1)
	m.targetLastSuccessfulBackupTimestamp.With(targetNameLabels).Set(1)
	m.targetTimeSinceLastSuccessfulBackup.With(targetNameLabels).Set(1)
	m.targetHasFailedBackups.With(targetNameLabels).Set(1)
	m.targetFailedBackupCount.With(targetNameLabels).Set(1)
	m.targetSuccessfulBackupCount.With(targetNameLabels).Set(1)

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}

	wantBackupLabels := []string{"backup_id", "mode", "schedule", "store", "target"}
	wantVolumeLabels := []string{"os", "target_name", "volume_fs", "volume_name", "volume_type"}
	wantTargetNameLabels := []string{"target_name"}
	wantTargetInfoLabels := []string{"is_agent", "is_s3", "os", "path", "target_name", "volume_fs", "volume_name", "volume_type"}

	type wantMetric struct {
		help   string
		labels []string
	}
	want := map[string]wantMetric{
		"pbsplus_backups_total":                                    {help: "Total number of backup backups"},
		"pbsplus_backup_last_run_success":                          {help: "Last run success status (1=success, 0=failure, -1=unknown)", labels: wantBackupLabels},
		"pbsplus_backup_last_run_timestamp_seconds":                {help: "Timestamp of the last backup run", labels: wantBackupLabels},
		"pbsplus_backup_last_successful_timestamp_seconds":         {help: "Timestamp of the last successful backup run", labels: wantBackupLabels},
		"pbsplus_backup_next_run_timestamp_seconds":                {help: "Timestamp of the next scheduled backup run", labels: wantBackupLabels},
		"pbsplus_backup_duration_seconds":                          {help: "Duration of the last backup run in seconds", labels: wantBackupLabels},
		"pbsplus_backup_running":                                   {help: "Backup currently running (1=running, 0=not running)", labels: wantBackupLabels},
		"pbsplus_backup_queued":                                    {help: "Backup is in queue (1=queued, 0=not queued)", labels: wantBackupLabels},
		"pbsplus_backup_expected_size_bytes":                       {help: "Expected size of the backup in bytes", labels: wantBackupLabels},
		"pbsplus_backup_current_bytes_total":                       {help: "Current bytes transferred during active backup", labels: wantBackupLabels},
		"pbsplus_backup_current_bytes_speed":                       {help: "Current transfer speed in bytes per second", labels: wantBackupLabels},
		"pbsplus_backup_current_files_speed":                       {help: "Current file processing speed in files per second", labels: wantBackupLabels},
		"pbsplus_backup_current_file_count":                        {help: "Current number of files processed", labels: wantBackupLabels},
		"pbsplus_backup_current_folder_count":                      {help: "Current number of folders processed", labels: wantBackupLabels},
		"pbsplus_backup_time_since_last_success_seconds":           {help: "Time since last successful run in seconds", labels: wantBackupLabels},
		"pbsplus_backup_latest_snapshot_size_bytes":                {help: "Size of the latest snapshot in bytes", labels: wantBackupLabels},
		"pbsplus_backups_running_total":                            {help: "Number of currently running backups"},
		"pbsplus_backups_queued_total":                             {help: "Number of queued backups"},
		"pbsplus_backups_last_run_failed_total":                    {help: "Number of backups that failed on last run"},
		"pbsplus_backups_last_run_success_total":                   {help: "Number of backups that succeeded on last run"},
		"pbsplus_targets_total":                                    {help: "Total number of backup targets"},
		"pbsplus_target_volume_total_bytes":                        {help: "Total capacity of target drive in bytes", labels: wantVolumeLabels},
		"pbsplus_target_volume_used_bytes":                         {help: "Used capacity of target drive in bytes", labels: wantVolumeLabels},
		"pbsplus_target_volume_free_bytes":                         {help: "Free capacity of target drive in bytes", labels: wantVolumeLabels},
		"pbsplus_target_volume_usage_percent":                      {help: "Volume usage percentage (0-100)", labels: wantVolumeLabels},
		"pbsplus_target_backup_count":                              {help: "Number of backups associated with this target", labels: wantTargetNameLabels},
		"pbsplus_target_info":                                      {help: "Target metadata (always 1, use labels for info)", labels: wantTargetInfoLabels},
		"pbsplus_targets_agent_total":                              {help: "Number of agent-based targets"},
		"pbsplus_targets_s3_total":                                 {help: "Number of S3 targets"},
		"pbsplus_targets_local_total":                              {help: "Number of local/other targets"},
		"pbsplus_target_last_successful_backup_timestamp_seconds":  {help: "Timestamp of the most recent successful backup for this target", labels: wantTargetNameLabels},
		"pbsplus_target_time_since_last_successful_backup_seconds": {help: "Time since the most recent successful backup for this target in seconds", labels: wantTargetNameLabels},
		"pbsplus_target_has_failed_backups":                        {help: "Target has at least one failed backup (1=yes, 0=no)", labels: wantTargetNameLabels},
		"pbsplus_target_failed_backup_count":                       {help: "Number of backups that failed on last run for this target", labels: wantTargetNameLabels},
		"pbsplus_target_successful_backup_count":                   {help: "Number of backups that succeeded on last run for this target", labels: wantTargetNameLabels},
	}

	if len(families) != len(want) {
		t.Fatalf("gathered %d metric families, want %d", len(families), len(want))
	}

	for _, fam := range families {
		name := fam.GetName()
		expected, ok := want[name]
		if !ok {
			t.Errorf("unexpected metric family %q", name)
			continue
		}
		if gotHelp := fam.GetHelp(); gotHelp != expected.help {
			t.Errorf("%s help = %q, want %q", name, gotHelp, expected.help)
		}
		if len(fam.GetMetric()) != 1 {
			t.Errorf("%s sample count = %d, want 1", name, len(fam.GetMetric()))
			continue
		}
		var gotLabels []string
		for _, pair := range fam.GetMetric()[0].GetLabel() {
			gotLabels = append(gotLabels, pair.GetName())
		}
		if !slices.Equal(gotLabels, expected.labels) {
			t.Errorf("%s labels = %v, want %v", name, gotLabels, expected.labels)
		}
	}
}
