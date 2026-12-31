//go:build agent && unix

package main

import (
	"os"

	"github.com/kardianos/service"
	"github.com/pbs-plus/pbs-plus/internal/agent/allowedroots"
	"github.com/pbs-plus/pbs-plus/internal/agent/lifecycle"
	"github.com/pbs-plus/pbs-plus/internal/agent/migration"
	"github.com/pbs-plus/pbs-plus/internal/agent/registry"
	"github.com/pbs-plus/pbs-plus/internal/log"
)

const (
	containerEnvVar         = "PBS_PLUS__I_AM_INSIDE_CONTAINER"
	disableAutoUpdateEnvVar = "PBS_PLUS_DISABLE_AUTO_UPDATE"
	envTrue                 = "true"
)

func shouldInitUpdater() bool {
	return autoUpdateEnabled()
}

func autoUpdateEnabled() bool {
	return os.Getenv(disableAutoUpdateEnvVar) != envTrue && os.Getenv(containerEnvVar) != envTrue
}

func updaterExit(err error) {
	if err != nil {
		log.Error(err, "updater exiting with error")
	}
	log.Info("exiting for service manager to restart with updated binary")
	os.Exit(1)
}

func prepareMain() {
	if !migration.TryMigrate() {
		log.Warn("legacy path migration skipped")
	}
}

func prepareRun() {
	seedEntries := []struct {
		key string
		val string
	}{
		{"ServerURL", os.Getenv("PBS_PLUS_INIT_SERVER_URL")},
		{"BootstrapToken", os.Getenv("PBS_PLUS_INIT_BOOTSTRAP_TOKEN")},
		{"ServerCAFingerprint", os.Getenv("PBS_PLUS_INIT_SERVER_CA_FINGERPRINT")},
	}
	if roots := os.Getenv("PBS_PLUS_INIT_ALLOWED_ROOTS"); roots != "" {
		seedEntries = append(seedEntries, struct {
			key string
			val string
		}{allowedroots.ConfigKey, roots})
	}
	for _, entry := range seedEntries {
		if err := registry.CreateEntryIfNotExists(&registry.RegistryEntry{
			Path:  registry.CONFIG,
			Key:   entry.key,
			Value: entry.val,
		}); err != nil {
			log.Error(err, "failed to seed registry entry", "key", entry.key)
		}
	}
}

func serviceConfig() *service.Config {
	return &service.Config{
		Name:        "pbs-plus-agent",
		DisplayName: "PBS Plus Agent",
		Description: "Agent for orchestrating backups with PBS Plus",
		UserName:    "pbsplus",
		Option: service.KeyValue{
			"SystemdScript": lifecycle.SystemdScript,
			"OpenRCScript":  lifecycle.OpenRCScript,
		},
	}
}

func runInteractive() bool {
	return service.Interactive() || os.Getenv(containerEnvVar) == envTrue
}
