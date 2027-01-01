//go:build windows

package main

import (
	"os"

	"github.com/kardianos/service"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"golang.org/x/sys/windows"
)

func shouldInitUpdater() bool {
	return true
}

func autoUpdateEnabled() bool {
	return os.Getenv("PBS_PLUS_DISABLE_AUTO_UPDATE") != "true"
}

func updaterExit(error) {}

func prepareMain() {}

func prepareRun() {
	if err := windows.SetPriorityClass(windows.CurrentProcess(), 0x00000040); err != nil {
		log.Error(err, "failed to set process priority class")
	}
}

func serviceConfig() *service.Config {
	return &service.Config{
		Name:        "PBSPlusAgent",
		DisplayName: "PBS Plus Agent",
		Option:      service.KeyValue{"OnFailure": "restart", "OnFailureDelayDuration": "5s"},
	}
}

func runInteractive() bool {
	return service.Interactive()
}
