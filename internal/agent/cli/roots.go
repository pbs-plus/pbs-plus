package cli

import (
	"runtime"
	"strings"

	"github.com/pbs-plus/pbs-plus/internal/agent/allowedroots"
	"github.com/pbs-plus/pbs-plus/internal/log"
)

// DriveRoot maps a server drive name onto a host path: "root" is the filesystem root on unix, a bare letter is a volume root on windows.
func DriveRoot(drive string) string {
	if runtime.GOOS == "windows" {
		if len(drive) == 1 {
			return drive + ":\\"
		}
		return drive
	}
	if strings.EqualFold(drive, "root") {
		return "/"
	}
	return drive
}

// LoadAllowedRoots activates the host path restriction in this process; an invalid entry denies everything.
func LoadAllowedRoots() {
	if err := allowedroots.Load(); err != nil {
		log.Error(err, "allowed roots")
	}
}
