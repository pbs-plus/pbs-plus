//go:build unix

package cli

import (
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"syscall"
	"testing"
	"time"
)

const signalHelperEnvVar = "PBS_PLUS_TEST_SIGNAL_HELPER"

func TestSignalContextAbsorbsLaterSIGTERM(t *testing.T) {
	if os.Getenv(signalHelperEnvVar) == "1" {
		fence := make(chan os.Signal, 1)
		signal.Notify(fence, syscall.SIGUSR1)

		before := runtime.NumGoroutine()
		ctx, cancel := signalContext(cmdModeRestore)
		cancel()
		<-ctx.Done()

		deadline := time.Now().Add(2 * time.Second)
		for runtime.NumGoroutine() > before {
			if time.Now().After(deadline) {
				os.Exit(3)
			}
			runtime.Gosched()
		}

		if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
			os.Exit(2)
		}
		if err := syscall.Kill(os.Getpid(), syscall.SIGUSR1); err != nil {
			os.Exit(4)
		}
		select {
		case <-fence:
		case <-time.After(2 * time.Second):
			os.Exit(5)
		}
		os.Exit(0)
	}

	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSignalContextAbsorbsLaterSIGTERM$")
	cmd.Env = append(os.Environ(), signalHelperEnvVar+"=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("expected later SIGTERM after cancel to be absorbed during cleanup, got err=%v output=%s", err, string(out))
	}
}
