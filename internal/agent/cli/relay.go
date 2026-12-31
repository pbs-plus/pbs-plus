package cli

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/containers/winquit/pkg/winquit"
	"github.com/pbs-plus/pbs-plus/internal/agent"
	"github.com/pbs-plus/pbs-plus/internal/agent/registry"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/crypto"
	"github.com/pbs-plus/pbs-plus/internal/log"
)

const (
	cmdModeBackup     = "backup"
	cmdModeRestore    = "restore"
	cmdModeVerify     = "verify"
	cmdModeOutpost    = "outpost"
	childTokenBytes   = 32
	childTokenPerm    = 0o600
	tokenCleanupDelay = 5 * time.Second
)

func relayLines(r io.Reader, each func(string)) error {
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		each(scanner.Text())
	}
	if err := scanner.Err(); err != nil {
		_, _ = io.Copy(io.Discard, r)
		return err
	}
	return nil
}

func isForbiddenRejection(err error) bool {
	rej, ok := errors.AsType[arpc.RejectionFrame](err)
	return ok && rej.Code == http.StatusForbidden
}

func loadARPCConfig(mode string) (string, *tls.Config, error) {
	serverURL, err := registry.GetEntry(registry.CONFIG, "ServerURL", false)
	if err != nil {
		return "", nil, fmt.Errorf("%s: failed to get server URL: %w", mode, err)
	}
	uri, err := agent.ParseURI(serverURL.Value)
	if err != nil {
		return "", nil, fmt.Errorf("%s: failed to parse URI: %w", mode, err)
	}
	tlsConfig, err := agent.GetTLSConfig()
	if err != nil {
		return "", nil, fmt.Errorf("%s: failed to get TLS config: %w", mode, err)
	}
	address := fmt.Sprintf("%s%s", strings.TrimSuffix(uri.Hostname(), ":"), conf.ARPCServerPort)
	return address, tlsConfig, nil
}

func signalContext(mode string) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	winquit.SimulateSigTermOnQuit(signals)
	go func() {
		select {
		case sig := <-signals:
			log.Info(fmt.Sprintf("%s: received signal %v", mode, sig))
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

type forkedChild struct {
	cmd    *exec.Cmd
	stdout io.ReadCloser
	stderr io.ReadCloser
}

var (
	logChildStart = func(mode, args string, pid int) {
		log.Info(mode+": child process started", "args", args, "pid", pid)
	}
	scheduleTokenCleanup = func(delay time.Duration, fn func()) {
		time.AfterFunc(delay, fn)
	}
	tokenFileMu sync.Mutex
)

func writeTokenFile(tokenFile, token string) error {
	tokenFileMu.Lock()
	defer tokenFileMu.Unlock()
	return os.WriteFile(tokenFile, []byte(token), childTokenPerm)
}

func removeTokenFileIfMatching(tokenFile, expectedToken string) {
	tokenFileMu.Lock()
	defer tokenFileMu.Unlock()

	current, err := os.ReadFile(tokenFile)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Error(err, "")
		}
		return
	}
	if string(current) != expectedToken {
		return
	}
	if err := os.Remove(tokenFile); err != nil && !os.IsNotExist(err) {
		log.Error(err, "")
	}
}

func forkChild(mode, id string, extraArgs ...string) (*forkedChild, error) {
	execCmd, err := os.Executable()
	if err != nil {
		return nil, err
	}

	tokenBytes, err := crypto.SecureRandomBytes(childTokenBytes)
	if err != nil {
		return nil, err
	}
	token := base64.StdEncoding.EncodeToString(tokenBytes)

	tokenFile := filepath.Join(os.TempDir(), fmt.Sprintf(".pbs-plus-token-%s-%s", mode, id))
	if err := writeTokenFile(tokenFile, token); err != nil {
		return nil, err
	}

	removeToken := func() {
		removeTokenFileIfMatching(tokenFile, token)
	}

	baseArgs := []string{"--cmdMode=" + mode, "--id=" + id, "--token=" + token}
	args := make([]string, 0, len(extraArgs)+len(baseArgs))
	args = append(args, baseArgs[0])
	args = append(args, extraArgs...)
	args = append(args, baseArgs[1:]...)

	cmd := exec.CommandContext(context.Background(), execCmd, args...)
	setProcAttributes(cmd)
	cmd.Env = os.Environ()

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		removeToken()
		return nil, err
	}

	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		removeToken()
		return nil, err
	}

	if err := cmd.Start(); err != nil {
		removeToken()
		return nil, err
	}

	scheduleTokenCleanup(tokenCleanupDelay, removeToken)
	logChildStart(mode, strings.Join(redactTokenArgs(args), " "), cmd.Process.Pid)

	return &forkedChild{
		cmd:    cmd,
		stdout: stdoutPipe,
		stderr: stderrPipe,
	}, nil
}

func redactTokenArgs(args []string) []string {
	out := make([]string, len(args))
	for i, arg := range args {
		if strings.HasPrefix(arg, "--token=") {
			out[i] = "--token=[redacted]"
			continue
		}
		out[i] = arg
	}
	return out
}

func startChildLogRelay(mode string, stdout, stderr io.Reader, onStdout func(string), extraKV ...any) {
	kv := append([]any{"forked", true}, extraKV...)
	if onStdout == nil {
		onStdout = func(line string) {
			log.Info(line, kv...)
		}
	}

	go func() {
		if err := relayLines(stdout, onStdout); err != nil {
			log.Error(err, mode+": stdout reader stopped", kv...)
		}
	}()

	go func() {
		if err := relayLines(stderr, func(line string) {
			log.Error(errors.New(line), "", kv...)
		}); err != nil {
			log.Error(err, mode+": stderr reader stopped", kv...)
		}
	}()
}
