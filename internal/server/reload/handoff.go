//go:build linux

package reload

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/coreos/go-systemd/v22/daemon"
	"golang.org/x/sys/unix"
)

const (
	ListenerAPI      = "api"
	ListenerAgentAPI = "agent-api"
	ListenerARPCTCP  = "arpc-tcp"
	ListenerARPCQUIC = "arpc-quic"

	envReloadFDs       = "PBS_PLUS_RELOAD_FDS"
	envReloadReadyFD   = "PBS_PLUS_RELOAD_READY_FD"
	envReloadParentPID = "PBS_PLUS_RELOAD_PARENT_PID"

	fdKindTCP = "tcp"
	fdKindUDP = "udp"
)

type fdSpec struct {
	Name string `json:"name"`
	Kind string `json:"kind"`
	FD   int    `json:"fd"`
}

// Inherited holds listeners and packet connections passed from a predecessor
// daemon across a seamless draining reload.
type Inherited struct {
	mu        sync.Mutex
	isReload  bool
	parentPID int
	tcp       map[string]*net.TCPListener
	udp       map[string]net.PacketConn
	readyPipe *os.File
}

// AdoptFromEnv parses inherited listener file descriptors from the environment
// and immediately clears reload environment variables so child processes never
// see them.
func AdoptFromEnv() (*Inherited, error) {
	fdsJSON := os.Getenv(envReloadFDs)
	readyStr := os.Getenv(envReloadReadyFD)
	parentStr := os.Getenv(envReloadParentPID)

	_ = os.Unsetenv(envReloadFDs)
	_ = os.Unsetenv(envReloadReadyFD)
	_ = os.Unsetenv(envReloadParentPID)

	inh := &Inherited{
		tcp: make(map[string]*net.TCPListener),
		udp: make(map[string]net.PacketConn),
	}

	if fdsJSON == "" && readyStr == "" {
		return inh, nil
	}
	inh.isReload = true

	if parentStr != "" {
		pid, err := strconv.Atoi(parentStr)
		if err != nil || pid <= 0 {
			return nil, fmt.Errorf("reload: invalid parent pid %q", parentStr)
		}
		inh.parentPID = pid
	}

	if readyStr != "" {
		readyFD, err := strconv.Atoi(readyStr)
		if err != nil || readyFD < 3 {
			return nil, fmt.Errorf("reload: invalid ready fd %q", readyStr)
		}
		inh.readyPipe = os.NewFile(uintptr(readyFD), "pbs-plus-reload-ready")
		if inh.readyPipe == nil {
			return nil, fmt.Errorf("reload: failed to wrap ready fd %d", readyFD)
		}
	}

	if fdsJSON != "" {
		var specs []fdSpec
		if err := json.Unmarshal([]byte(fdsJSON), &specs); err != nil {
			inh.CloseUnused()
			if inh.readyPipe != nil {
				_ = inh.readyPipe.Close()
			}
			return nil, fmt.Errorf("reload: decode fds: %w", err)
		}

		for _, spec := range specs {
			if spec.FD < 3 {
				inh.CloseUnused()
				if inh.readyPipe != nil {
					_ = inh.readyPipe.Close()
				}
				return nil, fmt.Errorf("reload: invalid fd %d for %q", spec.FD, spec.Name)
			}
			f := os.NewFile(uintptr(spec.FD), spec.Name)
			if f == nil {
				inh.CloseUnused()
				if inh.readyPipe != nil {
					_ = inh.readyPipe.Close()
				}
				return nil, fmt.Errorf("reload: wrap fd %d for %q", spec.FD, spec.Name)
			}

			switch spec.Kind {
			case fdKindTCP:
				ln, err := net.FileListener(f)
				_ = f.Close()
				if err != nil {
					inh.CloseUnused()
					if inh.readyPipe != nil {
						_ = inh.readyPipe.Close()
					}
					return nil, fmt.Errorf("reload: adopt tcp listener %q: %w", spec.Name, err)
				}
				tcpLn, ok := ln.(*net.TCPListener)
				if !ok {
					_ = ln.Close()
					inh.CloseUnused()
					if inh.readyPipe != nil {
						_ = inh.readyPipe.Close()
					}
					return nil, fmt.Errorf("reload: listener %q has type %T, want *net.TCPListener", spec.Name, ln)
				}
				inh.tcp[spec.Name] = tcpLn
			case fdKindUDP:
				pc, err := net.FilePacketConn(f)
				_ = f.Close()
				if err != nil {
					inh.CloseUnused()
					if inh.readyPipe != nil {
						_ = inh.readyPipe.Close()
					}
					return nil, fmt.Errorf("reload: adopt udp socket %q: %w", spec.Name, err)
				}
				inh.udp[spec.Name] = pc
			default:
				_ = f.Close()
				inh.CloseUnused()
				if inh.readyPipe != nil {
					_ = inh.readyPipe.Close()
				}
				return nil, fmt.Errorf("reload: unknown listener kind %q for %q", spec.Kind, spec.Name)
			}
		}
	}

	return inh, nil
}

func (i *Inherited) IsReload() bool {
	if i == nil {
		return false
	}
	return i.isReload
}

func (i *Inherited) ParentPID() int {
	if i == nil {
		return 0
	}
	return i.parentPID
}

func (i *Inherited) TakeTCP(name string) *net.TCPListener {
	if i == nil {
		return nil
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	ln := i.tcp[name]
	delete(i.tcp, name)
	return ln
}

func (i *Inherited) TakePacketConn(name string) net.PacketConn {
	if i == nil {
		return nil
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	pc := i.udp[name]
	delete(i.udp, name)
	return pc
}

func (i *Inherited) CloseUnused() {
	if i == nil {
		return
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	for k, ln := range i.tcp {
		_ = ln.Close()
		delete(i.tcp, k)
	}
	for k, pc := range i.udp {
		_ = pc.Close()
		delete(i.udp, k)
	}
}

// NotifyReady reports readiness to systemd and, when running as a reload
// replacement, signals the parent process over the readiness pipe so it can
// begin draining.
func (i *Inherited) NotifyReady() error {
	if i != nil && i.isReload {
		_, _ = daemon.SdNotify(false, fmt.Sprintf("MAINPID=%d\nREADY=1", os.Getpid()))
		i.mu.Lock()
		pipe := i.readyPipe
		i.readyPipe = nil
		i.mu.Unlock()
		if pipe != nil {
			_, werr := pipe.WriteString("READY\n")
			cerr := pipe.Close()
			if werr != nil {
				return fmt.Errorf("reload: write ready pipe: %w", werr)
			}
			if cerr != nil {
				return fmt.Errorf("reload: close ready pipe: %w", cerr)
			}
		}
		return nil
	}
	_, _ = daemon.SdNotify(false, daemon.SdNotifyReady)
	return nil
}

// ResolveExecutablePath locates the on-disk binary path for re-execing,
// stripping Linux's " (deleted)" suffix after in-place package upgrades.
func ResolveExecutablePath() (string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("resolve executable path: %w", err)
	}
	return cleanExecutablePath(exe)
}

func cleanExecutablePath(exe string) (string, error) {
	cleaned := strings.TrimSuffix(exe, " (deleted)")
	info, err := os.Stat(cleaned)
	if err == nil && !info.IsDir() {
		return cleaned, nil
	}
	if len(os.Args) > 0 && os.Args[0] != "" {
		if looked, lerr := exec.LookPath(os.Args[0]); lerr == nil {
			return looked, nil
		}
	}
	if err != nil {
		return "", fmt.Errorf("stat replacement executable %s: %w", cleaned, err)
	}
	return "", fmt.Errorf("replacement executable %s is a directory", cleaned)
}

// DupNonBlock duplicates sc with FD_CLOEXEC without clearing O_NONBLOCK on
// the underlying kernel open file description, preventing net.Listener/Conn
// accept loops in the parent process from blocking across exec handoff.
func DupNonBlock(sc syscall.Conn, name string) (*os.File, error) {
	if sc == nil {
		return nil, errors.New("reload: nil syscall connection")
	}
	rc, err := sc.SyscallConn()
	if err != nil {
		return nil, fmt.Errorf("reload: syscall conn %s: %w", name, err)
	}
	var (
		dupFD  int
		dupErr error
	)
	if cerr := rc.Control(func(fd uintptr) {
		dupFD, dupErr = unix.FcntlInt(fd, unix.F_DUPFD_CLOEXEC, 0)
	}); cerr != nil {
		return nil, fmt.Errorf("reload: control %s: %w", name, cerr)
	}
	if dupErr != nil {
		return nil, fmt.Errorf("reload: dup %s: %w", name, dupErr)
	}
	f := os.NewFile(uintptr(dupFD), name)
	if f == nil {
		_ = unix.Close(dupFD)
		return nil, fmt.Errorf("reload: wrap duplicated fd %d for %s", dupFD, name)
	}
	return f, nil
}

// SpawnReplacement launches exePath with inherited TCP/UDP listener file
// descriptors and waits for it to signal readiness within readyTimeout.
func SpawnReplacement(
	ctx context.Context,
	exePath string,
	args []string,
	tcpFDs map[string]*os.File,
	udpFDs map[string]*os.File,
	readyTimeout time.Duration,
) (int, error) {
	if readyTimeout <= 0 {
		readyTimeout = 60 * time.Second
	}

	readyR, readyW, err := os.Pipe()
	if err != nil {
		return 0, fmt.Errorf("create reload ready pipe: %w", err)
	}

	var extraFiles []*os.File
	var specs []fdSpec

	addFiles := func(kind string, m map[string]*os.File) {
		names := make([]string, 0, len(m))
		for name, f := range m {
			if f != nil {
				names = append(names, name)
			}
		}
		sort.Strings(names)
		for _, name := range names {
			extraFiles = append(extraFiles, m[name])
			specs = append(specs, fdSpec{
				Name: name,
				Kind: kind,
				FD:   3 + len(extraFiles) - 1,
			})
		}
	}

	addFiles(fdKindTCP, tcpFDs)
	addFiles(fdKindUDP, udpFDs)

	extraFiles = append(extraFiles, readyW)
	readyChildFD := 3 + len(extraFiles) - 1

	specsJSON, err := json.Marshal(specs)
	if err != nil {
		_ = readyR.Close()
		_ = readyW.Close()
		return 0, fmt.Errorf("marshal reload fd specs: %w", err)
	}

	env := make([]string, 0, len(os.Environ())+3)
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, envReloadFDs+"=") ||
			strings.HasPrefix(kv, envReloadReadyFD+"=") ||
			strings.HasPrefix(kv, envReloadParentPID+"=") {
			continue
		}
		env = append(env, kv)
	}
	env = append(env,
		fmt.Sprintf("%s=%s", envReloadFDs, specsJSON),
		fmt.Sprintf("%s=%d", envReloadReadyFD, readyChildFD),
		fmt.Sprintf("%s=%d", envReloadParentPID, os.Getpid()),
	)

	cmd := exec.CommandContext(context.WithoutCancel(ctx), exePath, args...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.ExtraFiles = extraFiles
	cmd.Env = env

	if err := cmd.Start(); err != nil {
		_ = readyR.Close()
		_ = readyW.Close()
		return 0, fmt.Errorf("start replacement process: %w", err)
	}
	_ = readyW.Close()

	pid := cmd.Process.Pid
	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
	}()

	readyCh := make(chan bool, 1)
	go func() {
		line, rerr := bufio.NewReader(readyR).ReadString('\n')
		readyCh <- rerr == nil && strings.TrimSpace(line) == "READY"
	}()

	timer := time.NewTimer(readyTimeout)
	defer timer.Stop()

	terminateFailedChild := func() {
		_ = readyR.Close()
		if cmd.Process != nil {
			_ = cmd.Process.Signal(syscall.SIGTERM)
			select {
			case err := <-waitCh:
				_ = err
				return
			case <-time.After(2 * time.Second):
				_ = cmd.Process.Kill()
				err := <-waitCh
				_ = err
			}
		}
	}

	select {
	case ready := <-readyCh:
		_ = readyR.Close()
		if ready {
			_, _ = daemon.SdNotify(false, fmt.Sprintf("MAINPID=%d", pid))
			return pid, nil
		}
		select {
		case werr := <-waitCh:
			if werr != nil {
				return 0, fmt.Errorf("replacement process exited before ready: %w", werr)
			}
			return 0, errors.New("replacement process closed ready pipe before ready")
		case <-time.After(2 * time.Second):
			terminateFailedChild()
			return 0, errors.New("replacement process closed ready pipe without readiness signal")
		}
	case werr := <-waitCh:
		_ = readyR.Close()
		if werr != nil {
			return 0, fmt.Errorf("replacement process exited before ready: %w", werr)
		}
		return 0, errors.New("replacement process exited cleanly before ready")
	case <-timer.C:
		terminateFailedChild()
		return 0, fmt.Errorf("replacement process did not become ready within %s", readyTimeout)
	case <-ctx.Done():
		terminateFailedChild()
		return 0, fmt.Errorf("reload aborted waiting for replacement readiness: %w", ctx.Err())
	}
}
