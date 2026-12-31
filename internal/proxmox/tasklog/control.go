//go:build linux

package tasklog

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/proxmox"
	"golang.org/x/sys/unix"
)

// PBS's proxmox-daemon control socket: an abstract unix socket at
// "@/run/proxmox-backup/control-<pid>.sock". proxmox-backup derives the
// same path from a task UPID's pid and sends worker-task-status /
// worker-task-abort commands, so serving it is what lets the real PBS
// daemon (and its UI) query and stop pbs-plus tasks while they run.
const controlSocketDir = "/run/proxmox-backup"

var controlSocketOnce sync.Once

func controlSocketPath() string {
	return controlSocketPathForPID(os.Getpid())
}

func controlSocketPathForPID(pid int) string {
	return "@" + controlSocketDir + "/control-" + strconv.Itoa(pid) + ".sock"
}

func startControlSocket() {
	controlSocketOnce.Do(func() {
		var lc net.ListenConfig
		ln, err := lc.Listen(context.Background(), "unix", controlSocketPath())
		if err != nil {
			slog.Error("tasklog: control socket", "error", err)
			return
		}
		go serveControlSocket(ln)
	})
}

func writeReply(conn net.Conn, format string, args ...any) {
	if _, err := fmt.Fprintf(conn, format, args...); err != nil {
		slog.Error("tasklog: control socket write", "error", err)
	}
}

func serveControlSocket(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			slog.Error("tasklog: control socket accept", "error", err)
			return
		}
		go handleControlConn(conn)
	}
}

func handleControlConn(conn net.Conn) {
	defer func() {
		if cerr := conn.Close(); cerr != nil {
			slog.Error(cerr.Error())
		}
	}()

	if !peerAllowed(conn) {
		writeReply(conn, "ERROR: permission denied\n")
		return
	}

	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		var req struct {
			Command string          `json:"command"`
			Args    json.RawMessage `json:"args"`
		}
		if err := json.Unmarshal(scanner.Bytes(), &req); err != nil {
			writeReply(conn, "ERROR: %v\n", err)
			continue
		}
		result, err := dispatchControlCommand(req.Command, req.Args)
		if err != nil {
			writeReply(conn, "ERROR: %v\n", err)
			continue
		}
		reply, err := json.Marshal(result)
		if err != nil {
			writeReply(conn, "ERROR: %v\n", err)
			continue
		}
		writeReply(conn, "OK: %s\n", reply)
	}
}

// peerAllowed mirrors PBS's PeerCredentials gate: only root and the
// backup user (uid/gid 34) may talk to the control socket.
func peerAllowed(conn net.Conn) bool {
	uc, ok := conn.(*net.UnixConn)
	if !ok {
		return false
	}
	rc, err := uc.SyscallConn()
	if err != nil {
		return false
	}
	var allowed bool
	rcErr := rc.Control(func(fd uintptr) {
		cred, err := unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
		if err != nil {
			return
		}
		allowed = cred.Uid == 0 || cred.Uid == proxmox.BackupUID || cred.Gid == proxmox.BackupGID ||
			cred.Uid == uint32(os.Geteuid())
	})
	return rcErr == nil && allowed
}

func dispatchControlCommand(command string, args json.RawMessage) (any, error) {
	var a struct {
		UPID string `json:"upid"`
	}
	if err := json.Unmarshal(args, &a); err != nil {
		return nil, fmt.Errorf("tasklog: bad args: %w", err)
	}

	task, err := proxmox.ParseUPID(a.UPID)
	if err != nil {
		return nil, fmt.Errorf("tasklog: parse upid: %w", err)
	}
	if !upidIsLocal(task) {
		return nil, fmt.Errorf("upid does not belong to this process")
	}

	switch command {
	case "worker-task-status":
		_, active := lookupWorker(task.TaskID)
		return active, nil
	case "worker-task-abort":
		if wt, ok := lookupWorker(task.TaskID); ok {
			wt.RequestAbort()
		}
		return nil, nil
	default:
		return nil, fmt.Errorf("unknown command %q", command)
	}
}

func upidIsLocal(task proxmox.Task) bool {
	p, err := selfPStart()
	return err == nil && task.PID == os.Getpid() && task.PStart == p
}

func workerIsActiveLocal(task proxmox.Task) bool {
	if upidIsLocal(task) {
		_, active := lookupWorker(task.TaskID)
		return active
	}
	return processRunningPStart(task.PID, task.PStart)
}

func workerIsActive(ctx context.Context, task proxmox.Task) (bool, error) {
	if upidIsLocal(task) {
		_, active := lookupWorker(task.TaskID)
		return active, nil
	}
	if !processRunningPStart(task.PID, task.PStart) {
		return false, nil
	}

	dialer := net.Dialer{Timeout: time.Second}
	conn, err := dialer.DialContext(ctx, "unix", controlSocketPathForPID(task.PID))
	if err != nil {
		if errors.Is(err, unix.ECONNREFUSED) || errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("tasklog: connect worker control socket: %w", err)
	}
	defer func() {
		if cerr := conn.Close(); cerr != nil {
			slog.Error("tasklog: close worker control socket", "error", cerr)
		}
	}()

	req, err := json.Marshal(struct {
		Command string `json:"command"`
		Args    any    `json:"args"`
	}{
		Command: "worker-task-status",
		Args: struct {
			UPID string `json:"upid"`
		}{UPID: task.UPID},
	})
	if err != nil {
		return false, fmt.Errorf("tasklog: encode worker status request: %w", err)
	}
	if _, err := fmt.Fprintf(conn, "%s\n", req); err != nil {
		return false, fmt.Errorf("tasklog: send worker status request: %w", err)
	}

	reply, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		return false, fmt.Errorf("tasklog: read worker status reply: %w", err)
	}
	data, ok := strings.CutPrefix(strings.TrimSpace(reply), "OK: ")
	if !ok {
		return false, fmt.Errorf("tasklog: invalid worker status reply %q", strings.TrimSpace(reply))
	}
	var active bool
	if err := json.Unmarshal([]byte(data), &active); err != nil {
		return false, fmt.Errorf("tasklog: decode worker status reply: %w", err)
	}
	return active, nil
}
