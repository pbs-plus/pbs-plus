//go:build windows

package agent

import (
	"runtime"
	"sync"
	"syscall"
)

const (
	es_continuous       = 0x80000000
	es_system_required  = 0x00000001
	es_display_required = 0x00000002
)

type wakeReq struct {
	flags uintptr
	done  chan struct{}
}

var (
	kernel32                *syscall.DLL
	setThreadExecutionState *syscall.Proc
	wakeWorkerOnce          sync.Once
	wakeReqs                = make(chan wakeReq)
)

func init() {
	kernel32, _ = syscall.LoadDLL("kernel32.dll")
	defer kernel32.Release()
	setThreadExecutionState = kernel32.MustFindProc("SetThreadExecutionState")
}

func wakeLockWorker() {
	runtime.LockOSThread()
	for req := range wakeReqs {
		setThreadExecutionState.Call(req.flags)
		close(req.done)
	}
}

func callWakeLock(flags uintptr) {
	wakeWorkerOnce.Do(func() {
		go wakeLockWorker()
	})
	done := make(chan struct{})
	wakeReqs <- wakeReq{flags: flags, done: done}
	<-done
}

func enableWakeLockSystem() {
	callWakeLock(es_continuous | es_system_required)
}

func disableWakeLock() {
	callWakeLock(es_continuous)
}
