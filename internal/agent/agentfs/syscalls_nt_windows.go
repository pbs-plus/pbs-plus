//go:build windows

package agentfs

import (
	"fmt"
	"os"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

var (
	ntdll                      = syscall.NewLazyDLL("ntdll.dll")
	procNtQueryInformationFile = ntdll.NewProc("NtQueryInformationFile")
	procRtlNtStatusToDosError  = ntdll.NewProc("RtlNtStatusToDosError")
	ntQueryDirectoryFile       = ntdll.NewProc("NtQueryDirectoryFile")
)

const fileNetworkOpenInformationClass = 34

const (
	statusSuccess             = 0x00000000
	fileListDirectory         = 0x0001
	fileShareRead             = 0x00000001
	fileShareWrite            = 0x00000002
	fileShareDelete           = 0x00000004
	openExisting              = 3
	fileDirectoryFile         = 0x00000001
	fileSynchronousIONonalert = 0x00000020
	objCaseInsensitive        = 0x00000040
	statusNoMoreFiles         = 0x80000006
	statusPending             = 0x00000103
)

func ntStatusToError(status uintptr) error {
	if status == 0 {
		return nil
	}
	r0, _, _ := procRtlNtStatusToDosError.Call(status)
	return windows.Errno(r0)
}

func ntQueryFileNetworkOpenInformation(
	h windows.Handle,
	out *fileNetworkOpenInformation,
) error {
	var iosb IoStatusBlock
	buf := (*byte)(unsafe.Pointer(out)) //nolint:gosec
	bufLen := uint32(unsafe.Sizeof(*out))
	r0, _, _ := procNtQueryInformationFile.Call(
		uintptr(h),
		uintptr(unsafe.Pointer(&iosb)), //nolint:gosec
		uintptr(unsafe.Pointer(buf)),   //nolint:gosec
		uintptr(bufLen),
		uintptr(fileNetworkOpenInformationClass),
	)
	return ntStatusToError(r0)
}

func ntDirectoryCall(handle uintptr, ioStatusBlock *IoStatusBlock, buffer []byte, restartScan bool) error {
	status, _, _ := ntQueryDirectoryFile.Call(
		handle,
		0,
		0,
		0,
		uintptr(unsafe.Pointer(ioStatusBlock)), //nolint:gosec
		uintptr(unsafe.Pointer(&buffer[0])),    //nolint:gosec
		uintptr(len(buffer)),
		uintptr(1),
		uintptr(0),
		0,
		uintptr(boolToInt(restartScan)),
	)

	switch status {
	case 0:
		return nil
	case statusNoMoreFiles:
		return os.ErrProcessDone
	case statusPending:
		return fmt.Errorf("unexpected STATUS_PENDING with synchronous I/O")
	default:
		return fmt.Errorf("NtQueryDirectoryFile failed with status: 0x%x", status)
	}
}
