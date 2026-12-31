//go:build windows

package agent

import (
	"errors"
	"fmt"
	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
)

const ioctlStorageQueryProperty = uint32(0x2D1400)

type storagePropertyID int32

const (
	storageDeviceProperty           storagePropertyID = 0
	storageAdapterProperty          storagePropertyID = 1
	storageDeviceIDProperty         storagePropertyID = 2
	storageDeviceUniqueIDProperty   storagePropertyID = 3
	storageDeviceWriteCacheProperty storagePropertyID = 4
	storageMiniportProperty         storagePropertyID = 5
	storageAccessAlignmentProperty  storagePropertyID = 6
)

type storageQueryType int32

const (
	propertyStandardQuery   storageQueryType = 0
	propertyExistsQuery     storageQueryType = 1
	propertyMaskQuery       storageQueryType = 2
	propertyQueryMaxDefined storageQueryType = 3
)

type storageBusType uint32

const (
	busTypeUnknown storageBusType = 0x00
	busTypeScsi    storageBusType = 0x01
	busTypeAtapi   storageBusType = 0x02
	busTypeAta     storageBusType = 0x03
	busType1394    storageBusType = 0x04
	busTypeSsa     storageBusType = 0x05
	busTypeFibre   storageBusType = 0x06
	busTypeUsb     storageBusType = 0x07
	busTypeRAID    storageBusType = 0x08
	busTypeiScsi   storageBusType = 0x09
	busTypeSas     storageBusType = 0x0A
	busTypeSata    storageBusType = 0x0B
	busTypeSd      storageBusType = 0x0C
	busTypeMmc     storageBusType = 0x0D
	busTypeNvme    storageBusType = 0x11
)

type storagePropertyQuery struct {
	PropertyID           storagePropertyID
	QueryType            storageQueryType
	AdditionalParameters [1]byte
}

type storageDeviceDescriptor struct {
	Version               uint32
	Size                  uint32
	DeviceType            byte
	DeviceTypeModifier    byte
	RemovableMedia        byte
	CommandQueueing       byte
	VendorIDOffset        uint32
	ProductIDOffset       uint32
	ProductRevisionOffset uint32
	SerialNumberOffset    uint32
	BusType               storageBusType
	RawPropertiesLength   uint32
	RawDeviceProperties   [1]byte
}

func getDriveTypeString(dt uint32) string {
	switch dt {
	case windows.DRIVE_UNKNOWN:
		return "Unknown"
	case windows.DRIVE_NO_ROOT_DIR:
		return "No Root Directory"
	case windows.DRIVE_REMOVABLE:
		return "Removable"
	case windows.DRIVE_FIXED:
		return "Fixed"
	case windows.DRIVE_REMOTE:
		return "Network"
	case windows.DRIVE_CDROM:
		return "CD-ROM"
	case windows.DRIVE_RAMDISK:
		return "RAM Disk"
	default:
		return "Unknown"
	}
}

func getBusType(driveLetter string) (storageBusType, error) {
	volumePath := fmt.Sprintf("\\\\.\\%s:", driveLetter)
	volumePathUtf16, err := windows.UTF16PtrFromString(volumePath)
	if err != nil {
		return busTypeUnknown, fmt.Errorf("failed to create UTF16 pointer for %s: %w", volumePath, err)
	}

	handle, err := windows.CreateFile(
		volumePathUtf16,
		0,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE,
		nil,
		windows.OPEN_EXISTING,
		windows.FILE_ATTRIBUTE_NORMAL,
		0,
	)
	if err != nil {
		if errno, ok := errors.AsType[windows.Errno](err); ok {
			if errno == windows.ERROR_NOT_READY || errno == windows.ERROR_ACCESS_DENIED || errno == windows.ERROR_SHARING_VIOLATION {
				return busTypeUnknown, fmt.Errorf("drive %s not ready, access denied, or sharing violation: %w", driveLetter, err)
			}
		}
		return busTypeUnknown, fmt.Errorf("CreateFile failed for %s: %w", volumePath, err)
	}
	defer func() { _ = windows.CloseHandle(handle) }()

	var propertyQuery storagePropertyQuery
	propertyQuery.PropertyID = storageDeviceProperty
	propertyQuery.QueryType = propertyStandardQuery

	bufferSize := uint32(1024)
	outBuffer := make([]byte, bufferSize)
	var bytesReturned uint32

	err = windows.DeviceIoControl(
		handle,
		ioctlStorageQueryProperty,
		(*byte)(unsafe.Pointer(&propertyQuery)), //nolint:gosec
		uint32(unsafe.Sizeof(propertyQuery)),
		&outBuffer[0],
		bufferSize,
		&bytesReturned,
		nil,
	)

	if err != nil {
		if errno, ok := errors.AsType[windows.Errno](err); ok && errno == windows.ERROR_INVALID_FUNCTION {
			return busTypeUnknown, fmt.Errorf("DeviceIoControl returned ERROR_INVALID_FUNCTION for %s (unsupported device?): %w", volumePath, err)
		}
		return busTypeUnknown, fmt.Errorf("DeviceIoControl failed for %s: %w", volumePath, err)
	}

	if bytesReturned < uint32(unsafe.Sizeof(storageDeviceDescriptor{})) {
		return busTypeUnknown, fmt.Errorf("DeviceIoControl returned insufficient data (%d bytes) for %s", bytesReturned, volumePath)
	}

	descriptor := (*storageDeviceDescriptor)(unsafe.Pointer(&outBuffer[0])) //nolint:gosec

	return descriptor.BusType, nil
}

// GetLocalDrives returns a slice of DriveInfo containing detailed information about each local drive
func GetLocalDrives() ([]fswire.DriveInfo, error) {
	var drives []fswire.DriveInfo

	for _, drive := range "ABCDEFGHIJKLMNOPQRSTUVWXYZ" {
		driveLetter := string(drive)
		path := fmt.Sprintf("%s:\\", driveLetter)
		pathUtf16, err := windows.UTF16PtrFromString(path)
		if err != nil {
			continue
		}

		driveType := windows.GetDriveType(pathUtf16)
		if driveType == windows.DRIVE_NO_ROOT_DIR || driveType == windows.DRIVE_UNKNOWN {
			continue
		}

		var (
			volumeNameStr string
			fileSystemStr string
			totalBytes    uint64
			freeBytes     uint64
		)

		var volumeName [windows.MAX_PATH + 1]uint16
		var fileSystemName [windows.MAX_PATH + 1]uint16
		err = windows.GetVolumeInformation(
			pathUtf16, &volumeName[0], uint32(len(volumeName)),
			nil, nil, nil, &fileSystemName[0], uint32(len(fileSystemName)),
		)
		if err == nil {
			volumeNameStr = windows.UTF16ToString(volumeName[:])
			fileSystemStr = windows.UTF16ToString(fileSystemName[:])
		}

		var totalFreeBytes uint64
		err = windows.GetDiskFreeSpaceEx(pathUtf16, nil, &totalBytes, &totalFreeBytes)
		if err == nil {
			freeBytes = totalFreeBytes
		}

		usedBytes := uint64(0)
		if totalBytes > freeBytes {
			usedBytes = totalBytes - freeBytes
		}

		totalHuman := fswire.HumanizeBytes(totalBytes)
		usedHuman := fswire.HumanizeBytes(usedBytes)
		freeHuman := fswire.HumanizeBytes(freeBytes)

		driveTypeStr := getDriveTypeString(driveType)

		switch driveType {
		case windows.DRIVE_FIXED:
			busType, busErr := getBusType(driveLetter)

			if busErr != nil {
				var errno windows.Errno
				isErrno := errors.As(busErr, &errno)

				if isErrno && (errno == windows.ERROR_NOT_READY || errno == windows.ERROR_SHARING_VIOLATION) {
					driveTypeStr = "Fixed (Error)"
				} else {
					driveTypeStr = "Virtual"
				}
			} else {
				switch busType {
				case busTypeUsb:
					driveTypeStr = "External (USB)"
				case busTypeSata, busTypeNvme, busTypeSas, busTypeAta, busTypeScsi, busTypeRAID:
					driveTypeStr = "Internal (Fixed)"
				case busTypeUnknown:
					driveTypeStr = "Virtual"
				default:
					driveTypeStr = "Virtual"
				}
			}
		case windows.DRIVE_REMOVABLE:
			busType, busErr := getBusType(driveLetter)
			if busErr == nil {
				switch busType {
				case busTypeUsb:
					driveTypeStr = "Removable (USB)"
				case busTypeSd:
					driveTypeStr = "Removable (SD)"
				case busTypeMmc:
					driveTypeStr = "Removable (MMC)"
				default:
				}
			}
		}

		volumeNameStr = strings.TrimRight(volumeNameStr, "\x00")
		fileSystemStr = strings.TrimRight(fileSystemStr, "\x00")

		drives = append(drives, fswire.DriveInfo{
			Letter:     driveLetter,
			Type:       driveTypeStr,
			VolumeName: volumeNameStr,
			FileSystem: fileSystemStr,
			TotalBytes: totalBytes,
			UsedBytes:  usedBytes,
			FreeBytes:  freeBytes,
			Total:      totalHuman,
			Used:       usedHuman,
			Free:       freeHuman,
		})
	}

	return drives, nil
}
