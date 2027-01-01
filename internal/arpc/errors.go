package arpc

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

const errnoErrorFormat = "syscall.Errno(%d)"

func (se *SerializableError) Error() string {
	return se.Message
}

type RemoteError struct {
	Err error
}

func (e *RemoteError) Error() string { return e.Err.Error() }

func (e *RemoteError) Unwrap() error { return e.Err }

func WrapError(err error) *SerializableError {
	if err == nil {
		return nil
	}

	serErr := SerializableError{
		ErrorType:     "unknown",
		Message:       err.Error(),
		OriginalError: err,
	}

	if pathErr, ok := errors.AsType[*os.PathError](err); ok {
		serErr.Op = pathErr.Op
		serErr.Path = pathErr.Path

		switch {
		case errors.Is(pathErr.Err, os.ErrNotExist):
			serErr.ErrorType = "os.ErrNotExist"
		case errors.Is(pathErr.Err, os.ErrPermission):
			serErr.ErrorType = "os.ErrPermission"
		case errors.Is(pathErr.Err, os.ErrProcessDone):
			serErr.ErrorType = "os.ErrProcessDone"
		default:
			if errno, ok := errors.AsType[syscall.Errno](pathErr.Err); ok {
				serErr.ErrorType = fmt.Sprintf(errnoErrorFormat, errno)
			} else {
				serErr.ErrorType = "os.PathError"
			}
		}
		return &serErr
	}

	errno, hasErrno := errors.AsType[syscall.Errno](err)
	if hasErrno && errors.Unwrap(err) == nil {
		serErr.ErrorType = fmt.Sprintf(errnoErrorFormat, errno)
		return &serErr
	}

	switch {
	case os.IsNotExist(err):
		serErr.ErrorType = "os.ErrNotExist"
	case os.IsPermission(err):
		serErr.ErrorType = "os.ErrPermission"
	case os.IsTimeout(err):
		serErr.ErrorType = "os.ErrTimeout"
	case errors.Is(err, os.ErrClosed):
		serErr.ErrorType = "os.ErrClosed"
	case errors.Is(err, os.ErrProcessDone):
		serErr.ErrorType = "os.ErrProcessDone"
	case hasErrno:
		serErr.ErrorType = fmt.Sprintf(errnoErrorFormat, errno)
	}

	return &serErr
}

func UnwrapError(serErr SerializableError) error {
	switch serErr.ErrorType {
	case "os.ErrNotExist":
		op := serErr.Op
		if op == "" {
			op = "open"
		}
		return &os.PathError{
			Op:   op,
			Path: serErr.Path,
			Err:  os.ErrNotExist,
		}
	case "os.ErrPermission":
		op := serErr.Op
		if op == "" {
			op = "open"
		}
		return &os.PathError{Op: op, Path: serErr.Path, Err: os.ErrPermission}
	case "os.ErrTimeout":
		return os.ErrDeadlineExceeded
	case "os.ErrClosed":
		return os.ErrClosed
	case "os.ErrProcessDone":
		return os.ErrProcessDone
	default:
		if serErr.Op != "" || serErr.Path != "" {
			op := serErr.Op
			if op == "" {
				op = "open"
			}
			return &os.PathError{Op: op, Path: serErr.Path, Err: errors.New(serErr.Message)}
		}
		return errors.New(serErr.Message)
	}
}
