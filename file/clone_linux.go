//go:build linux

package file

import (
	"errors"
	"io"
	"os"

	"golang.org/x/sys/unix"

	"github.com/benbjohnson/litestream/internal"
)

func writeTempLTXFile(tmpFilename string, srcFile *os.File, fullReader io.Reader, fileInfo os.FileInfo) (f *os.File, err error) {
	f, err = internal.CreateFile(tmpFilename, fileInfo)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = f.Close()
			f = nil
			_ = os.Remove(tmpFilename)
		}
	}()

	if srcFile != nil {
		err = cloneIntoFile(f, srcFile)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, errCloneUnsupported) {
			return nil, err
		}
		err = nil
	}

	if _, err = io.Copy(f, fullReader); err != nil {
		return nil, err
	}
	return f, nil
}

func cloneIntoFile(dst, src *os.File) error {
	dstConn, err := dst.SyscallConn()
	if err != nil {
		return errCloneUnsupported
	}
	srcConn, err := src.SyscallConn()
	if err != nil {
		return errCloneUnsupported
	}

	var cloneErr error
	var srcCtrlErr error
	dstCtrlErr := dstConn.Control(func(dstFd uintptr) {
		srcCtrlErr = srcConn.Control(func(srcFd uintptr) {
			cloneErr = unix.IoctlFileClone(int(dstFd), int(srcFd))
		})
	})
	if dstCtrlErr != nil || srcCtrlErr != nil {
		return errCloneUnsupported
	}
	if cloneErr != nil {
		if isCloneFallbackErr(cloneErr) {
			return errCloneUnsupported
		}
		return cloneErr
	}
	return nil
}

func isCloneFallbackErr(err error) bool {
	return errors.Is(err, unix.ENOTSUP) ||
		errors.Is(err, unix.EOPNOTSUPP) ||
		errors.Is(err, unix.EXDEV) ||
		errors.Is(err, unix.EINVAL) ||
		errors.Is(err, unix.ENOSYS) ||
		errors.Is(err, unix.EPERM) ||
		errors.Is(err, unix.EACCES) ||
		errors.Is(err, unix.EBADF) ||
		errors.Is(err, unix.EISDIR) ||
		errors.Is(err, unix.ETXTBSY)
}
