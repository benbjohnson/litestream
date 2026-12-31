//go:build linux

package file

import (
	"errors"
	"io"
	"os"

	"golang.org/x/sys/unix"

	"github.com/benbjohnson/litestream/internal"
)

const cloneSupported = true

var linuxIoctlFileClone = unix.IoctlFileClone

func writeTempLTXFile(tmpFilename string, srcFile *os.File, fullReader io.Reader, fileInfo os.FileInfo) (f *os.File, err error) {
	if srcFile == nil {
		return copyTempLTXFile(tmpFilename, fullReader, fileInfo)
	}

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

	cloneErr := cloneIntoFile(f, srcFile)
	if cloneErr == nil {
		return f, nil
	}
	// Skip truncate/seek when the kernel rejected FICLONE up front
	// (e.g. ext4 EOPNOTSUPP or cross-device EXDEV) without modifying f.
	if !errors.Is(cloneErr, unix.EOPNOTSUPP) && !errors.Is(cloneErr, unix.EXDEV) {
		if err = f.Truncate(0); err != nil {
			return nil, err
		}
		if _, err = f.Seek(0, io.SeekStart); err != nil {
			return nil, err
		}
	}

	if _, err = io.Copy(f, fullReader); err != nil {
		return nil, err
	}
	return f, nil
}

func cloneIntoFile(dst, src *os.File) error {
	dstConn, err := dst.SyscallConn()
	if err != nil {
		return err
	}
	srcConn, err := src.SyscallConn()
	if err != nil {
		return err
	}

	var cloneErr error
	var srcCtrlErr error
	dstCtrlErr := dstConn.Control(func(dstFd uintptr) {
		srcCtrlErr = srcConn.Control(func(srcFd uintptr) {
			cloneErr = linuxIoctlFileClone(int(dstFd), int(srcFd))
		})
	})
	if dstCtrlErr != nil {
		return dstCtrlErr
	}
	if srcCtrlErr != nil {
		return srcCtrlErr
	}
	return cloneErr
}
