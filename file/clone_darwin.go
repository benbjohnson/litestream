//go:build darwin

package file

import (
	"bytes"
	"errors"
	"io"
	"os"

	"golang.org/x/sys/unix"

	"github.com/benbjohnson/litestream/internal"
)

const cloneSupported = true

var darwinFclonefileat = unix.Fclonefileat

func writeTempLTXFile(tmpFilename string, srcFile *os.File, fullReader io.Reader, fileInfo os.FileInfo) (*os.File, error) {
	if srcFile != nil {
		if f, err := cloneTempLTXFile(tmpFilename, srcFile, fileInfo); err == nil {
			return f, nil
		}
	}
	return copyTempLTXFile(tmpFilename, fullReader, fileInfo)
}

func cloneTempLTXFile(tmpFilename string, srcFile *os.File, fileInfo os.FileInfo) (f *os.File, err error) {
	// Derive the target permission mode from the kernel using internal.CreateFile
	// when fileInfo is provided, matching the streaming path's umask semantics
	// without mutating the process-wide umask.
	mode := os.FileMode(0600)
	if fileInfo != nil {
		probe, err := internal.CreateFile(tmpFilename, fileInfo)
		if err != nil {
			return nil, err
		}
		fi, statErr := probe.Stat()
		_ = probe.Close()
		_ = os.Remove(tmpFilename)
		if statErr != nil {
			return nil, statErr
		}
		mode = fi.Mode().Perm()
	}

	srcConn, err := srcFile.SyscallConn()
	if err != nil {
		return nil, err
	}

	clone := func() error {
		var cloneErr error
		if ctrlErr := srcConn.Control(func(srcFd uintptr) {
			cloneErr = darwinFclonefileat(int(srcFd), unix.AT_FDCWD, tmpFilename, unix.CLONE_NOOWNERCOPY)
		}); ctrlErr != nil {
			return ctrlErr
		}
		return cloneErr
	}

	err = clone()
	if errors.Is(err, unix.EEXIST) {
		if rmErr := os.Remove(tmpFilename); rmErr != nil && !os.IsNotExist(rmErr) {
			return nil, rmErr
		}
		err = clone()
	}
	if err != nil {
		return nil, err
	}

	defer func() {
		if err != nil {
			if f != nil {
				_ = f.Close()
				f = nil
			}
			_ = os.Remove(tmpFilename)
		}
	}()

	f, err = os.OpenFile(tmpFilename, os.O_RDONLY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}

	if err = f.Chmod(mode); err != nil {
		return nil, err
	}

	if err = removeXattrs(f); err != nil {
		return nil, err
	}

	uid, gid := internal.Fileinfo(fileInfo)
	_ = f.Chown(uid, gid)

	return f, nil
}

func removeXattrs(f *os.File) error {
	conn, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var xattrErr error
	if ctrlErr := conn.Control(func(fd uintptr) {
		sz, err := unix.Flistxattr(int(fd), nil)
		if err != nil {
			if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EOPNOTSUPP) {
				return
			}
			xattrErr = err
			return
		}
		if sz == 0 {
			return
		}
		buf := make([]byte, sz)
		sz, err = unix.Flistxattr(int(fd), buf)
		if err != nil {
			xattrErr = err
			return
		}
		for _, name := range bytes.Split(buf[:sz], []byte{0}) {
			if len(name) == 0 {
				continue
			}
			if err := unix.Fremovexattr(int(fd), string(name)); err != nil &&
				!errors.Is(err, unix.ENOATTR) &&
				!errors.Is(err, unix.EPERM) &&
				!errors.Is(err, unix.EACCES) {
				xattrErr = err
				return
			}
		}
	}); ctrlErr != nil {
		return ctrlErr
	}
	return xattrErr
}
