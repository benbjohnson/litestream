//go:build darwin

package file

import (
	"errors"
	"io"
	"os"

	"golang.org/x/sys/unix"

	"github.com/benbjohnson/litestream/internal"
)

func writeTempLTXFile(tmpFilename string, srcFile *os.File, fullReader io.Reader, fileInfo os.FileInfo) (*os.File, error) {
	if srcFile != nil {
		f, err := cloneTempLTXFile(tmpFilename, srcFile, fileInfo)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, errCloneUnsupported) {
			return nil, err
		}
	}
	return copyTempLTXFile(tmpFilename, fullReader, fileInfo)
}

func cloneTempLTXFile(tmpFilename string, srcFile *os.File, fileInfo os.FileInfo) (f *os.File, err error) {
	srcConn, err := srcFile.SyscallConn()
	if err != nil {
		return nil, errCloneUnsupported
	}

	clone := func() error {
		var cloneErr error
		if ctrlErr := srcConn.Control(func(srcFd uintptr) {
			cloneErr = unix.Fclonefileat(int(srcFd), unix.AT_FDCWD, tmpFilename, unix.CLONE_NOOWNERCOPY)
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
		if isCloneFallbackErr(err) {
			return nil, errCloneUnsupported
		}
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

	f, err = os.Open(tmpFilename)
	if err != nil {
		return nil, err
	}

	mode := os.FileMode(0600)
	if fileInfo != nil {
		mode = fileInfo.Mode().Perm()
	}
	if err = f.Chmod(mode); err != nil {
		return nil, err
	}

	uid, gid := internal.Fileinfo(fileInfo)
	_ = f.Chown(uid, gid)

	return f, nil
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
		errors.Is(err, unix.EDEADLK)
}
