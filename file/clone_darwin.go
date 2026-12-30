//go:build darwin

package file

import (
	"bytes"
	"errors"
	"io"
	"os"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/benbjohnson/litestream/internal"
)

var (
	darwinFclonefileat = unix.Fclonefileat
	umaskMu            sync.Mutex
)

func writeTempLTXFile(tmpFilename string, srcFile *os.File, fullReader io.Reader, fileInfo os.FileInfo) (*os.File, error) {
	if srcFile != nil {
		if f, err := cloneTempLTXFile(tmpFilename, srcFile, fileInfo); err == nil {
			return f, nil
		}
	}
	return copyTempLTXFile(tmpFilename, fullReader, fileInfo)
}

func cloneTempLTXFile(tmpFilename string, srcFile *os.File, fileInfo os.FileInfo) (f *os.File, err error) {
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

	f, err = os.Open(tmpFilename)
	if err != nil {
		return nil, err
	}

	mode := os.FileMode(0600)
	if fileInfo != nil {
		mode = applyUmask(fileInfo.Mode().Perm())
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

// applyUmask masks mode with the current process umask to match os.OpenFile
// semantics in internal.CreateFile without widening permissions concurrently.
func applyUmask(mode os.FileMode) os.FileMode {
	if mode&0o077 == 0 {
		return mode
	}
	umaskMu.Lock()
	u := syscall.Umask(0o077)
	syscall.Umask(u)
	umaskMu.Unlock()
	return mode &^ os.FileMode(u)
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
			if err := unix.Fremovexattr(int(fd), string(name)); err != nil && !errors.Is(err, unix.ENOATTR) {
				xattrErr = err
				return
			}
		}
	}); ctrlErr != nil {
		return ctrlErr
	}
	return xattrErr
}
