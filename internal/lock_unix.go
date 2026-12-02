//go:build aix || darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris

package internal

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"golang.org/x/sys/unix"
)

const (
	sqlitePendingByte      = 0x40000000
	sqliteSharedFirst      = sqlitePendingByte + 2
	sqliteSharedSize       = 510
	sqliteLockPollInterval = 10 * time.Millisecond
)

// LockFileExclusive acquires SQLite's PENDING and SHARED-range exclusive byte
// locks on f, polling until the locks are acquired or ctx is done.
func LockFileExclusive(ctx context.Context, f *os.File) error {
	fd := int(f.Fd())
	for _, region := range []struct{ start, size int64 }{{sqlitePendingByte, 1}, {sqliteSharedFirst, sqliteSharedSize}} {
		for {
			if err := ctx.Err(); err != nil {
				return lockRegionError(fd, region.start, region.size, err)
			}
			err := setFcntlLock(fd, unix.F_WRLCK, region.start, region.size)
			if err == nil {
				break
			}
			if !errors.Is(err, unix.EACCES) && !errors.Is(err, unix.EAGAIN) && !errors.Is(err, unix.EINTR) {
				return lockRegionError(fd, region.start, region.size, err)
			}
			select {
			case <-ctx.Done():
				return lockRegionError(fd, region.start, region.size, ctx.Err())
			case <-time.After(sqliteLockPollInterval):
			}
		}
	}
	return nil
}

func lockRegionError(fd int, start, size int64, err error) error {
	if start == sqliteSharedFirst {
		err = errors.Join(err, setFcntlLock(fd, unix.F_UNLCK, sqlitePendingByte, 1))
	}
	return fmt.Errorf("lock database byte range %d..%d: %w", start, start+size-1, err)
}

func UnlockFile(f *os.File) error {
	fd := int(f.Fd())
	err1 := setFcntlLock(fd, unix.F_UNLCK, sqliteSharedFirst, sqliteSharedSize)
	err2 := setFcntlLock(fd, unix.F_UNLCK, sqlitePendingByte, 1)
	return errors.Join(err1, err2)
}

func setFcntlLock(fd int, lockType int16, start int64, length int64) error {
	flock := unix.Flock_t{
		Type:   lockType,
		Whence: 0,
		Start:  start,
		Len:    length,
	}
	return unix.FcntlFlock(uintptr(fd), unix.F_SETLK, &flock)
}
