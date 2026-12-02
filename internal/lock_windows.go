//go:build windows

package internal

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"golang.org/x/sys/windows"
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
	h := windows.Handle(f.Fd())
	for _, region := range []struct{ start, size uint32 }{{sqlitePendingByte, 1}, {sqliteSharedFirst, sqliteSharedSize}} {
		ol := windows.Overlapped{Offset: region.start}
		for {
			if err := ctx.Err(); err != nil {
				return lockRegionError(h, region.start, region.size, err)
			}
			err := windows.LockFileEx(h, windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, region.size, 0, &ol)
			if err == nil {
				break
			}
			if !errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
				return lockRegionError(h, region.start, region.size, err)
			}
			select {
			case <-ctx.Done():
				return lockRegionError(h, region.start, region.size, ctx.Err())
			case <-time.After(sqliteLockPollInterval):
			}
		}
	}
	return nil
}

func lockRegionError(h windows.Handle, start, size uint32, err error) error {
	if start == sqliteSharedFirst {
		pendingOL := windows.Overlapped{Offset: sqlitePendingByte}
		err = errors.Join(err, windows.UnlockFileEx(h, 0, 1, 0, &pendingOL))
	}
	return fmt.Errorf("lock database byte range %d..%d: %w", start, start+size-1, err)
}

func UnlockFile(f *os.File) error {
	h := windows.Handle(f.Fd())

	sharedOL := windows.Overlapped{Offset: sqliteSharedFirst}
	err1 := windows.UnlockFileEx(h, 0, sqliteSharedSize, 0, &sharedOL)

	pendingOL := windows.Overlapped{Offset: sqlitePendingByte}
	err2 := windows.UnlockFileEx(h, 0, 1, 0, &pendingOL)

	return errors.Join(err1, err2)
}
