//go:build !windows

package litestream

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

const maintLockFilename = ".maint.lock"

func acquireSharedMaintLock(metaPath string) (*os.File, error) {
	if err := os.MkdirAll(metaPath, 0o700); err != nil {
		return nil, fmt.Errorf("create meta directory for lock: %w", err)
	}
	f, err := os.OpenFile(filepath.Join(metaPath, maintLockFilename), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open maintenance lock: %w", err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("database metadata is locked by another maintenance operation")
		}
		return nil, fmt.Errorf("acquire shared maintenance lock: %w", err)
	}
	return f, nil
}

func acquireExclusiveMaintLock(metaPath string) (*os.File, error) {
	if err := os.MkdirAll(metaPath, 0o700); err != nil {
		return nil, fmt.Errorf("create meta directory for lock: %w", err)
	}
	f, err := os.OpenFile(filepath.Join(metaPath, maintLockFilename), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open maintenance lock: %w", err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("cannot perform offline maintenance while database is open in another process or handle")
		}
		return nil, fmt.Errorf("acquire exclusive maintenance lock: %w", err)
	}
	return f, nil
}

func releaseMaintLock(f *os.File) {
	if f == nil {
		return
	}
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	_ = f.Close()
}
