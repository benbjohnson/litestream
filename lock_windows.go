//go:build windows

package litestream

import "os"

func acquireSharedMaintLock(string) (*os.File, error)    { return nil, nil }
func acquireExclusiveMaintLock(string) (*os.File, error) { return nil, nil }
func releaseMaintLock(*os.File)                          {}
