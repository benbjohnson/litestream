//go:build unix

package benchmark

import (
	"os"
	"runtime"
	"syscall"
)

// PeakRSSBytes returns the child process peak resident set size in bytes
// reported by wait4/rusage, or 0 if unavailable.
func PeakRSSBytes(ps *os.ProcessState) int64 {
	if ps == nil {
		return 0
	}
	ru, ok := ps.SysUsage().(*syscall.Rusage)
	if !ok || ru == nil || ru.Maxrss <= 0 {
		return 0
	}
	// On macOS (darwin), ru_maxrss is in bytes; on Linux and BSDs it is in KiB.
	if runtime.GOOS == "darwin" {
		return int64(ru.Maxrss)
	}
	return int64(ru.Maxrss) * 1024
}
