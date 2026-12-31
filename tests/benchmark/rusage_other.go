//go:build !unix

package benchmark

import "os"

// PeakRSSBytes returns 0 on platforms without Unix wait4 rusage reporting.
func PeakRSSBytes(_ *os.ProcessState) int64 {
	return 0
}
