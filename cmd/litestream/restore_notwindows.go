//go:build !windows

package main

import (
	"os"
	"os/exec"
	"slices"
	"syscall"
)

func matchesExpectedExecSignal(exitErr *exec.ExitError, forwarded []os.Signal, forced bool) bool {
	if exitErr == nil || exitErr.ProcessState == nil {
		return false
	}
	ws, ok := exitErr.Sys().(syscall.WaitStatus)
	if !ok || !ws.Signaled() {
		return false
	}
	got := ws.Signal()
	if forced && got == syscall.SIGKILL {
		return true
	}
	return slices.Contains(forwarded, os.Signal(got))
}
