//go:build windows

package main

import (
	"os"
	"os/exec"
)

func matchesExpectedExecSignal(exitErr *exec.ExitError, forwarded []os.Signal, forced bool) bool {
	if exitErr == nil {
		return false
	}
	return (forced || len(forwarded) > 0) && exitErr.ExitCode() == -1
}
