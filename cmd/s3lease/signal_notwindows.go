//go:build !windows

package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"syscall"
	"time"
)

func notifySignals() (<-chan os.Signal, func()) {
	ch := make(chan os.Signal, 2)
	signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
	return ch, func() {
		signal.Stop(ch)
	}
}

func configureProcess(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return signalProcess(cmd, os.Kill) }
}

func signalProcess(cmd *exec.Cmd, signal os.Signal) error {
	if cmd == nil || cmd.Process == nil {
		return os.ErrProcessDone
	}
	sig, ok := signal.(syscall.Signal)
	if !ok {
		return fmt.Errorf("unsupported signal: %v", signal)
	}
	err := syscall.Kill(-cmd.Process.Pid, sig)
	if runtime.GOOS == "darwin" && errors.Is(err, syscall.EPERM) && sig == syscall.SIGKILL {
		// On macOS, kill(-pgid, SIGKILL) can transiently return EPERM while
		// remaining process group members are tearing down (P_WEXIT).
		for range 10 {
			time.Sleep(5 * time.Millisecond)
			err = syscall.Kill(-cmd.Process.Pid, sig)
			if !errors.Is(err, syscall.EPERM) {
				break
			}
		}
	}
	if errors.Is(err, syscall.ESRCH) {
		return os.ErrProcessDone
	}
	return err
}
