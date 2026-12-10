package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"time"

	_ "golang.org/x/crypto/x509roots/fallback"

	"github.com/benbjohnson/litestream"
	litestreams3 "github.com/benbjohnson/litestream/s3"
)

const (
	defaultAcquireRetryInterval = time.Second
	defaultReleaseTimeout       = 10 * time.Second
)

var (
	ErrLeaseURLRequired      = errors.New("lease url required")
	ErrCommandRequired       = errors.New("command required")
	ErrInvalidLeaseTTL       = errors.New("lease ttl must be greater than 0")
	ErrInvalidHeartbeat      = errors.New("lease heartbeat must be greater than 0 and less than ttl")
	ErrInvalidAcquireTimeout = errors.New("lease acquire timeout must be >= 0")
	ErrInvalidRetryInterval  = errors.New("lease retry interval must be greater than 0")
)

type Main struct {
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer

	signals       <-chan os.Signal
	newLeaser     func(context.Context, string) (litestream.Leaser, error)
	signalProcess func(*exec.Cmd, os.Signal) error
}

func NewMain() *Main {
	return &Main{
		Stdin:         os.Stdin,
		Stdout:        os.Stdout,
		Stderr:        os.Stderr,
		newLeaser:     newS3Leaser,
		signalProcess: signalProcess,
	}
}

func main() {
	m := NewMain()
	if err := m.Run(context.Background(), os.Args[1:]); errors.Is(err, flag.ErrHelp) {
		os.Exit(0)
	} else if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "Error: %s\n", err)
		os.Exit(exitCode(err))
	}
}

func exitCode(err error) int {
	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
		if code := exitErr.ExitCode(); code >= 0 {
			return code
		}
	}
	return 1
}

type runConfig struct {
	leaseURL       string
	ttl            time.Duration
	heartbeat      time.Duration
	acquireTimeout time.Duration
	retryInterval  time.Duration
	owner          string
	command        []string
}

func (m *Main) Run(ctx context.Context, args []string) error {
	config, err := m.parseFlags(args)
	if err != nil {
		return err
	}

	leaser, err := m.newLeaser(ctx, config.leaseURL)
	if err != nil {
		return fmt.Errorf("create s3 leaser: %w", err)
	}
	if l, ok := leaser.(*litestreams3.Leaser); ok {
		l.TTL = config.ttl
		if config.owner != "" {
			l.Owner = config.owner
		}
	}

	sigCh, stopSignals := m.signalChan()
	defer stopSignals()

	acquireCtx, stopAcquireSignalWatch := contextWithSignal(ctx, sigCh)
	lease, err := acquireLease(acquireCtx, leaser, config.acquireTimeout, config.retryInterval)
	if sig, ok := stopAcquireSignalWatch(); ok {
		return errors.Join(fmt.Errorf("signal received while acquiring lease: %s", sig), releaseLease(leaser, lease))
	}
	if err != nil {
		return errors.Join(err, releaseLease(leaser, lease))
	}

	process := exec.CommandContext(ctx, config.command[0], config.command[1:]...)
	configureProcess(process)
	process.Stdin = m.Stdin
	process.Stdout = m.Stdout
	process.Stderr = m.Stderr
	if err := process.Start(); err != nil {
		return errors.Join(fmt.Errorf("start command: %w", err), releaseLease(leaser, lease))
	}

	waitCh := make(chan error, 1)
	go func() {
		waitCh <- process.Wait()
	}()

	renewCtx, cancelRenew := context.WithCancel(ctx)
	renewErrCh := make(chan error, 1)
	renewDone := make(chan struct{})
	go func() {
		defer close(renewDone)
		var renewErr error
		lease, renewErr = renewLease(renewCtx, leaser, lease, config.heartbeat)
		if renewErr != nil {
			renewErrCh <- renewErr
		}
	}()

	err, exited := m.waitForProcess(ctx, process, waitCh, renewErrCh, sigCh)
	if killErr := m.signalProc(process, os.Kill); killErr != nil && !errors.Is(killErr, os.ErrProcessDone) {
		exited = false
		err = errors.Join(err, fmt.Errorf("kill command group: %w", killErr))
	}
	cancelRenew()
	<-renewDone
	select {
	case renewErr := <-renewErrCh:
		err = errors.Join(err, renewErr)
	default:
	}

	if !exited || errors.Is(err, litestream.ErrLeaseNotHeld) {
		return err
	}
	return errors.Join(err, releaseLease(leaser, lease))
}

func (m *Main) parseFlags(args []string) (runConfig, error) {
	config := runConfig{
		ttl:           litestreams3.DefaultLeaseTTL,
		retryInterval: defaultAcquireRetryInterval,
	}

	fs := flag.NewFlagSet("s3lease", flag.ContinueOnError)
	fs.SetOutput(m.Stderr)
	fs.StringVar(&config.leaseURL, "url", "", "S3 replica URL used as the lease location")
	fs.DurationVar(&config.ttl, "ttl", config.ttl, "lease time-to-live")
	fs.DurationVar(&config.heartbeat, "heartbeat", 0, "lease renewal interval; defaults to half of ttl")
	fs.DurationVar(&config.acquireTimeout, "acquire-timeout", 0, "maximum time to wait for the lease; 0 waits forever")
	fs.DurationVar(&config.retryInterval, "retry-interval", config.retryInterval, "delay between lease acquisition attempts")
	fs.StringVar(&config.owner, "owner", "", "lease owner identifier")
	fs.Usage = func() { m.Usage() }

	if err := fs.Parse(args); err != nil {
		return config, err
	}

	config.command = fs.Args()
	if config.heartbeat == 0 {
		config.heartbeat = config.ttl / 2
	}
	if err := config.Validate(); err != nil {
		return config, err
	}
	return config, nil
}

func (c runConfig) Validate() error {
	if c.leaseURL == "" {
		return ErrLeaseURLRequired
	}
	if len(c.command) == 0 {
		return ErrCommandRequired
	}
	if c.ttl <= 0 {
		return ErrInvalidLeaseTTL
	}
	if c.heartbeat <= 0 || c.heartbeat >= c.ttl {
		return ErrInvalidHeartbeat
	}
	if c.acquireTimeout < 0 {
		return ErrInvalidAcquireTimeout
	}
	if c.retryInterval <= 0 {
		return ErrInvalidRetryInterval
	}
	return nil
}

func (m *Main) Usage() {
	fmt.Fprint(m.Stderr, `
s3lease runs a command while holding a distributed S3 lease.

Usage:

	s3lease -url S3_URL [arguments] COMMAND [ARG...]

Arguments:

	-url URL
	    S3 replica URL used as the lease location. The lock is stored as
	    lock.json under the URL path.

	-ttl DURATION
	    Lease time-to-live. Defaults to 30s.

	-heartbeat DURATION
	    Lease renewal interval. Defaults to half of -ttl.

	-acquire-timeout DURATION
	    Maximum time to wait for the lease. Defaults to 0, which waits forever.

	-retry-interval DURATION
	    Delay between lease acquisition attempts. Defaults to 1s.

	-owner NAME
	    Lease owner identifier. Defaults to hostname:pid.

Example:

	s3lease -url s3://my-bucket/db litestream replicate -config /etc/litestream.yml

Note:

	s3lease provides best-effort process supervision, not storage-enforced
	fencing. Supervisor suspension or SIGKILL, escaped descendant processes,
	or in-flight uploads during lease renewal loss can still overlap after
	the lease expires.

`[1:])
}

func (m *Main) signalChan() (<-chan os.Signal, func()) {
	if m.signals != nil {
		return m.signals, func() {}
	}
	return notifySignals()
}

func (m *Main) signalProc(cmd *exec.Cmd, sig os.Signal) error {
	if m.signalProcess != nil {
		return m.signalProcess(cmd, sig)
	}
	return signalProcess(cmd, sig)
}

func newS3Leaser(ctx context.Context, rawURL string) (litestream.Leaser, error) {
	client, err := litestream.NewReplicaClientFromURL(rawURL)
	if err != nil {
		return nil, err
	}

	s3Client, ok := client.(*litestreams3.ReplicaClient)
	if !ok {
		return nil, fmt.Errorf("lease url must use s3 scheme")
	}
	return s3Client.NewLeaser(ctx)
}

func acquireLease(ctx context.Context, leaser litestream.Leaser, timeout, retryInterval time.Duration) (*litestream.Lease, error) {
	acquireCtx := ctx
	cancel := func() {}
	if timeout > 0 {
		acquireCtx, cancel = context.WithTimeout(ctx, timeout)
	}
	defer cancel()

	for {
		if err := acquireCtx.Err(); err != nil {
			return nil, fmt.Errorf("acquire lease: %w", err)
		}

		lease, err := leaser.AcquireLease(acquireCtx)
		if err == nil {
			if lease.IsExpired() {
				return lease, fmt.Errorf("acquire lease: %w", litestream.ErrLeaseNotHeld)
			}
			return lease, nil
		}

		existsErr, ok := errors.AsType[*litestream.LeaseExistsError](err)
		if !ok {
			return nil, fmt.Errorf("acquire lease: %w", err)
		}

		wait := retryInterval
		if !existsErr.ExpiresAt.IsZero() {
			if until := time.Until(existsErr.ExpiresAt); until > 0 && until < wait {
				wait = until
			}
		}

		timer := time.NewTimer(wait)
		select {
		case <-acquireCtx.Done():
			timer.Stop()
			return nil, fmt.Errorf("acquire lease: %w", acquireCtx.Err())
		case <-timer.C:
		}
	}
}

func renewLease(ctx context.Context, leaser litestream.Leaser, lease *litestream.Lease, heartbeat time.Duration) (*litestream.Lease, error) {
	ticker := time.NewTicker(heartbeat)
	defer ticker.Stop()

	for {
		renewCtx, cancel := context.WithDeadline(ctx, lease.ExpiresAt)
		select {
		case <-renewCtx.Done():
			cancel()
			if ctx.Err() != nil {
				return lease, nil
			}
			return lease, fmt.Errorf("renew lease: %w", litestream.ErrLeaseNotHeld)
		case <-ticker.C:
		}

		nextLease, err := leaser.RenewLease(renewCtx, lease)
		expired := !time.Now().Before(lease.ExpiresAt)
		cancel()
		if ctx.Err() != nil {
			if err == nil && nextLease != nil {
				return nextLease, nil
			}
			if errors.Is(err, ctx.Err()) {
				return lease, nil
			}
			return lease, fmt.Errorf("renew lease: %w", err)
		}
		if expired {
			if err == nil && nextLease != nil {
				return nextLease, fmt.Errorf("renew lease: %w", litestream.ErrLeaseNotHeld)
			}
			if err != nil && !errors.Is(err, context.DeadlineExceeded) {
				return lease, errors.Join(fmt.Errorf("renew lease: %w", litestream.ErrLeaseNotHeld), fmt.Errorf("renew lease: %w", err))
			}
			return lease, fmt.Errorf("renew lease: %w", litestream.ErrLeaseNotHeld)
		}
		if err != nil {
			return lease, fmt.Errorf("renew lease: %w", err)
		}
		if nextLease == nil {
			return lease, fmt.Errorf("renew lease: %w", litestream.ErrLeaseNotHeld)
		}
		if !time.Now().Before(nextLease.ExpiresAt) {
			return nextLease, fmt.Errorf("renew lease: %w", litestream.ErrLeaseNotHeld)
		}
		lease = nextLease
	}
}

func (m *Main) waitForProcess(ctx context.Context, process *exec.Cmd, waitCh <-chan error, renewCh <-chan error, sigCh <-chan os.Signal) (error, bool) {
	signaled := false

	for {
		select {
		case err := <-waitCh:
			if err != nil {
				return fmt.Errorf("command exited: %w", err), true
			}
			return nil, true

		case err := <-renewCh:
			if err != nil {
				if killErr := m.signalProc(process, os.Kill); killErr != nil && !errors.Is(killErr, os.ErrProcessDone) {
					return errors.Join(err, fmt.Errorf("kill command: %w", killErr)), false
				}
				<-waitCh
				return err, true
			}

		case sig := <-sigCh:
			if signaled {
				if err := m.signalProc(process, os.Kill); err != nil && !errors.Is(err, os.ErrProcessDone) {
					return fmt.Errorf("kill command: %w", err), false
				}
				<-waitCh
				return fmt.Errorf("signal received: %s", sig), true
			}
			signaled = true
			if err := m.signalProc(process, sig); err != nil {
				if errors.Is(err, os.ErrProcessDone) {
					continue
				}
				sigErr := fmt.Errorf("signal command: %w", err)
				if killErr := m.signalProc(process, os.Kill); killErr != nil && !errors.Is(killErr, os.ErrProcessDone) {
					return errors.Join(sigErr, fmt.Errorf("kill command: %w", killErr)), false
				}
				<-waitCh
				return sigErr, true
			}

		case <-ctx.Done():
			if err := m.signalProc(process, os.Kill); err != nil && !errors.Is(err, os.ErrProcessDone) {
				return errors.Join(ctx.Err(), fmt.Errorf("kill command: %w", err)), false
			}
			<-waitCh
			return ctx.Err(), true
		}
	}
}

func releaseLease(leaser litestream.Leaser, lease *litestream.Lease) error {
	if lease == nil || lease.IsExpired() {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), defaultReleaseTimeout)
	defer cancel()

	if err := leaser.ReleaseLease(ctx, lease); err != nil {
		return fmt.Errorf("release lease: %w", err)
	}
	return nil
}

func contextWithSignal(ctx context.Context, sigCh <-chan os.Signal) (context.Context, func() (os.Signal, bool)) {
	if sigCh == nil {
		return ctx, func() (os.Signal, bool) { return nil, false }
	}

	signalCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	watchDone := make(chan struct{})
	sigOut := make(chan os.Signal, 1)

	go func() {
		defer close(watchDone)
		select {
		case sig := <-sigCh:
			sigOut <- sig
			cancel()
		case <-done:
		}
	}()

	return signalCtx, func() (os.Signal, bool) {
		close(done)
		<-watchDone
		cancel()
		select {
		case sig := <-sigOut:
			return sig, true
		default:
			return nil, false
		}
	}
}
