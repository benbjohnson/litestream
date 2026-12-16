package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/benbjohnson/litestream"
	litestreams3 "github.com/benbjohnson/litestream/s3"
)

func TestRunConfig_Validate(t *testing.T) {
	tests := []struct {
		name   string
		config runConfig
		err    error
	}{
		{
			name: "OK",
			config: runConfig{
				leaseURL:      "s3://bucket/path",
				ttl:           30 * time.Second,
				heartbeat:     15 * time.Second,
				retryInterval: time.Second,
				command:       []string{"litestream", "replicate"},
			},
		},
		{
			name: "MissingURL",
			config: runConfig{
				ttl:           30 * time.Second,
				heartbeat:     15 * time.Second,
				retryInterval: time.Second,
				command:       []string{"litestream"},
			},
			err: ErrLeaseURLRequired,
		},
		{
			name: "MissingCommand",
			config: runConfig{
				leaseURL:      "s3://bucket/path",
				ttl:           30 * time.Second,
				heartbeat:     15 * time.Second,
				retryInterval: time.Second,
			},
			err: ErrCommandRequired,
		},
		{
			name: "InvalidHeartbeat",
			config: runConfig{
				leaseURL:      "s3://bucket/path",
				ttl:           30 * time.Second,
				heartbeat:     30 * time.Second,
				retryInterval: time.Second,
				command:       []string{"litestream"},
			},
			err: ErrInvalidHeartbeat,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.config.Validate()
			if !errors.Is(err, tt.err) {
				t.Fatalf("Validate() error=%v, want %v", err, tt.err)
			}
		})
	}
}

func TestMain_ParseFlags_CommandKeepsFlags(t *testing.T) {
	m := NewMain()
	m.Stderr = io.Discard

	config, err := m.parseFlags([]string{
		"-url", "s3://bucket/path",
		"-ttl", "40s",
		"litestream", "replicate", "-config", "/tmp/litestream.yml",
	})
	if err != nil {
		t.Fatalf("parseFlags() error: %v", err)
	}

	if config.leaseURL != "s3://bucket/path" {
		t.Fatalf("leaseURL=%q, want s3://bucket/path", config.leaseURL)
	}
	if config.heartbeat != 20*time.Second {
		t.Fatalf("heartbeat=%v, want 20s", config.heartbeat)
	}
	if got, want := config.command, []string{"litestream", "replicate", "-config", "/tmp/litestream.yml"}; !slices.Equal(got, want) {
		t.Fatalf("command=%v, want %v", got, want)
	}
}

func TestAcquireLease_RetriesUntilAvailable(t *testing.T) {
	var attempts atomic.Int32
	leaser := &testLeaser{
		acquireFunc: func(ctx context.Context) (*litestream.Lease, error) {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if attempts.Add(1) == 1 {
				return nil, &litestream.LeaseExistsError{ExpiresAt: time.Now().Add(time.Millisecond)}
			}
			return &litestream.Lease{ETag: "etag-1", ExpiresAt: time.Now().Add(time.Minute)}, nil
		},
	}

	lease, err := acquireLease(t.Context(), leaser, 0, time.Millisecond)
	if err != nil {
		t.Fatalf("acquireLease() error: %v", err)
	}
	if lease.ETag != "etag-1" {
		t.Fatalf("lease.ETag=%q, want etag-1", lease.ETag)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("AcquireLease() calls=%d, want 2", got)
	}
}

func TestMain_Run_ReleasesLeaseAfterCommandExit(t *testing.T) {
	t.Setenv("S3LEASE_TEST_PROCESS", "exit")
	leaser := newTestLeaser()
	m := newTestMain(leaser)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := m.Run(ctx, testCommandArgs()); err != nil {
		t.Fatal(err)
	}
	if got := leaser.releaseN.Load(); got != 1 {
		t.Fatalf("ReleaseLease() calls=%d, want 1", got)
	}
}

func TestMain_Run_ReleasesLeaseAfterStartError(t *testing.T) {
	leaser := newTestLeaser()
	leaser.releaseErr = errors.New("release failed")
	m := newTestMain(leaser)
	err := m.Run(t.Context(), []string{"-url", "s3://bucket/path", filepath.Join(t.TempDir(), "missing-command")})
	if !errors.Is(err, os.ErrNotExist) || !errors.Is(err, leaser.releaseErr) {
		t.Fatalf("Run() error=%v, want start and release errors", err)
	}
	if got := leaser.releaseN.Load(); got != 1 {
		t.Fatalf("ReleaseLease() calls=%d, want 1", got)
	}
}

func TestMain_Run_KillsCommandWhenRenewFails(t *testing.T) {
	t.Setenv("S3LEASE_TEST_PROCESS", "wait")
	leaser := newTestLeaser()
	leaser.renewErr = litestream.ErrLeaseNotHeld
	leaser.releaseErr = errors.New("release failed")
	m := newTestMain(leaser)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := m.Run(ctx, testCommandArgs())
	if !errors.Is(err, litestream.ErrLeaseNotHeld) {
		t.Fatalf("Run() error=%v, want ErrLeaseNotHeld", err)
	}
	if errors.Is(err, leaser.releaseErr) {
		t.Fatalf("Run() error=%v, should not have called ReleaseLease after ErrLeaseNotHeld", err)
	}
	if ctx.Err() != nil {
		t.Fatal("command did not stop after renewal failure")
	}
	if got := leaser.releaseN.Load(); got != 0 {
		t.Fatalf("ReleaseLease() calls=%d, want 0", got)
	}
}

func TestMain_Run_ReleasesLeaseWhenSignalArrivesAfterAcquire(t *testing.T) {
	leaser := newTestLeaser()
	signals := make(chan os.Signal, 1)

	leaser.acquireFunc = func(ctx context.Context) (*litestream.Lease, error) {
		signals <- os.Interrupt
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for signal cancellation")
		}
		return &litestream.Lease{
			Generation: 1,
			ExpiresAt:  time.Now().Add(time.Minute),
			Owner:      "test",
			ETag:       "etag-1",
		}, nil
	}

	m := newTestMain(leaser)
	m.signals = signals
	var output bytes.Buffer
	m.Stdout = &output
	t.Setenv("S3LEASE_TEST_PROCESS", "exit")

	err := m.Run(t.Context(), testCommandArgs())
	if err == nil {
		t.Fatal("expected error")
	}
	if got := leaser.releaseN.Load(); got != 1 {
		t.Fatalf("ReleaseLease() calls=%d, want 1", got)
	}
	if output.Len() != 0 {
		t.Fatalf("command started after acquisition signal: %s", &output)
	}
}

func TestMain_Run_ForwardsSignal(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("os.Interrupt cannot be sent to a process on Windows")
	}
	t.Setenv("S3LEASE_TEST_PROCESS", "wait")
	leaser := newTestLeaser()
	leaser.renewed = make(chan struct{}, 1)
	m := newTestMain(leaser)
	signals := make(chan os.Signal, 1)
	m.signals = signals
	reader, writer := io.Pipe()
	defer reader.Close()
	defer writer.Close()
	m.Stdout = writer
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ready := make(chan bool, 1)
	go func() {
		scanner := bufio.NewScanner(reader)
		ready <- scanner.Scan() && scanner.Text() == "ready"
	}()
	errCh := make(chan error, 1)
	go func() { errCh <- m.Run(ctx, testCommandArgs()) }()
	select {
	case ok := <-ready:
		if !ok {
			cancel()
			<-errCh
			t.Fatal("child did not report readiness")
		}
	case <-ctx.Done():
		<-errCh
		t.Fatal("timed out waiting for child")
	}
	select {
	case <-leaser.renewed:
	case <-ctx.Done():
		<-errCh
		t.Fatal("timed out waiting for renewal")
	}
	signals <- os.Interrupt
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
	if leaser.releasedLease == nil || leaser.releasedLease.ETag != "etag-2" {
		t.Fatalf("released lease=%+v, want renewed lease", leaser.releasedLease)
	}
}

func TestProcessHarness(t *testing.T) {
	switch os.Getenv("S3LEASE_TEST_PROCESS") {
	case "exit-on-input":
		fmt.Println("started")
		if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
			os.Exit(2)
		}
		os.Exit(0)
	case "exit":
		fmt.Println("exited")
		os.Exit(0)
	case "tree":
		child := exec.Command(os.Args[0], "-test.run=^TestProcessHarness$")
		child.Env = append(os.Environ(), "S3LEASE_TEST_PROCESS=wait")
		child.Stdout = os.Stdout
		child.Stderr = os.Stderr
		if err := child.Start(); err != nil {
			os.Exit(2)
		}
		if err := child.Wait(); err != nil {
			os.Exit(3)
		}
		os.Exit(0)
	case "wait":
		signals := make(chan os.Signal, 1)
		signal.Notify(signals, os.Interrupt)
		fmt.Println("ready")
		select {
		case <-signals:
			os.Exit(0)
		case <-time.After(5 * time.Second):
			os.Exit(4)
		}
	}
}

func testCommandArgs() []string {
	return []string{"-url", "s3://bucket/path", "-ttl", "20ms", "-heartbeat", "5ms", os.Args[0], "-test.run=^TestProcessHarness$"}
}

func newTestMain(leaser *testLeaser) *Main {
	return &Main{
		Stdin:     bytes.NewReader(nil),
		Stdout:    io.Discard,
		Stderr:    io.Discard,
		newLeaser: func(context.Context, string) (litestream.Leaser, error) { return leaser, nil },
	}
}

type testLeaser struct {
	acquireN atomic.Int32
	renewN   atomic.Int32
	releaseN atomic.Int32

	acquireFunc   func(context.Context) (*litestream.Lease, error)
	renewFunc     func(context.Context, *litestream.Lease) (*litestream.Lease, error)
	renewErr      error
	releaseErr    error
	releasedLease *litestream.Lease
	renewed       chan struct{}
}

func newTestLeaser() *testLeaser {
	return &testLeaser{}
}

func (l *testLeaser) Type() string {
	return "test"
}

func (l *testLeaser) AcquireLease(ctx context.Context) (*litestream.Lease, error) {
	l.acquireN.Add(1)
	if l.acquireFunc != nil {
		return l.acquireFunc(ctx)
	}
	return &litestream.Lease{
		Generation: 1,
		ExpiresAt:  time.Now().Add(time.Minute),
		Owner:      "test",
		ETag:       "etag-1",
	}, nil
}

func (l *testLeaser) RenewLease(ctx context.Context, lease *litestream.Lease) (*litestream.Lease, error) {
	l.renewN.Add(1)
	if l.renewFunc != nil {
		return l.renewFunc(ctx, lease)
	}
	select {
	case l.renewed <- struct{}{}:
	default:
	}
	if l.renewErr != nil {
		return nil, l.renewErr
	}
	return &litestream.Lease{
		Generation: 1,
		ExpiresAt:  time.Now().Add(time.Minute),
		Owner:      "test",
		ETag:       "etag-2",
	}, nil
}

func (l *testLeaser) ReleaseLease(_ context.Context, lease *litestream.Lease) error {
	l.releasedLease = lease
	l.releaseN.Add(1)
	return l.releaseErr
}

func TestRenewLease_Expiry(t *testing.T) {
	renewFailure := errors.New("backend unavailable")
	for _, name := range []string{"stalled", "late-success", "expired-with-error", "expired-result", "before-heartbeat", "extended"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				started := time.Now()
				lease := &litestream.Lease{ETag: "initial", ExpiresAt: started.Add(time.Second)}
				leaser := newTestLeaser()
				heartbeat := 100 * time.Millisecond
				wantDuration := time.Second
				wantETag := "initial"
				if name == "before-heartbeat" {
					heartbeat = 2 * time.Second
				}
				if name == "late-success" {
					wantETag = "late"
				}
				if name == "expired-result" {
					wantDuration = heartbeat
					wantETag = "expired"
				}
				if name == "extended" {
					wantDuration = 3 * time.Second
					wantETag = "extended"
				}
				leaser.renewFunc = func(ctx context.Context, held *litestream.Lease) (*litestream.Lease, error) {
					if deadline, ok := ctx.Deadline(); !ok || !deadline.Equal(held.ExpiresAt) {
						t.Fatalf("renewal deadline=%v, want %v", deadline, held.ExpiresAt)
					}
					if name == "expired-result" {
						return &litestream.Lease{ETag: "expired", ExpiresAt: started}, nil
					}
					if name == "extended" && held.ETag == "initial" {
						return &litestream.Lease{ETag: "extended", ExpiresAt: started.Add(wantDuration)}, nil
					}
					<-ctx.Done()
					if name == "late-success" {
						return &litestream.Lease{ETag: "late", ExpiresAt: time.Now().Add(time.Minute)}, nil
					}
					if name == "expired-with-error" {
						return nil, renewFailure
					}
					return nil, ctx.Err()
				}
				got, err := renewLease(t.Context(), leaser, lease, heartbeat)
				if !errors.Is(err, litestream.ErrLeaseNotHeld) {
					t.Fatalf("renewLease() error=%v, want lease loss", err)
				}
				if name == "expired-with-error" && !errors.Is(err, renewFailure) {
					t.Fatalf("renewLease() error=%v, want underlying renewal error preserved", err)
				}
				if got.ETag != wantETag || time.Since(started) != wantDuration {
					t.Fatalf("lease=%s, elapsed=%v; want %s, %v", got.ETag, time.Since(started), wantETag, wantDuration)
				}
				if name == "before-heartbeat" && leaser.renewN.Load() != 0 {
					t.Fatal("renewed after expiry")
				}
			})
		})
	}
}

func TestMain_Run_RejectsExpiredAcquisition(t *testing.T) {
	t.Setenv("S3LEASE_TEST_PROCESS", "exit")
	leaser := newTestLeaser()
	leaser.acquireFunc = func(context.Context) (*litestream.Lease, error) {
		return &litestream.Lease{ETag: "expired", ExpiresAt: time.Now().Add(-time.Second)}, nil
	}
	m := newTestMain(leaser)
	var output bytes.Buffer
	m.Stdout = &output
	if err := m.Run(t.Context(), testCommandArgs()); !errors.Is(err, litestream.ErrLeaseNotHeld) {
		t.Fatalf("Run() error=%v, want lease loss", err)
	}
	if output.Len() != 0 || leaser.releaseN.Load() != 0 {
		t.Fatalf("output=%q, releases=%d; want empty output and 0 releases", output.String(), leaser.releaseN.Load())
	}
}

func TestMain_Run_ProcessGroup(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix process groups are unavailable on Windows")
	}
	for _, mode := range []string{"renewal-loss", "expiry", "signal", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("S3LEASE_TEST_PROCESS", "tree")
			leaser := newTestLeaser()
			m := newTestMain(leaser)
			signals := make(chan os.Signal, 1)
			m.signals = signals
			reader, writer := io.Pipe()
			defer reader.Close()
			defer writer.Close()
			m.Stdout = writer
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			ready := make(chan struct{})
			go func() {
				scanner := bufio.NewScanner(reader)
				if scanner.Scan() && scanner.Text() == "ready" {
					close(ready)
				}
			}()
			leaser.renewFunc = func(renewCtx context.Context, lease *litestream.Lease) (*litestream.Lease, error) {
				select {
				case <-ready:
				case <-renewCtx.Done():
					return nil, renewCtx.Err()
				}
				switch mode {
				case "signal":
					signals <- os.Interrupt
				case "cancel":
					cancel()
				case "expiry":
					if lease.ETag != "short" {
						return &litestream.Lease{ETag: "short", ExpiresAt: time.Now().Add(100 * time.Millisecond)}, nil
					}
					<-renewCtx.Done()
					return nil, renewCtx.Err()
				default:
					return nil, litestream.ErrLeaseNotHeld
				}
				<-renewCtx.Done()
				return nil, renewCtx.Err()
			}
			err := m.Run(ctx, testCommandArgs())
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				t.Fatal("descendant kept command output open after shutdown")
			}
			if mode == "renewal-loss" || mode == "expiry" {
				if !errors.Is(err, litestream.ErrLeaseNotHeld) {
					t.Fatalf("Run() error=%v, want lease loss", err)
				}
				if got := leaser.releaseN.Load(); got != 0 {
					t.Fatalf("ReleaseLease() calls=%d, want 0 after %s", got, mode)
				}
			} else if leaser.releaseN.Load() != 1 {
				t.Fatalf("lease was not released (err=%v)", err)
			}
		})
	}
}

func TestRenewLease_Shutdown(t *testing.T) {
	for _, mode := range []string{"success", "error"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				lease := &litestream.Lease{ETag: "initial", ExpiresAt: time.Now().Add(time.Minute)}
				next := &litestream.Lease{ETag: "renewed", ExpiresAt: time.Now().Add(2 * time.Minute)}
				failure := errors.New("renewal failed")
				leaser := newTestLeaser()
				leaser.renewFunc = func(context.Context, *litestream.Lease) (*litestream.Lease, error) {
					cancel()
					if mode == "error" {
						return nil, failure
					}
					return next, nil
				}
				got, err := renewLease(ctx, leaser, lease, time.Second)
				if mode == "error" {
					if !errors.Is(err, failure) {
						t.Fatalf("error=%v, want renewal failure", err)
					}
				} else if err != nil || got != next {
					t.Fatalf("lease=%+v, error=%v; want renewed lease", got, err)
				}
			})
		})
	}
}

func TestMain_Run_RenewErrorOnExit(t *testing.T) {
	t.Setenv("S3LEASE_TEST_PROCESS", "exit-on-input")
	reader, writer := io.Pipe()
	defer reader.Close()
	defer writer.Close()
	failure := errors.New("renewal failed during shutdown")
	leaser := newTestLeaser()
	leaser.renewFunc = func(ctx context.Context, lease *litestream.Lease) (*litestream.Lease, error) {
		if err := writer.Close(); err != nil {
			t.Error(err)
		}
		<-ctx.Done()
		return nil, failure
	}
	m := newTestMain(leaser)
	m.Stdin = reader
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := m.Run(ctx, testCommandArgs()); !errors.Is(err, failure) {
		t.Fatalf("Run() error=%v, want renewal failure", err)
	}
}

func TestWaitForProcess_SignalAfterExitPreservesWaitResult(t *testing.T) {
	signaled := make(chan struct{})
	m := NewMain()
	m.signalProcess = func(*exec.Cmd, os.Signal) error {
		close(signaled)
		return os.ErrProcessDone
	}

	waitCh := make(chan error, 1)
	renewCh := make(chan error, 1)
	sigCh := make(chan os.Signal, 1)
	sigCh <- os.Interrupt

	done := make(chan struct{})
	var (
		gotErr error
		exited bool
	)
	go func() {
		defer close(done)
		gotErr, exited = m.waitForProcess(t.Context(), &exec.Cmd{}, waitCh, renewCh, sigCh)
	}()

	select {
	case <-signaled:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for signal hook invocation")
	}

	waitCh <- nil
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for waitForProcess to return")
	}

	if gotErr != nil || !exited {
		t.Fatalf("waitForProcess()=(%v, %v), want (nil, true)", gotErr, exited)
	}
}

func TestMain_Run_FailedGroupKillAfterExitSkipsLeaseRelease(t *testing.T) {
	t.Setenv("S3LEASE_TEST_PROCESS", "exit")

	killFailure := errors.New("group kill failed")
	leaser := newTestLeaser()

	m := newTestMain(leaser)
	m.signalProcess = func(*exec.Cmd, os.Signal) error {
		return killFailure
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	err := m.Run(ctx, testCommandArgs())
	if !errors.Is(err, killFailure) {
		t.Fatalf("Run() error=%v, want group kill failure", err)
	}
	if got := leaser.releaseN.Load(); got != 0 {
		t.Fatalf("ReleaseLease() calls=%d, want 0 when process group kill fails", got)
	}
}

func TestMain_Run_FailedKillSkipsLeaseRelease(t *testing.T) {
	t.Setenv("S3LEASE_TEST_PROCESS", "exit-on-input")
	reader, writer := io.Pipe()
	defer reader.Close()
	defer writer.Close()

	killFailure := errors.New("permission denied")
	leaser := newTestLeaser()
	leaser.renewErr = litestream.ErrLeaseNotHeld

	m := newTestMain(leaser)
	m.Stdin = reader
	m.signalProcess = func(cmd *exec.Cmd, sig os.Signal) error {
		return killFailure
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	err := m.Run(ctx, testCommandArgs())
	// Close the pipe so the still-running test child exits cleanly after Run returns.
	_ = writer.Close()

	if !errors.Is(err, litestream.ErrLeaseNotHeld) || !errors.Is(err, killFailure) {
		t.Fatalf("Run() error=%v, want renewal loss and kill failure", err)
	}
	if got := leaser.releaseN.Load(); got != 0 {
		t.Fatalf("ReleaseLease() calls=%d, want 0 when child termination is unconfirmed", got)
	}
}

type simS3Object struct {
	body []byte
	etag string
}

type simS3Server struct {
	mu                     sync.Mutex
	objects                map[string]simS3Object
	etagSeq                int
	getCount               int
	deleteCount            int
	ignoreDeleteIfMatch    bool
	commitPutThenErrorOnce atomic.Bool
}

func newSimS3Server(t *testing.T) (*simS3Server, *httptest.Server) {
	t.Helper()
	sim := &simS3Server{objects: make(map[string]simS3Object)}
	srv := httptest.NewServer(http.HandlerFunc(sim.handle))
	t.Cleanup(srv.Close)
	return sim, srv
}

func (s *simS3Server) handle(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Path

	s.mu.Lock()
	defer s.mu.Unlock()

	switch r.Method {
	case http.MethodGet:
		s.getCount++
		obj, ok := s.objects[key]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`<Error><Code>NoSuchKey</Code></Error>`))
			return
		}
		w.Header().Set("ETag", obj.etag)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(obj.body)

	case http.MethodPut:
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if r.Header.Get("If-None-Match") == "*" {
			if _, exists := s.objects[key]; exists {
				w.WriteHeader(http.StatusPreconditionFailed)
				_, _ = w.Write([]byte(`<Error><Code>PreconditionFailed</Code></Error>`))
				return
			}
		}
		if ifMatch := r.Header.Get("If-Match"); ifMatch != "" {
			obj, exists := s.objects[key]
			if !exists || obj.etag != ifMatch {
				w.WriteHeader(http.StatusPreconditionFailed)
				_, _ = w.Write([]byte(`<Error><Code>PreconditionFailed</Code></Error>`))
				return
			}
		}
		s.etagSeq++
		etag := fmt.Sprintf(`"etag-%d"`, s.etagSeq)
		s.objects[key] = simS3Object{body: body, etag: etag}

		if s.commitPutThenErrorOnce.CompareAndSwap(true, false) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`<Error><Code>InternalError</Code></Error>`))
			return
		}

		w.Header().Set("ETag", etag)
		w.WriteHeader(http.StatusOK)

	case http.MethodDelete:
		s.deleteCount++
		ifMatch := r.Header.Get("If-Match")
		obj, exists := s.objects[key]
		if !exists {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`<Error><Code>NoSuchKey</Code></Error>`))
			return
		}
		if !s.ignoreDeleteIfMatch && ifMatch != "" && obj.etag != ifMatch {
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = w.Write([]byte(`<Error><Code>PreconditionFailed</Code></Error>`))
			return
		}
		delete(s.objects, key)
		w.WriteHeader(http.StatusNoContent)

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *simS3Server) hasObject(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.objects[key]
	return ok
}

func (s *simS3Server) objectETag(key string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.objects[key].etag
}

func (s *simS3Server) objectLease(key string) (*litestream.Lease, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	obj, ok := s.objects[key]
	if !ok {
		return nil, false
	}
	var lease litestream.Lease
	if err := json.Unmarshal(obj.body, &lease); err != nil {
		return nil, false
	}
	lease.ETag = obj.etag
	return &lease, true
}

func (s *simS3Server) objectOwner(key string) string {
	lease, ok := s.objectLease(key)
	if !ok {
		return ""
	}
	return lease.Owner
}

func (s *simS3Server) gets() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.getCount
}

func (s *simS3Server) deletes() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deleteCount
}

func simS3URL(serverURL string) string {
	return "s3://test-bucket/db?endpoint=" + serverURL + "&region=us-east-1&forcePathStyle=true"
}

func TestMain_Run_SimulatedS3_ContentionAndMutualExclusion(t *testing.T) {
	t.Setenv("LITESTREAM_ACCESS_KEY_ID", "test-key")
	t.Setenv("LITESTREAM_SECRET_ACCESS_KEY", "test-secret")
	t.Setenv("S3LEASE_TEST_PROCESS", "exit-on-input")

	sim, srv := newSimS3Server(t)
	leaseURL := simS3URL(srv.URL)

	r1, w1 := io.Pipe()
	defer r1.Close()
	defer w1.Close()
	out1R, out1W := io.Pipe()
	defer out1R.Close()
	defer out1W.Close()

	m1 := NewMain()
	m1.Stdin = r1
	m1.Stdout = out1W
	m1.Stderr = io.Discard
	m1.signals = make(chan os.Signal, 1)

	r2, w2 := io.Pipe()
	defer r2.Close()
	defer w2.Close()
	out2R, out2W := io.Pipe()
	defer out2R.Close()
	defer out2W.Close()

	m2 := NewMain()
	m2.Stdin = r2
	m2.Stdout = out2W
	m2.Stderr = io.Discard
	m2.signals = make(chan os.Signal, 1)

	child1Started := make(chan struct{})
	go func() {
		scanner := bufio.NewScanner(out1R)
		if scanner.Scan() && scanner.Text() == "started" {
			close(child1Started)
		}
	}()

	child2Started := make(chan struct{})
	go func() {
		scanner := bufio.NewScanner(out2R)
		if scanner.Scan() && scanner.Text() == "started" {
			close(child2Started)
		}
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	args1 := []string{"-url", leaseURL, "-ttl", "5s", "-heartbeat", "1s", "-retry-interval", "20ms", "-owner", "runner-1", os.Args[0], "-test.run=^TestProcessHarness$"}
	args2 := []string{"-url", leaseURL, "-ttl", "5s", "-heartbeat", "1s", "-retry-interval", "20ms", "-owner", "runner-2", os.Args[0], "-test.run=^TestProcessHarness$"}

	err1Ch := make(chan error, 1)
	go func() { err1Ch <- m1.Run(ctx, args1) }()

	// Wait until runner-1's child has actually started and runner-1 owns the lock.
	select {
	case <-child1Started:
	case <-ctx.Done():
		t.Fatal("timed out waiting for runner-1 child to start")
	}
	if got := sim.objectOwner("/test-bucket/db/lock.json"); got != "runner-1" {
		t.Fatalf("lock owner=%q, want runner-1", got)
	}
	getsBeforeRunner2 := sim.gets()

	// Start runner-2; it must contend via GET and wait while runner-1 holds the lease.
	err2Ch := make(chan error, 1)
	go func() { err2Ch <- m2.Run(ctx, args2) }()

	// Wait until runner-2 has performed at least two acquisition probes against S3.
	deadline := time.Now().Add(5 * time.Second)
	for sim.gets() < getsBeforeRunner2+2 {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for runner-2 acquisition contention")
		}
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case <-child2Started:
		t.Fatal("runner-2 child started while runner-1 still held the lease")
	default:
	}
	if got := sim.objectOwner("/test-bucket/db/lock.json"); got != "runner-1" {
		t.Fatalf("lock owner changed while runner-1 active: got %q, want runner-1", got)
	}

	// Allow runner-1's child to exit cleanly; runner-1 must release and runner-2 must acquire.
	if err := w1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-err1Ch; err != nil {
		t.Fatalf("runner-1 error: %v", err)
	}

	// Wait until runner-2's child starts and runner-2 owns the lock.
	select {
	case <-child2Started:
	case <-ctx.Done():
		t.Fatal("timed out waiting for runner-2 child to start after runner-1 released")
	}
	if got := sim.objectOwner("/test-bucket/db/lock.json"); got != "runner-2" {
		t.Fatalf("lock owner=%q, want runner-2", got)
	}

	// Allow runner-2's child to exit cleanly; lock must be marked expired on exit without DELETE.
	if err := w2.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-err2Ch; err != nil {
		t.Fatalf("runner-2 error: %v", err)
	}
	if got := sim.deletes(); got != 0 {
		t.Fatalf("expected 0 DELETE requests, got %d", got)
	}
	released, ok := sim.objectLease("/test-bucket/db/lock.json")
	if !ok {
		t.Fatal("expected expired lock.json record after runner-2 exit")
	}
	if !released.IsExpired() {
		t.Fatalf("expected lock.json to be expired after runner-2 exit, got ExpiresAt=%v", released.ExpiresAt)
	}
	if released.Generation != 2 {
		t.Fatalf("expected generation=2 after runner-2 release, got %d", released.Generation)
	}
}

func TestMain_Run_SimulatedS3_CommittedPutLostResponse(t *testing.T) {
	t.Setenv("LITESTREAM_ACCESS_KEY_ID", "test-key")
	t.Setenv("LITESTREAM_SECRET_ACCESS_KEY", "test-secret")
	t.Setenv("S3LEASE_TEST_PROCESS", "wait")

	sim, srv := newSimS3Server(t)
	leaseURL := simS3URL(srv.URL)

	m := NewMain()
	m.Stdin = bytes.NewReader(nil)
	m.Stdout = io.Discard
	m.Stderr = io.Discard
	m.signals = make(chan os.Signal, 1)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Use short TTL/heartbeat so renewal triggers promptly and inject a committed-PUT 500 error.
	args := []string{"-url", leaseURL, "-ttl", "1s", "-heartbeat", "100ms", "-owner", "runner-1", os.Args[0], "-test.run=^TestProcessHarness$"}

	errCh := make(chan error, 1)
	go func() { errCh <- m.Run(ctx, args) }()

	// Wait for initial acquire, then inject committed-PUT/lost-response on the next renewal PUT.
	deadline := time.Now().Add(5 * time.Second)
	for !sim.hasObject("/test-bucket/db/lock.json") {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for initial lock acquisition")
		}
		time.Sleep(5 * time.Millisecond)
	}
	sim.commitPutThenErrorOnce.Store(true)

	err := <-errCh
	if err == nil {
		t.Fatal("expected error after committed-PUT lost-response failure")
	}
	// The runner should have fenced its child and attempted conditional release with its last known ETag,
	// which safely returns 412 (ErrLeaseNotHeld) without deleting a newer ETag.
	if !errors.Is(err, litestream.ErrLeaseNotHeld) {
		t.Fatalf("expected ErrLeaseNotHeld in joined error, got %v", err)
	}
	// Confirm the committed ETag is still present (not deleted by stale ETag).
	if got := sim.objectETag("/test-bucket/db/lock.json"); got == "" || got == strconv.Quote("etag-1") {
		t.Fatalf("unexpected lock ETag after committed-PUT ambiguity: %q", got)
	}
}

func TestMain_Run_SimulatedS3_LateRenewalSkipsRelease(t *testing.T) {
	t.Setenv("LITESTREAM_ACCESS_KEY_ID", "test-key")
	t.Setenv("LITESTREAM_SECRET_ACCESS_KEY", "test-secret")
	t.Setenv("S3LEASE_TEST_PROCESS", "wait")

	sim, srv := newSimS3Server(t)
	leaseURL := simS3URL(srv.URL)

	// Wrap the real S3 leaser so RenewLease succeeds on S3 and then sleeps past lease.ExpiresAt.
	var late *lateRenewLeaser
	m := NewMain()
	m.Stdin = bytes.NewReader(nil)
	m.Stdout = io.Discard
	m.Stderr = io.Discard
	m.signals = make(chan os.Signal, 1)
	m.newLeaser = func(ctx context.Context, rawURL string) (litestream.Leaser, error) {
		base, err := newS3Leaser(ctx, rawURL)
		if err != nil {
			return nil, err
		}
		if s3l, ok := base.(*litestreams3.Leaser); ok {
			s3l.TTL = 150 * time.Millisecond
			s3l.Owner = "runner-late"
		}
		late = &lateRenewLeaser{Leaser: base}
		return late, nil
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	args := []string{"-url", leaseURL, "-ttl", "150ms", "-heartbeat", "50ms", "-owner", "runner-late", os.Args[0], "-test.run=^TestProcessHarness$"}
	err := m.Run(ctx, args)
	if !errors.Is(err, litestream.ErrLeaseNotHeld) {
		t.Fatalf("Run() error=%v, want ErrLeaseNotHeld", err)
	}
	if late == nil || late.renewedETag == "" {
		t.Fatal("expected a successful renewal before expiry")
	}
	// Renewal failed with ErrLeaseNotHeld, so ReleaseLease must be skipped.
	if got := late.releaseN.Load(); got != 0 {
		t.Fatalf("ReleaseLease() calls=%d, want 0 after ErrLeaseNotHeld", got)
	}
	if got := sim.objectETag("/test-bucket/db/lock.json"); got != late.renewedETag {
		t.Fatalf("lock.json ETag=%q, want renewed ETag %q untouched", got, late.renewedETag)
	}
}

type lateRenewLeaser struct {
	litestream.Leaser
	renewedETag string
	releaseN    atomic.Int32
}

func (l *lateRenewLeaser) RenewLease(ctx context.Context, lease *litestream.Lease) (*litestream.Lease, error) {
	next, err := l.Leaser.RenewLease(ctx, lease)
	if err != nil {
		return nil, err
	}
	l.renewedETag = next.ETag
	// Simulate response arriving just after the old lease expired.
	if wait := time.Until(lease.ExpiresAt) + 20*time.Millisecond; wait > 0 {
		time.Sleep(wait)
	}
	return next, nil
}

func (l *lateRenewLeaser) ReleaseLease(ctx context.Context, lease *litestream.Lease) error {
	l.releaseN.Add(1)
	return l.Leaser.ReleaseLease(ctx, lease)
}

func TestReleaseLease_SkipsExpiredLease(t *testing.T) {
	leaser := newTestLeaser()

	expired := &litestream.Lease{
		Generation: 1,
		ExpiresAt:  time.Now().Add(-time.Second),
		Owner:      "expired-owner",
		ETag:       `"etag-1"`,
	}
	if err := releaseLease(leaser, expired); err != nil {
		t.Fatalf("releaseLease(expired) error: %v", err)
	}
	if got := leaser.releaseN.Load(); got != 0 {
		t.Fatalf("ReleaseLease() calls=%d, want 0 for expired lease", got)
	}

	active := &litestream.Lease{
		Generation: 1,
		ExpiresAt:  time.Now().Add(time.Minute),
		Owner:      "active-owner",
		ETag:       `"etag-2"`,
	}
	if err := releaseLease(leaser, active); err != nil {
		t.Fatalf("releaseLease(active) error: %v", err)
	}
	if got := leaser.releaseN.Load(); got != 1 {
		t.Fatalf("ReleaseLease() calls=%d, want 1 for active lease", got)
	}
}

func TestMain_Run_SkipsReleaseWhenLeaseExpiredOnCommandExit(t *testing.T) {
	t.Setenv("S3LEASE_TEST_PROCESS", "exit-on-input")
	reader, writer := io.Pipe()
	defer reader.Close()
	defer writer.Close()
	outR, outW := io.Pipe()
	defer outR.Close()
	defer outW.Close()

	childStarted := make(chan struct{})
	go func() {
		scanner := bufio.NewScanner(outR)
		if scanner.Scan() && scanner.Text() == "started" {
			close(childStarted)
		}
	}()

	renewStarted := make(chan struct{}, 1)
	leaser := newTestLeaser()
	leaser.acquireFunc = func(context.Context) (*litestream.Lease, error) {
		return &litestream.Lease{
			Generation: 1,
			ExpiresAt:  time.Now().Add(time.Minute),
			Owner:      "holder-A",
			ETag:       `"etag-1"`,
		}, nil
	}
	leaser.renewFunc = func(ctx context.Context, lease *litestream.Lease) (*litestream.Lease, error) {
		select {
		case renewStarted <- struct{}{}:
		default:
		}
		<-ctx.Done()
		// Return an already-expired lease during clean shutdown so renewLease returns
		// (lease, nil) and Run reaches releaseLease with err == nil and lease.IsExpired() == true.
		return &litestream.Lease{
			Generation: lease.Generation,
			ExpiresAt:  time.Now().Add(-time.Second),
			Owner:      lease.Owner,
			ETag:       lease.ETag,
		}, nil
	}

	m := newTestMain(leaser)
	m.Stdin = reader
	m.Stdout = outW
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- m.Run(ctx, []string{"-url", "s3://bucket/path", "-ttl", "10s", "-heartbeat", "10ms", os.Args[0], "-test.run=^TestProcessHarness$"})
	}()

	// Wait until the child has started and renewal is in flight.
	select {
	case <-childStarted:
	case <-ctx.Done():
		t.Fatal("timed out waiting for child to start")
	}
	select {
	case <-renewStarted:
	case <-ctx.Done():
		t.Fatal("timed out waiting for renewal to start")
	}

	// Let the child exit cleanly before the lease expires; renewal cancels and returns nil
	// after expiry so Run reaches releaseLease with err == nil and lease.IsExpired() == true.
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	if err := <-errCh; err != nil {
		t.Fatalf("Run() error=%v, want nil on clean exit with expired lease", err)
	}
	if got := leaser.releaseN.Load(); got != 0 {
		t.Fatalf("ReleaseLease() calls=%d, want 0 when lease is already expired", got)
	}
}

type blockingRenewLeaser struct {
	litestream.Leaser
	blockRenew chan struct{}
	renewHit   chan struct{}
	releaseN   atomic.Int32
}

func (l *blockingRenewLeaser) RenewLease(ctx context.Context, lease *litestream.Lease) (*litestream.Lease, error) {
	select {
	case l.renewHit <- struct{}{}:
	default:
	}
	<-l.blockRenew
	return l.Leaser.RenewLease(ctx, lease)
}

func (l *blockingRenewLeaser) ReleaseLease(ctx context.Context, lease *litestream.Lease) error {
	l.releaseN.Add(1)
	return l.Leaser.ReleaseLease(ctx, lease)
}

func TestMain_Run_SimulatedS3_MinIOReproduction_ExpiredHolderDoesNotClobberNewOwner(t *testing.T) {
	t.Setenv("LITESTREAM_ACCESS_KEY_ID", "test-key")
	t.Setenv("LITESTREAM_SECRET_ACCESS_KEY", "test-secret")
	t.Setenv("S3LEASE_TEST_PROCESS", "wait")

	// Simulate MinIO RELEASE.2025-09-07 which ignores If-Match on DELETE.
	sim, srv := newSimS3Server(t)
	sim.ignoreDeleteIfMatch = true
	leaseURL := simS3URL(srv.URL)

	blockRenew := make(chan struct{})
	var unblockOnce sync.Once
	unblockRenew := func() {
		unblockOnce.Do(func() {
			close(blockRenew)
		})
	}
	t.Cleanup(unblockRenew)
	renewHit := make(chan struct{}, 1)
	var holderALeaser *blockingRenewLeaser

	mA := NewMain()
	mA.Stdin = bytes.NewReader(nil)
	mA.Stdout = io.Discard
	mA.Stderr = io.Discard
	mA.signals = make(chan os.Signal, 1)
	mA.newLeaser = func(ctx context.Context, rawURL string) (litestream.Leaser, error) {
		base, err := newS3Leaser(ctx, rawURL)
		if err != nil {
			return nil, err
		}
		if s3l, ok := base.(*litestreams3.Leaser); ok {
			s3l.TTL = 100 * time.Millisecond
			s3l.Owner = "holder-A"
		}
		holderALeaser = &blockingRenewLeaser{
			Leaser:     base,
			blockRenew: blockRenew,
			renewHit:   renewHit,
		}
		return holderALeaser, nil
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	argsA := []string{"-url", leaseURL, "-ttl", "100ms", "-heartbeat", "30ms", "-owner", "holder-A", os.Args[0], "-test.run=^TestProcessHarness$"}
	errACh := make(chan error, 1)
	go func() { errACh <- mA.Run(ctx, argsA) }()

	// Wait until holder A hits its first renewal and is paused.
	select {
	case <-renewHit:
	case <-ctx.Done():
		t.Fatal("timed out waiting for holder A renewal")
	}

	// Wait past holder A's TTL so holder B can acquire lock.json.
	time.Sleep(150 * time.Millisecond)

	leaserB, err := newS3Leaser(ctx, leaseURL)
	if err != nil {
		t.Fatalf("newS3Leaser(B) error: %v", err)
	}
	leaserB.(*litestreams3.Leaser).TTL = 30 * time.Second
	leaserB.(*litestreams3.Leaser).Owner = "holder-B"

	leaseB, err := leaserB.AcquireLease(ctx)
	if err != nil {
		t.Fatalf("holder B AcquireLease() error: %v", err)
	}

	// Unblock holder A: renewal fails with ErrLeaseNotHeld, holder A fences child and exits.
	unblockRenew()

	errA := <-errACh
	if !errors.Is(errA, litestream.ErrLeaseNotHeld) {
		t.Fatalf("holder A Run() error=%v, want ErrLeaseNotHeld", errA)
	}
	if got := holderALeaser.releaseN.Load(); got != 0 {
		t.Fatalf("holder A ReleaseLease() calls=%d, want 0", got)
	}
	if got := sim.deletes(); got != 0 {
		t.Fatalf("expected 0 DELETE calls, got %d", got)
	}

	// Holder B's lock.json must remain intact and block holder C.
	if got := sim.objectOwner("/test-bucket/db/lock.json"); got != "holder-B" {
		t.Fatalf("lock owner=%q, want holder-B", got)
	}
	if got := sim.objectETag("/test-bucket/db/lock.json"); got != leaseB.ETag {
		t.Fatalf("lock ETag=%q, want %q", got, leaseB.ETag)
	}

	leaserC, err := newS3Leaser(ctx, leaseURL)
	if err != nil {
		t.Fatalf("newS3Leaser(C) error: %v", err)
	}
	leaserC.(*litestreams3.Leaser).Owner = "holder-C"
	_, err = leaserC.AcquireLease(ctx)
	var existsErr *litestream.LeaseExistsError
	if !errors.As(err, &existsErr) || existsErr.Owner != "holder-B" {
		t.Fatalf("holder C AcquireLease() error=%v, want LeaseExistsError(holder-B)", err)
	}
}

type hookReleaseLeaser struct {
	litestream.Leaser
	beforeRelease func()
}

func (l *hookReleaseLeaser) ReleaseLease(ctx context.Context, lease *litestream.Lease) error {
	if l.beforeRelease != nil {
		l.beforeRelease()
	}
	return l.Leaser.ReleaseLease(ctx, lease)
}

func TestMain_Run_SimulatedS3_GracefulShutdownRace_IgnoreDeleteIfMatch(t *testing.T) {
	t.Setenv("LITESTREAM_ACCESS_KEY_ID", "test-key")
	t.Setenv("LITESTREAM_SECRET_ACCESS_KEY", "test-secret")
	t.Setenv("S3LEASE_TEST_PROCESS", "exit-on-input")

	// Simulate MinIO RELEASE.2025-09-07 which ignores If-Match on DELETE.
	sim, srv := newSimS3Server(t)
	sim.ignoreDeleteIfMatch = true
	leaseURL := simS3URL(srv.URL)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	var leaseB *litestream.Lease
	rA, wA := io.Pipe()
	defer rA.Close()
	defer wA.Close()
	outAR, outAW := io.Pipe()
	defer outAR.Close()
	defer outAW.Close()

	childStarted := make(chan struct{})
	go func() {
		scanner := bufio.NewScanner(outAR)
		if scanner.Scan() && scanner.Text() == "started" {
			close(childStarted)
		}
	}()

	mA := NewMain()
	mA.Stdin = rA
	mA.Stdout = outAW
	mA.Stderr = io.Discard
	mA.signals = make(chan os.Signal, 1)
	mA.newLeaser = func(ctx context.Context, rawURL string) (litestream.Leaser, error) {
		base, err := newS3Leaser(ctx, rawURL)
		if err != nil {
			return nil, err
		}
		if s3l, ok := base.(*litestreams3.Leaser); ok {
			s3l.TTL = 100 * time.Millisecond
			s3l.Owner = "holder-A"
		}
		return &hookReleaseLeaser{
			Leaser: base,
			beforeRelease: func() {
				// Simulate network delay right after releaseLease's IsExpired() check:
				// lease expires and holder B acquires lock.json before holder A's release hits S3.
				time.Sleep(150 * time.Millisecond)
				leaserB, err := newS3Leaser(ctx, leaseURL)
				if err != nil {
					t.Errorf("newS3Leaser(B) error: %v", err)
					return
				}
				leaserB.(*litestreams3.Leaser).TTL = 30 * time.Second
				leaserB.(*litestreams3.Leaser).Owner = "holder-B"
				lb, err := leaserB.AcquireLease(ctx)
				if err != nil {
					t.Errorf("holder B AcquireLease() error: %v", err)
					return
				}
				leaseB = lb
			},
		}, nil
	}

	argsA := []string{"-url", leaseURL, "-ttl", "100ms", "-heartbeat", "50ms", "-owner", "holder-A", os.Args[0], "-test.run=^TestProcessHarness$"}
	errACh := make(chan error, 1)
	go func() { errACh <- mA.Run(ctx, argsA) }()

	select {
	case <-childStarted:
	case <-ctx.Done():
		t.Fatal("timed out waiting for holder A child to start")
	}

	// Trigger graceful child exit while holder A's lease is still valid.
	if err := wA.Close(); err != nil {
		t.Fatal(err)
	}

	errA := <-errACh
	if !errors.Is(errA, litestream.ErrLeaseNotHeld) {
		t.Fatalf("holder A Run() error=%v, want ErrLeaseNotHeld from conditional PutObject", errA)
	}
	if got := sim.deletes(); got != 0 {
		t.Fatalf("expected 0 DELETE calls, got %d", got)
	}
	if leaseB == nil {
		t.Fatal("expected holder B to have acquired the lease during shutdown race")
	}
	if got := sim.objectOwner("/test-bucket/db/lock.json"); got != "holder-B" {
		t.Fatalf("lock owner=%q, want holder-B", got)
	}
	if got := sim.objectETag("/test-bucket/db/lock.json"); got != leaseB.ETag {
		t.Fatalf("lock ETag=%q, want %q", got, leaseB.ETag)
	}
}
