package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/benbjohnson/litestream"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func shortMonitorSocketPath(t *testing.T) string {
	t.Helper()
	baseDir := "/tmp"
	if runtime.GOOS == "windows" {
		baseDir = ""
	}
	dir, err := os.MkdirTemp(baseDir, "lsm")
	if err != nil {
		t.Fatalf("create temp dir: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return filepath.Join(dir, "s.sock")
}

func startUnixHTTPServer(t *testing.T, handler http.HandlerFunc) string {
	t.Helper()
	socketPath := shortMonitorSocketPath(t)
	ln, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	srv := &http.Server{Handler: handler}
	go func() {
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	return socketPath
}

func TestMonitorCommand_Run(t *testing.T) {
	t.Run("ConnectionError", func(t *testing.T) {
		cmd := &MonitorCommand{}
		err := cmd.Run(context.Background(), []string{"-socket", "/nonexistent/socket.sock"})
		if err == nil {
			t.Error("expected error for nonexistent socket")
		}
		if !strings.Contains(err.Error(), "Try: ensure litestream replicate is running with a configured socket: block") {
			t.Fatalf("expected socket hint, got %q", err.Error())
		}
	})

	t.Run("FlagParsing", func(t *testing.T) {
		cmd := &MonitorCommand{}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := cmd.Run(ctx, []string{"-socket", "/tmp/test.sock", "-db", "/path/to/db", "-json"})
		if err == nil {
			t.Error("expected error")
		}
	})

	t.Run("RejectsPositionalArgs", func(t *testing.T) {
		cmd := &MonitorCommand{}
		err := cmd.Run(context.Background(), []string{"/extra/arg"})
		if err == nil || !strings.Contains(err.Error(), "too many arguments") {
			t.Fatalf("expected too many arguments error, got %v", err)
		}
	})

	t.Run("DecodesErrorResponse", func(t *testing.T) {
		socketPath := startUnixHTTPServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(litestream.ErrorResponse{Error: "daemon shutting down"})
		})

		cmd := &MonitorCommand{out: &bytes.Buffer{}}
		err := cmd.Run(t.Context(), []string{"-socket", socketPath})
		if err == nil || !strings.Contains(err.Error(), "daemon shutting down") {
			t.Fatalf("expected decoded ErrorResponse, got %v", err)
		}
	})

	t.Run("JSONModeFiltersByDB", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		socketPath := startUnixHTTPServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/x-ndjson")
			enc := json.NewEncoder(w)
			flusher := w.(http.Flusher)

			now := time.Now().UTC()
			_ = enc.Encode(&litestream.StatusEvent{
				Type:      "full",
				Timestamp: now,
				Database:  &litestream.DatabaseStatus{Path: "/data/a.db", Enabled: true, Status: "ok"},
			})
			_ = enc.Encode(&litestream.StatusEvent{
				Type:      "full",
				Timestamp: now,
				Database:  &litestream.DatabaseStatus{Path: "/data/b.db", Enabled: true, Status: "ok"},
			})
			_ = enc.Encode(&litestream.StatusEvent{
				Type:      "sync",
				Timestamp: now,
				Database:  &litestream.DatabaseStatus{Path: "/data/b.db", Enabled: true, ReplicaTXID: "0000000000000001", Status: "ok"},
			})
			_ = enc.Encode(&litestream.StatusEvent{
				Type:      "sync",
				Timestamp: now,
				Database:  &litestream.DatabaseStatus{Path: "/data/a.db", Enabled: true, ReplicaTXID: "0000000000000002", Status: "ok"},
			})
			flusher.Flush()
			<-r.Context().Done()
		})

		var buf syncBuffer
		cmd := &MonitorCommand{out: &buf}
		done := make(chan error, 1)
		go func() {
			done <- cmd.Run(ctx, []string{"-socket", socketPath, "-json", "-db", "/data/a.db"})
		}()

		// Wait until both matching events are written, then cancel cleanly.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if strings.Count(buf.String(), "\n") >= 2 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()

		if err := <-done; err != nil {
			t.Fatalf("unexpected error on clean cancel: %v", err)
		}

		out := buf.String()
		if strings.Contains(out, "/data/b.db") {
			t.Fatalf("expected /data/b.db to be filtered out in -json mode, got:\n%s", out)
		}
		if strings.Count(out, "/data/a.db") != 2 {
			t.Fatalf("expected 2 events for /data/a.db, got:\n%s", out)
		}
	})

	t.Run("HumanModeEmptyStoreAndFormatting", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		socketPath := startUnixHTTPServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/x-ndjson")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		})

		var buf syncBuffer
		cmd := &MonitorCommand{out: &buf}
		done := make(chan error, 1)
		go func() {
			done <- cmd.Run(ctx, []string{"-socket", socketPath})
		}()

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if strings.Contains(buf.String(), "Connected") {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()

		if err := <-done; err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !strings.Contains(buf.String(), "Connected") {
			t.Fatalf("expected Connected banner for empty store, got %q", buf.String())
		}
	})

	t.Run("OverflowReturnsError", func(t *testing.T) {
		socketPath := startUnixHTTPServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/x-ndjson")
			enc := json.NewEncoder(w)
			_ = enc.Encode(&litestream.StatusEvent{
				Type:      "overflow",
				Timestamp: time.Now().UTC(),
				Error:     "monitor event queue overflowed; resubscribe required",
			})
			w.(http.Flusher).Flush()
		})

		var buf syncBuffer
		cmd := &MonitorCommand{out: &buf}
		err := cmd.Run(t.Context(), []string{"-socket", socketPath, "-json"})
		if err == nil || !strings.Contains(err.Error(), "overflow") {
			t.Fatalf("expected overflow error, got %v", err)
		}
		if !strings.Contains(buf.String(), `"type":"overflow"`) {
			t.Fatalf("expected overflow NDJSON line in -json mode, got %q", buf.String())
		}
	})

	t.Run("UnexpectedEOFReturnsError", func(t *testing.T) {
		socketPath := startUnixHTTPServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/x-ndjson")
			fmt.Fprintln(w, `{"type":"full","timestamp":"2026-04-24T12:00:00Z","database":{"path":"/data/a.db","enabled":true,"status":"ok"}}`)
			w.(http.Flusher).Flush()
			// Handler returns immediately, closing the stream unexpectedly.
		})

		var buf syncBuffer
		cmd := &MonitorCommand{out: &buf}
		err := cmd.Run(t.Context(), []string{"-socket", socketPath})
		if err == nil || !strings.Contains(err.Error(), "closed unexpectedly") {
			t.Fatalf("expected unexpected close error, got %v", err)
		}
	})
}

func TestMonitorCommand_Usage(t *testing.T) {
	cmd := &MonitorCommand{}
	cmd.Usage()
}
