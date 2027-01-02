package webdav_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
)

type webdavDeleteServer struct {
	mu       sync.Mutex
	deleted  map[string]int
	notFound map[string]bool
	failPath string
	delay    time.Duration

	reqs        atomic.Int64
	inFlight    atomic.Int64
	maxInFlight atomic.Int64
}

func newWebDAVDeleteServer() *webdavDeleteServer {
	return &webdavDeleteServer{
		deleted:  make(map[string]int),
		notFound: make(map[string]bool),
	}
}

func (s *webdavDeleteServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.Method != http.MethodDelete {
		http.Error(w, "unexpected method", http.StatusMethodNotAllowed)
		return
	}

	s.reqs.Add(1)
	cur := s.inFlight.Add(1)
	for {
		prev := s.maxInFlight.Load()
		if cur <= prev || s.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer s.inFlight.Add(-1)

	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-r.Context().Done():
			return
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.failPath != "" && r.URL.Path == s.failPath {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	if s.notFound[r.URL.Path] {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	s.deleted[r.URL.Path]++
	w.WriteHeader(http.StatusNoContent)
}

func makeTestLTXFiles(n int) []*ltx.FileInfo {
	files := make([]*ltx.FileInfo, n)
	for i := range n {
		txid := ltx.TXID(i + 1)
		files[i] = &ltx.FileInfo{Level: 0, MinTXID: txid, MaxTXID: txid}
	}
	return files
}

func TestReplicaClient_DeleteLTXFiles_Concurrent(t *testing.T) {
	srv := newWebDAVDeleteServer()
	srv.delay = 5 * time.Millisecond
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)

	c := newTestReplicaClient(ts.URL)
	c.Path = "/db"

	files := makeTestLTXFiles(30)
	if err := c.DeleteLTXFiles(t.Context(), files); err != nil {
		t.Fatalf("DeleteLTXFiles: %v", err)
	}

	if got := srv.reqs.Load(); got != 30 {
		t.Fatalf("requests=%d, want 30", got)
	}
	if got := srv.maxInFlight.Load(); got < 2 {
		t.Fatalf("maxInFlight=%d, want >= 2 (concurrent deletes)", got)
	} else if got > 10 {
		t.Fatalf("maxInFlight=%d, want <= 10 (bounded concurrency)", got)
	}
	if len(srv.deleted) != 30 {
		t.Fatalf("deleted=%d, want 30", len(srv.deleted))
	}
}

func TestReplicaClient_DeleteLTXFiles_NotFoundIgnored(t *testing.T) {
	srv := newWebDAVDeleteServer()
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)

	c := newTestReplicaClient(ts.URL)
	c.Path = "/db"

	files := makeTestLTXFiles(5)
	missingPath := litestream.LTXFilePath(c.Path, 0, 2, 2)
	srv.notFound[missingPath] = true

	if err := c.DeleteLTXFiles(t.Context(), files); err != nil {
		t.Fatalf("DeleteLTXFiles: %v", err)
	}
	if len(srv.deleted) != 4 {
		t.Fatalf("deleted=%d, want 4", len(srv.deleted))
	}
}

func TestReplicaClient_DeleteLTXFiles_PartialFailure(t *testing.T) {
	srv := newWebDAVDeleteServer()
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)

	c := newTestReplicaClient(ts.URL)
	c.Path = "/db"

	files := makeTestLTXFiles(10)
	failPath := litestream.LTXFilePath(c.Path, 0, 6, 6)
	srv.failPath = failPath

	err := c.DeleteLTXFiles(t.Context(), files)
	if err == nil {
		t.Fatal("expected error on partial failure, got nil")
	}
	if !strings.Contains(err.Error(), failPath) {
		t.Fatalf("error=%q, want it to mention %q", err.Error(), failPath)
	}
}

func TestReplicaClient_DeleteLTXFiles_EmptyAndCanceled(t *testing.T) {
	srv := newWebDAVDeleteServer()
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)

	c := newTestReplicaClient(ts.URL)
	c.Path = "/db"

	if err := c.DeleteLTXFiles(t.Context(), nil); err != nil {
		t.Fatalf("DeleteLTXFiles(nil): %v", err)
	}
	if got := srv.reqs.Load(); got != 0 {
		t.Fatalf("requests=%d, want 0", got)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := c.DeleteLTXFiles(ctx, makeTestLTXFiles(5))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("DeleteLTXFiles(canceled) err=%v, want context.Canceled", err)
	}
}

func BenchmarkReplicaClient_DeleteLTXFiles(b *testing.B) {
	srv := newWebDAVDeleteServer()
	srv.delay = 2 * time.Millisecond
	ts := httptest.NewServer(srv)
	b.Cleanup(ts.Close)

	c := newTestReplicaClient(ts.URL)
	c.Path = "/db"
	files := makeTestLTXFiles(30)
	ctx := b.Context()

	b.ResetTimer()
	for b.Loop() {
		if err := c.DeleteLTXFiles(ctx, files); err != nil {
			b.Fatalf("DeleteLTXFiles: %v", err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(srv.reqs.Load())/float64(b.N), "reqs/op")
	b.ReportMetric(float64(srv.maxInFlight.Load()), "max-inflight")
}
