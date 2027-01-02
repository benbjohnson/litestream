package gs

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/superfly/ltx"
	"google.golang.org/api/option"

	"github.com/benbjohnson/litestream"
)

type gsDeleteServer struct {
	mu       sync.Mutex
	deleted  map[string]int
	notFound map[string]bool
	failKey  string
	delay    time.Duration

	reqs        atomic.Int64
	inFlight    atomic.Int64
	maxInFlight atomic.Int64
}

func newGSDeleteServer() *gsDeleteServer {
	return &gsDeleteServer{
		deleted:  make(map[string]int),
		notFound: make(map[string]bool),
	}
}

func (s *gsDeleteServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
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

	const prefix = "/storage/v1/b/litestream-test/o/"
	rawKey := strings.TrimPrefix(r.URL.EscapedPath(), prefix)
	key, err := url.PathUnescape(rawKey)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.failKey != "" && key == s.failKey {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"error":{"code":403,"message":"forbidden"}}`))
		return
	}
	if s.notFound[key] {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"code":404,"message":"not found"}}`))
		return
	}

	s.deleted[key]++
	w.WriteHeader(http.StatusNoContent)
}

func newTestGSDeleteClient(tb testing.TB, handler http.Handler) *ReplicaClient {
	tb.Helper()

	srv := httptest.NewServer(handler)
	tb.Cleanup(srv.Close)

	httpClient := srv.Client()
	if tr, ok := httpClient.Transport.(*http.Transport); ok {
		cloned := tr.Clone()
		cloned.MaxIdleConnsPerHost = 64
		httpClient.Transport = cloned
		tb.Cleanup(cloned.CloseIdleConnections)
	}

	client, err := storage.NewClient(
		context.Background(),
		option.WithEndpoint(srv.URL+"/storage/v1/"),
		option.WithoutAuthentication(),
		option.WithHTTPClient(httpClient),
	)
	if err != nil {
		tb.Fatalf("storage.NewClient: %v", err)
	}
	tb.Cleanup(func() { _ = client.Close() })

	rc := NewReplicaClient()
	rc.client = client
	rc.bkt = client.Bucket("litestream-test")
	rc.Bucket = "litestream-test"
	rc.Path = "integration"
	return rc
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
	srv := newGSDeleteServer()
	srv.delay = 5 * time.Millisecond
	rc := newTestGSDeleteClient(t, srv)

	files := makeTestLTXFiles(30)
	if err := rc.DeleteLTXFiles(t.Context(), files); err != nil {
		t.Fatalf("DeleteLTXFiles: %v", err)
	}

	if got := srv.reqs.Load(); got != 30 {
		t.Fatalf("requests=%d, want 30", got)
	}
	if got := srv.maxInFlight.Load(); got < 2 {
		t.Fatalf("maxInFlight=%d, want >= 2 (concurrent deletes)", got)
	} else if got > 16 {
		t.Fatalf("maxInFlight=%d, want <= 16 (bounded concurrency)", got)
	}
	if len(srv.deleted) != 30 {
		t.Fatalf("deleted=%d, want 30", len(srv.deleted))
	}
}

func TestReplicaClient_DeleteLTXFiles_NotFoundIgnored(t *testing.T) {
	srv := newGSDeleteServer()
	rc := newTestGSDeleteClient(t, srv)

	files := makeTestLTXFiles(5)
	missingKey := litestream.LTXFilePath(rc.Path, 0, 2, 2)
	srv.notFound[missingKey] = true

	if err := rc.DeleteLTXFiles(t.Context(), files); err != nil {
		t.Fatalf("DeleteLTXFiles: %v", err)
	}
	if len(srv.deleted) != 4 {
		t.Fatalf("deleted=%d, want 4", len(srv.deleted))
	}
}

func TestReplicaClient_DeleteLTXFiles_PartialFailure(t *testing.T) {
	srv := newGSDeleteServer()
	rc := newTestGSDeleteClient(t, srv)

	files := makeTestLTXFiles(10)
	failKey := litestream.LTXFilePath(rc.Path, 0, 5, 5)
	srv.failKey = failKey

	err := rc.DeleteLTXFiles(t.Context(), files)
	if err == nil {
		t.Fatal("expected error on partial failure, got nil")
	}
	if !strings.Contains(err.Error(), failKey) {
		t.Fatalf("error=%q, want it to mention %q", err.Error(), failKey)
	}
}

func TestReplicaClient_DeleteLTXFiles_EmptyAndCanceled(t *testing.T) {
	srv := newGSDeleteServer()
	rc := newTestGSDeleteClient(t, srv)

	if err := rc.DeleteLTXFiles(t.Context(), nil); err != nil {
		t.Fatalf("DeleteLTXFiles(nil): %v", err)
	}
	if got := srv.reqs.Load(); got != 0 {
		t.Fatalf("requests=%d, want 0", got)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := rc.DeleteLTXFiles(ctx, makeTestLTXFiles(5))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("DeleteLTXFiles(canceled) err=%v, want context.Canceled", err)
	}
}

func BenchmarkReplicaClient_DeleteLTXFiles(b *testing.B) {
	srv := newGSDeleteServer()
	srv.delay = 2 * time.Millisecond
	rc := newTestGSDeleteClient(b, srv)
	files := makeTestLTXFiles(30)
	ctx := b.Context()

	b.ResetTimer()
	for b.Loop() {
		if err := rc.DeleteLTXFiles(ctx, files); err != nil {
			b.Fatalf("DeleteLTXFiles: %v", err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(srv.reqs.Load())/float64(b.N), "reqs/op")
	b.ReportMetric(float64(srv.maxInFlight.Load()), "max-inflight")
}
