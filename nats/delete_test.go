package nats

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/superfly/ltx"
)

type deleteTrackingObjectStore struct {
	jetstream.ObjectStore

	mu       sync.Mutex
	deleted  map[string]int
	notFound map[string]bool
	failName string
	delay    time.Duration

	reqs        atomic.Int64
	inFlight    atomic.Int64
	maxInFlight atomic.Int64
}

func newDeleteTrackingObjectStore() *deleteTrackingObjectStore {
	return &deleteTrackingObjectStore{
		deleted:  make(map[string]int),
		notFound: make(map[string]bool),
	}
}

func (s *deleteTrackingObjectStore) Delete(ctx context.Context, name string) error {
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
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.failName != "" && name == s.failName {
		return errors.New("injected delete error")
	}
	if s.notFound[name] {
		return jetstream.ErrObjectNotFound
	}
	s.deleted[name]++
	return nil
}

func newTestNATSDeleteClient(store jetstream.ObjectStore) *ReplicaClient {
	c := NewReplicaClient()
	c.BucketName = "litestream-test"
	c.Path = "db"
	c.nc = &natsgo.Conn{}
	c.objectStore = store
	return c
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
	store := newDeleteTrackingObjectStore()
	store.delay = 5 * time.Millisecond
	c := newTestNATSDeleteClient(store)

	files := makeTestLTXFiles(30)
	if err := c.DeleteLTXFiles(t.Context(), files); err != nil {
		t.Fatalf("DeleteLTXFiles: %v", err)
	}

	if got := store.reqs.Load(); got != 30 {
		t.Fatalf("requests=%d, want 30", got)
	}
	if got := store.maxInFlight.Load(); got < 2 {
		t.Fatalf("maxInFlight=%d, want >= 2 (concurrent deletes)", got)
	} else if got > 16 {
		t.Fatalf("maxInFlight=%d, want <= 16 (bounded concurrency)", got)
	}
	if len(store.deleted) != 30 {
		t.Fatalf("deleted=%d, want 30", len(store.deleted))
	}
}

func TestReplicaClient_DeleteLTXFiles_NotFoundIgnored(t *testing.T) {
	store := newDeleteTrackingObjectStore()
	c := newTestNATSDeleteClient(store)

	files := makeTestLTXFiles(5)
	missingName := c.ltxPath(0, 2, 2)
	store.notFound[missingName] = true

	if err := c.DeleteLTXFiles(t.Context(), files); err != nil {
		t.Fatalf("DeleteLTXFiles: %v", err)
	}
	if len(store.deleted) != 4 {
		t.Fatalf("deleted=%d, want 4", len(store.deleted))
	}
}

func TestReplicaClient_DeleteLTXFiles_PartialFailure(t *testing.T) {
	store := newDeleteTrackingObjectStore()
	c := newTestNATSDeleteClient(store)

	files := makeTestLTXFiles(10)
	failName := c.ltxPath(0, 5, 5)
	store.failName = failName

	err := c.DeleteLTXFiles(t.Context(), files)
	if err == nil {
		t.Fatal("expected error on partial failure, got nil")
	}
	if !strings.Contains(err.Error(), failName) {
		t.Fatalf("error=%q, want it to mention %q", err.Error(), failName)
	}
}

func TestReplicaClient_DeleteLTXFiles_EmptyAndCanceled(t *testing.T) {
	store := newDeleteTrackingObjectStore()
	c := newTestNATSDeleteClient(store)

	if err := c.DeleteLTXFiles(t.Context(), nil); err != nil {
		t.Fatalf("DeleteLTXFiles(nil): %v", err)
	}
	if got := store.reqs.Load(); got != 0 {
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
	store := newDeleteTrackingObjectStore()
	store.delay = 2 * time.Millisecond
	c := newTestNATSDeleteClient(store)
	files := makeTestLTXFiles(30)
	ctx := b.Context()

	b.ResetTimer()
	for b.Loop() {
		if err := c.DeleteLTXFiles(ctx, files); err != nil {
			b.Fatalf("DeleteLTXFiles: %v", err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(store.reqs.Load())/float64(b.N), "reqs/op")
	b.ReportMetric(float64(store.maxInFlight.Load()), "max-inflight")
}
