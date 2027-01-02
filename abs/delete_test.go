package abs

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
)

type absDeleteServer struct {
	mu       sync.Mutex
	deleted  map[string]int
	notFound map[string]bool
	failKey  string
	delay    time.Duration

	totalReqs  atomic.Int64
	batchReqs  atomic.Int64
	singleReqs atomic.Int64
}

func newABSDeleteServer() *absDeleteServer {
	return &absDeleteServer{
		deleted:  make(map[string]int),
		notFound: make(map[string]bool),
	}
}

func (s *absDeleteServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.totalReqs.Add(1)

	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-r.Context().Done():
			return
		}
	}

	if r.Method == http.MethodPost && r.URL.Query().Get("comp") == "batch" {
		s.batchReqs.Add(1)
		s.handleBatch(w, r)
		return
	}

	if r.Method == http.MethodDelete {
		s.singleReqs.Add(1)
		s.handleSingleDelete(w, r)
		return
	}

	http.Error(w, "unexpected request", http.StatusMethodNotAllowed)
}

func (s *absDeleteServer) handleSingleDelete(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/litestream-test/")
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.failKey != "" && key == s.failKey {
		w.Header().Set("x-ms-error-code", "InternalError")
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	if s.notFound[key] {
		w.Header().Set("x-ms-error-code", "BlobNotFound")
		w.WriteHeader(http.StatusNotFound)
		return
	}
	s.deleted[key]++
	w.WriteHeader(http.StatusAccepted)
}

func (s *absDeleteServer) handleBatch(w http.ResponseWriter, r *http.Request) {
	_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	mr := multipart.NewReader(r.Body, params["boundary"])
	var respBuf bytes.Buffer
	mw := multipart.NewWriter(&respBuf)
	const respBoundary = "batchresponse_test"
	_ = mw.SetBoundary(respBoundary)

	count := 0
	for {
		part, err := mr.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		count++
		contentID := part.Header.Get("Content-ID")
		rawReq, err := io.ReadAll(part)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		subReq, err := http.ReadRequest(bufio.NewReader(bytes.NewReader(rawReq)))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		key := strings.TrimPrefix(subReq.URL.Path, "/litestream-test/")

		var subResp string
		s.mu.Lock()
		switch {
		case s.failKey != "" && key == s.failKey:
			subResp = "HTTP/1.1 403 Forbidden\r\nx-ms-error-code: AuthorizationFailure\r\nContent-Length: 0\r\n\r\n"
		case s.notFound[key]:
			subResp = "HTTP/1.1 404 Not Found\r\nx-ms-error-code: BlobNotFound\r\nContent-Length: 0\r\n\r\n"
		default:
			s.deleted[key]++
			subResp = "HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\n\r\n"
		}
		s.mu.Unlock()

		hdr := make(textproto.MIMEHeader)
		hdr.Set("Content-Type", "application/http")
		if contentID != "" {
			hdr.Set("Content-ID", contentID)
		}
		pw, err := mw.CreatePart(hdr)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_, _ = io.WriteString(pw, subResp)
	}

	if count > 256 {
		w.Header().Set("x-ms-error-code", "ExceedsMaxBatchRequestCount")
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	_ = mw.Close()
	w.Header().Set("Content-Type", "multipart/mixed; boundary="+respBoundary)
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write(respBuf.Bytes())
}

func newTestABSDeleteClient(tb testing.TB, handler http.Handler) *ReplicaClient {
	tb.Helper()

	srv := httptest.NewServer(handler)
	tb.Cleanup(srv.Close)

	client, err := azblob.NewClientWithNoCredential(srv.URL, nil)
	if err != nil {
		tb.Fatalf("NewClientWithNoCredential: %v", err)
	}

	rc := NewReplicaClient()
	rc.client = client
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

func TestReplicaClient_DeleteLTXFiles_Batch(t *testing.T) {
	srv := newABSDeleteServer()
	rc := newTestABSDeleteClient(t, srv)

	files := makeTestLTXFiles(30)
	if err := rc.DeleteLTXFiles(t.Context(), files); err != nil {
		t.Fatalf("DeleteLTXFiles: %v", err)
	}

	if got := srv.totalReqs.Load(); got != 1 {
		t.Fatalf("totalReqs=%d, want 1 (batched)", got)
	}
	if got := srv.batchReqs.Load(); got != 1 {
		t.Fatalf("batchReqs=%d, want 1", got)
	}
	if len(srv.deleted) != 30 {
		t.Fatalf("deleted=%d, want 30", len(srv.deleted))
	}
}

func TestReplicaClient_DeleteLTXFiles_BatchChunksOver256(t *testing.T) {
	srv := newABSDeleteServer()
	rc := newTestABSDeleteClient(t, srv)

	files := makeTestLTXFiles(300)
	if err := rc.DeleteLTXFiles(t.Context(), files); err != nil {
		t.Fatalf("DeleteLTXFiles: %v", err)
	}

	if got := srv.batchReqs.Load(); got != 2 {
		t.Fatalf("batchReqs=%d, want 2 (256 + 44)", got)
	}
	if len(srv.deleted) != 300 {
		t.Fatalf("deleted=%d, want 300", len(srv.deleted))
	}
}

func TestReplicaClient_DeleteLTXFiles_SingleAndEmpty(t *testing.T) {
	srv := newABSDeleteServer()
	rc := newTestABSDeleteClient(t, srv)

	if err := rc.DeleteLTXFiles(t.Context(), nil); err != nil {
		t.Fatalf("DeleteLTXFiles(nil): %v", err)
	}
	if got := srv.totalReqs.Load(); got != 0 {
		t.Fatalf("totalReqs=%d, want 0", got)
	}

	if err := rc.DeleteLTXFiles(t.Context(), makeTestLTXFiles(1)); err != nil {
		t.Fatalf("DeleteLTXFiles(1): %v", err)
	}
	if got := srv.totalReqs.Load(); got != 1 {
		t.Fatalf("totalReqs=%d, want 1", got)
	}
	if len(srv.deleted) != 1 {
		t.Fatalf("deleted=%d, want 1", len(srv.deleted))
	}
}

func TestReplicaClient_DeleteLTXFiles_NotFoundIgnored(t *testing.T) {
	srv := newABSDeleteServer()
	rc := newTestABSDeleteClient(t, srv)

	files := makeTestLTXFiles(5)
	missingKey := litestream.LTXFilePath(rc.Path, 0, 3, 3)
	srv.notFound[missingKey] = true

	if err := rc.DeleteLTXFiles(t.Context(), files); err != nil {
		t.Fatalf("DeleteLTXFiles: %v", err)
	}
	if len(srv.deleted) != 4 {
		t.Fatalf("deleted=%d, want 4", len(srv.deleted))
	}
}

func TestReplicaClient_DeleteLTXFiles_PartialFailure(t *testing.T) {
	srv := newABSDeleteServer()
	rc := newTestABSDeleteClient(t, srv)

	files := makeTestLTXFiles(10)
	failKey := litestream.LTXFilePath(rc.Path, 0, 7, 7)
	srv.failKey = failKey

	err := rc.DeleteLTXFiles(t.Context(), files)
	if err == nil {
		t.Fatal("expected error on partial batch failure, got nil")
	}
	if !strings.Contains(err.Error(), failKey) {
		t.Fatalf("error=%q, want it to mention %q", err.Error(), failKey)
	}
}

func TestReplicaClient_DeleteLTXFiles_Canceled(t *testing.T) {
	srv := newABSDeleteServer()
	rc := newTestABSDeleteClient(t, srv)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := rc.DeleteLTXFiles(ctx, makeTestLTXFiles(5))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("DeleteLTXFiles(canceled) err=%v, want context.Canceled", err)
	}
}

func BenchmarkReplicaClient_DeleteLTXFiles(b *testing.B) {
	srv := newABSDeleteServer()
	srv.delay = 2 * time.Millisecond
	rc := newTestABSDeleteClient(b, srv)
	files := makeTestLTXFiles(30)
	ctx := b.Context()

	b.ResetTimer()
	for b.Loop() {
		if err := rc.DeleteLTXFiles(ctx, files); err != nil {
			b.Fatalf("DeleteLTXFiles: %v", err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(srv.totalReqs.Load())/float64(b.N), "reqs/op")
}
