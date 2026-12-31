package webdav_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/superfly/ltx"
	dav "golang.org/x/net/webdav"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/webdav"
)

// A PUT can fail after a WebDAV server has written part of the request body.
// Litestream must not mistake the partial object for a successfully replicated TXID.
func TestReplicaClient_InterruptedUploadRestore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var interrupt atomic.Bool
	handler := &dav.Handler{FileSystem: dav.NewMemFS(), LockSystem: dav.NewMemLS()}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && interrupt.CompareAndSwap(true, false) {
			// Keep the truncated bytes written by the actual WebDAV handler,
			// but close the connection before returning the upload response.
			r.Body = struct {
				io.Reader
				io.Closer
			}{
				io.MultiReader(io.LimitReader(r.Body, 8192), iotest.ErrReader(io.ErrUnexpectedEOF)), r.Body,
			}
			handler.ServeHTTP(httptest.NewRecorder(), r)
			panic(http.ErrAbortHandler)
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()

	dir := t.TempDir()
	filename := filepath.Join(dir, "source.db")
	app, err := sql.Open("sqlite", filename)
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	if _, err := app.ExecContext(ctx, "PRAGMA journal_mode=WAL; CREATE TABLE records (payload BLOB)"); err != nil {
		t.Fatal(err)
	}
	client := newTestReplicaClient(server.URL)
	client.Path = "/replica"
	db := litestream.NewDB(filename)
	db.MonitorInterval = 0
	db.Replica = litestream.NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer db.Close(ctx)
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}

	if _, err := app.ExecContext(ctx, "INSERT INTO records VALUES (randomblob(200000))"); err != nil {
		t.Fatal(err)
	}
	var want []byte
	if err := app.QueryRowContext(ctx, "SELECT payload FROM records").Scan(&want); err != nil {
		t.Fatal(err)
	}
	interrupt.Store(true)
	if err := db.SyncAndWait(ctx); err == nil {
		t.Fatal("expected interrupted upload to fail")
	} else {
		t.Logf("interrupted sync: %v", err)
	}
	if interrupt.Load() {
		t.Fatal("upload interruption was not exercised")
	}
	if status, err := db.SyncStatus(ctx); err != nil {
		t.Fatal(err)
	} else if status.InSync {
		t.Errorf("in sync after interrupted upload: %+v", status)
	}
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatalf("retry sync: %v", err)
	}
	if status, err := db.SyncStatus(ctx); err != nil {
		t.Fatal(err)
	} else if !status.InSync {
		t.Fatalf("not in sync after retry: %+v", status)
	}

	opt := litestream.NewRestoreOptions()
	opt.OutputPath = filepath.Join(dir, "restored.db")
	if err := db.Replica.Restore(ctx, opt); err != nil {
		t.Fatalf("restore after retry: %v", err)
	}
	restored, err := sql.Open("sqlite", opt.OutputPath)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	var got []byte
	if err := restored.QueryRowContext(ctx, "SELECT payload FROM records").Scan(&got); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("restored payload differs: %d bytes, want %d", len(got), len(want))
	}
}

func TestReplicaClient_WriteLTXFile_AtomicPublication(t *testing.T) {
	ctx := context.Background()
	for _, level := range []int{0, litestream.SnapshotLevel} {
		t.Run(strconv.Itoa(level), func(t *testing.T) {
			handler := &dav.Handler{FileSystem: dav.NewMemFS(), LockSystem: dav.NewMemLS()}
			var rejectMove, rejectCleanup, loseMoveResponse atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "MOVE" {
					if rejectMove.Load() {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					if loseMoveResponse.CompareAndSwap(true, false) {
						handler.ServeHTTP(httptest.NewRecorder(), r)
						panic(http.ErrAbortHandler)
					}
				}
				if r.Method == http.MethodDelete && rejectCleanup.Load() {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				handler.ServeHTTP(w, r)
			}))
			defer server.Close()
			client := newTestReplicaClient(server.URL)
			client.Path = "/replica"
			original := buildLTXPayload(1, 1, []byte("original"))
			replacement := buildLTXPayload(1, 1, []byte("replacement"))
			if _, err := client.WriteLTXFile(ctx, level, 1, 1, bytes.NewReader(original)); err != nil {
				t.Fatal(err)
			}
			rejectMove.Store(true)
			rejectCleanup.Store(true)
			if _, err := client.WriteLTXFile(ctx, level, 1, 1, bytes.NewReader(replacement)); err == nil {
				t.Fatal("expected failed MOVE")
			}
			// A failed cleanup may leave the staged object behind, but neither
			// listings nor reads of the original LTX should be affected.
			infos, err := litestream.FindLTXFiles(ctx, client, level, false, func(*ltx.FileInfo) (bool, error) { return true, nil })
			if err != nil {
				t.Fatal(err)
			}
			if len(infos) != 1 || infos[0].Size != int64(len(original)) {
				t.Fatalf("unexpected list after failed publish: %v", infos)
			}
			read := func(want []byte) {
				t.Helper()
				rc, err := client.OpenLTXFile(ctx, level, 1, 1, 0, 0)
				if err != nil {
					t.Fatal(err)
				}
				defer rc.Close()
				got, err := io.ReadAll(rc)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("got %d bytes, want %d intact bytes", len(got), len(want))
				}
			}
			read(original)
			rejectMove.Store(false)
			rejectCleanup.Store(false)
			loseMoveResponse.Store(true)
			// The MOVE may have happened even when the transport fails.
			// Whether the HTTP layer retries or returns an error, the final
			// file must never be deleted or left incomplete.
			_, _ = client.WriteLTXFile(ctx, level, 1, 1, bytes.NewReader(replacement))
			if loseMoveResponse.Load() {
				t.Fatal("did not exercise lost MOVE response")
			}
			read(replacement)
			if _, err := client.WriteLTXFile(ctx, level, 1, 1, bytes.NewReader(replacement)); err != nil {
				t.Fatal(err)
			}
			read(replacement)
		})
	}
}

func TestReplicaClient_Type(t *testing.T) {
	c := webdav.NewReplicaClient()
	if got, want := c.Type(), "webdav"; got != want {
		t.Fatalf("Type()=%v, want %v", got, want)
	}
}

func TestReplicaClient_Init_RequiresURL(t *testing.T) {
	c := webdav.NewReplicaClient()
	c.URL = ""

	if err := c.Init(context.TODO()); err == nil {
		t.Fatal("expected error when URL is empty")
	} else if got, want := err.Error(), "webdav url required"; got != want {
		t.Fatalf("error=%v, want %v", got, want)
	}
}

func TestReplicaClient_DeleteAll_NotFound(t *testing.T) {
	srv := newFakeWebDAVServer()
	srv.deleteReturn404["/missing"] = true

	ts := httptest.NewServer(srv)
	defer ts.Close()

	c := newTestReplicaClient(ts.URL)
	c.Path = "/missing"

	if err := c.DeleteAll(context.Background()); err != nil {
		t.Fatalf("DeleteAll returned error: %v", err)
	}
}

func TestReplicaClient_LTXFiles_PathNotFound(t *testing.T) {
	srv := newFakeWebDAVServer()
	srv.propfindReturn404["/missing/ltx/0"] = true

	ts := httptest.NewServer(srv)
	defer ts.Close()

	c := newTestReplicaClient(ts.URL)
	c.Path = "/missing"

	itr, err := c.LTXFiles(context.Background(), 0, 0, false)
	if err != nil {
		t.Fatalf("LTXFiles returned error: %v", err)
	}
	defer itr.Close()

	if itr.Next() {
		t.Fatal("expected no iterator items when directory is missing")
	}
}

func TestReplicaClient_OpenLTXFile_RangeFallback(t *testing.T) {
	srv := newFakeWebDAVServer()
	srv.ignoreRange = true // simulate server ignoring Range requests

	ts := httptest.NewServer(srv)
	defer ts.Close()

	c := newTestReplicaClient(ts.URL)
	c.Path = "/db"

	payload := []byte("ABCDEFGHIJ")
	ltxData := buildLTXPayload(1, 2, payload)

	if _, err := c.WriteLTXFile(context.Background(), 0, 1, 2, bytes.NewReader(ltxData)); err != nil {
		t.Fatalf("WriteLTXFile failed: %v", err)
	}

	rc, err := c.OpenLTXFile(context.Background(), 0, 1, 2, 0, int64(len(payload)))
	if err != nil {
		t.Fatalf("OpenLTXFile failed: %v", err)
	}
	defer rc.Close()

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("ReadAll failed: %v", err)
	}

	if want := ltxData[:len(payload)]; !bytes.Equal(got, want) {
		t.Fatalf("OpenLTXFile range fallback returned %q, want %q", got, want)
	}
}

func TestReplicaClient_OpenLTXFile_OffsetOnly(t *testing.T) {
	srv := newFakeWebDAVServer()

	ts := httptest.NewServer(srv)
	defer ts.Close()

	c := newTestReplicaClient(ts.URL)
	c.Path = "/db"

	payload := []byte("ABCDEFGHIJ")
	ltxData := buildLTXPayload(10, 12, payload)

	if _, err := c.WriteLTXFile(context.Background(), 0, 10, 12, bytes.NewReader(ltxData)); err != nil {
		t.Fatalf("WriteLTXFile failed: %v", err)
	}

	offset := int64(len(ltxData) - len(payload)/2)
	rc, err := c.OpenLTXFile(context.Background(), 0, 10, 12, offset, 0)
	if err != nil {
		t.Fatalf("OpenLTXFile failed: %v", err)
	}
	defer rc.Close()

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("ReadAll failed: %v", err)
	}

	if want := ltxData[offset:]; !bytes.Equal(got, want) {
		t.Fatalf("OpenLTXFile offset reader returned %q, want %q", got, want)
	}
}

func TestReplicaClient_LTXFiles_UseMetadata(t *testing.T) {
	for _, tt := range []struct {
		name        string
		ignoreRange bool
	}{
		{"RangeSupported", false},
		{"RangeIgnored", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			srv := newFakeWebDAVServer()
			srv.ignoreRange = tt.ignoreRange

			ts := httptest.NewServer(srv)
			defer ts.Close()

			c := newTestReplicaClient(ts.URL)
			c.Path = "/db"

			// The server stamps files with the upload time; the header has the real one.
			wantAt := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
			for i := ltx.TXID(1); i <= 2; i++ {
				data := buildLTXPayloadAt(i, i, wantAt.Add(time.Duration(i)*time.Minute), []byte("payload"))
				if _, err := c.WriteLTXFile(context.Background(), 0, i, i, bytes.NewReader(data)); err != nil {
					t.Fatalf("WriteLTXFile failed: %v", err)
				}
			}

			infos, err := litestream.FindLTXFiles(context.Background(), c, 0, true, func(*ltx.FileInfo) (bool, error) { return true, nil })
			if err != nil {
				t.Fatal(err)
			} else if got, want := len(infos), 2; got != want {
				t.Fatalf("len=%d, want %d", got, want)
			}
			for _, info := range infos {
				want := wantAt.Add(time.Duration(info.MaxTXID) * time.Minute)
				if got := info.CreatedAt; !got.Equal(want) {
					t.Fatalf("TXID %d: CreatedAt=%v, want %v", info.MaxTXID, got, want)
				}
			}
		})
	}
}

func TestReplicaClient_MetadataFailure(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			srv := newFakeWebDAVServer()
			filename := "/db/ltx/0/0000000000000002-0000000000000002.ltx"
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet && r.URL.Path == filename {
					w.WriteHeader(status)
					_, _ = w.Write(bytes.Repeat([]byte("x"), ltx.HeaderSize))
					return
				}
				srv.ServeHTTP(w, r)
			}))
			defer ts.Close()

			c := newTestReplicaClient(ts.URL)
			c.Path = "/db"
			base := time.Now().Add(-time.Hour)
			for i := ltx.TXID(1); i <= 2; i++ {
				data := buildLTXPayloadAt(i, i, base.Add(time.Duration(i)*time.Minute), []byte("payload"))
				if _, err := c.WriteLTXFile(context.Background(), 0, i, i, bytes.NewReader(data)); err != nil {
					t.Fatal(err)
				}
			}

			infos, err := litestream.FindLTXFiles(context.Background(), c, 0, false, func(*ltx.FileInfo) (bool, error) { return true, nil })
			if err != nil {
				t.Fatal(err)
			}
			if len(infos) != 2 {
				t.Fatalf("len=%d, want 2", len(infos))
			}

			if _, err := litestream.FindLTXFiles(context.Background(), c, 0, true, func(*ltx.FileInfo) (bool, error) { return true, nil }); err == nil {
				t.Fatal("expected metadata error")
			}
			infos, err = litestream.CalcRestorePlan(context.Background(), c, 0, base.Add(3*time.Minute), slog.Default())
			if err == nil {
				t.Fatalf("expected metadata error, got restore plan: %v", infos)
			}
			if infos != nil {
				t.Fatalf("expected no restore plan, got %v", infos)
			}
		})
	}
}

func TestReplicaClient_LTXFiles_UseMetadata_ContextCanceled(t *testing.T) {
	srv := newFakeWebDAVServer()

	ts := httptest.NewServer(srv)
	defer ts.Close()

	c := newTestReplicaClient(ts.URL)
	c.Path = "/db"

	data := buildLTXPayload(1, 1, []byte("payload"))
	if _, err := c.WriteLTXFile(context.Background(), 0, 1, 1, bytes.NewReader(data)); err != nil {
		t.Fatalf("WriteLTXFile failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := c.LTXFiles(ctx, 0, 0, true); !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v, want %v", err, context.Canceled)
	}
}

func TestReplicaClient_LTXFiles_UseMetadata_ContextCanceledDuringRead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := newFakeWebDAVServer()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			cancel()
		}
		srv.ServeHTTP(w, r)
	}))
	defer ts.Close()

	c := newTestReplicaClient(ts.URL)
	c.Path = "/db"
	data := buildLTXPayload(1, 1, []byte("payload"))
	if _, err := c.WriteLTXFile(context.Background(), 0, 1, 1, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}

	itr, err := c.LTXFiles(ctx, 0, 0, true)
	if itr != nil {
		defer itr.Close()
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v, want %v", err, context.Canceled)
	}
	if itr != nil {
		t.Fatal("expected no iterator after cancellation")
	}
}

// newTestReplicaClient returns a replica client pointed at a test server.
func newTestReplicaClient(baseURL string) *webdav.ReplicaClient {
	c := webdav.NewReplicaClient()
	c.URL = baseURL
	c.Timeout = time.Second
	return c
}

// buildLTXPayload constructs a minimal valid LTX file with payload data.
func buildLTXPayload(minTXID, maxTXID ltx.TXID, payload []byte) []byte {
	return buildLTXPayloadAt(minTXID, maxTXID, time.Now(), payload)
}

// buildLTXPayloadAt is buildLTXPayload with a given header timestamp.
func buildLTXPayloadAt(minTXID, maxTXID ltx.TXID, timestamp time.Time, payload []byte) []byte {
	hdr := ltx.Header{
		Version:   1,
		PageSize:  4096,
		Commit:    1,
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Timestamp: timestamp.UnixMilli(),
	}
	headerBytes, _ := hdr.MarshalBinary()
	return append(headerBytes, payload...)
}

// fakeWebDAVServer provides a minimal in-memory WebDAV implementation for tests.
type fakeWebDAVServer struct {
	mu                sync.Mutex
	files             map[string][]byte
	ignoreRange       bool
	deleteReturn404   map[string]bool
	propfindReturn404 map[string]bool
}

func newFakeWebDAVServer() *fakeWebDAVServer {
	return &fakeWebDAVServer{
		files:             make(map[string][]byte),
		deleteReturn404:   make(map[string]bool),
		propfindReturn404: make(map[string]bool),
	}
}

func (s *fakeWebDAVServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch r.Method {
	case http.MethodOptions:
		w.WriteHeader(http.StatusOK)
	case "MKCOL":
		w.WriteHeader(http.StatusCreated)
	case http.MethodPut:
		body, _ := io.ReadAll(r.Body)
		s.files[r.URL.Path] = body
		w.WriteHeader(http.StatusCreated)
	case "MOVE":
		dst, err := url.Parse(r.Header.Get("Destination"))
		if err != nil || dst.Path == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		data, ok := s.files[r.URL.Path]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, exists := s.files[dst.Path]
		if exists && r.Header.Get("Overwrite") == "F" {
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
		s.files[dst.Path] = data
		delete(s.files, r.URL.Path)
		if exists {
			w.WriteHeader(http.StatusNoContent)
		} else {
			w.WriteHeader(http.StatusCreated)
		}
	case http.MethodGet:
		s.handleGet(w, r)
	case http.MethodDelete:
		s.handleDelete(w, r)
	case "PROPFIND":
		s.handlePropfind(w, r)
	default:
		w.WriteHeader(http.StatusNotImplemented)
	}
}

func (s *fakeWebDAVServer) handleGet(w http.ResponseWriter, r *http.Request) {
	data, ok := s.files[r.URL.Path]
	if !ok {
		http.NotFound(w, r)
		return
	}
	rangeHeader := r.Header.Get("Range")
	if rangeHeader != "" && !s.ignoreRange {
		start, end, err := parseRange(rangeHeader, len(data))
		if err != nil {
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}

		w.Header().Set("Content-Length", strconv.Itoa(end-start))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(data[start:end])
		return
	}

	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *fakeWebDAVServer) handleDelete(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimSuffix(r.URL.Path, "/")
	if s.deleteReturn404[trimmed] {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	if _, ok := s.files[r.URL.Path]; ok {
		delete(s.files, r.URL.Path)
		w.WriteHeader(http.StatusNoContent)
		return
	}

	w.WriteHeader(http.StatusNotFound)
}

func (s *fakeWebDAVServer) handlePropfind(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimSuffix(r.URL.Path, "/")
	if s.propfindReturn404[trimmed] {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	// List the files directly under the path, stamped with the current time
	// like a server that records when it received them.
	now := time.Now().UTC().Format(http.TimeFormat)
	var children strings.Builder
	for name, data := range s.files {
		if path.Dir(name) == trimmed {
			fmt.Fprintf(&children, `<d:response><d:href>%s</d:href><d:propstat><d:prop><d:getcontentlength>%d</d:getcontentlength><d:getlastmodified>%s</d:getlastmodified></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response>`, name, len(data), now)
		}
	}

	response := fmt.Sprintf(`<?xml version="1.0" encoding="utf-8"?>
<d:multistatus xmlns:d="DAV:">
  <d:response>
    <d:href>%s/</d:href>
    <d:propstat>
      <d:prop>
        <d:resourcetype><d:collection/></d:resourcetype>
        <d:getcontentlength>0</d:getcontentlength>
        <d:getlastmodified>%s</d:getlastmodified>
      </d:prop>
      <d:status>HTTP/1.1 200 OK</d:status>
    </d:propstat>
  </d:response>%s
</d:multistatus>`, trimmed, now, children.String())

	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(response)))
	w.WriteHeader(207)
	_, _ = w.Write([]byte(response))
}

func parseRange(header string, size int) (start, end int, err error) {
	if !strings.HasPrefix(header, "bytes=") {
		return 0, 0, fmt.Errorf("unsupported range header: %s", header)
	}
	parts := strings.Split(strings.TrimPrefix(header, "bytes="), "-")
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("invalid range header: %s", header)
	}
	start, err = strconv.Atoi(parts[0])
	if err != nil {
		return 0, 0, err
	}
	if parts[1] == "" {
		end = size
	} else {
		end, err = strconv.Atoi(parts[1])
		if err != nil {
			return 0, 0, err
		}
		end++ // range end is inclusive
	}

	if start < 0 || end > size || start >= end {
		return 0, 0, fmt.Errorf("invalid range [%d, %d) for size %d", start, end, size)
	}
	return start, end, nil
}
