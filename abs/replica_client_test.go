package abs

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
)

func TestReplicaClient_LTXFilesSeek(t *testing.T) {
	names := []string{
		litestream.LTXFilePath("integration", 0, 1, 1),
		litestream.LTXFilePath("integration", 0, 3, 3),
		litestream.LTXFilePath("integration", 0, 5, 5),
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestedPrefix := r.URL.Query().Get("prefix")
		response := listBlobsResponse{
			ServiceEndpoint: serverURL(r),
			ContainerName:   "litestream-test",
		}
		for _, name := range names {
			if strings.HasPrefix(name, requestedPrefix) {
				response.Blobs = append(response.Blobs, newListBlob(name))
			}
		}

		w.Header().Set("Content-Type", "application/xml")
		if err := xml.NewEncoder(w).Encode(response); err != nil {
			t.Errorf("encode response: %v", err)
		}
	}))
	t.Cleanup(server.Close)

	client, err := azblob.NewClientWithNoCredential(server.URL, nil)
	if err != nil {
		t.Fatalf("NewClientWithNoCredential: %v", err)
	}
	rc := NewReplicaClient()
	rc.client = client
	rc.Bucket = "litestream-test"
	rc.Path = "integration"

	for _, tt := range []struct {
		name string
		seek ltx.TXID
		want []ltx.TXID
	}{
		{name: "exact", seek: 3, want: []ltx.TXID{3, 5}},
		{name: "next available", seek: 2, want: []ltx.TXID{3, 5}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			itr, err := rc.LTXFiles(t.Context(), 0, tt.seek, false)
			if err != nil {
				t.Fatalf("LTXFiles: %v", err)
			}

			var got []ltx.TXID
			for itr.Next() {
				got = append(got, itr.Item().MinTXID)
			}
			if err := itr.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if !slices.Equal(got, tt.want) {
				t.Fatalf("MinTXIDs=%v, want %v", got, tt.want)
			}
		})
	}
}

type listBlobsResponse struct {
	XMLName         xml.Name   `xml:"EnumerationResults"`
	ServiceEndpoint string     `xml:"ServiceEndpoint,attr"`
	ContainerName   string     `xml:"ContainerName,attr"`
	Blobs           []listBlob `xml:"Blobs>Blob"`
	NextMarker      string     `xml:"NextMarker"`
}

type listBlob struct {
	Name       string             `xml:"Name"`
	Properties listBlobProperties `xml:"Properties"`
}

type listBlobProperties struct {
	ETag          string `xml:"Etag"`
	LastModified  string `xml:"Last-Modified"`
	CreationTime  string `xml:"Creation-Time"`
	ContentLength int64  `xml:"Content-Length"`
}

func newListBlob(name string) listBlob {
	timestamp := time.Date(2026, time.August, 21, 12, 0, 0, 0, time.UTC).Format(http.TimeFormat)
	return listBlob{
		Name: name,
		Properties: listBlobProperties{
			ETag:          `"etag"`,
			LastModified:  timestamp,
			CreationTime:  timestamp,
			ContentLength: 1,
		},
	}
}

func serverURL(r *http.Request) string {
	return "http://" + r.Host
}

func TestReplicaClient_OpenLTXFileWithoutContentLength(t *testing.T) {
	const body = "ltx"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)

	client, err := azblob.NewClientWithNoCredential(server.URL, nil)
	if err != nil {
		t.Fatalf("NewClientWithNoCredential: %v", err)
	}
	rc := NewReplicaClient()
	rc.client = client
	rc.Bucket = "litestream-test"
	rc.Path = "integration"

	reader, err := rc.OpenLTXFile(t.Context(), litestream.SnapshotLevel, 1, 2, 0, 0)
	if err != nil {
		t.Fatalf("OpenLTXFile: %v", err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	got, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != body {
		t.Fatalf("read %q, want %q", got, body)
	}
}

type recordingUploadTransport struct {
	delay       time.Duration
	captureData bool

	putBlobCalls         atomic.Int64
	stageBlockCalls      atomic.Int64
	commitBlockListCalls atomic.Int64

	inFlight       atomic.Int64
	maxConcurrency atomic.Int64

	mu           sync.Mutex
	stagedBlocks map[string][]byte
	finalData    []byte
	finalHeaders http.Header
}

func newRecordingUploadTransport(delay time.Duration, captureData bool) *recordingUploadTransport {
	return &recordingUploadTransport{
		delay:        delay,
		captureData:  captureData,
		stagedBlocks: make(map[string][]byte),
	}
}

func (tr *recordingUploadTransport) resetCounts() {
	tr.putBlobCalls.Store(0)
	tr.stageBlockCalls.Store(0)
	tr.commitBlockListCalls.Store(0)
	tr.inFlight.Store(0)
	tr.maxConcurrency.Store(0)
}

func (tr *recordingUploadTransport) totalRequests() int64 {
	return tr.putBlobCalls.Load() + tr.stageBlockCalls.Load() + tr.commitBlockListCalls.Load()
}

func (tr *recordingUploadTransport) Do(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		defer func() { _ = req.Body.Close() }()
	}
	if req.Method != http.MethodPut {
		return nil, fmt.Errorf("unexpected method %s", req.Method)
	}

	comp := req.URL.Query().Get("comp")
	switch comp {
	case "block":
		tr.stageBlockCalls.Add(1)
		cur := tr.inFlight.Add(1)
		for {
			prev := tr.maxConcurrency.Load()
			if cur <= prev || tr.maxConcurrency.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer tr.inFlight.Add(-1)

		if err := tr.waitDelay(req.Context()); err != nil {
			return nil, err
		}

		data, err := tr.readBody(req)
		if err != nil {
			return nil, err
		}
		if tr.captureData {
			blockID := req.URL.Query().Get("blockid")
			tr.mu.Lock()
			tr.stagedBlocks[blockID] = data
			tr.mu.Unlock()
		}

	case "blocklist":
		tr.commitBlockListCalls.Add(1)
		if err := tr.waitDelay(req.Context()); err != nil {
			return nil, err
		}

		body, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		if tr.captureData {
			var blockList struct {
				Latest []string `xml:"Latest"`
			}
			if err := xml.Unmarshal(body, &blockList); err != nil {
				return nil, fmt.Errorf("unmarshal block list: %w", err)
			}
			tr.mu.Lock()
			var assembled bytes.Buffer
			for _, id := range blockList.Latest {
				b, ok := tr.stagedBlocks[id]
				if !ok {
					tr.mu.Unlock()
					return nil, fmt.Errorf("commit references unstaged block %q", id)
				}
				assembled.Write(b)
			}
			tr.finalData = assembled.Bytes()
			tr.finalHeaders = req.Header.Clone()
			tr.mu.Unlock()
		}

	case "":
		tr.putBlobCalls.Add(1)
		if err := tr.waitDelay(req.Context()); err != nil {
			return nil, err
		}

		data, err := tr.readBody(req)
		if err != nil {
			return nil, err
		}
		if tr.captureData {
			tr.mu.Lock()
			tr.finalData = data
			tr.finalHeaders = req.Header.Clone()
			tr.mu.Unlock()
		}

	default:
		return nil, fmt.Errorf("unexpected comp=%q", comp)
	}

	return &http.Response{
		StatusCode: http.StatusCreated,
		Status:     "201 Created",
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader(nil)),
		Request:    req,
	}, nil
}

func (tr *recordingUploadTransport) waitDelay(ctx context.Context) error {
	if tr.delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(tr.delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (tr *recordingUploadTransport) readBody(req *http.Request) ([]byte, error) {
	if req.Body == nil {
		return nil, nil
	}
	if tr.captureData {
		return io.ReadAll(req.Body)
	}
	_, err := io.Copy(io.Discard, req.Body)
	return nil, err
}

func newTestLTXPayload(tb testing.TB, size int, ts time.Time) []byte {
	tb.Helper()
	hdr := ltx.Header{
		Version:   ltx.Version,
		PageSize:  4096,
		Commit:    1,
		MinTXID:   1,
		MaxTXID:   1,
		Timestamp: ts.UnixMilli(),
	}
	hdrBytes, err := hdr.MarshalBinary()
	if err != nil {
		tb.Fatalf("MarshalBinary: %v", err)
	}
	if size < len(hdrBytes) {
		tb.Fatalf("payload size %d smaller than LTX header %d", size, len(hdrBytes))
	}
	buf := make([]byte, size)
	copy(buf, hdrBytes)
	for i := len(hdrBytes); i < len(buf); i++ {
		buf[i] = byte(i%251 + 1)
	}
	return buf
}

func newRecordingReplicaClient(tb testing.TB, tr *recordingUploadTransport) *ReplicaClient {
	tb.Helper()
	client, err := azblob.NewClientWithNoCredential("https://example.blob.core.windows.net", &azblob.ClientOptions{
		ClientOptions: azcore.ClientOptions{
			Transport: tr,
		},
	})
	if err != nil {
		tb.Fatalf("NewClientWithNoCredential: %v", err)
	}
	rc := NewReplicaClient()
	rc.client = client
	rc.Bucket = "litestream-test"
	rc.Path = "integration"
	return rc
}

func headerValue(h http.Header, key string) string {
	for k, v := range h {
		if strings.EqualFold(k, key) && len(v) > 0 {
			return v[0]
		}
	}
	return ""
}

func TestReplicaClient_WriteLTXFile_SingleBlock(t *testing.T) {
	ts := time.Date(2026, time.August, 21, 12, 34, 56, 789000000, time.UTC)

	for _, tt := range []struct {
		name string
		size int
	}{
		{name: "4KiB", size: 4 * 1024},
		{name: "4MiB", size: 4 * 1024 * 1024},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tr := newRecordingUploadTransport(0, true)
			rc := newRecordingReplicaClient(t, tr)
			payload := newTestLTXPayload(t, tt.size, ts)

			info, err := rc.WriteLTXFile(t.Context(), 0, 1, 1, bytes.NewReader(payload))
			if err != nil {
				t.Fatalf("WriteLTXFile: %v", err)
			}

			if got := tr.putBlobCalls.Load(); got != 1 {
				t.Fatalf("PutBlob calls = %d, want 1", got)
			}
			if got := tr.stageBlockCalls.Load(); got != 0 {
				t.Fatalf("StageBlock calls = %d, want 0", got)
			}
			if got := tr.commitBlockListCalls.Load(); got != 0 {
				t.Fatalf("CommitBlockList calls = %d, want 0", got)
			}
			if !bytes.Equal(tr.finalData, payload) {
				t.Fatalf("uploaded payload mismatch: got %d bytes, want %d bytes", len(tr.finalData), len(payload))
			}
			if got := headerValue(tr.finalHeaders, "x-ms-blob-content-type"); got != "application/octet-stream" {
				t.Fatalf("x-ms-blob-content-type = %q, want application/octet-stream", got)
			}
			if got := headerValue(tr.finalHeaders, "x-ms-access-tier"); got != "Hot" {
				t.Fatalf("x-ms-access-tier = %q, want Hot", got)
			}
			if got, want := headerValue(tr.finalHeaders, "x-ms-meta-"+MetadataKeyTimestamp), ts.Format(time.RFC3339Nano); got != want {
				t.Fatalf("metadata timestamp = %q, want %q", got, want)
			}
			if info.Size != int64(len(payload)) {
				t.Fatalf("FileInfo.Size = %d, want %d", info.Size, len(payload))
			}
			if !info.CreatedAt.Equal(ts) {
				t.Fatalf("FileInfo.CreatedAt = %v, want %v", info.CreatedAt, ts)
			}
		})
	}
}

func TestReplicaClient_WriteLTXFile_MultiBlockConcurrent(t *testing.T) {
	ts := time.Date(2026, time.August, 21, 12, 34, 56, 789000000, time.UTC)

	t.Run("20MiB_Reassembly", func(t *testing.T) {
		tr := newRecordingUploadTransport(0, true)
		rc := newRecordingReplicaClient(t, tr)
		payload := newTestLTXPayload(t, 20*1024*1024, ts)

		info, err := rc.WriteLTXFile(t.Context(), litestream.SnapshotLevel, 1, 10, bytes.NewReader(payload))
		if err != nil {
			t.Fatalf("WriteLTXFile: %v", err)
		}

		if got := tr.putBlobCalls.Load(); got != 0 {
			t.Fatalf("PutBlob calls = %d, want 0", got)
		}
		if got := tr.stageBlockCalls.Load(); got != 3 {
			t.Fatalf("StageBlock calls = %d, want 3 (20 MiB / 8 MiB)", got)
		}
		if got := tr.commitBlockListCalls.Load(); got != 1 {
			t.Fatalf("CommitBlockList calls = %d, want 1", got)
		}
		if !bytes.Equal(tr.finalData, payload) {
			t.Fatalf("reassembled payload mismatch: got %d bytes, want %d bytes", len(tr.finalData), len(payload))
		}
		if got := headerValue(tr.finalHeaders, "x-ms-blob-content-type"); got != "application/octet-stream" {
			t.Fatalf("x-ms-blob-content-type = %q, want application/octet-stream", got)
		}
		if got := headerValue(tr.finalHeaders, "x-ms-access-tier"); got != "Hot" {
			t.Fatalf("x-ms-access-tier = %q, want Hot", got)
		}
		if got, want := headerValue(tr.finalHeaders, "x-ms-meta-"+MetadataKeyTimestamp), ts.Format(time.RFC3339Nano); got != want {
			t.Fatalf("metadata timestamp = %q, want %q", got, want)
		}
		if info.Size != int64(len(payload)) {
			t.Fatalf("FileInfo.Size = %d, want %d", info.Size, len(payload))
		}
	})

	t.Run("100MiB_RequestCount", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			tr := newRecordingUploadTransport(20*time.Millisecond, false)
			rc := newRecordingReplicaClient(t, tr)
			payload := newTestLTXPayload(t, 100*1024*1024, ts)

			info, err := rc.WriteLTXFile(t.Context(), litestream.SnapshotLevel, 1, 10, bytes.NewReader(payload))
			if err != nil {
				t.Fatalf("WriteLTXFile: %v", err)
			}

			if got := tr.stageBlockCalls.Load(); got != 13 {
				t.Fatalf("StageBlock calls = %d, want 13 (ceil(100 MiB / 8 MiB))", got)
			}
			if got := tr.commitBlockListCalls.Load(); got != 1 {
				t.Fatalf("CommitBlockList calls = %d, want 1", got)
			}
			if got := tr.maxConcurrency.Load(); got != 4 {
				t.Fatalf("peak StageBlock concurrency = %d, want 4", got)
			}
			if info.Size != int64(len(payload)) {
				t.Fatalf("FileInfo.Size = %d, want %d", info.Size, len(payload))
			}
		})
	})
}

func TestReplicaClient_WriteLTXFile_Cancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ts := time.Date(2026, time.August, 21, 12, 34, 56, 789000000, time.UTC)
		tr := newRecordingUploadTransport(50*time.Millisecond, false)
		rc := newRecordingReplicaClient(t, tr)
		payload := newTestLTXPayload(t, 20*1024*1024, ts)

		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
		defer cancel()

		_, err := rc.WriteLTXFile(ctx, litestream.SnapshotLevel, 1, 10, bytes.NewReader(payload))
		if err == nil {
			t.Fatal("expected cancellation error, got nil")
		}
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context cancellation error, got %v", err)
		}
		if tr.stageBlockCalls.Load() == 0 {
			t.Fatal("canceled before staging any blocks")
		}
		if got := tr.commitBlockListCalls.Load(); got != 0 {
			t.Fatalf("CommitBlockList calls = %d after cancellation, want 0", got)
		}
	})
}

func BenchmarkReplicaClient_WriteLTXFile(b *testing.B) {
	ts := time.Date(2026, time.August, 21, 12, 34, 56, 789000000, time.UTC)

	cases := []struct {
		name  string
		size  int
		delay time.Duration
	}{
		{name: "Small_4KiB", size: 4 * 1024, delay: 0},
		{name: "Medium_4MiB", size: 4 * 1024 * 1024, delay: 0},
		{name: "Large_32MiB", size: 32 * 1024 * 1024, delay: 0},
		{name: "Large_32MiB_10msRTT", size: 32 * 1024 * 1024, delay: 10 * time.Millisecond},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			payload := newTestLTXPayload(b, tc.size, ts)
			tr := newRecordingUploadTransport(tc.delay, false)
			rc := newRecordingReplicaClient(b, tr)

			b.ReportAllocs()
			b.ResetTimer()
			tr.resetCounts()

			for b.Loop() {
				if _, err := rc.WriteLTXFile(b.Context(), litestream.SnapshotLevel, 1, 1, bytes.NewReader(payload)); err != nil {
					b.Fatalf("WriteLTXFile: %v", err)
				}
			}

			b.StopTimer()
			b.ReportMetric(float64(tr.totalRequests())/float64(b.N), "reqs/op")
			b.ReportMetric(float64(tr.maxConcurrency.Load()), "max-conc")
		})
	}
}
