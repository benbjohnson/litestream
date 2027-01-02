package oss

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	"github.com/superfly/ltx"
)

func TestReplicaClient_Type(t *testing.T) {
	c := NewReplicaClient()
	if got := c.Type(); got != ReplicaClientType {
		t.Errorf("Type() = %q, want %q", got, ReplicaClientType)
	}
	if got := c.Type(); got != "oss" {
		t.Errorf("Type() = %q, want %q", got, "oss")
	}
}

func TestReplicaClient_Init_BucketValidation(t *testing.T) {
	t.Run("EmptyBucket", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "" // Empty bucket name
		c.Region = "cn-hangzhou"

		err := c.Init(t.Context())
		if err == nil {
			t.Fatal("expected error for empty bucket name")
		}
		if got := err.Error(); got != "oss: bucket name is required" {
			t.Errorf("unexpected error: %v", err)
		}
	})

	t.Run("ValidBucketWithRegion", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Region = "cn-hangzhou"
		c.AccessKeyID = "test-key"
		c.AccessKeySecret = "test-secret"

		// Init should succeed (client will be created even without real credentials)
		err := c.Init(t.Context())
		if err != nil {
			t.Errorf("Init() should succeed with valid bucket: %v", err)
		}
	})

	t.Run("ValidBucketDefaultRegion", func(t *testing.T) {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		// Region is empty, should use DefaultRegion
		c.AccessKeyID = "test-key"
		c.AccessKeySecret = "test-secret"

		err := c.Init(t.Context())
		if err != nil {
			t.Errorf("Init() should succeed with default region: %v", err)
		}
	})
}

func TestReplicaClient_Init_Idempotent(t *testing.T) {
	c := NewReplicaClient()
	c.Bucket = "test-bucket"
	c.AccessKeyID = "test-key"
	c.AccessKeySecret = "test-secret"

	// First init
	if err := c.Init(t.Context()); err != nil {
		t.Fatalf("first Init() failed: %v", err)
	}

	// Second init should be a no-op
	if err := c.Init(t.Context()); err != nil {
		t.Fatalf("second Init() failed: %v", err)
	}
}

func TestParseURL(t *testing.T) {
	tests := []struct {
		name       string
		url        string
		wantBucket string
		wantRegion string
		wantKey    string
		wantErr    bool
	}{
		{
			name:       "SimpleOSSURL",
			url:        "oss://my-bucket/path/to/file",
			wantBucket: "my-bucket",
			wantRegion: "",
			wantKey:    "path/to/file",
			wantErr:    false,
		},
		{
			name:       "OSSURLWithRegion",
			url:        "oss://my-bucket.oss-cn-hangzhou.aliyuncs.com/backup",
			wantBucket: "my-bucket",
			wantRegion: "cn-hangzhou",
			wantKey:    "backup",
			wantErr:    false,
		},
		{
			name:       "OSSURLNoPath",
			url:        "oss://my-bucket",
			wantBucket: "my-bucket",
			wantRegion: "",
			wantKey:    "",
			wantErr:    false,
		},
		{
			name:       "InvalidScheme",
			url:        "s3://my-bucket/path",
			wantBucket: "",
			wantRegion: "",
			wantKey:    "",
			wantErr:    true,
		},
		{
			name:       "HTTPScheme",
			url:        "http://my-bucket/path",
			wantBucket: "",
			wantRegion: "",
			wantKey:    "",
			wantErr:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bucket, region, key, err := ParseURL(tt.url)

			if (err != nil) != tt.wantErr {
				t.Errorf("ParseURL() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			if err != nil {
				return
			}

			if bucket != tt.wantBucket {
				t.Errorf("bucket = %q, want %q", bucket, tt.wantBucket)
			}
			if region != tt.wantRegion {
				t.Errorf("region = %q, want %q", region, tt.wantRegion)
			}
			if key != tt.wantKey {
				t.Errorf("key = %q, want %q", key, tt.wantKey)
			}
		})
	}
}

func TestParseHost(t *testing.T) {
	tests := []struct {
		name       string
		host       string
		wantBucket string
		wantRegion string
	}{
		{
			name:       "StandardOSSURL",
			host:       "my-bucket.oss-cn-hangzhou.aliyuncs.com",
			wantBucket: "my-bucket",
			wantRegion: "cn-hangzhou",
		},
		{
			name:       "OSSURLBeijingRegion",
			host:       "test-bucket.oss-cn-beijing.aliyuncs.com",
			wantBucket: "test-bucket",
			wantRegion: "cn-beijing",
		},
		{
			name:       "OSSURLShanghaiRegion",
			host:       "data-bucket.oss-cn-shanghai.aliyuncs.com",
			wantBucket: "data-bucket",
			wantRegion: "cn-shanghai",
		},
		{
			name:       "InternalOSSURL",
			host:       "my-bucket.oss-cn-hangzhou-internal.aliyuncs.com",
			wantBucket: "my-bucket",
			wantRegion: "cn-hangzhou",
		},
		{
			name:       "InternalOSSURLBeijing",
			host:       "test-bucket.oss-cn-beijing-internal.aliyuncs.com",
			wantBucket: "test-bucket",
			wantRegion: "cn-beijing",
		},
		{
			name:       "SimpleBucketName",
			host:       "my-bucket",
			wantBucket: "my-bucket",
			wantRegion: "",
		},
		{
			name:       "BucketWithHyphens",
			host:       "my-test-bucket-2024.oss-cn-shenzhen.aliyuncs.com",
			wantBucket: "my-test-bucket-2024",
			wantRegion: "cn-shenzhen",
		},
		{
			name:       "OSSURLWithNumbers",
			host:       "bucket123.oss-cn-hangzhou.aliyuncs.com",
			wantBucket: "bucket123",
			wantRegion: "cn-hangzhou",
		},
		{
			name:       "OSSURLHongKong",
			host:       "hk-bucket.oss-cn-hongkong.aliyuncs.com",
			wantBucket: "hk-bucket",
			wantRegion: "cn-hongkong",
		},
		{
			name:       "OSSURLSingapore",
			host:       "sg-bucket.oss-ap-southeast-1.aliyuncs.com",
			wantBucket: "sg-bucket",
			wantRegion: "ap-southeast-1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bucket, region, _ := ParseHost(tt.host)

			if bucket != tt.wantBucket {
				t.Errorf("bucket = %q, want %q", bucket, tt.wantBucket)
			}
			if region != tt.wantRegion {
				t.Errorf("region = %q, want %q", region, tt.wantRegion)
			}
		})
	}
}

func TestIsNotExists(t *testing.T) {
	t.Run("NilError", func(t *testing.T) {
		if isNotExists(nil) {
			t.Error("isNotExists should return false for nil error")
		}
	})

	t.Run("RegularError", func(t *testing.T) {
		regularErr := errors.New("regular error")
		if isNotExists(regularErr) {
			t.Error("isNotExists should return false for regular error")
		}
	})

	t.Run("WrappedError", func(t *testing.T) {
		wrappedErr := errors.New("wrapped: something went wrong")
		if isNotExists(wrappedErr) {
			t.Error("isNotExists should return false for wrapped non-ServiceError")
		}
	})
}

func TestDeleteResultError(t *testing.T) {
	ptr := func(s string) *string { return &s }

	t.Run("NilResult", func(t *testing.T) {
		requested := []oss.DeleteObject{{Key: ptr("key1")}}
		if err := deleteResultError(requested, nil); err != nil {
			t.Errorf("expected nil error for nil result, got %v", err)
		}
	})

	t.Run("AllDeleted", func(t *testing.T) {
		requested := []oss.DeleteObject{
			{Key: ptr("key1")},
			{Key: ptr("key2")},
		}
		result := &oss.DeleteMultipleObjectsResult{
			DeletedObjects: []oss.DeletedInfo{
				{Key: ptr("key1")},
				{Key: ptr("key2")},
			},
		}
		if err := deleteResultError(requested, result); err != nil {
			t.Errorf("expected nil error when all deleted, got %v", err)
		}
	})

	t.Run("SomeNotDeleted", func(t *testing.T) {
		requested := []oss.DeleteObject{
			{Key: ptr("key1")},
			{Key: ptr("key2")},
			{Key: ptr("key3")},
		}
		result := &oss.DeleteMultipleObjectsResult{
			DeletedObjects: []oss.DeletedInfo{
				{Key: ptr("key1")},
				// key2 and key3 not deleted
			},
		}
		err := deleteResultError(requested, result)
		if err == nil {
			t.Fatal("expected error when some keys not deleted")
		}
		errStr := err.Error()
		if !contains(errStr, "key2") {
			t.Errorf("error should mention key2: %s", errStr)
		}
		if !contains(errStr, "key3") {
			t.Errorf("error should mention key3: %s", errStr)
		}
	})

	t.Run("EmptyRequested", func(t *testing.T) {
		requested := []oss.DeleteObject{}
		result := &oss.DeleteMultipleObjectsResult{}
		if err := deleteResultError(requested, result); err != nil {
			t.Errorf("expected nil error for empty requested, got %v", err)
		}
	})

	t.Run("NilKeyInRequested", func(t *testing.T) {
		requested := []oss.DeleteObject{
			{Key: nil}, // nil key should be skipped
			{Key: ptr("key1")},
		}
		result := &oss.DeleteMultipleObjectsResult{
			DeletedObjects: []oss.DeletedInfo{
				{Key: ptr("key1")},
			},
		}
		if err := deleteResultError(requested, result); err != nil {
			t.Errorf("expected nil error, got %v", err)
		}
	})
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(s) > 0 && containsHelper(s, substr))
}

func containsHelper(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

func mustOSSLTX(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.EncodeHeader(ltx.Header{
		Version:   ltx.Version,
		PageSize:  4096,
		Commit:    1,
		MinTXID:   1,
		MaxTXID:   1,
		Timestamp: 1700000000000,
	}); err != nil {
		t.Fatal(err)
	}
	if err := enc.EncodePage(ltx.PageHeader{Pgno: 1}, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	enc.SetPostApplyChecksum(ltx.ChecksumFlag | 1)
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestReplicaClient_BareBucketRootPrefix(t *testing.T) {
	ltxData := mustOSSLTX(t)

	type mockStore struct {
		srv     *httptest.Server
		mu      sync.Mutex
		objects map[string][]byte
	}
	hasObject := func(m *mockStore, key string) bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		_, ok := m.objects[key]
		return ok
	}
	extractKey := func(r *http.Request) string {
		key := strings.TrimPrefix(r.URL.EscapedPath(), "/test-bucket/")
		if unesc, err := url.PathUnescape(key); err == nil {
			return unesc
		}
		return key
	}

	newMockOSS := func(t *testing.T, initial map[string][]byte) *mockStore {
		t.Helper()
		m := &mockStore{objects: make(map[string][]byte, len(initial))}
		for k, v := range initial {
			m.objects[k] = append([]byte(nil), v...)
		}

		m.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer r.Body.Close()

			switch {
			case r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2":
				prefix := r.URL.Query().Get("prefix")
				maxKeys, _ := strconv.Atoi(r.URL.Query().Get("max-keys"))

				m.mu.Lock()
				var keys []string
				for k := range m.objects {
					if strings.HasPrefix(k, prefix) {
						keys = append(keys, k)
					}
				}
				slices.Sort(keys)
				if maxKeys > 0 && len(keys) > maxKeys {
					keys = keys[:maxKeys]
				}
				var b strings.Builder
				b.WriteString(`<ListBucketResult><IsTruncated>false</IsTruncated>`)
				for _, k := range keys {
					fmt.Fprintf(&b, `<Contents><Key>%s</Key><Size>%d</Size><LastModified>2026-10-30T00:00:00Z</LastModified></Contents>`, k, len(m.objects[k]))
				}
				m.mu.Unlock()
				b.WriteString(`</ListBucketResult>`)
				w.Header().Set("Content-Type", "application/xml")
				_, _ = io.WriteString(w, b.String())

			case r.Method == http.MethodPost && r.URL.Query().Has("uploads"):
				w.Header().Set("Content-Type", "application/xml")
				fmt.Fprintf(w, `<InitiateMultipartUploadResult><Bucket>test-bucket</Bucket><Key>%s</Key><UploadId>mock-upload</UploadId></InitiateMultipartUploadResult>`, extractKey(r))

			case r.Method == http.MethodPost && r.URL.Query().Get("uploadId") != "":
				w.Header().Set("Content-Type", "application/xml")
				fmt.Fprintf(w, `<CompleteMultipartUploadResult><Bucket>test-bucket</Bucket><Key>%s</Key><ETag>"mock-etag"</ETag></CompleteMultipartUploadResult>`, extractKey(r))

			case r.Method == http.MethodPut:
				body, err := io.ReadAll(r.Body)
				if err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				m.mu.Lock()
				m.objects[extractKey(r)] = body
				m.mu.Unlock()
				w.Header().Set("ETag", `"mock-etag"`)
				w.WriteHeader(http.StatusOK)

			case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
				body, _ := io.ReadAll(r.Body)
				var b strings.Builder
				b.WriteString(`<DeleteResult>`)
				for s := string(body); ; {
					_, after, ok := strings.Cut(s, "<Key>")
					if !ok {
						break
					}
					k, rest, ok := strings.Cut(after, "</Key>")
					if !ok {
						break
					}
					s = rest
					m.mu.Lock()
					delete(m.objects, k)
					m.mu.Unlock()
					fmt.Fprintf(&b, `<Deleted><Key>%s</Key></Deleted>`, k)
				}
				b.WriteString(`</DeleteResult>`)
				w.Header().Set("Content-Type", "application/xml")
				_, _ = io.WriteString(w, b.String())

			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		t.Cleanup(m.srv.Close)
		return m
	}

	newClient := func(endpoint, p string, logger *slog.Logger) *ReplicaClient {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Path = p
		c.Region = "cn-hangzhou"
		c.Endpoint = endpoint
		c.AccessKeyID = "test-key"
		c.AccessKeySecret = "test-secret"
		if logger != nil {
			c.SetLogger(logger)
		}
		return c
	}

	for _, tt := range []struct {
		name     string
		path     string
		initial  map[string][]byte
		txid     ltx.TXID
		wantKey  string
		wantWarn bool
	}{
		{
			name:    "FreshEmptyBucketUsesCleanRootKeys",
			txid:    1,
			wantKey: "0000/0000000000000001-0000000000000001.ltx",
		},
		{
			name:    "ExplicitDotPathBypassesDiscovery",
			path:    ".",
			txid:    1,
			wantKey: "./0000/0000000000000001-0000000000000001.ltx",
		},
		{
			name:     "LegacyDotLayoutPreservedOnUpgrade",
			initial:  map[string][]byte{"./0000/0000000000000001-0000000000000001.ltx": ltxData},
			txid:     2,
			wantKey:  "./0000/0000000000000002-0000000000000002.ltx",
			wantWarn: true,
		},
		{
			name:     "LegacySlashLayoutPreservedOnUpgrade",
			initial:  map[string][]byte{"/0000/0000000000000001-0000000000000001.ltx": ltxData},
			txid:     2,
			wantKey:  "/0000/0000000000000002-0000000000000002.ltx",
			wantWarn: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m := newMockOSS(t, tt.initial)
			var logBuf bytes.Buffer
			c := newClient(m.srv.URL, tt.path, slog.New(slog.NewTextHandler(&logBuf, nil)))

			if _, err := c.WriteLTXFile(t.Context(), 0, tt.txid, tt.txid, bytes.NewReader(ltxData)); err != nil {
				t.Fatalf("WriteLTXFile() error = %v", err)
			}
			if !hasObject(m, tt.wantKey) {
				t.Fatalf("expected object %q", tt.wantKey)
			}
			hasWarn := strings.Contains(logBuf.String(), "legacy root replica prefix detected")
			if hasWarn != tt.wantWarn {
				t.Fatalf("warning logged = %v, want %v (log=%q)", hasWarn, tt.wantWarn, logBuf.String())
			}
		})
	}

	for _, tt := range []struct {
		name           string
		path           string
		initial        map[string][]byte
		wantDeleted    []string
		wantPreserved  []string
		wantCleanAfter bool
	}{
		{
			name: "DeleteAllAtCleanRootPreservesUnrelatedObjects",
			initial: map[string][]byte{
				"0000/0000000000000001-0000000000000001.ltx": ltxData,
				"README.txt": []byte("keep"),
			},
			wantDeleted:   []string{"0000/0000000000000001-0000000000000001.ltx"},
			wantPreserved: []string{"README.txt"},
		},
		{
			name: "DeleteAllAtExplicitDotPreservesUnrelatedObjects",
			path: ".",
			initial: map[string][]byte{
				"./0000/0000000000000001-0000000000000001.ltx": ltxData,
				"./notes.txt": []byte("keep"),
			},
			wantDeleted:   []string{"./0000/0000000000000001-0000000000000001.ltx"},
			wantPreserved: []string{"./notes.txt"},
		},
		{
			name: "DeleteAllAtLegacyRootPreservesUnrelatedObjectsAndResetsCache",
			initial: map[string][]byte{
				"/0009/0000000000000001-0000000000000001.ltx": ltxData,
				"/notes.txt": []byte("keep"),
				"/other-db/0000/0000000000000001-0000000000000001.ltx": ltxData,
			},
			wantDeleted:    []string{"/0009/0000000000000001-0000000000000001.ltx"},
			wantPreserved:  []string{"/notes.txt", "/other-db/0000/0000000000000001-0000000000000001.ltx"},
			wantCleanAfter: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m := newMockOSS(t, tt.initial)
			c := newClient(m.srv.URL, tt.path, nil)

			if err := c.DeleteAll(t.Context()); err != nil {
				t.Fatalf("DeleteAll() error = %v", err)
			}
			for _, del := range tt.wantDeleted {
				if hasObject(m, del) {
					t.Fatalf("expected %q to be deleted", del)
				}
			}
			for _, keep := range tt.wantPreserved {
				if !hasObject(m, keep) {
					t.Fatalf("expected unrelated object %q to be preserved", keep)
				}
			}
			if tt.wantCleanAfter {
				if _, err := c.WriteLTXFile(t.Context(), 0, 1, 1, bytes.NewReader(ltxData)); err != nil {
					t.Fatalf("WriteLTXFile() after DeleteAll error = %v", err)
				}
				if !hasObject(m, "0000/0000000000000001-0000000000000001.ltx") {
					t.Fatal("expected clean-root object after DeleteAll")
				}
			}
		})
	}

	t.Run("LTXFilesIgnoresNestedSubdirectoryLTX", func(t *testing.T) {
		m := newMockOSS(t, map[string][]byte{
			"0000/0000000000000001-0000000000000001.ltx":              ltxData,
			"0000/archive/0000/0000000000000002-0000000000000002.ltx": ltxData,
		})
		c := newClient(m.srv.URL, "", nil)

		itr, err := c.LTXFiles(t.Context(), 0, 0, false)
		if err != nil {
			t.Fatalf("LTXFiles() error = %v", err)
		}
		defer itr.Close()

		var got []ltx.TXID
		for itr.Next() {
			got = append(got, itr.Item().MinTXID)
		}
		if err := itr.Err(); err != nil {
			t.Fatalf("iterator error = %v", err)
		}
		if !slices.Equal(got, []ltx.TXID{1}) {
			t.Fatalf("got TXIDs %v, want [1]", got)
		}
	})
}

type recordedOSSRequest struct {
	Op                string
	Method            string
	Key               string
	MaxKeys           string
	StartAfter        string
	ContinuationToken string
	ContentLength     int64
}

type mockOSSObject struct {
	data         []byte
	metadata     map[string]string
	lastModified time.Time
}

type mockOSSUpload struct {
	key      string
	metadata map[string]string
	parts    map[int][]byte
}

type recordingOSSServer struct {
	srv *httptest.Server

	mu               sync.Mutex
	objects          map[string]*mockOSSObject
	uploads          map[string]*mockOSSUpload
	requests         []recordedOSSRequest
	nextUploadID     int
	failNextPut      int32
	failNextPart     int32
	corruptPutCRC    bool
	ignoreStartAfter bool
}

func checkOSSClose(t *testing.T, c io.Closer) {
	t.Helper()
	if err := c.Close(); err != nil {
		t.Errorf("close %T: %v", c, err)
	}
}

func newRecordingOSSServer(tb testing.TB) *recordingOSSServer {
	tb.Helper()
	s := &recordingOSSServer{
		objects: make(map[string]*mockOSSObject),
		uploads: make(map[string]*mockOSSUpload),
	}

	s.srv = httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	tb.Cleanup(s.srv.Close)
	return s
}

func (s *recordingOSSServer) newClient(path string) *ReplicaClient {
	c := NewReplicaClient()
	c.Bucket = "test-bucket"
	c.Path = path
	c.Region = "cn-hangzhou"
	c.Endpoint = s.srv.URL
	c.AccessKeyID = "test-key"
	c.AccessKeySecret = "test-secret"
	return c
}

func (s *recordingOSSServer) resetRequests() {
	s.mu.Lock()
	s.requests = s.requests[:0]
	s.mu.Unlock()
}

func (s *recordingOSSServer) snapshotRequests() []recordedOSSRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]recordedOSSRequest, len(s.requests))
	copy(out, s.requests)
	return out
}

func (s *recordingOSSServer) opCounts() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	counts := make(map[string]int)
	for _, r := range s.requests {
		counts[r.Op]++
	}
	return counts
}

func (s *recordingOSSServer) putObjectDirect(key string, data []byte, metadata map[string]string, lastMod time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	metaCopy := make(map[string]string, len(metadata))
	for k, v := range metadata {
		metaCopy[k] = v
	}
	s.objects[key] = &mockOSSObject{
		data:         append([]byte(nil), data...),
		metadata:     metaCopy,
		lastModified: lastMod,
	}
}

func extractOSSMetaHeaders(h http.Header) map[string]string {
	meta := make(map[string]string)
	for k, vals := range h {
		lk := strings.ToLower(k)
		if key, ok := strings.CutPrefix(lk, "x-oss-meta-"); ok && len(vals) > 0 {
			meta[key] = vals[0]
		}
	}
	return meta
}

func crc64String(data []byte) string {
	h := oss.NewCRC64(0)
	_, _ = h.Write(data)
	return strconv.FormatUint(h.Sum64(), 10)
}

func (s *recordingOSSServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.EscapedPath(), "/test-bucket/")
	if unesc, err := url.PathUnescape(key); err == nil {
		key = unesc
	}
	q := r.URL.Query()

	record := func(op string) {
		s.mu.Lock()
		s.requests = append(s.requests, recordedOSSRequest{
			Op:                op,
			Method:            r.Method,
			Key:               key,
			MaxKeys:           q.Get("max-keys"),
			StartAfter:        q.Get("start-after"),
			ContinuationToken: q.Get("continuation-token"),
			ContentLength:     r.ContentLength,
		})
		s.mu.Unlock()
	}

	switch {
	case r.Method == http.MethodGet && q.Get("list-type") == "2":
		record("ListObjectsV2")
		prefix := q.Get("prefix")
		startAfter := q.Get("start-after")
		contToken := q.Get("continuation-token")
		encodingType := q.Get("encoding-type")
		maxKeys := 100 // OSS server default when max-keys is omitted
		if mkStr := q.Get("max-keys"); mkStr != "" {
			if mk, err := strconv.Atoi(mkStr); err == nil && mk > 0 {
				maxKeys = mk
			}
		}

		s.mu.Lock()
		ignoreStartAfter := s.ignoreStartAfter
		var keys []string
		for k := range s.objects {
			if !strings.HasPrefix(k, prefix) {
				continue
			}
			if contToken != "" {
				if k <= contToken {
					continue
				}
			} else if startAfter != "" && !ignoreStartAfter {
				if k <= startAfter {
					continue
				}
			}
			keys = append(keys, k)
		}
		slices.Sort(keys)

		isTruncated := false
		var nextToken string
		if len(keys) > maxKeys {
			isTruncated = true
			keys = keys[:maxKeys]
			nextToken = keys[len(keys)-1]
		}

		var b strings.Builder
		b.WriteString(`<ListBucketResult>`)
		if encodingType == "url" {
			b.WriteString(`<EncodingType>url</EncodingType>`)
		}
		if isTruncated {
			b.WriteString(`<IsTruncated>true</IsTruncated>`)
			tok := nextToken
			if encodingType == "url" {
				tok = url.QueryEscape(tok)
			}
			fmt.Fprintf(&b, `<NextContinuationToken>%s</NextContinuationToken>`, tok)
		} else {
			b.WriteString(`<IsTruncated>false</IsTruncated>`)
		}
		for _, k := range keys {
			obj := s.objects[k]
			encodedKey := k
			if encodingType == "url" {
				encodedKey = url.QueryEscape(k)
			}
			lastMod := obj.lastModified
			if lastMod.IsZero() {
				lastMod = time.Date(2026, 10, 30, 0, 0, 0, 0, time.UTC)
			}
			fmt.Fprintf(&b, `<Contents><Key>%s</Key><Size>%d</Size><LastModified>%s</LastModified></Contents>`,
				encodedKey, len(obj.data), lastMod.UTC().Format(time.RFC3339))
		}
		s.mu.Unlock()
		b.WriteString(`</ListBucketResult>`)
		w.Header().Set("Content-Type", "application/xml")
		_, _ = io.WriteString(w, b.String())

	case r.Method == http.MethodPost && q.Has("uploads"):
		record("InitiateMultipartUpload")
		s.mu.Lock()
		s.nextUploadID++
		uploadID := fmt.Sprintf("upload-%d", s.nextUploadID)
		s.uploads[uploadID] = &mockOSSUpload{
			key:      key,
			metadata: extractOSSMetaHeaders(r.Header),
			parts:    make(map[int][]byte),
		}
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/xml")
		_, _ = fmt.Fprintf(w, `<InitiateMultipartUploadResult><Bucket>test-bucket</Bucket><Key>%s</Key><UploadId>%s</UploadId></InitiateMultipartUploadResult>`, key, uploadID)

	case r.Method == http.MethodPut && q.Get("uploadId") != "" && q.Get("partNumber") != "":
		record("UploadPart")
		if atomic.AddInt32(&s.failNextPart, -1) >= 0 {
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `<Error><Code>ServiceUnavailable</Code><Message>transient error</Message></Error>`)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		uploadID := q.Get("uploadId")
		partNum, _ := strconv.Atoi(q.Get("partNumber"))
		s.mu.Lock()
		if up, ok := s.uploads[uploadID]; ok {
			up.parts[partNum] = body
		}
		s.mu.Unlock()
		w.Header().Set("ETag", fmt.Sprintf(`"part-%d"`, partNum))
		w.Header().Set("x-oss-hash-crc64ecma", crc64String(body))
		w.WriteHeader(http.StatusOK)

	case r.Method == http.MethodPost && q.Get("uploadId") != "":
		record("CompleteMultipartUpload")
		uploadID := q.Get("uploadId")
		body, _ := io.ReadAll(r.Body)
		var completeReq struct {
			Parts []struct {
				PartNumber int `xml:"PartNumber"`
			} `xml:"Part"`
		}
		_ = xml.Unmarshal(body, &completeReq)

		s.mu.Lock()
		up := s.uploads[uploadID]
		var combined bytes.Buffer
		if up != nil {
			for _, p := range completeReq.Parts {
				combined.Write(up.parts[p.PartNumber])
			}
			s.objects[up.key] = &mockOSSObject{
				data:         append([]byte(nil), combined.Bytes()...),
				metadata:     up.metadata,
				lastModified: time.Now().UTC(),
			}
			delete(s.uploads, uploadID)
		}
		s.mu.Unlock()

		w.Header().Set("Content-Type", "application/xml")
		w.Header().Set("x-oss-hash-crc64ecma", crc64String(combined.Bytes()))
		_, _ = fmt.Fprintf(w, `<CompleteMultipartUploadResult><Bucket>test-bucket</Bucket><Key>%s</Key><ETag>"multipart-etag"</ETag></CompleteMultipartUploadResult>`, key)

	case r.Method == http.MethodPut:
		record("PutObject")
		if atomic.AddInt32(&s.failNextPut, -1) >= 0 {
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `<Error><Code>ServiceUnavailable</Code><Message>transient error</Message></Error>`)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		meta := extractOSSMetaHeaders(r.Header)
		s.mu.Lock()
		corruptCRC := s.corruptPutCRC
		s.objects[key] = &mockOSSObject{
			data:         body,
			metadata:     meta,
			lastModified: time.Now().UTC(),
		}
		s.mu.Unlock()

		crc := crc64String(body)
		if corruptCRC {
			crc = "12345"
		}
		w.Header().Set("ETag", `"put-etag"`)
		w.Header().Set("x-oss-hash-crc64ecma", crc)
		w.WriteHeader(http.StatusOK)

	case r.Method == http.MethodHead:
		record("HeadObject")
		s.mu.Lock()
		obj, ok := s.objects[key]
		s.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		for mk, mv := range obj.metadata {
			w.Header().Set("x-oss-meta-"+mk, mv)
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
		w.WriteHeader(http.StatusOK)

	case r.Method == http.MethodGet:
		record("GetObject")
		s.mu.Lock()
		obj, ok := s.objects[key]
		s.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code></Error>`)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(obj.data)

	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func mustSizedOSSLTX(tb testing.TB, pageCount int, minTXID, maxTXID ltx.TXID, ts time.Time) []byte {
	tb.Helper()
	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		tb.Fatal(err)
	}
	hdr := ltx.Header{
		Version:   ltx.Version,
		PageSize:  4096,
		Commit:    uint32(pageCount),
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Timestamp: ts.UnixMilli(),
	}
	if minTXID > 1 {
		hdr.PreApplyChecksum = ltx.ChecksumFlag | ltx.Checksum(minTXID-1)
	}
	if err := enc.EncodeHeader(hdr); err != nil {
		tb.Fatal(err)
	}
	page := make([]byte, 4096)
	for i := 1; i <= pageCount; i++ {
		// Non-zero pseudo-random pattern so pages do not compress to near-zero
		for j := range page {
			page[j] = byte((i*31 + j*17 + (j >> 3)) & 0xff)
		}
		if err := enc.EncodePage(ltx.PageHeader{Pgno: uint32(i)}, page); err != nil {
			tb.Fatal(err)
		}
	}
	enc.SetPostApplyChecksum(ltx.ChecksumFlag | ltx.Checksum(maxTXID))
	if err := enc.Close(); err != nil {
		tb.Fatal(err)
	}
	return buf.Bytes()
}

type readerOnly struct {
	r io.Reader
}

func (r readerOnly) Read(p []byte) (int, error) {
	return r.r.Read(p)
}

func TestReplicaClient_WriteLTXFile_SinglePutAndMultipart(t *testing.T) {
	wantTS := time.Date(2026, 6, 15, 12, 34, 56, 789000000, time.UTC)
	smallLTX := mustSizedOSSLTX(t, 1, 1, 1, wantTS)
	largeLTX := mustSizedOSSLTX(t, 40, 2, 2, wantTS) // > 100 KiB compressed

	verifyUploaded := func(t *testing.T, c *ReplicaClient, level int, txid ltx.TXID, wantData []byte, wantTS time.Time) {
		t.Helper()
		rc, err := c.OpenLTXFile(t.Context(), level, txid, txid, 0, 0)
		if err != nil {
			t.Fatalf("OpenLTXFile() error = %v", err)
		}
		defer checkOSSClose(t, rc)
		gotData, err := io.ReadAll(rc)
		if err != nil {
			t.Fatalf("ReadAll() error = %v", err)
		}
		if !bytes.Equal(gotData, wantData) {
			t.Fatalf("restored bytes mismatch: got %d bytes, want %d bytes", len(gotData), len(wantData))
		}

		itr, err := c.LTXFiles(t.Context(), level, txid, true)
		if err != nil {
			t.Fatalf("LTXFiles(useMetadata=true) error = %v", err)
		}
		defer checkOSSClose(t, itr)
		if !itr.Next() {
			t.Fatalf("expected file info for txid %d (err=%v)", txid, itr.Err())
		}
		if gotTS := itr.Item().CreatedAt; !gotTS.Equal(wantTS) {
			t.Fatalf("metadata timestamp = %v, want %v", gotTS, wantTS)
		}
	}

	t.Run("SubPartSeekableFileUsesSinglePut", func(t *testing.T) {
		srv := newRecordingOSSServer(t)
		c := srv.newClient("db")
		if err := c.Init(t.Context()); err != nil {
			t.Fatal(err)
		}

		f, err := os.CreateTemp(t.TempDir(), "ltx-*")
		if err != nil {
			t.Fatal(err)
		}
		defer checkOSSClose(t, f)
		if _, err := f.Write(smallLTX); err != nil {
			t.Fatal(err)
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			t.Fatal(err)
		}

		srv.resetRequests()
		info, err := c.WriteLTXFile(t.Context(), 0, 1, 1, f)
		if err != nil {
			t.Fatalf("WriteLTXFile() error = %v", err)
		}
		if info.Size != int64(len(smallLTX)) {
			t.Fatalf("info.Size = %d, want %d", info.Size, len(smallLTX))
		}
		if !info.CreatedAt.Equal(wantTS) {
			t.Fatalf("info.CreatedAt = %v, want %v", info.CreatedAt, wantTS)
		}

		counts := srv.opCounts()
		if counts["PutObject"] != 1 || counts["InitiateMultipartUpload"] != 0 || counts["UploadPart"] != 0 || counts["CompleteMultipartUpload"] != 0 {
			t.Fatalf("unexpected SDK calls for small seekable file: %v", counts)
		}

		verifyUploaded(t, c, 0, 1, smallLTX, wantTS)
	})

	t.Run("SubPartPipeStreamUsesSinglePut", func(t *testing.T) {
		srv := newRecordingOSSServer(t)
		c := srv.newClient("db")
		if err := c.Init(t.Context()); err != nil {
			t.Fatal(err)
		}

		pr, pw := io.Pipe()
		go func() {
			_, _ = pw.Write(smallLTX)
			_ = pw.Close()
		}()

		srv.resetRequests()
		info, err := c.WriteLTXFile(t.Context(), 0, 1, 1, pr)
		if err != nil {
			t.Fatalf("WriteLTXFile() error = %v", err)
		}
		if info.Size != int64(len(smallLTX)) {
			t.Fatalf("info.Size = %d, want %d", info.Size, len(smallLTX))
		}

		counts := srv.opCounts()
		if counts["PutObject"] != 1 || counts["InitiateMultipartUpload"] != 0 || counts["UploadPart"] != 0 || counts["CompleteMultipartUpload"] != 0 {
			t.Fatalf("unexpected SDK calls for small pipe stream: %v", counts)
		}

		verifyUploaded(t, c, 0, 1, smallLTX, wantTS)
	})

	t.Run("StreamErrorBeforeUpload", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			partSize int64
			err      error
		}{
			{"WrappedEOF", oss.DefaultUploadPartSize, fmt.Errorf("read input page: %w", io.EOF)},
			{"ErrorWithLastPartByte", int64(len(largeLTX) - 1), io.ErrUnexpectedEOF},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv := newRecordingOSSServer(t)
				c := srv.newClient("db")
				c.PartSize = tc.partSize
				r := iotest.DataErrReader(io.MultiReader(bytes.NewReader(largeLTX[:len(largeLTX)-1]), iotest.ErrReader(tc.err)))
				if _, err := c.WriteLTXFile(t.Context(), 0, 2, 2, r); !errors.Is(err, tc.err) {
					t.Fatalf("WriteLTXFile() error = %v, want %v", err, tc.err)
				}
				if got := srv.opCounts(); len(got) != 0 {
					t.Fatalf("unexpected requests after stream error: %v", got)
				}
			})
		}
	})

	t.Run("ExactThresholdUsesMultipart", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			makeBody func() io.Reader
		}{
			{
				name:     "Seekable",
				makeBody: func() io.Reader { return bytes.NewReader(largeLTX) },
			},
			{
				name: "Pipe",
				makeBody: func() io.Reader {
					pr, pw := io.Pipe()
					go func() {
						_, _ = pw.Write(largeLTX)
						_ = pw.Close()
					}()
					return pr
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv := newRecordingOSSServer(t)
				c := srv.newClient("db")
				c.PartSize = int64(len(largeLTX)) // Exact threshold: size == PartSize
				if err := c.Init(t.Context()); err != nil {
					t.Fatal(err)
				}

				srv.resetRequests()
				info, err := c.WriteLTXFile(t.Context(), 0, 2, 2, tc.makeBody())
				if err != nil {
					t.Fatalf("WriteLTXFile() error = %v", err)
				}
				if info.Size != int64(len(largeLTX)) {
					t.Fatalf("info.Size = %d, want %d", info.Size, len(largeLTX))
				}

				counts := srv.opCounts()
				if counts["PutObject"] != 0 || counts["InitiateMultipartUpload"] != 1 || counts["UploadPart"] != 1 || counts["CompleteMultipartUpload"] != 1 {
					t.Fatalf("unexpected SDK calls at exact threshold: %v", counts)
				}

				verifyUploaded(t, c, 0, 2, largeLTX, wantTS)
			})
		}
	})

	t.Run("MultipartAboveThreshold", func(t *testing.T) {
		partSize := int64(len(largeLTX) / 2) // Forces 3 parts (or 2+remainder)
		wantParts := int((int64(len(largeLTX)) + partSize - 1) / partSize)

		for _, tc := range []struct {
			name     string
			makeBody func() io.Reader
		}{
			{
				name:     "Seekable",
				makeBody: func() io.Reader { return bytes.NewReader(largeLTX) },
			},
			{
				name: "Pipe",
				makeBody: func() io.Reader {
					pr, pw := io.Pipe()
					go func() {
						_, _ = pw.Write(largeLTX)
						_ = pw.Close()
					}()
					return pr
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv := newRecordingOSSServer(t)
				c := srv.newClient("db")
				c.PartSize = partSize
				if err := c.Init(t.Context()); err != nil {
					t.Fatal(err)
				}

				srv.resetRequests()
				info, err := c.WriteLTXFile(t.Context(), 0, 2, 2, tc.makeBody())
				if err != nil {
					t.Fatalf("WriteLTXFile() error = %v", err)
				}
				if info.Size != int64(len(largeLTX)) {
					t.Fatalf("info.Size = %d, want %d", info.Size, len(largeLTX))
				}

				counts := srv.opCounts()
				if counts["PutObject"] != 0 || counts["InitiateMultipartUpload"] != 1 || counts["UploadPart"] != wantParts || counts["CompleteMultipartUpload"] != 1 {
					t.Fatalf("unexpected SDK calls for multipart: got %v, want %d parts", counts, wantParts)
				}

				verifyUploaded(t, c, 0, 2, largeLTX, wantTS)
			})
		}
	})

	t.Run("NonZeroStartingOffset", func(t *testing.T) {
		junkPrefix := bytes.Repeat([]byte("JUNK"), 64) // 256 bytes

		t.Run("SubPartSinglePut", func(t *testing.T) {
			srv := newRecordingOSSServer(t)
			c := srv.newClient("db")
			if err := c.Init(t.Context()); err != nil {
				t.Fatal(err)
			}

			combined := append(append([]byte(nil), junkPrefix...), smallLTX...)
			rs := bytes.NewReader(combined)
			if _, err := rs.Seek(int64(len(junkPrefix)), io.SeekStart); err != nil {
				t.Fatal(err)
			}

			srv.resetRequests()
			info, err := c.WriteLTXFile(t.Context(), 0, 1, 1, rs)
			if err != nil {
				t.Fatalf("WriteLTXFile() error = %v", err)
			}
			if info.Size != int64(len(smallLTX)) {
				t.Fatalf("info.Size = %d, want %d", info.Size, len(smallLTX))
			}
			counts := srv.opCounts()
			if counts["PutObject"] != 1 || counts["InitiateMultipartUpload"] != 0 {
				t.Fatalf("unexpected SDK calls: %v", counts)
			}
			verifyUploaded(t, c, 0, 1, smallLTX, wantTS)
		})

		t.Run("MultipartFile", func(t *testing.T) {
			srv := newRecordingOSSServer(t)
			c := srv.newClient("db")
			c.PartSize = int64(len(largeLTX) / 2)
			if err := c.Init(t.Context()); err != nil {
				t.Fatal(err)
			}

			f, err := os.CreateTemp(t.TempDir(), "offset-ltx-*")
			if err != nil {
				t.Fatal(err)
			}
			defer checkOSSClose(t, f)
			if _, err := f.Write(junkPrefix); err != nil {
				t.Fatal(err)
			}
			if _, err := f.Write(largeLTX); err != nil {
				t.Fatal(err)
			}
			if _, err := f.Seek(int64(len(junkPrefix)), io.SeekStart); err != nil {
				t.Fatal(err)
			}

			srv.resetRequests()
			info, err := c.WriteLTXFile(t.Context(), 0, 2, 2, f)
			if err != nil {
				t.Fatalf("WriteLTXFile() error = %v", err)
			}
			if info.Size != int64(len(largeLTX)) {
				t.Fatalf("info.Size = %d, want %d", info.Size, len(largeLTX))
			}
			verifyUploaded(t, c, 0, 2, largeLTX, wantTS)
		})
	})

	t.Run("RetriesOnTransientError", func(t *testing.T) {
		t.Run("SinglePutSeekableNonZeroOffset", func(t *testing.T) {
			srv := newRecordingOSSServer(t)
			atomic.StoreInt32(&srv.failNextPut, 1)
			c := srv.newClient("db")
			if err := c.Init(t.Context()); err != nil {
				t.Fatal(err)
			}

			prefix := []byte("PREFIX-BYTES")
			rs := bytes.NewReader(append(append([]byte(nil), prefix...), smallLTX...))
			if _, err := rs.Seek(int64(len(prefix)), io.SeekStart); err != nil {
				t.Fatal(err)
			}

			srv.resetRequests()
			info, err := c.WriteLTXFile(t.Context(), 0, 1, 1, rs)
			if err != nil {
				t.Fatalf("WriteLTXFile() retry failed: %v", err)
			}
			if info.Size != int64(len(smallLTX)) {
				t.Fatalf("info.Size = %d, want %d", info.Size, len(smallLTX))
			}
			if got := srv.opCounts()["PutObject"]; got != 2 {
				t.Fatalf("PutObject attempts = %d, want 2 (1 failed + 1 retry)", got)
			}
			verifyUploaded(t, c, 0, 1, smallLTX, wantTS)
		})

		t.Run("SinglePutStream", func(t *testing.T) {
			srv := newRecordingOSSServer(t)
			atomic.StoreInt32(&srv.failNextPut, 1)
			c := srv.newClient("db")
			if err := c.Init(t.Context()); err != nil {
				t.Fatal(err)
			}

			srv.resetRequests()
			info, err := c.WriteLTXFile(t.Context(), 0, 1, 1, readerOnly{bytes.NewReader(smallLTX)})
			if err != nil {
				t.Fatalf("WriteLTXFile() retry failed: %v", err)
			}
			if info.Size != int64(len(smallLTX)) {
				t.Fatalf("info.Size = %d, want %d", info.Size, len(smallLTX))
			}
			if got := srv.opCounts()["PutObject"]; got != 2 {
				t.Fatalf("PutObject attempts = %d, want 2", got)
			}
			verifyUploaded(t, c, 0, 1, smallLTX, wantTS)
		})

		t.Run("MultipartUploadPart", func(t *testing.T) {
			srv := newRecordingOSSServer(t)
			atomic.StoreInt32(&srv.failNextPart, 1)
			c := srv.newClient("db")
			c.PartSize = int64(len(largeLTX) / 2)
			c.Concurrency = 1
			if err := c.Init(t.Context()); err != nil {
				t.Fatal(err)
			}

			srv.resetRequests()
			info, err := c.WriteLTXFile(t.Context(), 0, 2, 2, bytes.NewReader(largeLTX))
			if err != nil {
				t.Fatalf("WriteLTXFile() multipart retry failed: %v", err)
			}
			if info.Size != int64(len(largeLTX)) {
				t.Fatalf("info.Size = %d, want %d", info.Size, len(largeLTX))
			}
			verifyUploaded(t, c, 0, 2, largeLTX, wantTS)
		})
	})

	t.Run("CRC64MismatchRejected", func(t *testing.T) {
		srv := newRecordingOSSServer(t)
		srv.corruptPutCRC = true
		c := srv.newClient("db")
		if err := c.Init(t.Context()); err != nil {
			t.Fatal(err)
		}

		if _, err := c.WriteLTXFile(t.Context(), 0, 1, 1, bytes.NewReader(smallLTX)); err == nil {
			t.Fatal("expected CRC64 mismatch error from PutObject, got nil")
		}
	})
}

func TestReplicaClient_LTXFiles_MaxKeysAndStartAfter(t *testing.T) {
	srv := newRecordingOSSServer(t)
	baseTS := time.Date(2026, 6, 15, 0, 0, 0, 0, time.UTC)
	const totalFiles = 2880
	for i := 1; i <= totalFiles; i++ {
		txid := ltx.TXID(i)
		key := fmt.Sprintf("db/0001/%s", ltx.FormatFilename(txid, txid))
		ts := baseTS.Add(time.Duration(i) * 30 * time.Second)
		srv.putObjectDirect(key, []byte("x"), map[string]string{
			MetadataKeyTimestamp: ts.Format(time.RFC3339Nano),
		}, baseTS)
	}

	c := srv.newClient("db")
	if err := c.Init(t.Context()); err != nil {
		t.Fatal(err)
	}

	t.Run("FullListingUsesMaxKeys1000AndPaginationTokens", func(t *testing.T) {
		srv.resetRequests()
		itr, err := c.LTXFiles(t.Context(), 1, 0, false)
		if err != nil {
			t.Fatalf("LTXFiles() error = %v", err)
		}
		defer checkOSSClose(t, itr)

		var count int
		var lastTXID ltx.TXID
		for itr.Next() {
			count++
			lastTXID = itr.Item().MinTXID
		}
		if err := itr.Err(); err != nil {
			t.Fatalf("iterator error = %v", err)
		}
		if count != totalFiles || lastTXID != totalFiles {
			t.Fatalf("got %d files (last=%d), want %d", count, lastTXID, totalFiles)
		}

		reqs := srv.snapshotRequests()
		if len(reqs) != 3 {
			t.Fatalf("ListObjectsV2 calls = %d, want 3 (2880 files / 1000 max-keys)", len(reqs))
		}
		for i, req := range reqs {
			if req.Op != "ListObjectsV2" {
				t.Fatalf("req[%d].Op = %q, want ListObjectsV2", i, req.Op)
			}
			if req.MaxKeys != "1000" {
				t.Fatalf("req[%d].MaxKeys = %q, want 1000", i, req.MaxKeys)
			}
			if req.StartAfter != "" {
				t.Fatalf("req[%d].StartAfter = %q, want empty for seek=0", i, req.StartAfter)
			}
			if i == 0 && req.ContinuationToken != "" {
				t.Fatalf("req[0].ContinuationToken = %q, want empty", req.ContinuationToken)
			}
			if i > 0 && req.ContinuationToken == "" {
				t.Fatalf("req[%d].ContinuationToken is empty, want token from previous page", i)
			}
		}
	})

	t.Run("SeekNearHeadUsesSingleListWithStartAfter", func(t *testing.T) {
		const seekTXID = ltx.TXID(2875)
		srv.resetRequests()
		itr, err := c.LTXFiles(t.Context(), 1, seekTXID, false)
		if err != nil {
			t.Fatalf("LTXFiles() error = %v", err)
		}
		defer checkOSSClose(t, itr)

		var got []ltx.TXID
		for itr.Next() {
			got = append(got, itr.Item().MinTXID)
		}
		if err := itr.Err(); err != nil {
			t.Fatalf("iterator error = %v", err)
		}
		want := []ltx.TXID{2875, 2876, 2877, 2878, 2879, 2880}
		if !slices.Equal(got, want) {
			t.Fatalf("got TXIDs %v, want %v", got, want)
		}

		reqs := srv.snapshotRequests()
		if len(reqs) != 1 {
			t.Fatalf("ListObjectsV2 calls = %d, want 1", len(reqs))
		}
		wantStartAfter := "db/0001/" + seekTXID.String()
		if reqs[0].StartAfter != wantStartAfter {
			t.Fatalf("StartAfter = %q, want %q", reqs[0].StartAfter, wantStartAfter)
		}
		if reqs[0].MaxKeys != "1000" {
			t.Fatalf("MaxKeys = %q, want 1000", reqs[0].MaxKeys)
		}
	})

	t.Run("SeekWithUseMetadataOnlyHeadsMatchingFiles", func(t *testing.T) {
		const seekTXID = ltx.TXID(2875)
		srv.resetRequests()
		itr, err := c.LTXFiles(t.Context(), 1, seekTXID, true)
		if err != nil {
			t.Fatalf("LTXFiles() error = %v", err)
		}
		defer checkOSSClose(t, itr)

		var count int
		for itr.Next() {
			info := itr.Item()
			wantTS := baseTS.Add(time.Duration(info.MinTXID) * 30 * time.Second)
			if !info.CreatedAt.Equal(wantTS) {
				t.Fatalf("txid %d CreatedAt = %v, want %v", info.MinTXID, info.CreatedAt, wantTS)
			}
			count++
		}
		if err := itr.Err(); err != nil {
			t.Fatalf("iterator error = %v", err)
		}
		if count != 6 {
			t.Fatalf("got %d files, want 6", count)
		}

		counts := srv.opCounts()
		if counts["ListObjectsV2"] != 1 || counts["HeadObject"] != 6 {
			t.Fatalf("unexpected SDK calls with useMetadata=true: %v (want 1 LIST, 6 HEAD)", counts)
		}
	})

	t.Run("ExactSeekBoundariesAndClientSideGuard", func(t *testing.T) {
		boundarySrv := newRecordingOSSServer(t)
		boundarySrv.putObjectDirect("db/0002/0000000000000001-0000000000000005.ltx", []byte("a"), map[string]string{
			MetadataKeyTimestamp: baseTS.Add(1 * time.Second).Format(time.RFC3339Nano),
		}, baseTS)
		boundarySrv.putObjectDirect("db/0002/0000000000000006-000000000000000a.ltx", []byte("b"), map[string]string{
			MetadataKeyTimestamp: baseTS.Add(2 * time.Second).Format(time.RFC3339Nano),
		}, baseTS)
		boundarySrv.putObjectDirect("db/0002/000000000000000b-0000000000000010.ltx", []byte("c"), map[string]string{
			MetadataKeyTimestamp: baseTS.Add(3 * time.Second).Format(time.RFC3339Nano),
		}, baseTS)
		bc := boundarySrv.newClient("db")
		if err := bc.Init(t.Context()); err != nil {
			t.Fatal(err)
		}

		collect := func(seek ltx.TXID, useMetadata bool) []ltx.TXID {
			itr, err := bc.LTXFiles(t.Context(), 2, seek, useMetadata)
			if err != nil {
				t.Fatalf("LTXFiles(seek=%d) error = %v", seek, err)
			}
			defer checkOSSClose(t, itr)
			var got []ltx.TXID
			for itr.Next() {
				got = append(got, itr.Item().MinTXID)
			}
			if err := itr.Err(); err != nil {
				t.Fatalf("iterator error = %v", err)
			}
			return got
		}

		if got := collect(6, false); !slices.Equal(got, []ltx.TXID{6, 11}) {
			t.Fatalf("exact MinTXID seek=6: got %v, want [6 11]", got)
		}
		if got := collect(7, false); !slices.Equal(got, []ltx.TXID{11}) {
			t.Fatalf("between MinTXIDs seek=7: got %v, want [11]", got)
		}
		if got := collect(12, false); len(got) != 0 {
			t.Fatalf("past highest MinTXID seek=12: got %v, want []", got)
		}

		// Verify client-side filter + HeadObject skip even if server ignores start-after.
		boundarySrv.mu.Lock()
		boundarySrv.ignoreStartAfter = true
		boundarySrv.mu.Unlock()
		boundarySrv.resetRequests()
		if got := collect(11, true); !slices.Equal(got, []ltx.TXID{11}) {
			t.Fatalf("client-side guard seek=11: got %v, want [11]", got)
		}
		if got := boundarySrv.opCounts()["HeadObject"]; got != 1 {
			t.Fatalf("HeadObject calls with client-side guard = %d, want 1", got)
		}
	})
}

func BenchmarkReplicaClient_WriteLTXFile_SmallSeekable(b *testing.B) {
	srv := newRecordingOSSServer(b)
	c := srv.newClient("db")
	if err := c.Init(b.Context()); err != nil {
		b.Fatal(err)
	}
	data := mustSizedOSSLTX(b, 1, 1, 1, time.Date(2026, 6, 15, 0, 0, 0, 0, time.UTC))

	srv.resetRequests()
	b.ResetTimer()
	for range b.N {
		if _, err := c.WriteLTXFile(b.Context(), 0, 1, 1, bytes.NewReader(data)); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(len(srv.snapshotRequests()))/float64(b.N), "req/op")
}

func BenchmarkReplicaClient_WriteLTXFile_SmallStream(b *testing.B) {
	srv := newRecordingOSSServer(b)
	c := srv.newClient("db")
	if err := c.Init(b.Context()); err != nil {
		b.Fatal(err)
	}
	data := mustSizedOSSLTX(b, 1, 1, 1, time.Date(2026, 6, 15, 0, 0, 0, 0, time.UTC))

	srv.resetRequests()
	b.ResetTimer()
	for range b.N {
		if _, err := c.WriteLTXFile(b.Context(), 0, 1, 1, readerOnly{bytes.NewReader(data)}); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(len(srv.snapshotRequests()))/float64(b.N), "req/op")
}

func BenchmarkReplicaClient_LTXFiles_Full2880(b *testing.B) {
	srv := newRecordingOSSServer(b)
	baseTS := time.Date(2026, 6, 15, 0, 0, 0, 0, time.UTC)
	for i := 1; i <= 2880; i++ {
		txid := ltx.TXID(i)
		srv.putObjectDirect(fmt.Sprintf("db/0001/%s", ltx.FormatFilename(txid, txid)), []byte("x"), nil, baseTS)
	}
	c := srv.newClient("db")
	if err := c.Init(b.Context()); err != nil {
		b.Fatal(err)
	}

	srv.resetRequests()
	b.ResetTimer()
	for range b.N {
		itr, err := c.LTXFiles(b.Context(), 1, 0, false)
		if err != nil {
			b.Fatal(err)
		}
		for itr.Next() {
		}
		if err := itr.Close(); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(len(srv.snapshotRequests()))/float64(b.N), "req/op")
}

func BenchmarkReplicaClient_LTXFiles_SeekNearHead2880(b *testing.B) {
	srv := newRecordingOSSServer(b)
	baseTS := time.Date(2026, 6, 15, 0, 0, 0, 0, time.UTC)
	for i := 1; i <= 2880; i++ {
		txid := ltx.TXID(i)
		srv.putObjectDirect(fmt.Sprintf("db/0001/%s", ltx.FormatFilename(txid, txid)), []byte("x"), nil, baseTS)
	}
	c := srv.newClient("db")
	if err := c.Init(b.Context()); err != nil {
		b.Fatal(err)
	}

	srv.resetRequests()
	b.ResetTimer()
	for range b.N {
		itr, err := c.LTXFiles(b.Context(), 1, 2875, false)
		if err != nil {
			b.Fatal(err)
		}
		for itr.Next() {
		}
		if err := itr.Close(); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(len(srv.snapshotRequests()))/float64(b.N), "req/op")
}
