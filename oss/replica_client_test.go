package oss

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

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

func newOSSConnectionReuseTestServer(tb testing.TB, pageSize, pages int, useBarrier bool) (*httptest.Server, *atomic.Int64, *atomic.Int64) {
	tb.Helper()

	total := pageSize * pages
	keys := make([]string, total)
	for i := range total {
		txid := ltx.TXID(i + 1)
		keys[i] = "db/0000/" + ltx.FormatFilename(txid, txid)
	}

	var (
		acceptedConns atomic.Int64
		headCount     atomic.Int64

		barrierMu    sync.Mutex
		barrierCount int
		barrierCh    = make(chan struct{})
	)

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()

		switch {
		case r.Method == http.MethodHead:
			headCount.Add(1)
			if useBarrier {
				barrierMu.Lock()
				ch := barrierCh
				barrierCount++
				if barrierCount == pageSize {
					close(ch)
					barrierCount = 0
					barrierCh = make(chan struct{})
				}
				barrierMu.Unlock()
				select {
				case <-ch:
				case <-r.Context().Done():
					return
				}
			}
			w.Header().Set("X-Oss-Meta-Litestream-Timestamp", "2026-10-30T00:00:00Z")
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2":
			q := r.URL.Query()
			prefix := q.Get("prefix")
			contToken := q.Get("continuation-token")

			var matched []string
			for _, k := range keys {
				if !strings.HasPrefix(k, prefix) {
					continue
				}
				if contToken != "" && k <= contToken {
					continue
				}
				matched = append(matched, k)
			}

			truncated := false
			nextToken := ""
			if len(matched) > pageSize {
				matched = matched[:pageSize]
				truncated = true
				nextToken = matched[len(matched)-1]
			}

			var b strings.Builder
			b.WriteString(`<ListBucketResult>`)
			fmt.Fprintf(&b, `<IsTruncated>%t</IsTruncated>`, truncated)
			if nextToken != "" {
				fmt.Fprintf(&b, `<NextContinuationToken>%s</NextContinuationToken>`, nextToken)
			}
			for _, k := range matched {
				fmt.Fprintf(&b, `<Contents><Key>%s</Key><Size>128</Size><LastModified>2026-10-30T00:00:00Z</LastModified></Contents>`, k)
			}
			b.WriteString(`</ListBucketResult>`)
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, b.String())

		default:
			http.NotFound(w, r)
		}
	}))
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			acceptedConns.Add(1)
		}
	}
	srv.Start()
	tb.Cleanup(srv.Close)

	return srv, &acceptedConns, &headCount
}

func TestReplicaClient_TransportConnectionReuse(t *testing.T) {
	const (
		pageSize = DefaultMetadataConcurrency
		pages    = 3
	)
	srv, acceptedConns, headCount := newOSSConnectionReuseTestServer(t, pageSize, pages, true)

	c := NewReplicaClient()
	c.AccessKeyID = "test"
	c.AccessKeySecret = "test"
	c.Bucket = "test-bucket"
	c.Region = "cn-hangzhou"
	c.Path = "db"
	c.Endpoint = srv.URL
	c.logger = slog.New(slog.DiscardHandler)

	if err := c.Init(t.Context()); err != nil {
		t.Fatalf("Init() error = %v", err)
	}
	defer c.Close()

	if got := c.transport.MaxIdleConnsPerHost; got < DefaultMetadataConcurrency {
		t.Errorf("MaxIdleConnsPerHost = %d, want >= %d", got, DefaultMetadataConcurrency)
	}

	itr, err := c.LTXFiles(t.Context(), 0, 0, true)
	if err != nil {
		t.Fatalf("LTXFiles() error = %v", err)
	}
	defer itr.Close()

	var count int
	for itr.Next() {
		count++
	}
	if err := itr.Err(); err != nil {
		t.Fatalf("iterator error = %v", err)
	}
	if count != pageSize*pages {
		t.Fatalf("listed %d files, want %d", count, pageSize*pages)
	}
	if got := headCount.Load(); got != int64(pageSize*pages) {
		t.Fatalf("HeadObject calls = %d, want %d", got, pageSize*pages)
	}
	// 50 concurrent HEADs on page 1 should be reused across pages 2 and 3.
	if got := acceptedConns.Load(); got > int64(pageSize+2) {
		t.Fatalf("accepted connections = %d, want <= %d (connections not reused across pages)", got, pageSize+2)
	}
}

func BenchmarkReplicaClient_LTXFilesMetadata_HTTP1(b *testing.B) {
	const (
		pageSize = DefaultMetadataConcurrency
		pages    = 3
	)
	srv, acceptedConns, _ := newOSSConnectionReuseTestServer(b, pageSize, pages, false)

	c := NewReplicaClient()
	c.AccessKeyID = "test"
	c.AccessKeySecret = "test"
	c.Bucket = "test-bucket"
	c.Region = "cn-hangzhou"
	c.Path = "db"
	c.Endpoint = srv.URL
	c.logger = slog.New(slog.DiscardHandler)

	if err := c.Init(b.Context()); err != nil {
		b.Fatalf("Init() error = %v", err)
	}
	b.Cleanup(func() { _ = c.Close() })

	// Warm up root prefix resolution outside timed loop.
	itr, err := c.LTXFiles(b.Context(), 0, 0, false)
	if err != nil {
		b.Fatalf("warmup LTXFiles() error = %v", err)
	}
	for itr.Next() {
	}
	if err := itr.Close(); err != nil {
		b.Fatalf("warmup Close() error = %v", err)
	}

	startConns := acceptedConns.Load()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		itr, err := c.LTXFiles(b.Context(), 0, 0, true)
		if err != nil {
			b.Fatalf("LTXFiles() error = %v", err)
		}
		var n int
		for itr.Next() {
			n++
		}
		if err := itr.Close(); err != nil {
			b.Fatalf("Close() error = %v", err)
		}
		if n != pageSize*pages {
			b.Fatalf("listed %d files, want %d", n, pageSize*pages)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(acceptedConns.Load()-startConns)/float64(b.N), "conns/op")
}
