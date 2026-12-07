package oss

import (
	"bytes"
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
	"testing"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	"github.com/superfly/ltx"

	litestream "github.com/benbjohnson/litestream"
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

type conditionalOSSServer struct {
	srv                *httptest.Server
	mu                 sync.Mutex
	objects            map[string][]byte
	uploads            map[string]map[int][]byte
	uploadCounter      int
	forbidHeaders      []string
	rejectAtCompletion bool
}

func newConditionalOSSServer(t *testing.T, conflictStatus int, conflictCode string, rejectAtCompletion bool) *conditionalOSSServer {
	t.Helper()
	s := &conditionalOSSServer{
		objects:            make(map[string][]byte),
		uploads:            make(map[string]map[int][]byte),
		rejectAtCompletion: rejectAtCompletion,
	}

	extractKey := func(r *http.Request) string {
		key := strings.TrimPrefix(r.URL.EscapedPath(), "/test-bucket/")
		if unesc, err := url.PathUnescape(key); err == nil {
			return unesc
		}
		return key
	}

	writeOSSError := func(w http.ResponseWriter, status int, code, msg string) {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(status)
		fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>%s</Message></Error>`, code, msg)
	}

	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		q := r.URL.Query()
		key := extractKey(r)

		switch {
		case r.Method == http.MethodGet && q.Get("list-type") == "2":
			prefix := q.Get("prefix")
			s.mu.Lock()
			var keys []string
			for k := range s.objects {
				if strings.HasPrefix(k, prefix) {
					keys = append(keys, k)
				}
			}
			slices.Sort(keys)
			var b strings.Builder
			b.WriteString(`<ListBucketResult><IsTruncated>false</IsTruncated>`)
			for _, k := range keys {
				fmt.Fprintf(&b, `<Contents><Key>%s</Key><Size>%d</Size><LastModified>2026-10-30T00:00:00Z</LastModified></Contents>`, k, len(s.objects[k]))
			}
			s.mu.Unlock()
			b.WriteString(`</ListBucketResult>`)
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, b.String())

		case r.Method == http.MethodGet:
			s.mu.Lock()
			data, ok := s.objects[key]
			if ok {
				data = append([]byte(nil), data...)
			}
			s.mu.Unlock()
			if !ok {
				writeOSSError(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.")
				return
			}
			if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
				spec := strings.TrimPrefix(rng, "bytes=")
				startStr, endStr, _ := strings.Cut(spec, "-")
				start, _ := strconv.Atoi(startStr)
				end := len(data) - 1
				if endStr != "" {
					if parsedEnd, err := strconv.Atoi(endStr); err == nil && parsedEnd < end {
						end = parsedEnd
					}
				}
				if start > len(data) {
					start = len(data)
				}
				if end < start {
					data = nil
				} else {
					data = data[start : end+1]
				}
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)

		case r.Method == http.MethodPost && q.Has("uploads"):
			_, _ = io.Copy(io.Discard, r.Body)
			forbid := r.Header.Get("x-oss-forbid-overwrite")
			s.mu.Lock()
			s.forbidHeaders = append(s.forbidHeaders, forbid)
			_, exists := s.objects[key]
			if !s.rejectAtCompletion && forbid == "true" && exists {
				s.mu.Unlock()
				writeOSSError(w, conflictStatus, conflictCode, "object already exists")
				return
			}
			s.uploadCounter++
			uploadID := fmt.Sprintf("mock-upload-%d", s.uploadCounter)
			s.uploads[uploadID] = make(map[int][]byte)
			s.mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprintf(w, `<InitiateMultipartUploadResult><Bucket>test-bucket</Bucket><Key>%s</Key><UploadId>%s</UploadId></InitiateMultipartUploadResult>`, key, uploadID)

		case r.Method == http.MethodPut && q.Get("partNumber") != "":
			uploadID := q.Get("uploadId")
			partNumber, err := strconv.Atoi(q.Get("partNumber"))
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			s.mu.Lock()
			if s.uploads[uploadID] == nil {
				s.uploads[uploadID] = make(map[int][]byte)
			}
			s.uploads[uploadID][partNumber] = body
			s.mu.Unlock()
			w.Header().Set("ETag", fmt.Sprintf(`"part-etag-%d"`, partNumber))
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && q.Get("uploadId") != "":
			_, _ = io.Copy(io.Discard, r.Body)
			uploadID := q.Get("uploadId")
			forbid := r.Header.Get("x-oss-forbid-overwrite")

			s.mu.Lock()
			s.forbidHeaders = append(s.forbidHeaders, forbid)
			_, exists := s.objects[key]
			if forbid == "true" && exists {
				s.mu.Unlock()
				writeOSSError(w, conflictStatus, conflictCode, "object already exists")
				return
			}
			parts := s.uploads[uploadID]
			var assembled []byte
			for i := 1; i <= len(parts); i++ {
				assembled = append(assembled, parts[i]...)
			}
			delete(s.uploads, uploadID)
			s.objects[key] = assembled
			s.mu.Unlock()

			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprintf(w, `<CompleteMultipartUploadResult><Bucket>test-bucket</Bucket><Key>%s</Key><ETag>"mock-etag"</ETag></CompleteMultipartUploadResult>`, key)

		case r.Method == http.MethodDelete && q.Get("uploadId") != "":
			uploadID := q.Get("uploadId")
			s.mu.Lock()
			delete(s.uploads, uploadID)
			s.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)

		case r.Method == http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			forbid := r.Header.Get("x-oss-forbid-overwrite")

			s.mu.Lock()
			s.forbidHeaders = append(s.forbidHeaders, forbid)
			_, exists := s.objects[key]
			if forbid == "true" && exists {
				s.mu.Unlock()
				writeOSSError(w, conflictStatus, conflictCode, "object already exists")
				return
			}
			s.objects[key] = body
			s.mu.Unlock()
			w.Header().Set("ETag", `"mock-etag"`)
			w.WriteHeader(http.StatusOK)

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(s.srv.Close)
	return s
}

func TestReplicaClient_WriteLTXFile_NoOverwrite(t *testing.T) {
	newClient := func(endpoint string) *ReplicaClient {
		c := NewReplicaClient()
		c.Bucket = "test-bucket"
		c.Path = "replica"
		c.Region = "cn-hangzhou"
		c.Endpoint = endpoint
		c.AccessKeyID = "test-key"
		c.AccessKeySecret = "test-secret"
		return c
	}

	readObject := func(t *testing.T, c *ReplicaClient, level int, minTXID, maxTXID ltx.TXID) []byte {
		t.Helper()
		rc, err := c.OpenLTXFile(t.Context(), level, minTXID, maxTXID, 0, 0)
		if err != nil {
			t.Fatalf("OpenLTXFile() error: %v", err)
		}
		defer rc.Close()
		got, err := io.ReadAll(rc)
		if err != nil {
			t.Fatalf("ReadAll() error: %v", err)
		}
		return got
	}

	tests := []struct {
		name               string
		conflictStatus     int
		conflictCode       string
		rejectAtCompletion bool
	}{
		{
			name:           "Conflict409_FileAlreadyExists_Initiate",
			conflictStatus: http.StatusConflict,
			conflictCode:   "FileAlreadyExists",
		},
		{
			name:               "Conflict409_FileAlreadyExists_Complete",
			conflictStatus:     http.StatusConflict,
			conflictCode:       "FileAlreadyExists",
			rejectAtCompletion: true,
		},
		{
			name:               "PreconditionFailed412",
			conflictStatus:     http.StatusPreconditionFailed,
			conflictCode:       "PreconditionFailed",
			rejectAtCompletion: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := newConditionalOSSServer(t, tt.conflictStatus, tt.conflictCode, tt.rejectAtCompletion)
			c := newClient(srv.srv.URL)

			firstData := mustOSSLTX(t)
			secondData := append([]byte(nil), firstData[:len(firstData)-1]...)
			secondData = append(secondData, firstData[len(firstData)-1]^0xFF)

			if _, err := c.WriteLTXFile(t.Context(), 0, 1, 1, bytes.NewReader(firstData)); err != nil {
				t.Fatalf("first WriteLTXFile() error: %v", err)
			}

			_, err := c.WriteLTXFile(t.Context(), 0, 1, 1, bytes.NewReader(secondData))
			if err == nil {
				t.Fatal("expected second WriteLTXFile() to fail, got nil")
			}
			if !errors.Is(err, os.ErrExist) {
				t.Fatalf("expected os.ErrExist, got %v", err)
			}
			if !errors.Is(err, litestream.ErrLTXExists) {
				t.Fatalf("expected litestream.ErrLTXExists, got %v", err)
			}

			srv.mu.Lock()
			headers := slices.Clone(srv.forbidHeaders)
			srv.mu.Unlock()
			if len(headers) == 0 {
				t.Fatal("expected at least one upload request with x-oss-forbid-overwrite")
			}
			for i, hdr := range headers {
				if hdr != "true" {
					t.Errorf("request[%d] x-oss-forbid-overwrite = %q, want %q", i, hdr, "true")
				}
			}

			if got := readObject(t, c, 0, 1, 1); !bytes.Equal(got, firstData) {
				t.Fatalf("remote object modified: got %d bytes, want original %d bytes", len(got), len(firstData))
			}
		})
	}
}

func TestReplicaClient_WriteLTXFile_AllowsSnapshotOverwrite(t *testing.T) {
	srv := newConditionalOSSServer(t, http.StatusConflict, "FileAlreadyExists", false)
	c := NewReplicaClient()
	c.Bucket = "test-bucket"
	c.Path = "replica"
	c.Region = "cn-hangzhou"
	c.Endpoint = srv.srv.URL
	c.AccessKeyID = "test-key"
	c.AccessKeySecret = "test-secret"

	firstData := mustOSSLTX(t)
	secondData := append([]byte(nil), firstData...)
	secondData[len(secondData)-1] ^= 0xFF

	if _, err := c.WriteLTXFile(t.Context(), litestream.SnapshotLevel, 1, 5, bytes.NewReader(firstData)); err != nil {
		t.Fatalf("first snapshot WriteLTXFile() error: %v", err)
	}
	if _, err := c.WriteLTXFile(t.Context(), litestream.SnapshotLevel, 1, 5, bytes.NewReader(secondData)); err != nil {
		t.Fatalf("second snapshot WriteLTXFile() error: %v", err)
	}

	srv.mu.Lock()
	headers := slices.Clone(srv.forbidHeaders)
	srv.mu.Unlock()
	if len(headers) == 0 {
		t.Fatal("expected upload requests")
	}
	for i, hdr := range headers {
		if hdr != "" {
			t.Errorf("snapshot request[%d] x-oss-forbid-overwrite = %q, want empty", i, hdr)
		}
	}

	rc, err := c.OpenLTXFile(t.Context(), litestream.SnapshotLevel, 1, 5, 0, 0)
	if err != nil {
		t.Fatalf("OpenLTXFile() error: %v", err)
	}
	defer rc.Close()
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("ReadAll() error: %v", err)
	}
	if !bytes.Equal(got, secondData) {
		t.Fatalf("snapshot not overwritten: got %d bytes, want %d bytes", len(got), len(secondData))
	}
}
