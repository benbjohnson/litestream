package gs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/fsouza/fake-gcs-server/fakestorage"
	gax "github.com/googleapis/gax-go/v2"
	"github.com/superfly/ltx"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"

	"github.com/benbjohnson/litestream"
)

func ltxTestData(tb testing.TB, minTXID, maxTXID ltx.TXID, payload []byte) []byte {
	tb.Helper()

	hdr := ltx.Header{
		Version:   1,
		PageSize:  4096,
		Commit:    1,
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Timestamp: time.Now().UnixMilli(),
	}

	buf, err := hdr.MarshalBinary()
	if err != nil {
		tb.Fatalf("marshal header: %v", err)
	}

	return append(buf, payload...)
}

func setupTestClient(tb testing.TB) (*ReplicaClient, *fakestorage.Server) {
	tb.Helper()

	server, err := fakestorage.NewServerWithOptions(fakestorage.Options{NoListener: true})
	if err != nil {
		tb.Fatalf("new server: %v", err)
	}

	bucket := "litestream-test"
	server.CreateBucketWithOpts(fakestorage.CreateBucketOpts{Name: bucket})

	client := server.Client()

	rc := NewReplicaClient()
	rc.client = client
	rc.bkt = client.Bucket(bucket)
	rc.Bucket = bucket
	rc.Path = "integration"

	return rc, server
}

func TestReplicaClient_OpenLTXFileReadsFullObject(t *testing.T) {
	rc, server := setupTestClient(t)
	defer server.Stop()

	ctx := context.Background()
	data := ltxTestData(t, ltx.TXID(1), ltx.TXID(1), []byte("hello"))

	if _, err := rc.WriteLTXFile(ctx, 0, ltx.TXID(1), ltx.TXID(1), bytes.NewReader(data)); err != nil {
		t.Fatalf("WriteLTXFile: %v", err)
	}

	r, err := rc.OpenLTXFile(ctx, 0, ltx.TXID(1), ltx.TXID(1), 0, 0)
	if err != nil {
		t.Fatalf("OpenLTXFile: %v", err)
	}
	defer r.Close()

	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}

	if !bytes.Equal(out, data) {
		t.Fatalf("unexpected replica content: got %q, want %q", out, data)
	}
}

func TestReplicaClient_LTXFilesSeek(t *testing.T) {
	rc, server := setupTestClient(t)
	defer server.Stop()

	ctx := context.Background()
	for _, txID := range []ltx.TXID{1, 3, 5} {
		data := ltxTestData(t, txID, txID, nil)
		if _, err := rc.WriteLTXFile(ctx, 0, txID, txID, bytes.NewReader(data)); err != nil {
			t.Fatalf("WriteLTXFile(%s): %v", txID, err)
		}
	}

	for _, tt := range []struct {
		name string
		seek ltx.TXID
		want []ltx.TXID
	}{
		{name: "exact", seek: 3, want: []ltx.TXID{3, 5}},
		{name: "next available", seek: 2, want: []ltx.TXID{3, 5}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			itr, err := rc.LTXFiles(ctx, 0, tt.seek, false)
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

var errTestSource = errors.New("injected source failure")

type failAfterReader struct {
	r         *bytes.Reader
	remaining int
}

func (r *failAfterReader) Read(p []byte) (int, error) {
	if r.remaining == 0 {
		return 0, errTestSource
	}

	if len(p) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.r.Read(p)
	r.remaining -= n
	if err != nil {
		return n, errTestSource
	}
	return n, nil
}

func TestReplicaClient_WriteLTXFileAbortsOnSourceError(t *testing.T) {
	rc, server := setupTestClient(t)
	defer server.Stop()

	ctx := context.Background()
	minTXID, maxTXID := ltx.TXID(1), ltx.TXID(1)
	data := ltxTestData(t, minTXID, maxTXID, bytes.Repeat([]byte("payload"), 1024))
	rd := &failAfterReader{r: bytes.NewReader(data), remaining: len(data) - 1}

	if _, err := rc.WriteLTXFile(ctx, 0, minTXID, maxTXID, rd); !errors.Is(err, errTestSource) {
		t.Fatalf("WriteLTXFile error = %v, want %v", err, errTestSource)
	}

	key := litestream.LTXFilePath(rc.Path, 0, minTXID, maxTXID)
	if _, err := rc.bkt.Object(key).Attrs(ctx); !errors.Is(err, storage.ErrObjectNotExist) {
		t.Fatalf("object attrs error = %v, want %v", err, storage.ErrObjectNotExist)
	}
}

func TestReplicaClient_InitContextCanceled(t *testing.T) {
	for _, disableNewAuth := range []string{"true", "false"} {
		t.Run("disable_new_auth="+disableNewAuth, func(t *testing.T) {
			var exchanges, requests atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path == "/token" {
					if err := r.ParseForm(); err != nil {
						t.Errorf("parse token request: %v", err)
						http.Error(w, "invalid form", http.StatusBadRequest)
						return
					}
					if got := r.Form.Get("subject_token"); got != "test-subject-token" {
						t.Errorf("subject token = %q", got)
					}
					exchanges.Add(1)
					if _, err := io.WriteString(w, `{"access_token":"test-access-token","token_type":"Bearer","expires_in":3600}`); err != nil {
						t.Errorf("write token response: %v", err)
					}
					return
				}
				if r.URL.Path == "/storage/v1/b/test-bucket/o/test-object" && r.Method == http.MethodDelete {
					if got := r.Header.Get("Authorization"); got != "Bearer test-access-token" {
						t.Errorf("delete authorization = %q", got)
					}
					requests.Add(1)
					w.WriteHeader(http.StatusNoContent)
					return
				}
				if r.URL.Path != "/storage/v1/b/test-bucket/o" || r.Method != http.MethodGet {
					t.Errorf("unexpected storage request: %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
					return
				}
				if got := r.Header.Get("Authorization"); got != "Bearer test-access-token" {
					t.Errorf("authorization = %q", got)
				}
				requests.Add(1)
				if _, err := io.WriteString(w, `{"items":[{"name":"test-object"}]}`); err != nil {
					t.Errorf("write storage response: %v", err)
				}
			}))
			t.Cleanup(server.Close)

			transport := server.Client().Transport.(*http.Transport).Clone()
			transport.TLSClientConfig.ServerName = "example.com"
			transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
			}
			originalTransport := http.DefaultTransport
			http.DefaultTransport = transport
			t.Cleanup(func() {
				http.DefaultTransport = originalTransport
				transport.CloseIdleConnections()
			})

			tokenPath := filepath.Join(t.TempDir(), "token")
			if err := os.WriteFile(tokenPath, []byte("test-subject-token"), 0600); err != nil {
				t.Fatal(err)
			}
			credentials, err := json.Marshal(map[string]any{
				"type":               "external_account",
				"audience":           "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/test/providers/test",
				"subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
				"token_url":          server.URL + "/token",
				"credential_source":  map[string]string{"file": tokenPath},
			})
			if err != nil {
				t.Fatal(err)
			}
			credentialsPath := filepath.Join(t.TempDir(), "credentials.json")
			if err := os.WriteFile(credentialsPath, credentials, 0600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", credentialsPath)
			t.Setenv("STORAGE_EMULATOR_HOST", "")
			t.Setenv("GOOGLE_API_GO_EXPERIMENTAL_DISABLE_NEW_AUTH_LIB", disableNewAuth)

			rc := NewReplicaClient()
			rc.Bucket = "test-bucket"
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if err := rc.Init(ctx); err != nil {
				t.Fatalf("Init: %v", err)
			}
			t.Cleanup(func() {
				if err := rc.client.Close(); err != nil {
					t.Error(err)
				}
			})
			cancel()

			operationCtx, operationCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer operationCancel()
			if err := rc.DeleteAll(operationCtx); err != nil {
				t.Fatalf("DeleteAll after Init context cancellation: %v", err)
			}
			if err := rc.DeleteAll(ctx); !errors.Is(err, context.Canceled) {
				t.Fatalf("DeleteAll with canceled operation context: %v", err)
			}
			if exchanges.Load() != 1 || requests.Load() != 2 {
				t.Fatalf("token exchanges = %d, storage requests = %d", exchanges.Load(), requests.Load())
			}
		})
	}
}

// TestReplicaClient_InitUsesJSONReadsAgainstEmulator covers Init() talking to a
// real fake-gcs-server listener via STORAGE_EMULATOR_HOST. Existing tests inject
// fakestorage's in-process client and never exercise NewClient. Without
// storage.WithJSONReads(), OpenLTXFile's NewRangeReader returns
// "object doesn't exist" even though the object was written successfully.
func TestReplicaClient_InitUsesJSONReadsAgainstEmulator(t *testing.T) {
	server, err := fakestorage.NewServerWithOptions(fakestorage.Options{
		Scheme: "http",
		Host:   "127.0.0.1",
		Port:   0,
	})
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	t.Cleanup(server.Stop)

	bucket := "litestream-emulator"
	server.CreateBucketWithOpts(fakestorage.CreateBucketOpts{Name: bucket})

	parsedURL, err := url.Parse(server.URL())
	if err != nil {
		t.Fatalf("parse server url: %v", err)
	}
	t.Setenv("STORAGE_EMULATOR_HOST", parsedURL.Host)
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", filepath.Join(t.TempDir(), "nonexistent-credentials.json"))

	rc := NewReplicaClient()
	rc.Bucket = bucket
	rc.Path = "emulator"
	ctx := t.Context()
	if err := rc.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}
	t.Cleanup(func() {
		if err := rc.client.Close(); err != nil {
			t.Error(err)
		}
	})

	data := ltxTestData(t, ltx.TXID(1), ltx.TXID(1), []byte("emulator-roundtrip"))
	if _, err := rc.WriteLTXFile(ctx, 0, ltx.TXID(1), ltx.TXID(1), bytes.NewReader(data)); err != nil {
		t.Fatalf("WriteLTXFile: %v", err)
	}

	for _, tt := range []struct {
		name   string
		offset int64
		size   int64
		want   []byte
	}{
		{name: "full", offset: 0, size: 0, want: data},
		{name: "bounded range", offset: 0, size: ltx.HeaderSize, want: data[:ltx.HeaderSize]},
		{name: "suffix range", offset: ltx.HeaderSize, size: 0, want: data[ltx.HeaderSize:]},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r, err := rc.OpenLTXFile(t.Context(), 0, ltx.TXID(1), ltx.TXID(1), tt.offset, tt.size)
			if err != nil {
				t.Fatalf("OpenLTXFile: %v", err)
			}
			out, readErr := io.ReadAll(r)
			closeErr := r.Close()
			if readErr != nil {
				t.Fatalf("ReadAll: %v", readErr)
			}
			if closeErr != nil {
				t.Fatalf("Close: %v", closeErr)
			}
			if !bytes.Equal(out, tt.want) {
				t.Fatalf("unexpected content: got %q, want %q", out, tt.want)
			}
		})
	}

	t.Run("missing object", func(t *testing.T) {
		if _, err := rc.OpenLTXFile(t.Context(), 0, ltx.TXID(99), ltx.TXID(99), 0, 0); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("OpenLTXFile error = %v, want %v", err, os.ErrNotExist)
		}
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func newMockReplicaClient(tb testing.TB, rt http.RoundTripper) *ReplicaClient {
	tb.Helper()

	client, err := storage.NewClient(
		context.Background(),
		option.WithHTTPClient(&http.Client{Transport: rt}),
		option.WithoutAuthentication(),
	)
	if err != nil {
		tb.Fatalf("storage.NewClient: %v", err)
	}
	tb.Cleanup(func() {
		if err := client.Close(); err != nil {
			tb.Errorf("client.Close: %v", err)
		}
	})

	rc := NewReplicaClient()
	rc.client = client
	rc.bkt = client.Bucket("test-bucket")
	rc.Bucket = "test-bucket"
	rc.Path = "db"
	return rc
}

func makeMockUploadTransport(tb testing.TB) http.RoundTripper {
	tb.Helper()
	var nextSession atomic.Int64

	return roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Body != nil {
			if _, err := io.Copy(io.Discard, r.Body); err != nil {
				return nil, err
			}
			_ = r.Body.Close()
		}

		if cr := r.Header.Get("Content-Range"); cr != "" {
			if strings.HasSuffix(cr, "/*") {
				rangePart := strings.TrimSuffix(strings.TrimPrefix(cr, "bytes "), "/*")
				if _, hi, ok := strings.Cut(rangePart, "-"); ok {
					hdr := http.Header{"Range": []string{"bytes=0-" + hi}}
					status := 308
					if r.Header.Get("X-GUploader-No-308") == "yes" {
						status = http.StatusOK
						hdr.Set("X-Http-Status-Code-Override", "308")
					}
					return &http.Response{
						StatusCode: status,
						Header:     hdr,
						Body:       io.NopCloser(strings.NewReader("")),
					}, nil
				}
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"name":"obj","bucket":"test-bucket","size":"0"}`)),
			}, nil
		}

		if r.Method == http.MethodPost && r.URL.Query().Get("uploadType") == "resumable" {
			id := nextSession.Add(1)
			resp := &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader("")),
			}
			resp.Header.Set("Location", fmt.Sprintf("https://storage.googleapis.com/upload/storage/v1/b/test-bucket/o?uploadType=resumable&upload_id=%d", id))
			return resp, nil
		}

		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"name":"obj","bucket":"test-bucket","size":"0"}`)),
		}
		return resp, nil
	})
}

func parseMultipartUpload(tb testing.TB, r *http.Request) (meta map[string]any, payload []byte) {
	tb.Helper()

	_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil {
		tb.Fatalf("parse content-type %q: %v", r.Header.Get("Content-Type"), err)
	}
	mr := multipart.NewReader(r.Body, params["boundary"])

	part1, err := mr.NextPart()
	if err != nil {
		tb.Fatalf("next part (metadata): %v", err)
	}
	if err := json.NewDecoder(part1).Decode(&meta); err != nil {
		tb.Fatalf("decode metadata part: %v", err)
	}

	part2, err := mr.NextPart()
	if err != nil {
		tb.Fatalf("next part (media): %v", err)
	}
	payload, err = io.ReadAll(part2)
	if err != nil {
		tb.Fatalf("read media part: %v", err)
	}
	return meta, payload
}

func buildMockListResponse(count int, fields string) []byte {
	type aclEntry struct {
		Kind       string `json:"kind"`
		ID         string `json:"id"`
		SelfLink   string `json:"selfLink"`
		Bucket     string `json:"bucket"`
		Object     string `json:"object"`
		Generation string `json:"generation"`
		Entity     string `json:"entity"`
		Role       string `json:"role"`
		EntityID   string `json:"entityId"`
		Etag       string `json:"etag"`
	}
	type owner struct {
		Entity   string `json:"entity"`
		EntityID string `json:"entityId"`
	}
	type fullItem struct {
		Kind                    string            `json:"kind,omitempty"`
		ID                      string            `json:"id,omitempty"`
		SelfLink                string            `json:"selfLink,omitempty"`
		MediaLink               string            `json:"mediaLink,omitempty"`
		Name                    string            `json:"name,omitempty"`
		Bucket                  string            `json:"bucket,omitempty"`
		Generation              string            `json:"generation,omitempty"`
		Metageneration          string            `json:"metageneration,omitempty"`
		ContentType             string            `json:"contentType,omitempty"`
		StorageClass            string            `json:"storageClass,omitempty"`
		Size                    string            `json:"size,omitempty"`
		MD5Hash                 string            `json:"md5Hash,omitempty"`
		CRC32C                  string            `json:"crc32c,omitempty"`
		Etag                    string            `json:"etag,omitempty"`
		TimeCreated             string            `json:"timeCreated,omitempty"`
		Updated                 string            `json:"updated,omitempty"`
		TimeStorageClassUpdated string            `json:"timeStorageClassUpdated,omitempty"`
		Metadata                map[string]string `json:"metadata,omitempty"`
		Owner                   *owner            `json:"owner,omitempty"`
		ACL                     []aclEntry        `json:"acl,omitempty"`
	}

	selected := fields != ""
	items := make([]fullItem, 0, count)
	for i := 1; i <= count; i++ {
		txID := ltx.TXID(i)
		name := litestream.LTXFilePath("db", 0, txID, txID)
		ts := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC).Add(time.Duration(i) * time.Second)
		if selected {
			items = append(items, fullItem{
				Name:        name,
				Size:        "4096",
				TimeCreated: ts.Format(time.RFC3339Nano),
				Metadata: map[string]string{
					MetadataKeyTimestamp: ts.Format(time.RFC3339Nano),
				},
			})
			continue
		}
		items = append(items, fullItem{
			Kind:                    "storage#object",
			ID:                      "test-bucket/" + name + "/1700000000000000",
			SelfLink:                "https://www.googleapis.com/storage/v1/b/test-bucket/o/" + url.PathEscape(name),
			MediaLink:               "https://storage.googleapis.com/download/storage/v1/b/test-bucket/o/" + url.PathEscape(name) + "?generation=1700000000000000&alt=media",
			Name:                    name,
			Bucket:                  "test-bucket",
			Generation:              "1700000000000000",
			Metageneration:          "1",
			ContentType:             "application/octet-stream",
			StorageClass:            "STANDARD",
			Size:                    "4096",
			MD5Hash:                 "1B2M2Y8AsgTpgAmY7PhCfg==",
			CRC32C:                  "AAAAAA==",
			Etag:                    "CKC49s/4t4UDEAE=",
			TimeCreated:             ts.Format(time.RFC3339Nano),
			Updated:                 ts.Format(time.RFC3339Nano),
			TimeStorageClassUpdated: ts.Format(time.RFC3339Nano),
			Metadata: map[string]string{
				MetadataKeyTimestamp: ts.Format(time.RFC3339Nano),
			},
			Owner: &owner{
				Entity:   "project-owners-123456789012",
				EntityID: "00b4903a97000000000000000000000000000000000000000000000000000000",
			},
			ACL: []aclEntry{
				{
					Kind:       "storage#objectAccessControl",
					ID:         "test-bucket/" + name + "/1700000000000000/project-owners-123456789012",
					SelfLink:   "https://www.googleapis.com/storage/v1/b/test-bucket/o/" + url.PathEscape(name) + "/acl/project-owners-123456789012",
					Bucket:     "test-bucket",
					Object:     name,
					Generation: "1700000000000000",
					Entity:     "project-owners-123456789012",
					Role:       "OWNER",
					EntityID:   "00b4903a97000000000000000000000000000000000000000000000000000000",
					Etag:       "CKC49s/4t4UDEAE=",
				},
			},
		})
	}

	body, err := json.Marshal(struct {
		Kind  string     `json:"kind,omitempty"`
		Items []fullItem `json:"items"`
	}{
		Kind:  "storage#objects",
		Items: items,
	})
	if err != nil {
		panic(err)
	}
	return body
}

func BenchmarkReplicaClient_WriteLTXFile_Small4KiB(b *testing.B) {
	rc := newMockReplicaClient(b, makeMockUploadTransport(b))
	data := ltxTestData(b, 1, 1, make([]byte, 4096-ltx.HeaderSize))
	path := filepath.Join(b.TempDir(), "0000000000000001-0000000000000001.ltx")
	if err := os.WriteFile(path, data, 0600); err != nil {
		b.Fatal(err)
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	b.ResetTimer()
	for b.Loop() {
		f, err := os.Open(path)
		if err != nil {
			b.Fatal(err)
		}
		_, err = rc.WriteLTXFile(ctx, 0, 1, 1, f)
		_ = f.Close()
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkReplicaClient_WriteLTXFile_ConcurrentSmall4KiB(b *testing.B) {
	rc := newMockReplicaClient(b, makeMockUploadTransport(b))
	data := ltxTestData(b, 1, 1, make([]byte, 4096-ltx.HeaderSize))
	ctx := context.Background()

	const workers = 32
	b.ReportAllocs()
	b.SetBytes(int64(len(data) * workers))
	b.ResetTimer()
	for b.Loop() {
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for i := range workers {
			wg.Add(1)
			go func(tx ltx.TXID) {
				defer wg.Done()
				if _, err := rc.WriteLTXFile(ctx, 0, tx, tx, bytes.NewReader(data)); err != nil {
					errCh <- err
				}
			}(ltx.TXID(i + 1))
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			b.Fatal(err)
		}
	}
}

func BenchmarkReplicaClient_WriteLTXFile_Large20MiB(b *testing.B) {
	rc := newMockReplicaClient(b, makeMockUploadTransport(b))
	data := ltxTestData(b, 1, 1, make([]byte, 20*1024*1024-ltx.HeaderSize))
	ctx := context.Background()

	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	b.ResetTimer()
	for b.Loop() {
		if _, err := rc.WriteLTXFile(ctx, 0, 1, 1, bytes.NewReader(data)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkReplicaClient_LTXFiles_1000(b *testing.B) {
	fullBody := buildMockListResponse(1000, "")
	selectedBody := buildMockListResponse(1000, "nextPageToken,prefixes,items(name,size,timeCreated,metadata)")
	var totalRespBytes atomic.Int64

	rc := newMockReplicaClient(b, roundTripFunc(func(r *http.Request) (*http.Response, error) {
		body := fullBody
		if r.URL.Query().Get("fields") != "" {
			body = selectedBody
		}
		totalRespBytes.Add(int64(len(body)))
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(bytes.NewReader(body)),
		}, nil
	}))

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	var iters int64
	for b.Loop() {
		iters++
		itr, err := rc.LTXFiles(ctx, 0, 0, false)
		if err != nil {
			b.Fatal(err)
		}
		count := 0
		for itr.Next() {
			count++
		}
		if err := itr.Close(); err != nil {
			b.Fatal(err)
		}
		if count != 1000 {
			b.Fatalf("count = %d, want 1000", count)
		}
	}
	b.StopTimer()
	if iters > 0 {
		b.ReportMetric(float64(totalRespBytes.Load())/float64(iters), "resp-B/op")
	}
}

func TestWriterChunkSize(t *testing.T) {
	const (
		minChunk = googleapi.MinUploadChunkSize     // 256 KiB
		defChunk = googleapi.DefaultUploadChunkSize // 16 MiB
	)

	tests := []struct {
		name string
		size int64
		want int
	}{
		{name: "negative", size: -1, want: defChunk},
		{name: "zero", size: 0, want: minChunk},
		{name: "one byte", size: 1, want: minChunk},
		{name: "4 KiB", size: 4096, want: minChunk},
		{name: "256 KiB minus 1", size: minChunk - 1, want: minChunk},
		{name: "exact 256 KiB", size: minChunk, want: 2 * minChunk},
		{name: "256 KiB plus 1", size: minChunk + 1, want: 2 * minChunk},
		{name: "512 KiB minus 1", size: 2*minChunk - 1, want: 2 * minChunk},
		{name: "exact 512 KiB", size: 2 * minChunk, want: 3 * minChunk},
		{name: "16 MiB minus 256 KiB minus 1", size: defChunk - minChunk - 1, want: defChunk - minChunk},
		{name: "16 MiB minus 256 KiB", size: defChunk - minChunk, want: defChunk},
		{name: "16 MiB minus 1", size: defChunk - 1, want: defChunk},
		{name: "exact 16 MiB", size: defChunk, want: defChunk},
		{name: "20 MiB", size: 20 * 1024 * 1024, want: defChunk},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := writerChunkSize(tt.size); got != tt.want {
				t.Fatalf("writerChunkSize(%d) = %d, want %d", tt.size, got, tt.want)
			}
		})
	}
}

func TestReplicaClient_WriteLTXFileChunkBoundaries(t *testing.T) {
	const (
		minChunk = googleapi.MinUploadChunkSize
		defChunk = googleapi.DefaultUploadChunkSize
	)

	makePattern := func(size int) []byte {
		payload := make([]byte, size-ltx.HeaderSize)
		for i := range payload {
			payload[i] = byte(i%251 + 1)
		}
		return ltxTestData(t, 1, 1, payload)
	}

	t.Run("small and boundary single-request uploads", func(t *testing.T) {
		cases := []struct {
			name      string
			size      int
			makeInput func(t *testing.T, data []byte) io.Reader
		}{
			{
				name: "4KiB bytes.Reader",
				size: 4096,
				makeInput: func(t *testing.T, data []byte) io.Reader {
					return bytes.NewReader(data)
				},
			},
			{
				name: "256KiB-1 os.File",
				size: minChunk - 1,
				makeInput: func(t *testing.T, data []byte) io.Reader {
					p := filepath.Join(t.TempDir(), "file.ltx")
					if err := os.WriteFile(p, data, 0600); err != nil {
						t.Fatal(err)
					}
					f, err := os.Open(p)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = f.Close() })
					return f
				},
			},
			{
				name: "exact 256KiB os.File",
				size: minChunk,
				makeInput: func(t *testing.T, data []byte) io.Reader {
					p := filepath.Join(t.TempDir(), "file.ltx")
					if err := os.WriteFile(p, data, 0600); err != nil {
						t.Fatal(err)
					}
					f, err := os.Open(p)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = f.Close() })
					return f
				},
			},
			{
				name: "256KiB+1 bytes.Buffer",
				size: minChunk + 1,
				makeInput: func(t *testing.T, data []byte) io.Reader {
					return bytes.NewBuffer(slices.Clone(data))
				},
			},
			{
				name: "non-zero offset os.File",
				size: 4096,
				makeInput: func(t *testing.T, data []byte) io.Reader {
					p := filepath.Join(t.TempDir(), "prefixed.ltx")
					prefixed := append([]byte("PREFIX-PADDING-BYTES"), data...)
					if err := os.WriteFile(p, prefixed, 0600); err != nil {
						t.Fatal(err)
					}
					f, err := os.Open(p)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = f.Close() })
					if _, err := f.Seek(int64(len("PREFIX-PADDING-BYTES")), io.SeekStart); err != nil {
						t.Fatal(err)
					}
					return f
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				data := makePattern(tc.size)
				var (
					requests    atomic.Int32
					uploadType  string
					gotPayload  []byte
					gotMetadata map[string]any
				)

				rc := newMockReplicaClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
					requests.Add(1)
					uploadType = r.URL.Query().Get("uploadType")
					gotMetadata, gotPayload = parseMultipartUpload(t, r)
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": []string{"application/json"}},
						Body:       io.NopCloser(strings.NewReader(`{"name":"obj","bucket":"test-bucket","size":"` + strconv.Itoa(len(gotPayload)) + `"}`)),
					}, nil
				}))

				info, err := rc.WriteLTXFile(t.Context(), 0, 1, 1, tc.makeInput(t, data))
				if err != nil {
					t.Fatalf("WriteLTXFile: %v", err)
				}
				if got := requests.Load(); got != 1 {
					t.Fatalf("HTTP requests = %d, want 1", got)
				}
				if uploadType != "multipart" {
					t.Fatalf("uploadType = %q, want %q", uploadType, "multipart")
				}
				if info.Size != int64(len(data)) {
					t.Fatalf("info.Size = %d, want %d", info.Size, len(data))
				}
				if !bytes.Equal(gotPayload, data) {
					t.Fatalf("uploaded payload length = %d, want %d (content mismatch)", len(gotPayload), len(data))
				}
				metaMap, _ := gotMetadata["metadata"].(map[string]any)
				if _, ok := metaMap[MetadataKeyTimestamp]; !ok {
					t.Fatalf("missing %s metadata in %v", MetadataKeyTimestamp, gotMetadata)
				}
			})
		}
	})

	t.Run("non-seekable pipe and piped os.File", func(t *testing.T) {
		data := makePattern(4096)
		for _, kind := range []string{"io.Pipe", "os.Pipe"} {
			t.Run(kind, func(t *testing.T) {
				var gotPayload []byte
				rc := newMockReplicaClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
					_, gotPayload = parseMultipartUpload(t, r)
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": []string{"application/json"}},
						Body:       io.NopCloser(strings.NewReader(`{"name":"obj","bucket":"test-bucket","size":"4096"}`)),
					}, nil
				}))

				var rd io.Reader
				if kind == "io.Pipe" {
					pr, pw := io.Pipe()
					go func() {
						_, _ = pw.Write(data)
						_ = pw.Close()
					}()
					rd = pr
				} else {
					pr, pw, err := os.Pipe()
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = pr.Close() })
					go func() {
						_, _ = pw.Write(data)
						_ = pw.Close()
					}()
					rd = pr
				}

				info, err := rc.WriteLTXFile(t.Context(), 0, 1, 1, rd)
				if err != nil {
					t.Fatalf("WriteLTXFile(%s): %v", kind, err)
				}
				if info.Size != int64(len(data)) || !bytes.Equal(gotPayload, data) {
					t.Fatalf("payload mismatch: info.Size=%d, got=%d, want=%d", info.Size, len(gotPayload), len(data))
				}
			})
		}
	})

	t.Run("large stream uses default 16MiB resumable chunks", func(t *testing.T) {
		data := makePattern(defChunk + 4096)
		var (
			mu          sync.Mutex
			chunkSizes  []int
			received    bytes.Buffer
			uploadTypes []string
		)

		rc := newMockReplicaClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
			mu.Lock()
			defer mu.Unlock()

			if cr := r.Header.Get("Content-Range"); cr != "" {
				b, err := io.ReadAll(r.Body)
				_ = r.Body.Close()
				if err != nil {
					return nil, err
				}
				chunkSizes = append(chunkSizes, len(b))
				received.Write(b)
				if strings.HasSuffix(cr, "/*") {
					rangePart := strings.TrimSuffix(strings.TrimPrefix(cr, "bytes "), "/*")
					_, hi, _ := strings.Cut(rangePart, "-")
					hdr := http.Header{"Range": []string{"bytes=0-" + hi}}
					status := 308
					if r.Header.Get("X-GUploader-No-308") == "yes" {
						status = http.StatusOK
						hdr.Set("X-Http-Status-Code-Override", "308")
					}
					return &http.Response{
						StatusCode: status,
						Header:     hdr,
						Body:       io.NopCloser(strings.NewReader("")),
					}, nil
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"name":"obj","bucket":"test-bucket","size":"` + strconv.Itoa(received.Len()) + `"}`)),
				}, nil
			}

			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
			uploadTypes = append(uploadTypes, r.URL.Query().Get("uploadType"))
			resp := &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader("")),
			}
			resp.Header.Set("Location", "https://storage.googleapis.com/upload/storage/v1/b/test-bucket/o?uploadType=resumable&upload_id=large1")
			return resp, nil
		}))

		info, err := rc.WriteLTXFile(t.Context(), 0, 1, 1, bytes.NewReader(data))
		if err != nil {
			t.Fatalf("WriteLTXFile: %v", err)
		}
		if !slices.Equal(uploadTypes, []string{"resumable"}) {
			t.Fatalf("uploadTypes = %v, want [resumable]", uploadTypes)
		}
		if !slices.Equal(chunkSizes, []int{defChunk, 4096}) {
			t.Fatalf("chunkSizes = %v, want [%d 4096]", chunkSizes, defChunk)
		}
		if info.Size != int64(len(data)) || !bytes.Equal(received.Bytes(), data) {
			t.Fatalf("uploaded content mismatch: info.Size=%d, received=%d, want=%d", info.Size, received.Len(), len(data))
		}
	})
}

func TestReplicaClient_WriteLTXFileRetryReplay(t *testing.T) {
	data := ltxTestData(t, 1, 1, bytes.Repeat([]byte("retry-payload"), 256))
	var (
		attempts atomic.Int32
		mu       sync.Mutex
		payloads [][]byte
	)

	rc := newMockReplicaClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
		n := attempts.Add(1)
		_, payload := parseMultipartUpload(t, r)
		mu.Lock()
		payloads = append(payloads, payload)
		mu.Unlock()

		if n == 1 {
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"error":{"code":503,"message":"backend error"}}`)),
			}, nil
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"name":"obj","bucket":"test-bucket","size":"` + strconv.Itoa(len(payload)) + `"}`)),
		}, nil
	}))
	rc.bkt = rc.bkt.Retryer(
		storage.WithPolicy(storage.RetryAlways),
		storage.WithBackoff(gax.Backoff{Initial: time.Millisecond, Max: 5 * time.Millisecond}),
	)

	info, err := rc.WriteLTXFile(t.Context(), 0, 1, 1, bytes.NewReader(data))
	if err != nil {
		t.Fatalf("WriteLTXFile: %v", err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("attempts = %d, want 2", got)
	}
	if info.Size != int64(len(data)) {
		t.Fatalf("info.Size = %d, want %d", info.Size, len(data))
	}
	if len(payloads) != 2 || !bytes.Equal(payloads[0], data) || !bytes.Equal(payloads[1], data) {
		t.Fatalf("replayed payload mismatch across %d attempts", len(payloads))
	}
}

func TestReplicaClient_WriteLTXFileCloseError(t *testing.T) {
	data := ltxTestData(t, 1, 1, []byte("small-body"))

	rc := newMockReplicaClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
		return &http.Response{
			StatusCode: http.StatusForbidden,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"error":{"code":403,"message":"access denied"}}`)),
		}, nil
	}))

	info, err := rc.WriteLTXFile(t.Context(), 0, 1, 1, bytes.NewReader(data))
	if err == nil {
		t.Fatalf("WriteLTXFile succeeded unexpectedly, info=%+v", info)
	}
	if info != nil {
		t.Fatalf("WriteLTXFile returned non-nil info %+v on Close error", info)
	}
}

func TestReplicaClient_LTXFilesAttrSelection(t *testing.T) {
	metaTS := time.Date(2026, 6, 15, 12, 34, 56, 789000000, time.UTC)
	created1 := time.Date(2026, 6, 16, 0, 0, 0, 0, time.UTC)
	created2 := time.Date(2026, 6, 16, 1, 2, 3, 0, time.UTC)
	created3 := time.Date(2026, 6, 16, 2, 3, 4, 0, time.UTC)

	var (
		requests    atomic.Int32
		seenFields  []string
		seenOffsets []string
		seenTokens  []string
		mu          sync.Mutex
	)

	rc := newMockReplicaClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
		n := requests.Add(1)
		q := r.URL.Query()
		mu.Lock()
		seenFields = append(seenFields, q.Get("fields"))
		seenOffsets = append(seenOffsets, q.Get("startOffset"))
		seenTokens = append(seenTokens, q.Get("pageToken"))
		mu.Unlock()

		var body string
		switch n {
		case 1:
			body = fmt.Sprintf(`{
				"nextPageToken": "page-2",
				"items": [
					{
						"name": %q,
						"size": "4096",
						"timeCreated": %q,
						"metadata": {%q: %q}
					},
					{
						"name": "db/0000/not-an-ltx-file.txt",
						"size": "12",
						"timeCreated": %q
					},
					{
						"name": %q,
						"size": "8192",
						"timeCreated": %q
					}
				]
			}`,
				litestream.LTXFilePath("db", 0, 2, 2), created1.Format(time.RFC3339Nano), MetadataKeyTimestamp, metaTS.Format(time.RFC3339Nano),
				created1.Format(time.RFC3339Nano),
				litestream.LTXFilePath("db", 0, 3, 3), created2.Format(time.RFC3339Nano),
			)
		case 2:
			body = fmt.Sprintf(`{
				"items": [
					{
						"name": %q,
						"size": "12288",
						"timeCreated": %q,
						"metadata": {%q: "not-a-valid-timestamp"}
					}
				]
			}`,
				litestream.LTXFilePath("db", 0, 4, 4), created3.Format(time.RFC3339Nano), MetadataKeyTimestamp,
			)
		default:
			t.Errorf("unexpected list request #%d", n)
		}

		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(body)),
		}, nil
	}))

	itr, err := rc.LTXFiles(t.Context(), 0, 2, false)
	if err != nil {
		t.Fatalf("LTXFiles: %v", err)
	}

	var got []*ltx.FileInfo
	for itr.Next() {
		got = append(got, itr.Item())
	}
	if err := itr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if requests.Load() != 2 {
		t.Fatalf("LIST requests = %d, want 2", requests.Load())
	}
	if !slices.Equal(seenTokens, []string{"", "page-2"}) {
		t.Fatalf("pageTokens = %v, want [\"\" \"page-2\"]", seenTokens)
	}
	wantOffset := litestream.LTXLevelDir("db", 0) + "/" + ltx.TXID(2).String()
	for i, off := range seenOffsets {
		if off != wantOffset {
			t.Fatalf("request %d startOffset = %q, want %q", i+1, off, wantOffset)
		}
	}
	for i, fields := range seenFields {
		if !strings.Contains(fields, "nextPageToken") {
			t.Fatalf("request %d fields %q missing nextPageToken", i+1, fields)
		}
		start := strings.Index(fields, "items(")
		end := strings.Index(fields[start:], ")")
		if start < 0 || end < 0 {
			t.Fatalf("request %d fields %q missing items(...)", i+1, fields)
		}
		itemFields := strings.Split(fields[start+len("items("):start+end], ",")
		slices.Sort(itemFields)
		wantFields := []string{"metadata", "name", "size", "timeCreated"}
		if !slices.Equal(itemFields, wantFields) {
			t.Fatalf("request %d item fields = %v, want %v", i+1, itemFields, wantFields)
		}
	}

	if len(got) != 3 {
		t.Fatalf("got %d files, want 3", len(got))
	}
	// Item 0: metadata timestamp takes precedence over timeCreated.
	if got[0].MinTXID != 2 || got[0].Size != 4096 || !got[0].CreatedAt.Equal(metaTS) {
		t.Fatalf("got[0] = %+v, want MinTXID=2 Size=4096 CreatedAt=%v", got[0], metaTS)
	}
	// Item 1: missing metadata falls back to attrs.Created.UTC().
	if got[1].MinTXID != 3 || got[1].Size != 8192 || !got[1].CreatedAt.Equal(created2) {
		t.Fatalf("got[1] = %+v, want MinTXID=3 Size=8192 CreatedAt=%v", got[1], created2)
	}
	// Item 2: unparseable metadata timestamp falls back to attrs.Created.UTC().
	if got[2].MinTXID != 4 || got[2].Size != 12288 || !got[2].CreatedAt.Equal(created3) {
		t.Fatalf("got[2] = %+v, want MinTXID=4 Size=12288 CreatedAt=%v", got[2], created3)
	}
}
