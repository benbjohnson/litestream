package abs

import (
	"bytes"
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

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

func setupMockABSServer(t *testing.T, conflictStatus int, conflictCode string) (*ReplicaClient, *[]string) {
	t.Helper()

	var mu sync.Mutex
	blobs := make(map[string][]byte)
	var ifNoneMatchHeaders []string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		blobKey := strings.TrimPrefix(r.URL.Path, "/litestream-test/")
		switch r.Method {
		case http.MethodPut:
			ifNoneMatch := r.Header.Get("If-None-Match")

			mu.Lock()
			ifNoneMatchHeaders = append(ifNoneMatchHeaders, ifNoneMatch)
			_, exists := blobs[blobKey]
			if ifNoneMatch == "*" && exists {
				mu.Unlock()
				if conflictCode != "" {
					w.Header().Set("x-ms-error-code", conflictCode)
				}
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(conflictStatus)
				if conflictCode != "" {
					_, _ = io.WriteString(w, `<?xml version="1.0" encoding="utf-8"?><Error><Code>`+conflictCode+`</Code><Message>Blob conflict</Message></Error>`)
				}
				return
			}
			mu.Unlock()

			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}

			mu.Lock()
			if ifNoneMatch == "*" {
				if _, exists := blobs[blobKey]; exists {
					mu.Unlock()
					if conflictCode != "" {
						w.Header().Set("x-ms-error-code", conflictCode)
					}
					w.WriteHeader(conflictStatus)
					return
				}
			}
			blobs[blobKey] = body
			mu.Unlock()

			w.Header().Set("ETag", `"etag"`)
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			w.WriteHeader(http.StatusCreated)

		case http.MethodGet:
			mu.Lock()
			data, ok := blobs[blobKey]
			mu.Unlock()
			if !ok {
				w.Header().Set("x-ms-error-code", "BlobNotFound")
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)

		default:
			t.Errorf("unexpected ABS request: %s %s", r.Method, r.URL.String())
			http.NotFound(w, r)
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
	return rc, &ifNoneMatchHeaders
}

func TestReplicaClient_WriteLTXFile_NoOverwrite(t *testing.T) {
	for _, tt := range []struct {
		name   string
		status int
		code   string
	}{
		{name: "409_BlobAlreadyExists", status: http.StatusConflict, code: "BlobAlreadyExists"},
		{name: "409_StatusOnly", status: http.StatusConflict, code: ""},
		{name: "412_ConditionNotMet", status: http.StatusPreconditionFailed, code: "ConditionNotMet"},
		{name: "412_StatusOnly", status: http.StatusPreconditionFailed, code: ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rc, headers := setupMockABSServer(t, tt.status, tt.code)
			ctx := t.Context()

			first := ltxTestData(t, 1, 1, []byte("original-payload"))
			second := ltxTestData(t, 1, 1, []byte("stale"))

			if _, err := rc.WriteLTXFile(ctx, 0, 1, 1, bytes.NewReader(first)); err != nil {
				t.Fatalf("first WriteLTXFile: %v", err)
			}

			_, err := rc.WriteLTXFile(ctx, 0, 1, 1, bytes.NewReader(second))
			if !errors.Is(err, os.ErrExist) {
				t.Fatalf("second WriteLTXFile error = %v, want os.ErrExist", err)
			}
			if !errors.Is(err, litestream.ErrLTXExists) {
				t.Fatalf("second WriteLTXFile error = %v, want litestream.ErrLTXExists", err)
			}

			if len(*headers) != 2 || (*headers)[0] != "*" || (*headers)[1] != "*" {
				t.Fatalf("If-None-Match headers = %v, want [* *]", *headers)
			}

			r, err := rc.OpenLTXFile(ctx, 0, 1, 1, 0, 0)
			if err != nil {
				t.Fatalf("OpenLTXFile: %v", err)
			}
			defer r.Close()
			got, err := io.ReadAll(r)
			if err != nil {
				t.Fatalf("ReadAll: %v", err)
			}
			if !bytes.Equal(got, first) {
				t.Fatalf("blob overwritten: got %q, want %q", got, first)
			}
		})
	}
}

func TestReplicaClient_WriteLTXFile_AllowsSnapshotOverwrite(t *testing.T) {
	rc, headers := setupMockABSServer(t, http.StatusConflict, "BlobAlreadyExists")
	ctx := t.Context()

	first := ltxTestData(t, 1, 5, []byte("snapshot-v1"))
	second := ltxTestData(t, 1, 5, []byte("snapshot-v2-updated"))

	if _, err := rc.WriteLTXFile(ctx, litestream.SnapshotLevel, 1, 5, bytes.NewReader(first)); err != nil {
		t.Fatalf("first snapshot WriteLTXFile: %v", err)
	}
	if _, err := rc.WriteLTXFile(ctx, litestream.SnapshotLevel, 1, 5, bytes.NewReader(second)); err != nil {
		t.Fatalf("second snapshot WriteLTXFile: %v", err)
	}

	if len(*headers) != 2 || (*headers)[0] != "" || (*headers)[1] != "" {
		t.Fatalf("snapshot If-None-Match headers = %v, want [\"\" \"\"]", *headers)
	}

	r, err := rc.OpenLTXFile(ctx, litestream.SnapshotLevel, 1, 5, 0, 0)
	if err != nil {
		t.Fatalf("OpenLTXFile: %v", err)
	}
	defer r.Close()
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(got, second) {
		t.Fatalf("snapshot content = %q, want %q", got, second)
	}
}
