package abs

import (
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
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

func TestReplicaClient_DeleteAll_EmptyAndTrailingSlashPath(t *testing.T) {
	for _, tt := range []struct {
		name           string
		path           string
		initialBlobs   []string
		wantDeleted    []string
		wantRemaining  []string
		wantListPrefix string
	}{
		{
			name: "EmptyPath",
			path: "",
			initialBlobs: []string{
				litestream.LTXFilePath("", 0, 1, 1),
				"unrelated/keep.txt",
			},
			wantDeleted:    []string{litestream.LTXFilePath("", 0, 1, 1)},
			wantRemaining:  []string{"unrelated/keep.txt"},
			wantListPrefix: "ltx/",
		},
		{
			name: "TrailingSlashes",
			path: "integration//",
			initialBlobs: []string{
				litestream.LTXFilePath("integration//", 0, 1, 1),
				"other/keep.txt",
			},
			wantDeleted:    []string{litestream.LTXFilePath("integration//", 0, 1, 1)},
			wantRemaining:  []string{"other/keep.txt"},
			wantListPrefix: "integration/",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			blobs := slices.Clone(tt.initialBlobs)
			var deleted []string
			var gotPrefix string

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method {
				case http.MethodGet:
					gotPrefix = r.URL.Query().Get("prefix")
					response := listBlobsResponse{
						ServiceEndpoint: serverURL(r),
						ContainerName:   "litestream-test",
					}
					for _, name := range blobs {
						if strings.HasPrefix(name, gotPrefix) {
							response.Blobs = append(response.Blobs, newListBlob(name))
						}
					}
					w.Header().Set("Content-Type", "application/xml")
					if err := xml.NewEncoder(w).Encode(response); err != nil {
						t.Errorf("encode response: %v", err)
					}
				case http.MethodDelete:
					blobName := strings.TrimPrefix(r.URL.Path, "/litestream-test/")
					deleted = append(deleted, blobName)
					blobs = slices.DeleteFunc(blobs, func(s string) bool { return s == blobName })
					w.WriteHeader(http.StatusAccepted)
				default:
					http.Error(w, "unexpected method", http.StatusMethodNotAllowed)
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
			rc.Path = tt.path

			if err := rc.DeleteAll(t.Context()); err != nil {
				t.Fatalf("DeleteAll: %v", err)
			}
			if gotPrefix != tt.wantListPrefix {
				t.Fatalf("list prefix=%q, want %q", gotPrefix, tt.wantListPrefix)
			}
			if !slices.Equal(deleted, tt.wantDeleted) {
				t.Fatalf("deleted=%v, want %v", deleted, tt.wantDeleted)
			}
			if !slices.Equal(blobs, tt.wantRemaining) {
				t.Fatalf("remaining=%v, want %v", blobs, tt.wantRemaining)
			}
		})
	}
}

func TestReplicaClient_LTXFiles_SkipsNestedBlobsAndMissingProperties(t *testing.T) {
	direct1 := litestream.LTXFilePath("integration", 0, 1, 1)
	nested2 := litestream.LTXLevelDir("integration", 0) + "/nested/" + ltx.FormatFilename(2, 2)
	direct3 := litestream.LTXFilePath("integration", 0, 3, 3)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		ts := time.Date(2026, time.August, 21, 12, 0, 0, 0, time.UTC).Format(http.TimeFormat)
		_, _ = io.WriteString(w, `<?xml version="1.0" encoding="utf-8"?>`+
			`<EnumerationResults ServiceEndpoint="`+serverURL(r)+`" ContainerName="litestream-test"><Blobs>`+
			`<Blob><Name>`+direct1+`</Name><Properties><Creation-Time>`+ts+`</Creation-Time><Content-Length>10</Content-Length></Properties></Blob>`+
			`<Blob><Name>`+nested2+`</Name><Properties><Creation-Time>`+ts+`</Creation-Time><Content-Length>20</Content-Length></Properties></Blob>`+
			`<Blob><Name>`+direct3+`</Name><Properties></Properties></Blob>`+
			`</Blobs></EnumerationResults>`)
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

	itr, err := rc.LTXFiles(t.Context(), 0, 0, false)
	if err != nil {
		t.Fatalf("LTXFiles: %v", err)
	}
	defer itr.Close()

	var got []ltx.TXID
	for itr.Next() {
		got = append(got, itr.Item().MinTXID)
	}
	if err := itr.Err(); err != nil {
		t.Fatalf("Err: %v", err)
	}
	if want := []ltx.TXID{1, 3}; !slices.Equal(got, want) {
		t.Fatalf("MinTXIDs=%v, want %v", got, want)
	}
}
