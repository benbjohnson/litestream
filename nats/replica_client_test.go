package nats

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
)

func TestReplicaClient_Type(t *testing.T) {
	client := NewReplicaClient()
	if got, want := client.Type(), "nats"; got != want {
		t.Fatalf("Type()=%s, want %s", got, want)
	}
}

func TestReplicaClient_LTXFiles_InitError(t *testing.T) {
	client := NewReplicaClient()
	client.BucketName = "missing-bucket"
	client.nc = &natsgo.Conn{}
	client.js = &objectStoreErrorJetStream{err: jetstream.ErrBucketNotFound}

	if _, err := client.LTXFiles(t.Context(), 0, 0, false); !errors.Is(err, jetstream.ErrBucketNotFound) {
		t.Fatalf("LTXFiles() error = %v, want %v", err, jetstream.ErrBucketNotFound)
	}
}

func TestReplicaClient_options_TLS(t *testing.T) {
	t.Run("Disabled", func(t *testing.T) {
		options := applyOptions(t, NewReplicaClient().options())
		if options.Secure {
			t.Fatal("Secure=true, want false")
		}
	})

	t.Run("Explicit", func(t *testing.T) {
		client := NewReplicaClient()
		client.TLS = true

		options := applyOptions(t, client.options())
		if !options.Secure {
			t.Fatal("Secure=false, want true")
		}
	})

	t.Run("RootCAs", func(t *testing.T) {
		rootCAPath, _, _ := writeTLSFiles(t)
		client := NewReplicaClient()
		client.RootCAs = []string{rootCAPath}

		options := applyOptions(t, client.options())
		if !options.Secure {
			t.Fatal("Secure=false, want true")
		}
		if options.RootCAsCB == nil {
			t.Fatal("RootCAsCB=nil")
		}
		pool, err := options.RootCAsCB()
		if err != nil {
			t.Fatal(err)
		}
		rootPEM, err := os.ReadFile(rootCAPath)
		if err != nil {
			t.Fatal(err)
		}
		want := x509.NewCertPool()
		if !want.AppendCertsFromPEM(rootPEM) {
			t.Fatal("append root CA")
		}
		if !pool.Equal(want) {
			t.Fatal("unexpected root CAs")
		}
	})

	t.Run("ClientCertificate", func(t *testing.T) {
		_, certPath, keyPath := writeTLSFiles(t)
		client := NewReplicaClient()
		client.ClientCert = certPath
		client.ClientKey = keyPath

		options := applyOptions(t, client.options())
		if !options.Secure {
			t.Fatal("Secure=false, want true")
		}
		if options.TLSCertCB == nil {
			t.Fatal("TLSCertCB=nil")
		}
		cert, err := options.TLSCertCB()
		if err != nil {
			t.Fatal(err)
		}
		if got, want := len(cert.Certificate), 1; got != want {
			t.Fatalf("Certificates=%d, want %d", got, want)
		}
	})
}

func applyOptions(t *testing.T, options []natsgo.Option) natsgo.Options {
	t.Helper()

	config := natsgo.GetDefaultOptions()
	for _, option := range options {
		if err := option(&config); err != nil {
			t.Fatal(err)
		}
	}
	return config
}

func writeTLSFiles(t *testing.T) (rootCAPath, certPath, keyPath string) {
	t.Helper()

	server := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(server.Close)

	dir := t.TempDir()
	certPath = filepath.Join(dir, "cert.pem")
	keyPath = filepath.Join(dir, "key.pem")
	rootCAPath = certPath

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	if err := os.WriteFile(certPath, certPEM, 0600); err != nil {
		t.Fatal(err)
	}

	keyDER, err := x509.MarshalPKCS8PrivateKey(server.TLS.Certificates[0].PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	if err := os.WriteFile(keyPath, keyPEM, 0600); err != nil {
		t.Fatal(err)
	}

	return rootCAPath, certPath, keyPath
}

func TestReplicaClient_ltxPath(t *testing.T) {
	tests := []struct {
		clientPath string
		level      int
		minTXID    ltx.TXID
		maxTXID    ltx.TXID
		want       string
	}{
		{"", 0, ltx.TXID(0x1000), ltx.TXID(0x2000), "ltx/0/0000000000001000-0000000000002000.ltx"},
		{"", 1, ltx.TXID(0xabcd), ltx.TXID(0xef01), "ltx/1/000000000000abcd-000000000000ef01.ltx"},
		{"", 255, ltx.TXID(0xffffffffffffffff), ltx.TXID(0xffffffffffffffff), "ltx/255/ffffffffffffffff-ffffffffffffffff.ltx"},
		{".", 0, ltx.TXID(1), ltx.TXID(1), "ltx/0/0000000000000001-0000000000000001.ltx"},
		{"/", 0, ltx.TXID(1), ltx.TXID(1), "/ltx/0/0000000000000001-0000000000000001.ltx"},
		{"db1", 0, ltx.TXID(1), ltx.TXID(1), "db1/ltx/0/0000000000000001-0000000000000001.ltx"},
		{"db1/", 0, ltx.TXID(1), ltx.TXID(1), "db1/ltx/0/0000000000000001-0000000000000001.ltx"},
		{"/db1///", 0, ltx.TXID(1), ltx.TXID(1), "/db1/ltx/0/0000000000000001-0000000000000001.ltx"},
		{"a//b/", 2, ltx.TXID(1), ltx.TXID(2), "a/b/ltx/2/0000000000000001-0000000000000002.ltx"},
		{"./db1/", 0, ltx.TXID(1), ltx.TXID(1), "db1/ltx/0/0000000000000001-0000000000000001.ltx"},
	}

	for _, test := range tests {
		client := NewReplicaClient()
		client.Path = test.clientPath
		if got := client.ltxPath(test.level, test.minTXID, test.maxTXID); got != test.want {
			t.Errorf("Path=%q ltxPath(%d, %x, %x)=%s, want %s", test.clientPath, test.level, test.minTXID, test.maxTXID, got, test.want)
		}
	}
}

func TestReplicaClient_parseLTXPath(t *testing.T) {
	tests := []struct {
		clientPath string
		path       string
		level      int
		minTXID    ltx.TXID
		maxTXID    ltx.TXID
		wantErr    bool
	}{
		{
			path:    "ltx/0/0000000000001000-0000000000002000.ltx",
			level:   0,
			minTXID: ltx.TXID(0x1000),
			maxTXID: ltx.TXID(0x2000),
		},
		{
			path:    "ltx/1/000000000000abcd-000000000000ef01.ltx",
			level:   1,
			minTXID: ltx.TXID(0xabcd),
			maxTXID: ltx.TXID(0xef01),
		},
		{
			clientPath: "db1",
			path:       "db1/ltx/0/0000000000001000-0000000000002000.ltx",
			level:      0,
			minTXID:    ltx.TXID(0x1000),
			maxTXID:    ltx.TXID(0x2000),
		},
		{
			clientPath: "db1/",
			path:       "db1/ltx/0/0000000000001000-0000000000002000.ltx",
			level:      0,
			minTXID:    ltx.TXID(0x1000),
			maxTXID:    ltx.TXID(0x2000),
		},
		{
			clientPath: "/a//b/",
			path:       "/a/b/ltx/3/0000000000000001-0000000000000005.ltx",
			level:      3,
			minTXID:    ltx.TXID(1),
			maxTXID:    ltx.TXID(5),
		},
		{
			clientPath: "/",
			path:       "/ltx/0/0000000000000001-0000000000000001.ltx",
			level:      0,
			minTXID:    ltx.TXID(1),
			maxTXID:    ltx.TXID(1),
		},
		{
			clientPath: "/db1",
			path:       "db1/ltx/0/0000000000001000-0000000000002000.ltx",
			wantErr:    true,
		},
		{
			clientPath: "db1",
			path:       "/db1/ltx/0/0000000000001000-0000000000002000.ltx",
			wantErr:    true,
		},
		{
			clientPath: "db1",
			path:       "ltx/0/0000000000001000-0000000000002000.ltx",
			wantErr:    true,
		},
		{
			clientPath: "db1",
			path:       "db10/ltx/0/0000000000001000-0000000000002000.ltx",
			wantErr:    true,
		},
		{
			clientPath: "",
			path:       "db1/ltx/0/0000000000001000-0000000000002000.ltx",
			wantErr:    true,
		},
		{
			path:    "ltx/01/0000000000001000-0000000000002000.ltx",
			wantErr: true,
		},
		{
			path:    "ltx/+1/0000000000001000-0000000000002000.ltx",
			wantErr: true,
		},
		{
			path:    "ltx/-1/0000000000001000-0000000000002000.ltx",
			wantErr: true,
		},
		{
			path:    "ltx/0/0000000000001000-0000000000002000.ltx/extra",
			wantErr: true,
		},
		{
			path:    "invalid/path",
			wantErr: true,
		},
		{
			path:    "ltx/x/invalid-invalid.ltx",
			wantErr: true,
		},
		{
			path:    "ltx/0/invalid.ltx",
			wantErr: true,
		},
	}

	for _, test := range tests {
		client := NewReplicaClient()
		client.Path = test.clientPath

		level, minTXID, maxTXID, err := client.parseLTXPath(test.path)
		if test.wantErr {
			if err == nil {
				t.Errorf("Path=%q parseLTXPath(%s) expected error, got nil", test.clientPath, test.path)
			}
			continue
		}

		if err != nil {
			t.Errorf("Path=%q parseLTXPath(%s) unexpected error: %v", test.clientPath, test.path, err)
			continue
		}

		if level != test.level {
			t.Errorf("Path=%q parseLTXPath(%s) level=%d, want %d", test.clientPath, test.path, level, test.level)
		}
		if minTXID != test.minTXID {
			t.Errorf("Path=%q parseLTXPath(%s) minTXID=%x, want %x", test.clientPath, test.path, minTXID, test.minTXID)
		}
		if maxTXID != test.maxTXID {
			t.Errorf("Path=%q parseLTXPath(%s) maxTXID=%x, want %x", test.clientPath, test.path, maxTXID, test.maxTXID)
		}
	}
}

func TestReplicaClient_isNotFoundError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "nil error",
			err:  nil,
			want: false,
		},
		{
			name: "not found error",
			err:  &mockNotFoundError{},
			want: true,
		},
		{
			name: "other error",
			err:  &mockOtherError{},
			want: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := isNotFoundError(test.err); got != test.want {
				t.Errorf("isNotFoundError() = %v, want %v", got, test.want)
			}
		})
	}
}

func TestLtxFileIterator(t *testing.T) {
	files := []*ltx.FileInfo{
		{Level: 0, MinTXID: 1, MaxTXID: 10, Size: 100},
		{Level: 0, MinTXID: 11, MaxTXID: 20, Size: 200},
		{Level: 0, MinTXID: 21, MaxTXID: 30, Size: 300},
	}

	itr := &ltxFileIterator{files: files, index: -1}

	// Test initial state
	if item := itr.Item(); item != nil {
		t.Errorf("Item() before Next() should return nil, got %v", item)
	}

	// Test iteration
	var items []*ltx.FileInfo
	for itr.Next() {
		item := itr.Item()
		if item == nil {
			t.Fatal("Item() returned nil during valid iteration")
		}
		items = append(items, item)
	}

	if len(items) != len(files) {
		t.Errorf("Expected %d items, got %d", len(files), len(items))
	}

	for i, item := range items {
		if item != files[i] {
			t.Errorf("Item %d: expected %v, got %v", i, files[i], item)
		}
	}

	// Test after iteration ends
	if itr.Next() {
		t.Error("Next() should return false after iteration ends")
	}

	// Test Close
	if err := itr.Close(); err != nil {
		t.Errorf("Close() returned error: %v", err)
	}

	// Test Err
	if err := itr.Err(); err != nil {
		t.Errorf("Err() returned error: %v", err)
	}
}

// Mock error types for testing

type mockNotFoundError struct{}

func (e *mockNotFoundError) Error() string {
	return "not found"
}

type mockOtherError struct{}

func (e *mockOtherError) Error() string {
	return "some other error"
}

type objectStoreErrorJetStream struct {
	jetstream.JetStream
	err error
}

func (js *objectStoreErrorJetStream) ObjectStore(context.Context, string) (jetstream.ObjectStore, error) {
	return nil, js.err
}

func TestReplicaClientDefaults(t *testing.T) {
	client := NewReplicaClient()

	// Test default values
	if client.MaxReconnects != -1 {
		t.Errorf("Expected MaxReconnects=-1, got %d", client.MaxReconnects)
	}

	if client.ReconnectWait != 2*time.Second {
		t.Errorf("Expected ReconnectWait=2s, got %v", client.ReconnectWait)
	}

	if client.Timeout != 10*time.Second {
		t.Errorf("Expected Timeout=10s, got %v", client.Timeout)
	}
}

func TestReplicaClient_DeleteAll_PrefixIsolation(t *testing.T) {
	store := newMemoryObjectStore()
	ltxData := createTestLTXData(t, 1, 1, time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC))

	db1 := newMemoryReplicaClient(store, "db1")
	db2 := newMemoryReplicaClient(store, "db2")
	db10 := newMemoryReplicaClient(store, "db10")
	db1Sub := newMemoryReplicaClient(store, "db1/sub")
	db1LtxArchive := newMemoryReplicaClient(store, "db1/ltx/archive")
	rootDB := newMemoryReplicaClient(store, "")

	ctx := t.Context()
	if _, err := db1.WriteLTXFile(ctx, 0, 1, 1, bytes.NewReader(ltxData)); err != nil {
		t.Fatal(err)
	}
	if _, err := db1.WriteLTXFile(ctx, 1, 1, 1, bytes.NewReader(ltxData)); err != nil {
		t.Fatal(err)
	}
	if _, err := db2.WriteLTXFile(ctx, 0, 1, 1, bytes.NewReader(ltxData)); err != nil {
		t.Fatal(err)
	}
	if _, err := db10.WriteLTXFile(ctx, 0, 1, 1, bytes.NewReader(ltxData)); err != nil {
		t.Fatal(err)
	}
	if _, err := db1Sub.WriteLTXFile(ctx, 0, 1, 1, bytes.NewReader(ltxData)); err != nil {
		t.Fatal(err)
	}
	if _, err := db1LtxArchive.WriteLTXFile(ctx, 0, 1, 1, bytes.NewReader(ltxData)); err != nil {
		t.Fatal(err)
	}
	if _, err := rootDB.WriteLTXFile(ctx, 0, 1, 1, bytes.NewReader(ltxData)); err != nil {
		t.Fatal(err)
	}
	store.putRaw("db1/notes.txt", []byte("keep"))
	store.putRaw("db1/ltx/notes.txt", []byte("keep"))
	store.putRaw("db1/ltx/0/notes.txt", []byte("keep"))
	store.putRaw("db1/ltx/01/0000000000000001-0000000000000001.ltx", ltxData)
	store.putRaw("db1/ltx/+1/0000000000000001-0000000000000001.ltx", ltxData)
	store.putRaw("other.txt", []byte("keep"))

	if err := db1.DeleteAll(ctx); err != nil {
		t.Fatalf("db1.DeleteAll() error = %v", err)
	}

	for _, deleted := range []string{
		"db1/ltx/0/0000000000000001-0000000000000001.ltx",
		"db1/ltx/1/0000000000000001-0000000000000001.ltx",
	} {
		if store.has(deleted) {
			t.Errorf("expected %q to be deleted", deleted)
		}
	}

	for _, preserved := range []string{
		"db2/ltx/0/0000000000000001-0000000000000001.ltx",
		"db10/ltx/0/0000000000000001-0000000000000001.ltx",
		"db1/sub/ltx/0/0000000000000001-0000000000000001.ltx",
		"db1/ltx/archive/ltx/0/0000000000000001-0000000000000001.ltx",
		"ltx/0/0000000000000001-0000000000000001.ltx",
		"db1/notes.txt",
		"db1/ltx/notes.txt",
		"db1/ltx/0/notes.txt",
		"db1/ltx/01/0000000000000001-0000000000000001.ltx",
		"db1/ltx/+1/0000000000000001-0000000000000001.ltx",
		"other.txt",
	} {
		if !store.has(preserved) {
			t.Errorf("expected %q to be preserved", preserved)
		}
	}
}

func TestReplicaClient_DeleteAll_EmptyPath(t *testing.T) {
	for _, rootPath := range []string{"", "."} {
		t.Run("Path_"+rootPath, func(t *testing.T) {
			store := newMemoryObjectStore()
			ltxData := createTestLTXData(t, 1, 1, time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC))

			rootClient := newMemoryReplicaClient(store, rootPath)
			siblingClient := newMemoryReplicaClient(store, "db2")
			nestedClient := newMemoryReplicaClient(store, "ltx/archive")

			ctx := t.Context()
			if _, err := rootClient.WriteLTXFile(ctx, 0, 1, 1, bytes.NewReader(ltxData)); err != nil {
				t.Fatal(err)
			}
			if _, err := rootClient.WriteLTXFile(ctx, 9, 1, 1, bytes.NewReader(ltxData)); err != nil {
				t.Fatal(err)
			}
			if _, err := siblingClient.WriteLTXFile(ctx, 0, 1, 1, bytes.NewReader(ltxData)); err != nil {
				t.Fatal(err)
			}
			if _, err := nestedClient.WriteLTXFile(ctx, 0, 1, 1, bytes.NewReader(ltxData)); err != nil {
				t.Fatal(err)
			}
			store.putRaw("readme.txt", []byte("keep"))
			store.putRaw("ltx/notes.txt", []byte("keep"))
			store.putRaw("ltx/0/notes.txt", []byte("keep"))

			if err := rootClient.DeleteAll(ctx); err != nil {
				t.Fatalf("DeleteAll() error = %v", err)
			}

			for _, deleted := range []string{
				"ltx/0/0000000000000001-0000000000000001.ltx",
				"ltx/9/0000000000000001-0000000000000001.ltx",
			} {
				if store.has(deleted) {
					t.Errorf("expected %q to be deleted", deleted)
				}
			}

			for _, preserved := range []string{
				"db2/ltx/0/0000000000000001-0000000000000001.ltx",
				"ltx/archive/ltx/0/0000000000000001-0000000000000001.ltx",
				"readme.txt",
				"ltx/notes.txt",
				"ltx/0/notes.txt",
			} {
				if !store.has(preserved) {
					t.Errorf("expected %q to be preserved", preserved)
				}
			}
		})
	}
}

func TestReplicaClient_AbsoluteAndRelativePathsIndependent(t *testing.T) {
	tests := []struct {
		name    string
		absPath string
		relPath string
		absKey  string
		relKey  string
	}{
		{
			name:    "NamedDB",
			absPath: "/db1",
			relPath: "db1",
			absKey:  "/db1/ltx/0/0000000000000001-0000000000000001.ltx",
			relKey:  "db1/ltx/0/0000000000000001-0000000000000001.ltx",
		},
		{
			name:    "RootSlashVsEmpty",
			absPath: "/",
			relPath: "",
			absKey:  "/ltx/0/0000000000000001-0000000000000001.ltx",
			relKey:  "ltx/0/0000000000000001-0000000000000001.ltx",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			store := newMemoryObjectStore()

			absData := createTestLTXData(t, 1, 1, time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
			relData := createTestLTXData(t, 1, 1, time.Date(2025, 2, 2, 0, 0, 0, 0, time.UTC))

			// Seed both absolute and relative keys directly to simulate pre-existing objects.
			store.putRaw(tt.absKey, absData)
			store.putRaw(tt.relKey, relData)

			absClient := newMemoryReplicaClient(store, tt.absPath)
			relClient := newMemoryReplicaClient(store, tt.relPath)

			// Verify LTXFiles sees only each client's own key.
			for _, pair := range []struct {
				label  string
				client *ReplicaClient
				want   []byte
			}{
				{"abs", absClient, absData},
				{"rel", relClient, relData},
			} {
				itr, err := pair.client.LTXFiles(ctx, 0, 0, false)
				if err != nil {
					t.Fatalf("%s LTXFiles() error = %v", pair.label, err)
				}
				var count int
				for itr.Next() {
					count++
				}
				if err := itr.Close(); err != nil {
					t.Fatalf("%s LTXFiles().Close() error = %v", pair.label, err)
				}
				if count != 1 {
					t.Fatalf("%s LTXFiles() count = %d, want 1", pair.label, count)
				}

				rc, err := pair.client.OpenLTXFile(ctx, 0, 1, 1, 0, 0)
				if err != nil {
					t.Fatalf("%s OpenLTXFile() error = %v", pair.label, err)
				}
				got, err := io.ReadAll(rc)
				rc.Close()
				if err != nil {
					t.Fatalf("%s read OpenLTXFile: %v", pair.label, err)
				}
				if !bytes.Equal(got, pair.want) {
					t.Fatalf("%s OpenLTXFile() returned wrong object data", pair.label)
				}
			}

			// Deleting via absClient must leave relKey intact.
			if err := absClient.DeleteAll(ctx); err != nil {
				t.Fatalf("absClient.DeleteAll() error = %v", err)
			}
			if store.has(tt.absKey) {
				t.Errorf("expected %q to be deleted", tt.absKey)
			}
			if !store.has(tt.relKey) {
				t.Errorf("expected %q to be preserved", tt.relKey)
			}

			// Deleting via relClient removes relKey.
			if err := relClient.DeleteAll(ctx); err != nil {
				t.Fatalf("relClient.DeleteAll() error = %v", err)
			}
			if store.has(tt.relKey) {
				t.Errorf("expected %q to be deleted", tt.relKey)
			}
		})
	}
}

func TestReplicaClient_DeleteAll_EmptyBucket(t *testing.T) {
	store := newMemoryObjectStore()
	client := newMemoryReplicaClient(store, "db1")

	if err := client.DeleteAll(t.Context()); err != nil {
		t.Fatalf("DeleteAll() on empty bucket error = %v", err)
	}
}

func TestReplicaClient_PathNormalizationRoundTrip(t *testing.T) {
	ts := time.Date(2025, 6, 15, 12, 30, 45, 0, time.UTC)
	ltxData := createTestLTXData(t, 1, 2, ts)

	tests := []struct {
		name    string
		path    string
		wantKey string
	}{
		{
			name:    "Empty",
			path:    "",
			wantKey: "ltx/0/0000000000000001-0000000000000002.ltx",
		},
		{
			name:    "TrailingSlash",
			path:    "db1/",
			wantKey: "db1/ltx/0/0000000000000001-0000000000000002.ltx",
		},
		{
			name:    "LeadingAndTrailingSlashes",
			path:    "/db1///",
			wantKey: "/db1/ltx/0/0000000000000001-0000000000000002.ltx",
		},
		{
			name:    "UncleanNestedSlashes",
			path:    "./team//db1/",
			wantKey: "team/db1/ltx/0/0000000000000001-0000000000000002.ltx",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			store := newMemoryObjectStore()
			client := newMemoryReplicaClient(store, tt.path)
			sibling := newMemoryReplicaClient(store, "sibling")

			if _, err := sibling.WriteLTXFile(ctx, 0, 1, 2, bytes.NewReader(ltxData)); err != nil {
				t.Fatal(err)
			}

			info, err := client.WriteLTXFile(ctx, 0, 1, 2, bytes.NewReader(ltxData))
			if err != nil {
				t.Fatalf("WriteLTXFile() error = %v", err)
			}
			if !store.has(tt.wantKey) {
				t.Fatalf("expected object key %q in store, got keys %v", tt.wantKey, store.keys())
			}
			if !info.CreatedAt.Equal(ts) {
				t.Fatalf("WriteLTXFile CreatedAt = %v, want %v", info.CreatedAt, ts)
			}

			// Verify OpenLTXFile reads back the written object.
			rc, err := client.OpenLTXFile(ctx, 0, 1, 2, 0, 0)
			if err != nil {
				t.Fatalf("OpenLTXFile() error = %v", err)
			}
			gotData, err := io.ReadAll(rc)
			rc.Close()
			if err != nil {
				t.Fatalf("read OpenLTXFile: %v", err)
			}
			if !bytes.Equal(gotData, ltxData) {
				t.Fatalf("OpenLTXFile data mismatch")
			}

			// Verify LTXFiles lists only this client's file and preserves header timestamp.
			itr, err := client.LTXFiles(ctx, 0, 0, false)
			if err != nil {
				t.Fatalf("LTXFiles() error = %v", err)
			}
			var files []*ltx.FileInfo
			for itr.Next() {
				files = append(files, itr.Item())
			}
			if err := itr.Close(); err != nil {
				t.Fatalf("LTXFiles().Close() error = %v", err)
			}
			if len(files) != 1 {
				t.Fatalf("LTXFiles() count = %d, want 1", len(files))
			}
			if files[0].MinTXID != 1 || files[0].MaxTXID != 2 || !files[0].CreatedAt.Equal(ts) {
				t.Fatalf("unexpected FileInfo: %+v", files[0])
			}

			// Verify DeleteAll deletes only this client's objects and leaves sibling intact.
			if err := client.DeleteAll(ctx); err != nil {
				t.Fatalf("DeleteAll() error = %v", err)
			}
			if store.has(tt.wantKey) {
				t.Fatalf("expected %q to be deleted", tt.wantKey)
			}
			if !store.has("sibling/ltx/0/0000000000000001-0000000000000002.ltx") {
				t.Fatalf("expected sibling object to be preserved")
			}

			itr, err = client.LTXFiles(ctx, 0, 0, false)
			if err != nil {
				t.Fatalf("LTXFiles() after DeleteAll error = %v", err)
			}
			if itr.Next() {
				t.Fatalf("expected no LTX files after DeleteAll, got %+v", itr.Item())
			}
			if err := itr.Close(); err != nil {
				t.Fatalf("LTXFiles().Close() error = %v", err)
			}
		})
	}
}

func newMemoryReplicaClient(store *memoryObjectStore, clientPath string) *ReplicaClient {
	c := NewReplicaClient()
	c.BucketName = "test-bucket"
	c.Path = clientPath
	c.objectStore = store
	return c
}

func createTestLTXData(t *testing.T, minTXID, maxTXID ltx.TXID, timestamp time.Time) []byte {
	t.Helper()

	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		t.Fatal(err)
	}
	hdr := ltx.Header{
		Version:   ltx.Version,
		PageSize:  4096,
		Commit:    1,
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Timestamp: timestamp.UnixMilli(),
	}
	if minTXID > 1 {
		hdr.PreApplyChecksum = ltx.ChecksumFlag | 1
	}
	if err := enc.EncodeHeader(hdr); err != nil {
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

type memoryObject struct {
	data    []byte
	headers map[string][]string
	modTime time.Time
}

type memoryObjectStore struct {
	jetstream.ObjectStore
	mu      sync.Mutex
	objects map[string]*memoryObject
}

func newMemoryObjectStore() *memoryObjectStore {
	return &memoryObjectStore{
		objects: make(map[string]*memoryObject),
	}
}

func (s *memoryObjectStore) putRaw(name string, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[name] = &memoryObject{
		data:    append([]byte(nil), data...),
		modTime: time.Now().UTC(),
	}
}

func (s *memoryObjectStore) has(name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.objects[name]
	return ok
}

func (s *memoryObjectStore) keys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, 0, len(s.objects))
	for k := range s.objects {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func (s *memoryObjectStore) Put(_ context.Context, obj jetstream.ObjectMeta, reader io.Reader) (*jetstream.ObjectInfo, error) {
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, err
	}

	headers := make(map[string][]string, len(obj.Headers))
	for k, v := range obj.Headers {
		headers[k] = append([]string(nil), v...)
	}
	now := time.Now().UTC()

	s.mu.Lock()
	s.objects[obj.Name] = &memoryObject{
		data:    data,
		headers: headers,
		modTime: now,
	}
	s.mu.Unlock()

	return &jetstream.ObjectInfo{
		ObjectMeta: jetstream.ObjectMeta{
			Name:    obj.Name,
			Headers: headers,
		},
		Size:    uint64(len(data)),
		ModTime: now,
	}, nil
}

func (s *memoryObjectStore) GetInfo(_ context.Context, name string, _ ...jetstream.GetObjectInfoOpt) (*jetstream.ObjectInfo, error) {
	s.mu.Lock()
	obj, ok := s.objects[name]
	s.mu.Unlock()
	if !ok {
		return nil, jetstream.ErrObjectNotFound
	}
	return &jetstream.ObjectInfo{
		ObjectMeta: jetstream.ObjectMeta{
			Name:    name,
			Headers: obj.headers,
		},
		Size:    uint64(len(obj.data)),
		ModTime: obj.modTime,
	}, nil
}

func (s *memoryObjectStore) Get(_ context.Context, name string, _ ...jetstream.GetObjectOpt) (jetstream.ObjectResult, error) {
	s.mu.Lock()
	obj, ok := s.objects[name]
	s.mu.Unlock()
	if !ok {
		return nil, jetstream.ErrObjectNotFound
	}
	return &memoryObjectResult{
		Reader: bytes.NewReader(obj.data),
		info: &jetstream.ObjectInfo{
			ObjectMeta: jetstream.ObjectMeta{
				Name:    name,
				Headers: obj.headers,
			},
			Size:    uint64(len(obj.data)),
			ModTime: obj.modTime,
		},
	}, nil
}

func (s *memoryObjectStore) Delete(_ context.Context, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.objects[name]; !ok {
		return jetstream.ErrObjectNotFound
	}
	delete(s.objects, name)
	return nil
}

func (s *memoryObjectStore) List(_ context.Context, _ ...jetstream.ListObjectsOpt) ([]*jetstream.ObjectInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.objects) == 0 {
		return nil, jetstream.ErrNoObjectsFound
	}
	infos := make([]*jetstream.ObjectInfo, 0, len(s.objects))
	for name, obj := range s.objects {
		infos = append(infos, &jetstream.ObjectInfo{
			ObjectMeta: jetstream.ObjectMeta{
				Name:    name,
				Headers: obj.headers,
			},
			Size:    uint64(len(obj.data)),
			ModTime: obj.modTime,
		})
	}
	return infos, nil
}

type memoryObjectResult struct {
	*bytes.Reader
	info *jetstream.ObjectInfo
}

func (r *memoryObjectResult) Close() error                         { return nil }
func (r *memoryObjectResult) Info() (*jetstream.ObjectInfo, error) { return r.info, nil }
func (r *memoryObjectResult) Error() error                         { return nil }

func TestReplicaClient_WriteLTXFile_NoOverwrite(t *testing.T) {
	t.Run("RejectsExistingNonSnapshot", func(t *testing.T) {
		store := newMockObjectStore()
		client := NewReplicaClient()
		client.objectStore = store

		first := buildTestLTX(1, 1, []byte("first-payload-content"))
		second := buildTestLTX(1, 1, []byte("second"))

		if _, err := client.WriteLTXFile(t.Context(), 0, 1, 1, bytes.NewReader(first)); err != nil {
			t.Fatalf("first WriteLTXFile failed: %v", err)
		}

		_, err := client.WriteLTXFile(t.Context(), 0, 1, 1, bytes.NewReader(second))
		if !errors.Is(err, os.ErrExist) {
			t.Fatalf("expected os.ErrExist on overwrite, got %v", err)
		}
		if !errors.Is(err, litestream.ErrLTXExists) {
			t.Fatalf("expected litestream.ErrLTXExists on overwrite, got %v", err)
		}
		if store.putCalls != 1 {
			t.Fatalf("putCalls=%d, want 1", store.putCalls)
		}
		if store.getInfoCalls != 2 {
			t.Fatalf("getInfoCalls=%d, want 2", store.getInfoCalls)
		}

		rc, err := client.OpenLTXFile(t.Context(), 0, 1, 1, 0, 0)
		if err != nil {
			t.Fatalf("OpenLTXFile failed: %v", err)
		}
		defer rc.Close()

		got, err := io.ReadAll(rc)
		if err != nil {
			t.Fatalf("ReadAll failed: %v", err)
		}
		if !bytes.Equal(got, first) {
			t.Fatalf("stored bytes changed after rejected overwrite: got %q, want %q", got, first)
		}
	})

	t.Run("PropagatesGetInfoError", func(t *testing.T) {
		store := newMockObjectStore()
		wantErr := errors.New("jetstream unavailable")
		store.getInfoErr = wantErr

		client := NewReplicaClient()
		client.objectStore = store

		data := buildTestLTX(1, 1, []byte("payload"))
		_, err := client.WriteLTXFile(t.Context(), 0, 1, 1, bytes.NewReader(data))
		if !errors.Is(err, wantErr) {
			t.Fatalf("expected %v, got %v", wantErr, err)
		}
		if errors.Is(err, os.ErrExist) {
			t.Fatalf("did not expect os.ErrExist for non-not-found GetInfo error: %v", err)
		}
		if store.putCalls != 0 {
			t.Fatalf("putCalls=%d, want 0", store.putCalls)
		}
	})
}

func TestReplicaClient_WriteLTXFile_AllowsSnapshotOverwrite(t *testing.T) {
	store := newMockObjectStore()
	client := NewReplicaClient()
	client.objectStore = store

	first := buildTestLTX(1, 5, []byte("snapshot-v1-long"))
	second := buildTestLTX(1, 5, []byte("snapshot-v2"))

	if _, err := client.WriteLTXFile(t.Context(), litestream.SnapshotLevel, 1, 5, bytes.NewReader(first)); err != nil {
		t.Fatalf("first snapshot WriteLTXFile failed: %v", err)
	}
	if _, err := client.WriteLTXFile(t.Context(), litestream.SnapshotLevel, 1, 5, bytes.NewReader(second)); err != nil {
		t.Fatalf("second snapshot WriteLTXFile failed: %v", err)
	}
	if store.getInfoCalls != 0 {
		t.Fatalf("getInfoCalls=%d, want 0 for SnapshotLevel", store.getInfoCalls)
	}
	if store.putCalls != 2 {
		t.Fatalf("putCalls=%d, want 2", store.putCalls)
	}

	rc, err := client.OpenLTXFile(t.Context(), litestream.SnapshotLevel, 1, 5, 0, 0)
	if err != nil {
		t.Fatalf("OpenLTXFile failed: %v", err)
	}
	defer rc.Close()

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("ReadAll failed: %v", err)
	}
	if !bytes.Equal(got, second) {
		t.Fatalf("snapshot bytes = %q, want %q", got, second)
	}
}

func buildTestLTX(minTXID, maxTXID ltx.TXID, payload []byte) []byte {
	hdr := ltx.Header{
		Version:   1,
		PageSize:  4096,
		Commit:    1,
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Timestamp: time.Now().UnixMilli(),
	}
	headerBytes, _ := hdr.MarshalBinary()
	return append(headerBytes, payload...)
}

type mockObject struct {
	info *jetstream.ObjectInfo
	data []byte
}

type mockObjectStore struct {
	jetstream.ObjectStore
	mu           sync.Mutex
	objects      map[string]mockObject
	getInfoErr   error
	getInfoCalls int
	putCalls     int
}

func newMockObjectStore() *mockObjectStore {
	return &mockObjectStore{
		objects: make(map[string]mockObject),
	}
}

func (m *mockObjectStore) GetInfo(_ context.Context, name string, _ ...jetstream.GetObjectInfoOpt) (*jetstream.ObjectInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.getInfoCalls++
	if m.getInfoErr != nil {
		return nil, m.getInfoErr
	}
	obj, ok := m.objects[name]
	if !ok {
		return nil, jetstream.ErrObjectNotFound
	}
	cp := *obj.info
	return &cp, nil
}

func (m *mockObjectStore) Put(_ context.Context, obj jetstream.ObjectMeta, reader io.Reader) (*jetstream.ObjectInfo, error) {
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.putCalls++
	info := &jetstream.ObjectInfo{
		ObjectMeta: obj,
		Size:       uint64(len(data)),
		ModTime:    time.Now().UTC(),
	}
	m.objects[obj.Name] = mockObject{info: info, data: data}
	cp := *info
	return &cp, nil
}

func (m *mockObjectStore) Get(_ context.Context, name string, _ ...jetstream.GetObjectOpt) (jetstream.ObjectResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	obj, ok := m.objects[name]
	if !ok {
		return nil, jetstream.ErrObjectNotFound
	}
	cp := *obj.info
	return &mockObjectResult{
		ReadCloser: io.NopCloser(bytes.NewReader(obj.data)),
		info:       &cp,
	}, nil
}

type mockObjectResult struct {
	io.ReadCloser
	info *jetstream.ObjectInfo
}

func (r *mockObjectResult) Info() (*jetstream.ObjectInfo, error) { return r.info, nil }
func (r *mockObjectResult) Error() error                         { return nil }
