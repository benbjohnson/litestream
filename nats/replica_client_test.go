package nats

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/superfly/ltx"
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
	client := NewReplicaClient()

	tests := []struct {
		level   int
		minTXID ltx.TXID
		maxTXID ltx.TXID
		want    string
	}{
		{0, ltx.TXID(0x1000), ltx.TXID(0x2000), "ltx/0/0000000000001000-0000000000002000.ltx"},
		{1, ltx.TXID(0xabcd), ltx.TXID(0xef01), "ltx/1/000000000000abcd-000000000000ef01.ltx"},
		{255, ltx.TXID(0xffffffffffffffff), ltx.TXID(0xffffffffffffffff), "ltx/255/ffffffffffffffff-ffffffffffffffff.ltx"},
	}

	for _, test := range tests {
		if got := client.ltxPath(test.level, test.minTXID, test.maxTXID); got != test.want {
			t.Errorf("ltxPath(%d, %x, %x)=%s, want %s", test.level, test.minTXID, test.maxTXID, got, test.want)
		}
	}
}

func TestReplicaClient_parseLTXPath(t *testing.T) {
	client := NewReplicaClient()

	tests := []struct {
		path    string
		level   int
		minTXID ltx.TXID
		maxTXID ltx.TXID
		wantErr bool
	}{
		{
			path:    "ltx/0/0000000000001000-0000000000002000.ltx",
			level:   0,
			minTXID: ltx.TXID(0x1000),
			maxTXID: ltx.TXID(0x2000),
			wantErr: false,
		},
		{
			path:    "ltx/1/000000000000abcd-000000000000ef01.ltx",
			level:   1,
			minTXID: ltx.TXID(0xabcd),
			maxTXID: ltx.TXID(0xef01),
			wantErr: false,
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
		level, minTXID, maxTXID, err := client.parseLTXPath(test.path)
		if test.wantErr {
			if err == nil {
				t.Errorf("parseLTXPath(%s) expected error, got nil", test.path)
			}
			continue
		}

		if err != nil {
			t.Errorf("parseLTXPath(%s) unexpected error: %v", test.path, err)
			continue
		}

		if level != test.level {
			t.Errorf("parseLTXPath(%s) level=%d, want %d", test.path, level, test.level)
		}
		if minTXID != test.minTXID {
			t.Errorf("parseLTXPath(%s) minTXID=%x, want %x", test.path, minTXID, test.minTXID)
		}
		if maxTXID != test.maxTXID {
			t.Errorf("parseLTXPath(%s) maxTXID=%x, want %x", test.path, maxTXID, test.maxTXID)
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

type mockObjectStore struct {
	jetstream.ObjectStore
	objects []*jetstream.ObjectInfo
	deleted []string
}

func (m *mockObjectStore) List(ctx context.Context, opts ...jetstream.ListObjectsOpt) ([]*jetstream.ObjectInfo, error) {
	return m.objects, nil
}

func (m *mockObjectStore) Delete(ctx context.Context, name string) error {
	m.deleted = append(m.deleted, name)
	return nil
}

func TestReplicaClient_DeleteAll_ScopedToPath(t *testing.T) {
	t.Run("ConfiguredPath", func(t *testing.T) {
		store := &mockObjectStore{
			objects: []*jetstream.ObjectInfo{
				{ObjectMeta: jetstream.ObjectMeta{Name: "db1/ltx/0/0000000000000001-0000000000000001.ltx"}},
				{ObjectMeta: jetstream.ObjectMeta{Name: "db2/ltx/0/0000000000000001-0000000000000001.ltx"}},
				{ObjectMeta: jetstream.ObjectMeta{Name: "db10/ltx/0/0000000000000001-0000000000000001.ltx"}},
				{ObjectMeta: jetstream.ObjectMeta{Name: "unrelated.txt"}},
			},
		}
		client := NewReplicaClient()
		client.Path = "db1/"
		client.objectStore = store

		if err := client.DeleteAll(t.Context()); err != nil {
			t.Fatalf("DeleteAll: %v", err)
		}
		want := []string{"db1/ltx/0/0000000000000001-0000000000000001.ltx"}
		if !slices.Equal(store.deleted, want) {
			t.Fatalf("deleted=%v, want %v", store.deleted, want)
		}
	})

	t.Run("EmptyPath", func(t *testing.T) {
		store := &mockObjectStore{
			objects: []*jetstream.ObjectInfo{
				{ObjectMeta: jetstream.ObjectMeta{Name: "ltx/0/0000000000000001-0000000000000001.ltx"}},
				{ObjectMeta: jetstream.ObjectMeta{Name: "unrelated/keep.txt"}},
			},
		}
		client := NewReplicaClient()
		client.Path = ""
		client.objectStore = store

		if err := client.DeleteAll(t.Context()); err != nil {
			t.Fatalf("DeleteAll: %v", err)
		}
		want := []string{"ltx/0/0000000000000001-0000000000000001.ltx"}
		if !slices.Equal(store.deleted, want) {
			t.Fatalf("deleted=%v, want %v", store.deleted, want)
		}
	})
}

func TestReplicaClient_LTXFiles_PathNormalizationAndSorting(t *testing.T) {
	store := &mockObjectStore{
		objects: []*jetstream.ObjectInfo{
			{ObjectMeta: jetstream.ObjectMeta{Name: "db1/ltx/0/0000000000000001-0000000000000005.ltx"}, Size: 50},
			{ObjectMeta: jetstream.ObjectMeta{Name: "db1/ltx/0/0000000000000001-0000000000000002.ltx"}, Size: 20},
			{ObjectMeta: jetstream.ObjectMeta{Name: "db1/ltx/0/0000000000000003-0000000000000003.ltx/extra"}, Size: 30},
			{ObjectMeta: jetstream.ObjectMeta{Name: "db2/ltx/0/0000000000000004-0000000000000004.ltx"}, Size: 40},
		},
	}
	client := NewReplicaClient()
	client.Path = "db1/"
	client.objectStore = store

	itr, err := client.LTXFiles(t.Context(), 0, 0, false)
	if err != nil {
		t.Fatalf("LTXFiles: %v", err)
	}
	defer itr.Close()

	infos, err := ltx.SliceFileIterator(itr)
	if err != nil {
		t.Fatalf("SliceFileIterator: %v", err)
	}
	if len(infos) != 2 {
		t.Fatalf("len(infos)=%d, want 2: %+v", len(infos), infos)
	}
	if infos[0].MinTXID != 1 || infos[0].MaxTXID != 2 || infos[1].MinTXID != 1 || infos[1].MaxTXID != 5 {
		t.Fatalf("unexpected order: [(%d,%d), (%d,%d)], want [(1,2), (1,5)]",
			infos[0].MinTXID, infos[0].MaxTXID, infos[1].MinTXID, infos[1].MaxTXID)
	}
}

func TestReplicaClient_parseLTXPath_EdgeCases(t *testing.T) {
	t.Run("TrailingSlashPath", func(t *testing.T) {
		c := NewReplicaClient()
		c.Path = "db1/"
		lvl, minTX, maxTX, err := c.parseLTXPath("db1/ltx/0/0000000000000001-0000000000000002.ltx")
		if err != nil {
			t.Fatalf("parseLTXPath unexpected error: %v", err)
		}
		if lvl != 0 || minTX != 1 || maxTX != 2 {
			t.Fatalf("got (%d, %d, %d), want (0, 1, 2)", lvl, minTX, maxTX)
		}
	})

	t.Run("RootSlashPath", func(t *testing.T) {
		c := NewReplicaClient()
		c.Path = "/"
		lvl, minTX, maxTX, err := c.parseLTXPath("/ltx/1/0000000000000003-0000000000000004.ltx")
		if err != nil {
			t.Fatalf("parseLTXPath unexpected error: %v", err)
		}
		if lvl != 1 || minTX != 3 || maxTX != 4 {
			t.Fatalf("got (%d, %d, %d), want (1, 3, 4)", lvl, minTX, maxTX)
		}
	})

	t.Run("RejectsExtraPathSegments", func(t *testing.T) {
		c := NewReplicaClient()
		if _, _, _, err := c.parseLTXPath("ltx/0/0000000000000001-0000000000000001.ltx/extra"); err == nil {
			t.Fatal("expected error for extra path segment")
		}
	})

	t.Run("RejectsMismatchedPrefix", func(t *testing.T) {
		c := NewReplicaClient()
		c.Path = "db1"
		if _, _, _, err := c.parseLTXPath("ltx/0/0000000000000001-0000000000000001.ltx"); err == nil {
			t.Fatal("expected error for path missing configured prefix")
		}
	})
}
