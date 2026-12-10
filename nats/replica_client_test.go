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
