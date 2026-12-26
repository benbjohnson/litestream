//go:build vfs

package litestream

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/superfly/ltx"

	"github.com/psanford/sqlite3vfs"
)

// writeTestReplicaClient is a mock ReplicaClient for testing write functionality.
type writeTestReplicaClient struct {
	vfsTestLogger
	mu       sync.Mutex
	ltxFiles map[int][]*ltx.FileInfo // level -> files
	ltxData  map[string][]byte       // "level/minTXID-maxTXID" -> data
}

func newWriteTestReplicaClient() *writeTestReplicaClient {
	return &writeTestReplicaClient{
		ltxFiles: make(map[int][]*ltx.FileInfo),
		ltxData:  make(map[string][]byte),
	}
}

func (c *writeTestReplicaClient) Type() string { return "test" }

func (c *writeTestReplicaClient) Init(ctx context.Context) error { return nil }

func (c *writeTestReplicaClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	var files []*ltx.FileInfo
	for _, f := range c.ltxFiles[level] {
		if f.MinTXID >= seek {
			files = append(files, f)
		}
	}
	return &writeTestFileIterator{files: files}, nil
}

func (c *writeTestReplicaClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	key := ltxKey(level, minTXID, maxTXID)
	data, ok := c.ltxData[key]
	if !ok {
		return nil, io.EOF
	}

	if offset > 0 || size > 0 {
		end := int64(len(data))
		if size > 0 && offset+size < end {
			end = offset + size
		}
		data = data[offset:end]
	}

	return io.NopCloser(bytes.NewReader(data)), nil
}

func (c *writeTestReplicaClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	key := ltxKey(level, minTXID, maxTXID)
	c.ltxData[key] = data

	info := &ltx.FileInfo{
		Level:     level,
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		CreatedAt: time.Now(),
		Size:      int64(len(data)),
	}
	c.ltxFiles[level] = append(c.ltxFiles[level], info)

	return info, nil
}

func (c *writeTestReplicaClient) DeleteLTXFiles(ctx context.Context, a []*ltx.FileInfo) error {
	return nil
}

func (c *writeTestReplicaClient) DeleteAll(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ltxFiles = make(map[int][]*ltx.FileInfo)
	c.ltxData = make(map[string][]byte)
	return nil
}

func (c *writeTestReplicaClient) SetLogger(*slog.Logger) {}

func ltxKey(level int, minTXID, maxTXID ltx.TXID) string {
	return string(rune(level)) + "/" + minTXID.String() + "-" + maxTXID.String()
}

// writeTestFileIterator implements ltx.FileIterator for testing.
type writeTestFileIterator struct {
	files []*ltx.FileInfo
	index int
}

func (itr *writeTestFileIterator) Next() bool {
	if itr.index >= len(itr.files) {
		return false
	}
	itr.index++
	return true
}

func (itr *writeTestFileIterator) Item() *ltx.FileInfo {
	if itr.index == 0 || itr.index > len(itr.files) {
		return nil
	}
	return itr.files[itr.index-1]
}

func (itr *writeTestFileIterator) Close() error {
	return nil
}

func (itr *writeTestFileIterator) Err() error {
	return nil
}

// createTestLTXFile creates an LTX file with initial data for testing.
func createTestLTXFile(t *testing.T, client *writeTestReplicaClient, txid ltx.TXID, pageSize uint32, commit uint32, pages map[uint32][]byte) {
	t.Helper()

	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		t.Fatal(err)
	}

	if err := enc.EncodeHeader(ltx.Header{
		Version:   ltx.Version,
		Flags:     ltx.HeaderFlagNoChecksum,
		PageSize:  pageSize,
		Commit:    commit,
		MinTXID:   txid,
		MaxTXID:   txid,
		Timestamp: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}

	// Sort page numbers to ensure proper encoding order (page 1 must be first for snapshots)
	pgnos := make([]uint32, 0, len(pages))
	for pgno := range pages {
		pgnos = append(pgnos, pgno)
	}
	slices.Sort(pgnos)

	for _, pgno := range pgnos {
		if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, pages[pgno]); err != nil {
			t.Fatal(err)
		}
	}

	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}

	client.mu.Lock()
	key := ltxKey(0, txid, txid)
	client.ltxData[key] = buf.Bytes()
	client.ltxFiles[0] = append(client.ltxFiles[0], &ltx.FileInfo{
		Level:     0,
		MinTXID:   txid,
		MaxTXID:   txid,
		CreatedAt: time.Now(),
		Size:      int64(buf.Len()),
	})
	client.mu.Unlock()
}

// setupWriteableVFSFile creates a VFSFile with write support enabled and a buffer file.
func setupWriteableVFSFile(t *testing.T, client *writeTestReplicaClient) *VFSFile {
	t.Helper()

	logger := slog.Default()
	f := NewVFSFile(client, "test.db", logger)
	f.writeEnabled = true
	f.dirty = make(map[uint32]int64)
	f.syncInterval = 0

	// Create a temporary buffer file
	tmpFile, err := os.CreateTemp("", "litestream-test-buffer-*")
	if err != nil {
		t.Fatal(err)
	}
	f.bufferFile = tmpFile
	f.bufferPath = tmpFile.Name()
	f.bufferNextOff = 0

	t.Cleanup(func() {
		if f.bufferFile != nil {
			f.bufferFile.Close()
		}
		os.Remove(f.bufferPath)
	})

	return f
}

func TestVFSFile_WriteEnabled(t *testing.T) {
	client := newWriteTestReplicaClient()

	// Create initial LTX file with page 1
	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	copy(initialPage, "initial data")
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	// Create VFSFile directly with write enabled
	tmpDir := t.TempDir()
	bufferPath := tmpDir + "/write-buffer"

	logger := slog.Default()
	f := NewVFSFile(client, "test.db", logger)
	f.writeEnabled = true
	f.dirty = make(map[uint32]int64)
	f.syncInterval = 0
	f.bufferPath = bufferPath

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	if !f.writeEnabled {
		t.Error("expected writeEnabled to be true")
	}

	if f.dirty == nil {
		t.Error("expected dirty map to be initialized")
	}
}

func TestVFSFile_WriteAt(t *testing.T) {
	client := newWriteTestReplicaClient()

	// Create initial LTX file
	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	copy(initialPage, "initial data")
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	// Create VFSFile with write support
	f := setupWriteableVFSFile(t, client)

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Write some data at offset 100 (within page 1)
	writeData := []byte("hello world")
	n, err := f.WriteAt(writeData, 100)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(writeData) {
		t.Errorf("expected %d bytes written, got %d", len(writeData), n)
	}

	// Check dirty page exists
	if len(f.dirty) != 1 {
		t.Errorf("expected 1 dirty page, got %d", len(f.dirty))
	}
	if _, ok := f.dirty[1]; !ok {
		t.Error("expected page 1 to be dirty")
	}

	// Read back the written data
	readBuf := make([]byte, len(writeData))
	n, err = f.ReadAt(readBuf, 100)
	if err != nil {
		t.Fatal(err)
	}
	if string(readBuf) != string(writeData) {
		t.Errorf("expected %q, got %q", writeData, readBuf)
	}
}

// TestVFSFile_WriteAtFailsOnPageFetchError verifies that a page which exists in the replica but
// cannot be read from it is reported to the caller instead of being zero-filled. Zero-filling
// discards the page's contents and the result is written back to the replica, so the write must
// not succeed.
func TestVFSFile_WriteAtFailsOnPageFetchError(t *testing.T) {
	client := newWriteTestReplicaClient()

	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	copy(initialPage, "initial data")
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	f := setupWriteableVFSFile(t, client)

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// The page exists in the replica but can no longer be read from it.
	client.mu.Lock()
	delete(client.ltxData, ltxKey(0, 1, 1))
	client.mu.Unlock()

	if _, err := f.WriteAt([]byte("hello world"), 100); err == nil {
		t.Fatal("WriteAt: expected an error when the page cannot be read from the replica, got nil")
	}

	if len(f.dirty) != 0 {
		t.Errorf("expected no dirty pages after a failed write, got %d", len(f.dirty))
	}
}

func TestVFSFile_SyncToRemote(t *testing.T) {
	client := newWriteTestReplicaClient()

	// Create initial LTX file
	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	// Create VFSFile with write support
	f := setupWriteableVFSFile(t, client)

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Write data
	writeData := []byte("synced data")
	if _, err := f.WriteAt(writeData, 0); err != nil {
		t.Fatal(err)
	}

	// Sync to remote
	if err := f.Sync(0); err != nil {
		t.Fatal(err)
	}

	// Check dirty pages are cleared
	if len(f.dirty) != 0 {
		t.Errorf("expected 0 dirty pages after sync, got %d", len(f.dirty))
	}

	// Check TXID advanced
	if f.expectedTXID != 2 {
		t.Errorf("expected TXID 2, got %d", f.expectedTXID)
	}

	// Check LTX file was written to client
	client.mu.Lock()
	if len(client.ltxFiles[0]) != 2 {
		t.Errorf("expected 2 LTX files, got %d", len(client.ltxFiles[0]))
	}
	client.mu.Unlock()
}

type pausedPollReplicaClient struct {
	*writeTestReplicaClient
	armed   atomic.Bool
	started chan struct{}
	resume  chan struct{}
}

func (c *pausedPollReplicaClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	itr, err := c.writeTestReplicaClient.LTXFiles(ctx, level, seek, useMetadata)
	if err != nil {
		return nil, err
	}
	if level == 1 && c.armed.CompareAndSwap(true, false) {
		close(c.started)
		select {
		case <-c.resume:
		case <-ctx.Done():
			return nil, errors.Join(ctx.Err(), itr.Close())
		}
	}
	return itr, nil
}

func TestVFSFile_PollDoesNotRegressLocalSync(t *testing.T) {
	client := &pausedPollReplicaClient{
		writeTestReplicaClient: newWriteTestReplicaClient(),
		started:                make(chan struct{}),
		resume:                 make(chan struct{}),
	}
	const pageSize = 4096
	pages := make(map[uint32][]byte)
	for pgno := uint32(1); pgno <= 4; pgno++ {
		pages[pgno] = bytes.Repeat([]byte{byte(pgno)}, pageSize)
	}
	createTestLTXFile(t, client.writeTestReplicaClient, 1, pageSize, 4, pages)

	f := setupWriteableVFSFile(t, client.writeTestReplicaClient)
	f.client = client
	f.PollInterval = time.Hour
	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client.armed.Store(true)
	pollDone := make(chan struct{})
	var pollErr error
	go func() {
		pollErr = f.pollReplicaClient(ctx)
		close(pollDone)
	}()
	defer func() {
		cancel()
		<-pollDone
	}()
	select {
	case <-client.started:
	case <-ctx.Done():
		t.Fatal("poll did not reach the L1 listing")
	}

	if _, err := f.WriteAt(bytes.Repeat([]byte{'x'}, pageSize), 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(0); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(bytes.Repeat([]byte{'y'}, pageSize), 4*pageSize); err != nil {
		t.Fatal(err)
	}
	close(client.resume)
	<-pollDone
	if pollErr != nil {
		t.Fatal(pollErr)
	}
	if got := f.Pos().TXID; got != 2 {
		t.Errorf("poll regressed local sync TXID: got %s, want 2", got)
	}

	if err := f.pollReplicaClient(ctx); err != nil {
		t.Fatal(err)
	}
	f.cache.Purge()
	buf := make([]byte, pageSize)
	if _, err := f.ReadAt(buf, 2*pageSize); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf, pages[3]) {
		t.Error("poll discarded an unchanged page after local growth")
	}
	if size, err := f.FileSize(); err != nil {
		t.Fatal(err)
	} else if size != 5*pageSize {
		t.Errorf("poll changed local size: got %d, want %d", size, 5*pageSize)
	}
	if err := f.Truncate(5 * pageSize); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(0); err != nil {
		t.Fatal(err)
	}
}

func TestVFSFile_WriteModeCompactionPollKeepsNewerPage(t *testing.T) {
	client := newWriteTestReplicaClient()
	pageSize := uint32(4096)
	page := bytes.Repeat([]byte{'a'}, int(pageSize))
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: page})

	f := setupWriteableVFSFile(t, client)
	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	compactor := NewCompactor(client, slog.Default())
	if _, err := compactor.Compact(context.Background(), 1); err != nil {
		t.Fatalf("compact L0 to L1: %v", err)
	}

	newer := bytes.Repeat([]byte{'b'}, int(pageSize))
	if _, err := f.WriteAt(newer, 0); err != nil {
		t.Fatalf("write newer page: %v", err)
	}
	if err := f.Sync(0); err != nil {
		t.Fatalf("sync newer page: %v", err)
	}
	f.mu.Lock()
	elem := f.index[1]
	f.mu.Unlock()
	if elem.Level != 0 || elem.MaxTXID != 2 {
		t.Fatalf("synced page index = %+v, want level 0 at TXID 2", elem)
	}
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll compacted L1: %v", err)
	}
	f.mu.Lock()
	elem = f.index[1]
	f.mu.Unlock()
	if elem.Level != 0 || elem.MaxTXID != 2 {
		t.Fatalf("polled page index = %+v, want level 0 at TXID 2", elem)
	}
	f.cache.Purge()

	buf := make([]byte, pageSize)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatalf("read page: %v", err)
	}
	if buf[0] != 'b' {
		t.Fatalf("L1 poll regressed writer page to %q, want 'b'", buf[0])
	}
}

// A poll must compare a new L1 file's commit with the replica's commit, not
// with f.commit, which counts pages the writer hasn't synced yet. Otherwise an
// L1 file that holds only page 1 looks like a shrink, the poll replaces the
// page index with that file's pages, and pages 2 and 3 read as zeros.
func TestVFSFile_PollUnsyncedGrowthIsNotAShrink(t *testing.T) {
	ctx := context.Background()
	client := newWriteTestReplicaClient()
	pageSize := uint32(4096)
	pages := make(map[uint32][]byte)
	for pgno := uint32(1); pgno <= 3; pgno++ {
		pages[pgno] = bytes.Repeat([]byte{byte(pgno)}, int(pageSize))
	}
	createTestLTXFile(t, client, 1, pageSize, 3, pages)

	compactor := NewCompactor(client, slog.Default())
	if _, err := compactor.Compact(ctx, 1); err != nil {
		t.Fatalf("compact L0 to L1: %v", err)
	}

	f := setupWriteableVFSFile(t, client)
	f.PollInterval = time.Hour
	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Rewrite page 1 and sync, then compact. L1 file 2 holds only page 1,
	// with commit 3.
	if _, err := f.WriteAt(bytes.Repeat([]byte{'x'}, int(pageSize)), 0); err != nil {
		t.Fatalf("write page 1: %v", err)
	}
	if err := f.Sync(0); err != nil {
		t.Fatalf("sync page 1: %v", err)
	}
	if _, err := compactor.Compact(ctx, 1); err != nil {
		t.Fatalf("compact L0 to L1: %v", err)
	}

	// Grow the database to 4 pages without syncing, then poll.
	if _, err := f.WriteAt(bytes.Repeat([]byte{'y'}, int(pageSize)), 3*int64(pageSize)); err != nil {
		t.Fatalf("write page 4: %v", err)
	}
	if err := f.pollReplicaClient(ctx); err != nil {
		t.Fatalf("poll compacted L1: %v", err)
	}
	f.cache.Purge()

	buf := make([]byte, pageSize)
	if _, err := f.ReadAt(buf, int64(pageSize)); err != nil {
		t.Fatalf("read page 2: %v", err)
	}
	if !bytes.Equal(buf, pages[2]) {
		t.Errorf("page 2 after poll: got %q..., want %q...", buf[:4], pages[2][:4])
	}
	if err := f.Sync(0); err != nil {
		t.Errorf("sync page 4 after poll: %v", err)
	}
}

func TestVFSFile_PollOlderL1PreservesUnsyncedTruncate(t *testing.T) {
	ctx := t.Context()
	client := newWriteTestReplicaClient()
	const pageSize = 4096
	page := bytes.Repeat([]byte{'a'}, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: page})

	f := setupWriteableVFSFile(t, client)
	f.PollInterval = time.Hour
	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	compactor := NewCompactor(client, slog.Default())
	if _, err := compactor.Compact(ctx, 1); err != nil {
		t.Fatalf("compact TXID 1: %v", err)
	}
	if _, err := f.WriteAt(page, pageSize); err != nil {
		t.Fatalf("write page 2: %v", err)
	}
	if err := f.Sync(0); err != nil {
		t.Fatalf("sync page 2: %v", err)
	}

	if _, err := f.WriteAt(bytes.Repeat([]byte{'b'}, pageSize), 0); err != nil {
		t.Fatalf("rewrite page 1: %v", err)
	}
	if err := f.Truncate(pageSize); err != nil {
		t.Fatal(err)
	}
	if err := f.pollReplicaClient(ctx); err != nil {
		t.Fatalf("poll compacted TXID 1: %v", err)
	}
	if err := f.Sync(0); err != nil {
		t.Fatalf("sync truncate: %v", err)
	}
	hdr, err := FetchLTXHeader(ctx, client, &ltx.FileInfo{Level: 0, MinTXID: 3, MaxTXID: 3})
	if err != nil {
		t.Fatal(err)
	}
	if hdr.Commit != 1 {
		t.Fatalf("synced truncate has %d pages, want 1", hdr.Commit)
	}
}

func TestVFSFile_ConflictDetection(t *testing.T) {
	client := newWriteTestReplicaClient()

	// Create initial LTX file
	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	// Create VFSFile with write support
	f := setupWriteableVFSFile(t, client)

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Write data
	if _, err := f.WriteAt([]byte("data"), 0); err != nil {
		t.Fatal(err)
	}

	// Simulate remote advancement (another writer)
	createTestLTXFile(t, client, 2, pageSize, 1, map[uint32][]byte{1: initialPage})

	// Try to sync - should fail with conflict
	err := f.Sync(0)
	if err == nil {
		t.Fatal("expected conflict error")
	}
	if err.Error() != "remote has newer transactions than expected: expected TXID 1 but remote has 2" {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestVFSFile_TransactionTracking(t *testing.T) {
	client := newWriteTestReplicaClient()

	// Create initial LTX file
	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	// Create VFSFile with write support
	f := setupWriteableVFSFile(t, client)

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Acquire RESERVED lock (start transaction)
	if err := f.Lock(2); err != nil { // sqlite3vfs.LockReserved = 2
		t.Fatal(err)
	}

	if !f.inTransaction {
		t.Error("expected inTransaction to be true after RESERVED lock")
	}

	// Write data
	if _, err := f.WriteAt([]byte("tx data"), 0); err != nil {
		t.Fatal(err)
	}

	// Sync should be skipped during transaction
	if err := f.Sync(0); err != nil {
		t.Fatal(err)
	}
	if len(f.dirty) == 0 {
		t.Error("expected dirty pages to remain during transaction")
	}

	// Release lock (end transaction)
	if err := f.Unlock(1); err != nil { // sqlite3vfs.LockShared = 1
		t.Fatal(err)
	}

	if f.inTransaction {
		t.Error("expected inTransaction to be false after unlock")
	}

	// Now sync should work
	if err := f.Sync(0); err != nil {
		t.Fatal(err)
	}
	if len(f.dirty) != 0 {
		t.Error("expected dirty pages to be cleared after sync")
	}
}

func TestVFSFile_Truncate(t *testing.T) {
	client := newWriteTestReplicaClient()

	// Create initial LTX files with 2 pages
	pageSize := uint32(4096)
	page1 := make([]byte, pageSize)
	page2 := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 2, map[uint32][]byte{1: page1, 2: page2})

	// Create VFSFile with write support
	f := setupWriteableVFSFile(t, client)

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Write to page 2
	if _, err := f.WriteAt([]byte("page2 data"), int64(pageSize)); err != nil {
		t.Fatal(err)
	}

	// Truncate to 1 page
	if err := f.Truncate(int64(pageSize)); err != nil {
		t.Fatal(err)
	}

	// Page 2 should no longer be dirty
	if _, ok := f.dirty[2]; ok {
		t.Error("expected page 2 to be removed from dirty pages")
	}

	// Commit should be 1
	if f.commit != 1 {
		t.Errorf("expected commit 1, got %d", f.commit)
	}
}

func TestVFSFile_WriteBuffer(t *testing.T) {
	client := newWriteTestReplicaClient()

	// Create initial LTX file
	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	copy(initialPage, "initial data")
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	// Create temp directory for buffer
	tmpDir := t.TempDir()
	bufferPath := tmpDir + "/.litestream-write-buffer"

	// Create VFSFile with write buffer
	logger := slog.Default()
	f := NewVFSFile(client, "test.db", logger)
	f.writeEnabled = true
	f.dirty = make(map[uint32]int64)
	f.syncInterval = 0
	f.bufferPath = bufferPath

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}

	// Write some data
	writeData := []byte("buffered data")
	if _, err := f.WriteAt(writeData, 0); err != nil {
		t.Fatal(err)
	}

	// Check buffer file exists and has content
	stat, err := os.Stat(bufferPath)
	if err != nil {
		t.Fatalf("buffer file should exist: %v", err)
	}
	if stat.Size() == 0 {
		t.Error("buffer file should not be empty")
	}

	// Don't call f.Close() - simulate a crash by just abandoning the file handle
	// Close just the buffer file directly to release the handle
	if f.bufferFile != nil {
		f.bufferFile.Close()
	}
	f.cancel() // Stop any goroutines

	// Verify buffer file still has content (simulating crash before sync)
	stat, err = os.Stat(bufferPath)
	if err != nil {
		t.Fatalf("buffer file should still exist after crash: %v", err)
	}
	if stat.Size() == 0 {
		t.Error("buffer file should still have content after crash")
	}
}

func TestVFSFile_WriteBufferDiscardedOnOpen(t *testing.T) {
	// Test that unsync'd buffer contents are discarded on open (no recovery)
	client := newWriteTestReplicaClient()

	// Create initial LTX file
	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	copy(initialPage, "initial data")
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	// Create temp directory for buffer
	tmpDir := t.TempDir()
	bufferPath := tmpDir + "/.litestream-write-buffer"

	// First: create a VFSFile and write some data
	logger := slog.Default()
	f1 := NewVFSFile(client, "test.db", logger)
	f1.writeEnabled = true
	f1.dirty = make(map[uint32]int64)
	f1.syncInterval = 0
	f1.bufferPath = bufferPath

	if err := f1.Open(); err != nil {
		t.Fatal(err)
	}

	// Write data (will be written to buffer)
	writeData := make([]byte, pageSize)
	copy(writeData, "unsync'd data that should be lost")
	if _, err := f1.WriteAt(writeData, 0); err != nil {
		t.Fatal(err)
	}

	// Simulate crash by abandoning the file handle without syncing
	if f1.bufferFile != nil {
		f1.bufferFile.Close()
	}
	f1.cancel()

	// Second: create a new VFSFile - buffer should be discarded
	f2 := NewVFSFile(client, "test.db", logger)
	f2.writeEnabled = true
	f2.dirty = make(map[uint32]int64)
	f2.syncInterval = 0
	f2.bufferPath = bufferPath

	if err := f2.Open(); err != nil {
		t.Fatal(err)
	}
	defer f2.Close()

	// Dirty pages should NOT be recovered - buffer is discarded on open
	if len(f2.dirty) != 0 {
		t.Errorf("expected 0 dirty pages (buffer should be discarded), got %d", len(f2.dirty))
	}

	// Reading should return original data from replica, not unsync'd data
	readBuf := make([]byte, pageSize)
	if _, err := f2.ReadAt(readBuf, 0); err != nil {
		t.Fatal(err)
	}
	if string(readBuf[:12]) != "initial data" {
		t.Errorf("expected 'initial data' (from replica), got %q", string(readBuf[:12]))
	}
}

func TestVFSFile_WriteBufferClearAfterSync(t *testing.T) {
	client := newWriteTestReplicaClient()

	// Create initial LTX file
	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	// Create temp directory for buffer
	tmpDir := t.TempDir()
	bufferPath := tmpDir + "/.litestream-write-buffer"

	// Create VFSFile with write buffer
	logger := slog.Default()
	f := NewVFSFile(client, "test.db", logger)
	f.writeEnabled = true
	f.dirty = make(map[uint32]int64)
	f.syncInterval = 0
	f.bufferPath = bufferPath

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Write data
	if _, err := f.WriteAt([]byte("sync test"), 0); err != nil {
		t.Fatal(err)
	}

	// Check buffer has content before sync
	stat, _ := os.Stat(bufferPath)
	if stat.Size() == 0 {
		t.Error("buffer should have content before sync")
	}

	// Sync to remote
	if err := f.Sync(0); err != nil {
		t.Fatal(err)
	}

	// Check buffer is cleared after sync
	stat, _ = os.Stat(bufferPath)
	if stat.Size() != 0 {
		t.Errorf("buffer should be empty after sync, got size %d", stat.Size())
	}
}

func TestVFSFile_OpenFailsWithInvalidBufferPath(t *testing.T) {
	client := newWriteTestReplicaClient()

	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	logger := slog.Default()
	f := NewVFSFile(client, "test.db", logger)
	f.writeEnabled = true
	f.dirty = make(map[uint32]int64)
	f.syncInterval = 0
	f.bufferPath = "/nonexistent/path/that/cannot/be/created/buffer"

	err := f.Open()
	if err == nil {
		f.Close()
		t.Fatal("expected Open to fail with invalid buffer path")
	}
}

func TestVFSFile_BufferFileAlwaysCreatedWhenWriteEnabled(t *testing.T) {
	client := newWriteTestReplicaClient()

	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	tmpDir := t.TempDir()
	bufferPath := tmpDir + "/write-buffer"

	logger := slog.Default()
	f := NewVFSFile(client, "test.db", logger)
	f.writeEnabled = true
	f.dirty = make(map[uint32]int64)
	f.syncInterval = 0
	f.bufferPath = bufferPath

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	if f.bufferFile == nil {
		t.Fatal("bufferFile should never be nil when writeEnabled is true")
	}
}

func TestVFSFile_OpenNewDatabase(t *testing.T) {
	// Test opening a VFSFile with write mode enabled when no LTX files exist (new database)
	client := newWriteTestReplicaClient()
	// Note: No LTX files created - simulating a brand new database

	// Create temp directory for buffer
	tmpDir := t.TempDir()
	bufferPath := tmpDir + "/.litestream-write-buffer"

	// Create VFSFile with write support - no existing data
	logger := slog.Default()
	f := NewVFSFile(client, "new.db", logger)
	f.writeEnabled = true
	f.dirty = make(map[uint32]int64)
	f.syncInterval = 0
	f.bufferPath = bufferPath

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Verify it opened successfully as a new database
	if f.pageSize != DefaultPageSize {
		t.Errorf("expected page size %d, got %d", DefaultPageSize, f.pageSize)
	}

	if f.pos.TXID != 0 {
		t.Errorf("expected TXID 0 for new database, got %d", f.pos.TXID)
	}

	if f.expectedTXID != 0 {
		t.Errorf("expected expectedTXID 0, got %d", f.expectedTXID)
	}

	if f.pendingTXID != 1 {
		t.Errorf("expected pendingTXID 1, got %d", f.pendingTXID)
	}

	if f.commit != 0 {
		t.Errorf("expected commit 0 for new database, got %d", f.commit)
	}
}

func TestVFSFile_NewDatabase_ReadReturnsZeros(t *testing.T) {
	// Test that reading from a new database returns zeros
	client := newWriteTestReplicaClient()

	tmpDir := t.TempDir()
	bufferPath := tmpDir + "/.litestream-write-buffer"

	logger := slog.Default()
	f := NewVFSFile(client, "new.db", logger)
	f.writeEnabled = true
	f.dirty = make(map[uint32]int64)
	f.syncInterval = 0
	f.bufferPath = bufferPath

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Read page 1 - should return zeros for new database
	readBuf := make([]byte, 100)
	n, err := f.ReadAt(readBuf, 0)
	if err != nil {
		t.Fatalf("expected no error reading from new database, got: %v", err)
	}
	if n != len(readBuf) {
		t.Errorf("expected %d bytes, got %d", len(readBuf), n)
	}

	// Verify all zeros
	for i, b := range readBuf {
		if b != 0 {
			t.Errorf("expected zero at position %d, got %d", i, b)
			break
		}
	}
}

func TestVFSFile_NewDatabase_WriteAndSync(t *testing.T) {
	// Test writing to a new database and syncing to remote
	client := newWriteTestReplicaClient()

	tmpDir := t.TempDir()
	bufferPath := tmpDir + "/.litestream-write-buffer"

	logger := slog.Default()
	f := NewVFSFile(client, "new.db", logger)
	f.writeEnabled = true
	f.dirty = make(map[uint32]int64)
	f.syncInterval = 0
	f.bufferPath = bufferPath

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Write data to page 1
	writeData := []byte("new database content")
	n, err := f.WriteAt(writeData, 0)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(writeData) {
		t.Errorf("expected %d bytes written, got %d", len(writeData), n)
	}

	// Verify dirty page exists
	if len(f.dirty) != 1 {
		t.Errorf("expected 1 dirty page, got %d", len(f.dirty))
	}

	// Sync to remote
	if err := f.Sync(0); err != nil {
		t.Fatal(err)
	}

	// Verify TXID advanced
	if f.expectedTXID != 1 {
		t.Errorf("expected expectedTXID 1 after sync, got %d", f.expectedTXID)
	}
	if f.pendingTXID != 2 {
		t.Errorf("expected pendingTXID 2 after sync, got %d", f.pendingTXID)
	}

	// Verify LTX file was written
	client.mu.Lock()
	if len(client.ltxFiles[0]) != 1 {
		t.Errorf("expected 1 LTX file after sync, got %d", len(client.ltxFiles[0]))
	}
	if len(client.ltxFiles[0]) > 0 {
		info := client.ltxFiles[0][0]
		if info.MinTXID != 1 || info.MaxTXID != 1 {
			t.Errorf("expected TXID 1, got min=%d max=%d", info.MinTXID, info.MaxTXID)
		}
	}
	client.mu.Unlock()
}

func TestVFSFile_NewDatabase_FileSize(t *testing.T) {
	// Test that FileSize returns 0 for a new empty database
	client := newWriteTestReplicaClient()

	tmpDir := t.TempDir()
	bufferPath := tmpDir + "/.litestream-write-buffer"

	logger := slog.Default()
	f := NewVFSFile(client, "new.db", logger)
	f.writeEnabled = true
	f.dirty = make(map[uint32]int64)
	f.syncInterval = 0
	f.bufferPath = bufferPath

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// FileSize should be 0 for empty database
	size, err := f.FileSize()
	if err != nil {
		t.Fatal(err)
	}
	if size != 0 {
		t.Errorf("expected size 0 for new database, got %d", size)
	}

	// Write a page
	data := make([]byte, DefaultPageSize)
	if _, err := f.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}

	// FileSize should now reflect the dirty page
	size, err = f.FileSize()
	if err != nil {
		t.Fatal(err)
	}
	if size != int64(DefaultPageSize) {
		t.Errorf("expected size %d after write, got %d", DefaultPageSize, size)
	}
}

func TestSetWriteEnabled_ReadValue(t *testing.T) {
	client := newWriteTestReplicaClient()

	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	// Test with write disabled
	logger := slog.Default()
	f := NewVFSFile(client, "test.db", logger)
	f.writeEnabled = false

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Read via FileControl (simulates PRAGMA litestream_write_enabled)
	result, err := f.FileControl(14, "litestream_write_enabled", nil)
	if err != nil {
		t.Fatal(err)
	}
	if result == nil || *result != "0" {
		t.Errorf("expected '0' for disabled write support, got %v", result)
	}
}

func TestSetWriteEnabled_ReadValueEnabled(t *testing.T) {
	client := newWriteTestReplicaClient()

	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	// Test with write enabled
	f := setupWriteableVFSFile(t, client)

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Read via FileControl
	result, err := f.FileControl(14, "litestream_write_enabled", nil)
	if err != nil {
		t.Fatal(err)
	}
	if result == nil || *result != "1" {
		t.Errorf("expected '1' for enabled write support, got %v", result)
	}
}

func TestSetWriteEnabled_DisableSyncsDirtyPages(t *testing.T) {
	client := newWriteTestReplicaClient()

	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	f := setupWriteableVFSFile(t, client)

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Write data to create dirty pages
	writeData := []byte("dirty data")
	if _, err := f.WriteAt(writeData, 0); err != nil {
		t.Fatal(err)
	}

	if len(f.dirty) == 0 {
		t.Fatal("expected dirty pages")
	}

	// Disable writes via SetWriteEnabled
	if err := f.SetWriteEnabled(false); err != nil {
		t.Fatal(err)
	}

	// Dirty pages should be synced
	if len(f.dirty) != 0 {
		t.Errorf("expected 0 dirty pages after disable, got %d", len(f.dirty))
	}

	// Write support should be disabled
	if f.writeEnabled {
		t.Error("expected writeEnabled to be false")
	}

	// LTX file should have been written
	client.mu.Lock()
	if len(client.ltxFiles[0]) != 2 {
		t.Errorf("expected 2 LTX files (initial + synced), got %d", len(client.ltxFiles[0]))
	}
	client.mu.Unlock()
}

func TestSetWriteEnabled_DisableWaitsForTransaction(t *testing.T) {
	client := newWriteTestReplicaClient()

	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	f := setupWriteableVFSFile(t, client)

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Start a transaction (acquire RESERVED lock)
	if err := f.Lock(2); err != nil {
		t.Fatal(err)
	}

	// Write some data
	if _, err := f.WriteAt([]byte("tx data"), 0); err != nil {
		t.Fatal(err)
	}

	// Start disable in a goroutine (it should wait for transaction)
	done := make(chan error, 1)
	go func() {
		done <- f.SetWriteEnabled(false)
	}()

	// Wait for SetWriteEnabled to set the disabling flag
	deadline := time.Now().Add(2 * time.Second)
	for {
		f.mu.Lock()
		disabling := f.disabling
		f.mu.Unlock()
		if disabling {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for disabling flag")
		}
		time.Sleep(1 * time.Millisecond)
	}

	// Write should still be enabled (waiting for transaction)
	f.mu.Lock()
	stillEnabled := f.writeEnabled
	f.mu.Unlock()
	if !stillEnabled {
		t.Error("expected writeEnabled to still be true while in transaction")
	}

	// End transaction (release lock)
	if err := f.Unlock(1); err != nil {
		t.Fatal(err)
	}

	// Wait for disable to complete
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("SetWriteEnabled failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SetWriteEnabled timed out")
	}

	// Write should now be disabled
	f.mu.Lock()
	enabled := f.writeEnabled
	f.mu.Unlock()
	if enabled {
		t.Error("expected writeEnabled to be false after transaction ended")
	}
}

func TestSetWriteEnabled_EnableAfterDisable(t *testing.T) {
	client := newWriteTestReplicaClient()

	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	f := setupWriteableVFSFile(t, client)

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Disable writes
	if err := f.SetWriteEnabled(false); err != nil {
		t.Fatal(err)
	}

	if f.writeEnabled {
		t.Error("expected writeEnabled to be false")
	}

	// Re-enable writes
	if err := f.SetWriteEnabled(true); err != nil {
		t.Fatal(err)
	}

	if !f.writeEnabled {
		t.Error("expected writeEnabled to be true")
	}

	// Verify we can write again
	writeData := []byte("after re-enable")
	if _, err := f.WriteAt(writeData, 0); err != nil {
		t.Fatal(err)
	}

	if len(f.dirty) == 0 {
		t.Error("expected dirty pages after write")
	}
}

func TestSetWriteEnabled_DisableWithTimeout(t *testing.T) {
	client := newWriteTestReplicaClient()

	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	f := setupWriteableVFSFile(t, client)

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Start a transaction (acquire RESERVED lock)
	if err := f.Lock(2); err != nil {
		t.Fatal(err)
	}

	// Write some data
	if _, err := f.WriteAt([]byte("tx data"), 0); err != nil {
		t.Fatal(err)
	}

	// Try to disable with a short timeout - should fail
	err := f.SetWriteEnabledWithTimeout(false, 50*time.Millisecond)
	if err == nil {
		t.Fatal("expected timeout error")
	}
	if !strings.Contains(err.Error(), "timeout waiting for transaction") {
		t.Errorf("unexpected error: %v", err)
	}

	// Write should still be enabled
	if !f.writeEnabled {
		t.Error("expected writeEnabled to still be true after timeout")
	}

	// End transaction
	if err := f.Unlock(1); err != nil {
		t.Fatal(err)
	}

	// Now disable should succeed (with or without timeout)
	if err := f.SetWriteEnabledWithTimeout(false, 1*time.Second); err != nil {
		t.Fatalf("SetWriteEnabledWithTimeout failed: %v", err)
	}

	if f.writeEnabled {
		t.Error("expected writeEnabled to be false")
	}
}

func TestSetWriteEnabled_ColdEnable(t *testing.T) {
	client := newWriteTestReplicaClient()

	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	// Create VFSFile WITHOUT write enabled initially
	logger := slog.Default()
	f := NewVFSFile(client, "test.db", logger)
	f.writeEnabled = false
	// Note: dirty, bufferPath, etc. are NOT set - simulating cold start

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Verify writes are disabled
	if f.writeEnabled {
		t.Error("expected writeEnabled to be false initially")
	}

	// Enable writes via SetWriteEnabled (cold enable)
	if err := f.SetWriteEnabled(true); err != nil {
		t.Fatal(err)
	}

	// Verify writes are now enabled
	if !f.writeEnabled {
		t.Error("expected writeEnabled to be true after cold enable")
	}

	// Verify buffer was initialized
	if f.bufferFile == nil {
		t.Error("expected bufferFile to be initialized")
	}

	// Verify dirty map was initialized
	if f.dirty == nil {
		t.Error("expected dirty map to be initialized")
	}

	// Verify TXID state was initialized
	if f.pendingTXID == 0 {
		t.Error("expected pendingTXID to be initialized")
	}

	// Verify we can write
	writeData := []byte("cold enable test")
	if _, err := f.WriteAt(writeData, 0); err != nil {
		t.Fatal(err)
	}

	if len(f.dirty) == 0 {
		t.Error("expected dirty pages after write")
	}
}

func TestSetWriteEnabled_NoOpWhenAlreadyInState(t *testing.T) {
	client := newWriteTestReplicaClient()

	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	f := setupWriteableVFSFile(t, client)

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Enable when already enabled should be no-op
	if err := f.SetWriteEnabled(true); err != nil {
		t.Fatal(err)
	}

	if !f.writeEnabled {
		t.Error("expected writeEnabled to remain true")
	}

	// Disable
	if err := f.SetWriteEnabled(false); err != nil {
		t.Fatal(err)
	}

	// Disable when already disabled should be no-op
	if err := f.SetWriteEnabled(false); err != nil {
		t.Fatal(err)
	}

	if f.writeEnabled {
		t.Error("expected writeEnabled to remain false")
	}
}

func TestSetWriteEnabled_FileControlWrite(t *testing.T) {
	client := newWriteTestReplicaClient()

	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	f := setupWriteableVFSFile(t, client)

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Disable via FileControl (PRAGMA litestream_write_enabled = 0)
	value := "0"
	_, err := f.FileControl(14, "litestream_write_enabled", &value)
	if err != nil {
		t.Fatal(err)
	}

	if f.writeEnabled {
		t.Error("expected writeEnabled to be false after PRAGMA = 0")
	}

	// Enable via FileControl (PRAGMA litestream_write_enabled = 1)
	value = "1"
	_, err = f.FileControl(14, "litestream_write_enabled", &value)
	if err != nil {
		t.Fatal(err)
	}

	if !f.writeEnabled {
		t.Error("expected writeEnabled to be true after PRAGMA = 1")
	}

	// Test alternate values
	value = "off"
	_, err = f.FileControl(14, "litestream_write_enabled", &value)
	if err != nil {
		t.Fatal(err)
	}
	if f.writeEnabled {
		t.Error("expected writeEnabled to be false after PRAGMA = off")
	}

	value = "on"
	_, err = f.FileControl(14, "litestream_write_enabled", &value)
	if err != nil {
		t.Fatal(err)
	}
	if !f.writeEnabled {
		t.Error("expected writeEnabled to be true after PRAGMA = on")
	}

	value = "false"
	_, err = f.FileControl(14, "litestream_write_enabled", &value)
	if err != nil {
		t.Fatal(err)
	}
	if f.writeEnabled {
		t.Error("expected writeEnabled to be false after PRAGMA = false")
	}

	value = "true"
	_, err = f.FileControl(14, "litestream_write_enabled", &value)
	if err != nil {
		t.Fatal(err)
	}
	if !f.writeEnabled {
		t.Error("expected writeEnabled to be true after PRAGMA = true")
	}
}

func TestSetWriteEnabled_InvalidValue(t *testing.T) {
	client := newWriteTestReplicaClient()

	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	f := setupWriteableVFSFile(t, client)

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Invalid value should return error
	value := "invalid"
	_, err := f.FileControl(14, "litestream_write_enabled", &value)
	if err == nil {
		t.Error("expected error for invalid value")
	}
	if err.Error() != "invalid value for litestream_write_enabled: invalid (use 0 or 1)" {
		t.Errorf("unexpected error message: %v", err)
	}
}

// failingWriteClient wraps writeTestReplicaClient to fail writes after a certain count.
type failingWriteClient struct {
	*writeTestReplicaClient
	failAfter  int
	writeCount int
}

func newFailingWriteClient(failAfter int) *failingWriteClient {
	return &failingWriteClient{
		writeTestReplicaClient: newWriteTestReplicaClient(),
		failAfter:              failAfter,
	}
}

func (c *failingWriteClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	c.mu.Lock()
	c.writeCount++
	count := c.writeCount
	c.mu.Unlock()

	if count > c.failAfter {
		return nil, errors.New("simulated write failure")
	}
	return c.writeTestReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
}

func TestSetWriteEnabled_SyncFailureKeepsWritesEnabled(t *testing.T) {
	// Use a client that fails on the second write attempt (first is from setup/initial sync)
	client := newFailingWriteClient(0) // Fail on first write

	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client.writeTestReplicaClient, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	logger := slog.Default()
	f := NewVFSFile(client, "test.db", logger)
	f.writeEnabled = true
	f.dirty = make(map[uint32]int64)
	f.syncInterval = 0

	// Create a temporary buffer file
	tmpFile, err := os.CreateTemp("", "litestream-test-buffer-*")
	if err != nil {
		t.Fatal(err)
	}
	f.bufferFile = tmpFile
	f.bufferPath = tmpFile.Name()
	f.bufferNextOff = 0

	t.Cleanup(func() {
		if f.bufferFile != nil {
			f.bufferFile.Close()
		}
		os.Remove(f.bufferPath)
	})

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Write data to create dirty pages
	writeData := []byte("dirty data")
	if _, err := f.WriteAt(writeData, 0); err != nil {
		t.Fatal(err)
	}

	if len(f.dirty) == 0 {
		t.Fatal("expected dirty pages")
	}

	// Try to disable writes - should fail because sync fails
	err = f.SetWriteEnabled(false)
	if err == nil {
		t.Fatal("expected error from sync failure")
	}
	if !strings.Contains(err.Error(), "sync before disable") {
		t.Errorf("unexpected error: %v", err)
	}

	// Write support should still be enabled because sync failed
	if !f.writeEnabled {
		t.Error("expected writeEnabled to remain true after sync failure")
	}

	// Dirty pages should still exist
	if len(f.dirty) == 0 {
		t.Error("expected dirty pages to remain after sync failure")
	}
}

func TestSetWriteEnabled_DisablingPreventsNewTransactions(t *testing.T) {
	client := newWriteTestReplicaClient()

	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	f := setupWriteableVFSFile(t, client)

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Start a transaction (acquire RESERVED lock)
	if err := f.Lock(2); err != nil {
		t.Fatal(err)
	}

	// Start disable in a goroutine
	disableDone := make(chan error, 1)
	go func() {
		disableDone <- f.SetWriteEnabledWithTimeout(false, 2*time.Second)
	}()

	// Wait for SetWriteEnabled to set the disabling flag
	deadline := time.Now().Add(2 * time.Second)
	for {
		f.mu.Lock()
		disabling := f.disabling
		f.mu.Unlock()
		if disabling {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for disabling flag")
		}
		time.Sleep(1 * time.Millisecond)
	}

	// End the first transaction
	if err := f.Unlock(1); err != nil {
		t.Fatal(err)
	}

	// Wait for disable to complete
	select {
	case err := <-disableDone:
		if err != nil {
			t.Fatalf("SetWriteEnabled failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("SetWriteEnabled timed out")
	}

	// Verify disabling flag is cleared
	f.mu.Lock()
	disabling := f.disabling
	f.mu.Unlock()

	if disabling {
		t.Error("expected disabling flag to be false after completion")
	}

	// Verify writes are disabled
	f.mu.Lock()
	enabled := f.writeEnabled
	f.mu.Unlock()
	if enabled {
		t.Error("expected writeEnabled to be false")
	}
}

func TestSetWriteEnabled_ConcurrentEnableDisable(t *testing.T) {
	client := newWriteTestReplicaClient()

	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	f := setupWriteableVFSFile(t, client)

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Run multiple concurrent enable/disable operations
	var wg sync.WaitGroup
	errCh := make(chan error, 20)

	for range 10 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			if err := f.SetWriteEnabled(true); err != nil {
				errCh <- err
			}
		}()
		go func() {
			defer wg.Done()
			if err := f.SetWriteEnabled(false); err != nil {
				errCh <- err
			}
		}()
	}

	wg.Wait()
	close(errCh)

	// Check for errors
	for err := range errCh {
		t.Errorf("concurrent operation failed: %v", err)
	}

	// The final state should be valid (either enabled or disabled)
	f.mu.Lock()
	enabled := f.writeEnabled
	disabling := f.disabling
	f.mu.Unlock()

	// disabling should always be false when no operation is in progress
	if disabling {
		t.Error("expected disabling to be false after all operations complete")
	}

	t.Logf("Final writeEnabled state: %v", enabled)
}

func TestLock_BlocksDuringDisable(t *testing.T) {
	client := newWriteTestReplicaClient()

	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	f := setupWriteableVFSFile(t, client)

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Start a transaction (acquire RESERVED lock)
	if err := f.Lock(2); err != nil {
		t.Fatal(err)
	}

	// Write some data so there's something to sync
	if _, err := f.WriteAt([]byte("tx data"), 0); err != nil {
		t.Fatal(err)
	}

	// Start disable in a goroutine - it will wait for the transaction
	disableDone := make(chan error, 1)
	go func() {
		disableDone <- f.SetWriteEnabled(false)
	}()

	// Wait for SetWriteEnabled to set the disabling flag
	deadline := time.Now().Add(2 * time.Second)
	for {
		f.mu.Lock()
		disabling := f.disabling
		f.mu.Unlock()
		if disabling {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for disabling flag")
		}
		time.Sleep(1 * time.Millisecond)
	}

	// End transaction to let disable proceed, then immediately try to
	// acquire RESERVED lock again - it should block until disable completes
	lockErrCh := make(chan error, 1)
	lockDone := make(chan struct{})
	go func() {
		defer close(lockDone)
		if err := f.Unlock(1); err != nil {
			lockErrCh <- fmt.Errorf("unlock: %w", err)
			return
		}
		// Lock() should block while disabling is true, then fail because
		// writeEnabled will be false after disable completes
		lockErrCh <- f.Lock(2)
	}()

	// Wait for disable to complete
	select {
	case err := <-disableDone:
		if err != nil {
			t.Fatalf("SetWriteEnabled failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("SetWriteEnabled timed out")
	}

	select {
	case <-lockDone:
	case <-time.After(3 * time.Second):
		t.Fatal("Lock() timed out")
	}

	// Lock should have returned an error since writes are now disabled
	if err := <-lockErrCh; err == nil {
		t.Error("expected Lock(RESERVED) to fail when writes are disabled")
	}

	// Verify writeEnabled is now false
	f.mu.Lock()
	enabled := f.writeEnabled
	inTx := f.inTransaction
	f.mu.Unlock()
	if enabled {
		t.Error("expected writeEnabled to be false after disable completed")
	}
	if inTx {
		t.Error("expected inTransaction to be false when writeEnabled is false")
	}
}

func TestLock_BlocksDuringDisable_MultipleWaiters(t *testing.T) {
	client := newWriteTestReplicaClient()

	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	f := setupWriteableVFSFile(t, client)

	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Start a transaction (acquire RESERVED lock)
	if err := f.Lock(2); err != nil {
		t.Fatal(err)
	}

	// Write some data
	if _, err := f.WriteAt([]byte("tx data"), 0); err != nil {
		t.Fatal(err)
	}

	// Start disable in a goroutine
	disableDone := make(chan error, 1)
	go func() {
		disableDone <- f.SetWriteEnabled(false)
	}()

	// Wait for SetWriteEnabled to set the disabling flag
	deadline := time.Now().Add(2 * time.Second)
	for {
		f.mu.Lock()
		disabling := f.disabling
		f.mu.Unlock()
		if disabling {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for disabling flag")
		}
		time.Sleep(1 * time.Millisecond)
	}

	// Simulate multiple waiters trying to acquire RESERVED lock.
	// They will block on cond.Wait() while disabling is true, then
	// fail with read-only error once disable completes.
	const numWaiters = 3
	var wg sync.WaitGroup
	errCh := make(chan error, numWaiters)
	started := make(chan struct{}, numWaiters)

	for range numWaiters {
		wg.Go(func() {
			started <- struct{}{}
			errCh <- f.Lock(2)
		})
	}

	// Wait for all goroutines to start, then verify none have completed yet
	// (they should be blocked in cond.Wait() while disabling is true).
	for range numWaiters {
		<-started
	}
	time.Sleep(10 * time.Millisecond)
	if len(errCh) > 0 {
		t.Fatal("expected all Lock() calls to be blocked during disable, but some completed early")
	}

	// End the original transaction - this will trigger the disable to complete
	if err := f.Unlock(1); err != nil {
		t.Fatal(err)
	}

	// Wait for disable to complete
	select {
	case err := <-disableDone:
		if err != nil {
			t.Fatalf("SetWriteEnabled failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("SetWriteEnabled timed out")
	}

	// Wait for all Lock() calls to complete
	wg.Wait()
	close(errCh)

	// All Lock() calls should have returned errors (writes now disabled)
	for err := range errCh {
		if err == nil {
			t.Error("expected Lock(RESERVED) to fail when writes are disabled")
		}
	}

	// Verify writeEnabled is now false
	f.mu.Lock()
	enabled := f.writeEnabled
	f.mu.Unlock()
	if enabled {
		t.Error("expected writeEnabled to be false")
	}
}

func openWriteVFSFile(t *testing.T, vfs *VFS) *VFSFile {
	t.Helper()
	file, _, err := vfs.openMainDB("test.db", nil, sqlite3vfs.OpenMainDB|sqlite3vfs.OpenReadWrite)
	if err != nil {
		t.Fatal(err)
	}
	f := file.(*VFSFile)
	t.Cleanup(func() { f.Close() })
	return f
}

func TestVFS_MultipleConnections_NoFalseConflict(t *testing.T) {
	client := newWriteTestReplicaClient()
	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	v := NewVFS(client, slog.Default())
	v.WriteEnabled = true
	v.WriteSyncInterval = 0

	f1 := openWriteVFSFile(t, v)
	f2 := openWriteVFSFile(t, v)

	// Connection 1: acquire RESERVED, write, sync
	if err := f1.Lock(sqlite3vfs.LockReserved); err != nil {
		t.Fatal(err)
	}
	if _, err := f1.WriteAt([]byte("data1"), 0); err != nil {
		t.Fatal(err)
	}
	if err := f1.Unlock(sqlite3vfs.LockShared); err != nil {
		t.Fatal(err)
	}
	if err := f1.Sync(0); err != nil {
		t.Fatalf("connection 1 sync failed: %v", err)
	}
	if f1.expectedTXID != 2 {
		t.Fatalf("expected f1.expectedTXID=2, got %d", f1.expectedTXID)
	}

	// Connection 2: acquire RESERVED (should refresh TXID), write, sync
	if err := f2.Lock(sqlite3vfs.LockReserved); err != nil {
		t.Fatal(err)
	}
	if f2.expectedTXID != 2 {
		t.Fatalf("expected f2.expectedTXID=2 after RESERVED lock refresh, got %d", f2.expectedTXID)
	}
	if _, err := f2.WriteAt([]byte("data2"), 0); err != nil {
		t.Fatal(err)
	}
	if err := f2.Unlock(sqlite3vfs.LockShared); err != nil {
		t.Fatal(err)
	}
	if err := f2.Sync(0); err != nil {
		t.Fatalf("connection 2 sync failed (false conflict): %v", err)
	}
	if f2.expectedTXID != 3 {
		t.Fatalf("expected f2.expectedTXID=3, got %d", f2.expectedTXID)
	}
}

func TestVFS_MultipleReplicas_IndependentTXIDs(t *testing.T) {
	for _, tt := range []struct {
		name          string
		initialTXID   ltx.TXID
		defaultClient bool
	}{
		{name: "NewReplicas"},
		{name: "ExistingReplica", initialTXID: 2},
		{name: "DefaultClient", defaultClient: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			clients := map[string]*writeTestReplicaClient{
				"first":  newWriteTestReplicaClient(),
				"second": newWriteTestReplicaClient(),
			}
			registerTestReplicaClientFactory(t, "vfs-txid", func(_, host, _ string, _ url.Values, _ *url.Userinfo) (ReplicaClient, error) {
				return &struct{ ReplicaClient }{clients[host]}, nil
			})
			for txid := ltx.TXID(1); txid <= tt.initialTXID; txid++ {
				createTestLTXFile(t, clients["first"], txid, DefaultPageSize, 1, map[uint32][]byte{1: make([]byte, DefaultPageSize)})
			}

			v := NewVFS(clients["first"], slog.Default())
			v.WriteSyncInterval = time.Hour
			v.PollInterval = time.Hour

			open := func(name, replica string, writeEnabled bool) *VFSFile {
				t.Helper()
				params := map[string]string{
					"replica_url":   "vfs-txid://" + replica + "/db",
					"write_enabled": fmt.Sprint(writeEnabled),
				}
				if tt.defaultClient && replica == "first" {
					delete(params, "replica_url")
				}
				file, _, err := v.OpenURI(name, params, sqlite3vfs.OpenMainDB|sqlite3vfs.OpenReadWrite)
				if err != nil {
					t.Fatal(err)
				}
				f := file.(*VFSFile)
				t.Cleanup(func() {
					if err := f.Close(); err != nil {
						t.Error(err)
					}
				})
				return f
			}
			write := func(f *VFSFile, replica string, txid ltx.TXID) {
				t.Helper()
				if err := f.Lock(sqlite3vfs.LockReserved); err != nil {
					t.Fatal(err)
				}
				if _, err := f.WriteAt([]byte(replica), 100); err != nil {
					t.Fatal(err)
				}
				if err := f.Unlock(sqlite3vfs.LockShared); err != nil {
					t.Fatal(err)
				}
				if err := f.Sync(0); err != nil {
					t.Fatal(err)
				}
				client := clients[replica]
				client.mu.Lock()
				defer client.mu.Unlock()
				files := client.ltxFiles[0]
				if len(files) != int(txid) {
					t.Fatalf("%s: expected %d LTX files, got %d", replica, txid, len(files))
				}
				info := files[len(files)-1]
				if info.MinTXID != txid || info.MaxTXID != txid {
					t.Fatalf("%s: expected LTX TXID %d, got %d-%d", replica, txid, info.MinTXID, info.MaxTXID)
				}
			}

			first := open("test.db", "first", true)
			write(first, "first", tt.initialTXID+1)
			second := open("test.db", "second", true)
			write(second, "second", 1)
			write(first, "first", tt.initialTXID+2)
			write(second, "second", 2)
			alias := open("alias.db", "first", true)
			write(first, "first", tt.initialTXID+3)
			write(alias, "first", tt.initialTXID+4)

			for _, replica := range []string{"first", "second"} {
				reader := open("reader.db", replica, false)
				data := make([]byte, len(replica))
				if _, err := reader.ReadAt(data, 100); err != nil {
					t.Fatal(err)
				}
				if string(data) != replica {
					t.Fatalf("%s: unexpected replica data %q", replica, data)
				}
			}
		})
	}
}

func TestVFS_WriteLockBlocksConcurrentWriters(t *testing.T) {
	client := newWriteTestReplicaClient()
	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	v := NewVFS(client, slog.Default())
	v.WriteEnabled = true

	f1 := openWriteVFSFile(t, v)
	f2 := openWriteVFSFile(t, v)

	// f1 acquires RESERVED
	if err := f1.Lock(sqlite3vfs.LockReserved); err != nil {
		t.Fatal(err)
	}

	// f2 attempts RESERVED - should get BusyError
	err := f2.Lock(sqlite3vfs.LockReserved)
	if !errors.Is(err, sqlite3vfs.BusyError) {
		t.Fatalf("expected BusyError, got %v", err)
	}

	// f1 releases
	if err := f1.Unlock(sqlite3vfs.LockShared); err != nil {
		t.Fatal(err)
	}

	// f2 should now succeed
	if err := f2.Lock(sqlite3vfs.LockReserved); err != nil {
		t.Fatalf("expected f2 to acquire RESERVED after f1 released, got %v", err)
	}
	if err := f2.Unlock(sqlite3vfs.LockShared); err != nil {
		t.Fatal(err)
	}
}

func TestVFS_ConcurrentOpenAllSucceed(t *testing.T) {
	client := newWriteTestReplicaClient()
	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	v := NewVFS(client, slog.Default())
	v.WriteEnabled = true

	const n = 10
	var wg sync.WaitGroup
	errs := make([]error, n)
	files := make([]sqlite3vfs.File, n)

	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			f, _, err := v.openMainDB("test.db", nil, sqlite3vfs.OpenMainDB|sqlite3vfs.OpenReadWrite)
			errs[idx] = err
			files[idx] = f
		}(i)
	}
	wg.Wait()

	var opened int
	for i, err := range errs {
		if err != nil {
			t.Errorf("connection %d failed to open: %v", i, err)
		} else {
			opened++
			files[i].(io.Closer).Close()
		}
	}
	if opened != n {
		t.Errorf("expected all %d connections to open, got %d", n, opened)
	}
}

func TestVFS_UniqueBufferPaths(t *testing.T) {
	client := newWriteTestReplicaClient()
	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	v := NewVFS(client, slog.Default())
	v.WriteEnabled = true

	f1 := openWriteVFSFile(t, v)
	f2 := openWriteVFSFile(t, v)

	if f1.bufferPath == f2.bufferPath {
		t.Errorf("buffer paths should be unique: both are %q", f1.bufferPath)
	}
}

func TestVFS_RealConflict_StillDetected(t *testing.T) {
	client := newWriteTestReplicaClient()
	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	v := NewVFS(client, slog.Default())
	v.WriteEnabled = true
	v.WriteSyncInterval = 0

	f1 := openWriteVFSFile(t, v)

	// Write dirty data
	if _, err := f1.WriteAt([]byte("data"), 0); err != nil {
		t.Fatal(err)
	}

	// Simulate external writer advancing remote
	createTestLTXFile(t, client, 2, pageSize, 1, map[uint32][]byte{1: initialPage})

	// Sync should fail with real conflict
	err := f1.Sync(0)
	if err == nil {
		t.Fatal("expected conflict error from external writer")
	}
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict, got: %v", err)
	}
}

func TestVFS_CloseReleasesWriteSlot(t *testing.T) {
	client := newWriteTestReplicaClient()
	pageSize := uint32(4096)
	initialPage := make([]byte, pageSize)
	createTestLTXFile(t, client, 1, pageSize, 1, map[uint32][]byte{1: initialPage})

	v := NewVFS(client, slog.Default())
	v.WriteEnabled = true

	// Open and acquire RESERVED
	file1, _, err := v.openMainDB("test.db", nil, sqlite3vfs.OpenMainDB|sqlite3vfs.OpenReadWrite)
	if err != nil {
		t.Fatal(err)
	}
	f1 := file1.(*VFSFile)
	if err := f1.Lock(sqlite3vfs.LockReserved); err != nil {
		t.Fatal(err)
	}

	// Close f1 (should release write slot)
	f1.Close()

	// New connection should be able to acquire RESERVED
	f2 := openWriteVFSFile(t, v)
	if err := f2.Lock(sqlite3vfs.LockReserved); err != nil {
		t.Fatalf("expected f2 to acquire RESERVED after f1 closed, got %v", err)
	}
	if err := f2.Unlock(sqlite3vfs.LockShared); err != nil {
		t.Fatal(err)
	}
}

func TestVFSFile_Hydration_SyncBeforeDeferredActivation(t *testing.T) {
	const pageSize = 4096
	client := newWriteTestReplicaClient()
	createTestLTXFile(t, client, 1, pageSize, 2, map[uint32][]byte{
		1: bytes.Repeat([]byte{'a'}, pageSize),
		2: bytes.Repeat([]byte{'a'}, pageSize),
	})
	f := setupWriteableVFSFile(t, client)
	f.PollInterval = time.Hour
	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	})
	f.hydrator = NewHydrator(filepath.Join(t.TempDir(), "hydrated.db"), false, pageSize, client, slog.Default())
	if err := f.hydrator.Init(); err != nil {
		t.Fatal(err)
	}
	if err := f.Lock(sqlite3vfs.LockShared); err != nil {
		t.Fatal(err)
	}
	f.wg.Add(1)
	f.runHydration([]*ltx.FileInfo{client.ltxFiles[0][0]})
	if f.hydrator.Complete() {
		t.Fatal("hydration activated during shared read")
	}
	if _, err := f.WriteAt(bytes.Repeat([]byte{'b'}, pageSize), pageSize); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(0); err != nil {
		t.Fatal(err)
	}
	if len(f.dirty) != 0 {
		t.Fatalf("dirty pages after sync = %d, want 0", len(f.dirty))
	}
	if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
		t.Fatal(err)
	}
	if !f.hydrator.Complete() {
		t.Fatal("hydration not activated after unlock")
	}
	page := make([]byte, pageSize)
	if _, err := f.ReadAt(page, pageSize); err != nil {
		t.Fatal(err)
	}
	if page[100] != 'b' {
		t.Fatalf("hydrated read after sync = %q, want 'b'", page[100])
	}
}

func TestVFSFile_WritableFileSizeAfterSyncFlush(t *testing.T) {
	// Reproduces benbjohnson/litestream#1271: after syncToRemoteWithLock flushes
	// dirty pages and clears f.dirty (before any poll runs), SQLite must still
	// observe the full FileSize() and pass PRAGMA integrity_check without
	// reporting "database disk image is malformed".
	for trial := range 10 {
		client := newWriteTestReplicaClient()
		vfs := &snapshotTestVFS{VFS: NewVFS(client, slog.New(slog.NewTextHandler(io.Discard, nil)))}
		vfs.WriteEnabled = true
		vfs.WriteSyncInterval = 25 * time.Millisecond
		vfs.PollInterval = time.Hour // Keep poll from repopulating index between sync and read.
		vfs.WriteBufferPath = filepath.Join(t.TempDir(), fmt.Sprintf("write-buffer-%d", trial))

		vfsName := fmt.Sprintf("litestream-issue-1271-%d-%d", trial, time.Now().UnixNano())
		if err := sqlite3vfs.RegisterVFS(vfsName, vfs); err != nil {
			t.Fatalf("trial %d: register vfs: %v", trial, err)
		}

		db, err := sql.Open("sqlite3", "file:db.sqlite?vfs="+vfsName)
		if err != nil {
			t.Fatalf("trial %d: open db: %v", trial, err)
		}
		db.SetMaxOpenConns(1)

		if _, err := db.Exec(`CREATE TABLE items (id INTEGER PRIMARY KEY, payload TEXT)`); err != nil {
			_ = db.Close()
			t.Fatalf("trial %d: create table: %v", trial, err)
		}

		// Bulk insert enough rows to grow the database well past initial pages (~45+ pages).
		tx, err := db.Begin()
		if err != nil {
			_ = db.Close()
			t.Fatalf("trial %d: begin: %v", trial, err)
		}
		stmt, err := tx.Prepare(`INSERT INTO items (id, payload) VALUES (?, ?)`)
		if err != nil {
			_ = tx.Rollback()
			_ = db.Close()
			t.Fatalf("trial %d: prepare: %v", trial, err)
		}
		payload := strings.Repeat("x", 1800)
		for i := 1; i <= 100; i++ {
			if _, err := stmt.Exec(i, payload); err != nil {
				_ = stmt.Close()
				_ = tx.Rollback()
				_ = db.Close()
				t.Fatalf("trial %d: insert %d: %v", trial, i, err)
			}
		}
		_ = stmt.Close()
		if err := tx.Commit(); err != nil {
			_ = db.Close()
			t.Fatalf("trial %d: commit: %v", trial, err)
		}

		// Record uploaded L0 count before final DELETE so the wait below cannot
		// be satisfied by an earlier CREATE/INSERT upload.
		client.mu.Lock()
		l0BeforeDelete := len(client.ltxFiles[0])
		client.mu.Unlock()

		// Delete a few rows to exercise freelist updates, then wait deterministically
		// for the final upload to land and f.dirty to be cleared.
		if _, err := db.Exec(`DELETE FROM items WHERE id <= 10`); err != nil {
			_ = db.Close()
			t.Fatalf("trial %d: delete: %v", trial, err)
		}
		if vfs.file == nil {
			_ = db.Close()
			t.Fatalf("trial %d: VFSFile was not captured", trial)
		}
		deadline := time.Now().Add(2 * time.Second)
		flushed := false
		for time.Now().Before(deadline) {
			client.mu.Lock()
			l0Count := len(client.ltxFiles[0])
			client.mu.Unlock()
			vfs.file.mu.Lock()
			dirtyN := len(vfs.file.dirty)
			vfs.file.mu.Unlock()
			if l0Count > l0BeforeDelete && dirtyN == 0 {
				flushed = true
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if !flushed {
			_ = db.Close()
			t.Fatalf("trial %d: timed out waiting for final sync flush and dirty clear", trial)
		}

		// Assert FileSize() matches SQLite's page_count * page_size before any poll runs.
		var pageCount, pageSize int64
		if err := db.QueryRow(`PRAGMA page_count`).Scan(&pageCount); err != nil {
			_ = db.Close()
			t.Fatalf("trial %d: pragma page_count: %v", trial, err)
		}
		if err := db.QueryRow(`PRAGMA page_size`).Scan(&pageSize); err != nil {
			_ = db.Close()
			t.Fatalf("trial %d: pragma page_size: %v", trial, err)
		}
		gotSize, err := vfs.file.FileSize()
		if err != nil {
			_ = db.Close()
			t.Fatalf("trial %d: FileSize: %v", trial, err)
		}
		if wantSize := pageCount * pageSize; gotSize != wantSize {
			_ = db.Close()
			t.Fatalf("trial %d: FileSize() = %d, want %d (%d pages * %d)", trial, gotSize, wantSize, pageCount, pageSize)
		}

		var count int
		if err := db.QueryRow(`SELECT count(*) FROM items`).Scan(&count); err != nil {
			_ = db.Close()
			t.Fatalf("trial %d: select count after sync flush: %v", trial, err)
		}
		if count != 90 {
			_ = db.Close()
			t.Fatalf("trial %d: count = %d, want 90", trial, count)
		}

		var integrity string
		if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&integrity); err != nil {
			_ = db.Close()
			t.Fatalf("trial %d: integrity_check: %v", trial, err)
		}
		if integrity != "ok" {
			_ = db.Close()
			t.Fatalf("trial %d: integrity_check = %q, want ok", trial, integrity)
		}

		if err := db.Close(); err != nil {
			t.Fatalf("trial %d: close: %v", trial, err)
		}
	}
}

func TestVFSFile_WritableSyncClearsStalePendingCommit(t *testing.T) {
	const pageSize = 4096

	t.Run("PendingCommitAndPages", func(t *testing.T) {
		client := newWriteTestReplicaClient()
		createTestLTXFile(t, client, 1, pageSize, 2, map[uint32][]byte{
			1: bytes.Repeat([]byte{'a'}, pageSize),
			2: bytes.Repeat([]byte{'a'}, pageSize),
		})

		vfs := NewVFS(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
		vfs.WriteEnabled = true
		vfs.PollInterval = time.Hour
		vfs.WriteSyncInterval = 0
		vfs.WriteBufferPath = filepath.Join(t.TempDir(), "write-buffer")

		f := setupWriteableVFSFile(t, client)
		f.vfs = vfs
		f.replicaURL = "test://replica"
		f.PollInterval = time.Hour
		f.syncInterval = 0
		if err := f.Open(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })

		// Hold SHARED lock while another writer publishes TXID 2 (3 pages) and poll queues it in f.pending*.
		if err := f.Lock(sqlite3vfs.LockShared); err != nil {
			t.Fatal(err)
		}
		createTestLTXFile(t, client, 2, pageSize, 3, map[uint32][]byte{
			2: bytes.Repeat([]byte{'b'}, pageSize),
			3: bytes.Repeat([]byte{'b'}, pageSize),
		})
		vfs.writeMu.Lock()
		vfs.lastSyncedTXID[f.replicaURL] = 2
		vfs.writeMu.Unlock()

		if err := f.pollReplicaClient(t.Context()); err != nil {
			t.Fatal(err)
		}

		// Stale upgrade to RESERVED while remote pending updates exist must return BusyError
		// so the connection releases its pinned SHARED snapshot before writing.
		if err := f.Lock(sqlite3vfs.LockReserved); !errors.Is(err, sqlite3vfs.BusyError) {
			t.Fatalf("stale Lock(RESERVED) = %v, want BusyError", err)
		}
		if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
			t.Fatal(err)
		}

		// Re-acquire locks against the refreshed TXID 2 base, grow DB to 6 pages,
		// end transaction to SHARED, and flush via Sync(0).
		if err := f.Lock(sqlite3vfs.LockShared); err != nil {
			t.Fatal(err)
		}
		if err := f.Lock(sqlite3vfs.LockReserved); err != nil {
			t.Fatal(err)
		}
		if err := f.Lock(sqlite3vfs.LockExclusive); err != nil {
			t.Fatal(err)
		}
		for pgno := uint32(4); pgno <= 6; pgno++ {
			if _, err := f.WriteAt(bytes.Repeat([]byte{'c'}, pageSize), int64(pgno-1)*pageSize); err != nil {
				t.Fatal(err)
			}
		}
		if err := f.Unlock(sqlite3vfs.LockShared); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(0); err != nil {
			t.Fatal(err)
		}

		// Release to NONE: stale pendingCommit (3) must NOT regress f.commit (6).
		if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
			t.Fatal(err)
		}

		size, err := f.FileSize()
		if err != nil {
			t.Fatal(err)
		}
		if want := int64(6 * pageSize); size != want {
			t.Fatalf("FileSize() after unlock = %d, want %d", size, want)
		}

		// Unchanged page from TXID 2 (page 3) and newly synced page from TXID 3 (page 6) must both be readable.
		f.cache.Purge()
		buf := make([]byte, pageSize)
		if _, err := f.ReadAt(buf, 2*pageSize); err != nil {
			t.Fatalf("read page 3: %v", err)
		}
		if buf[0] != 'b' {
			t.Fatalf("page 3 marker = %q, want 'b'", buf[0])
		}
		if _, err := f.ReadAt(buf, 5*pageSize); err != nil {
			t.Fatalf("read page 6: %v", err)
		}
		if buf[0] != 'c' {
			t.Fatalf("page 6 marker = %q, want 'c'", buf[0])
		}
	})

	t.Run("PendingReplace", func(t *testing.T) {
		client := newWriteTestReplicaClient()
		createTestLTXFile(t, client, 1, pageSize, 2, map[uint32][]byte{
			1: bytes.Repeat([]byte{'a'}, pageSize),
			2: bytes.Repeat([]byte{'a'}, pageSize),
		})

		f := setupWriteableVFSFile(t, client)
		f.PollInterval = time.Hour
		if err := f.Open(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })

		if err := f.Lock(sqlite3vfs.LockShared); err != nil {
			t.Fatal(err)
		}

		// Simulate a deferred snapshot replacement queued while SHARED is held.
		f.mu.Lock()
		f.pendingReplace = true
		f.pendingCommit = 2
		f.pending = map[uint32]ltx.PageIndexElem{
			1: f.index[1],
			2: f.index[2],
		}
		f.mu.Unlock()

		// Write new pages 3..5 and sync while still under SHARED.
		for pgno := uint32(3); pgno <= 5; pgno++ {
			if _, err := f.WriteAt(bytes.Repeat([]byte{'d'}, pageSize), int64(pgno-1)*pageSize); err != nil {
				t.Fatal(err)
			}
		}
		if err := f.Sync(0); err != nil {
			t.Fatal(err)
		}
		if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
			t.Fatal(err)
		}

		size, err := f.FileSize()
		if err != nil {
			t.Fatal(err)
		}
		if want := int64(5 * pageSize); size != want {
			t.Fatalf("FileSize() after unlock = %d, want %d", size, want)
		}
		f.cache.Purge()
		buf := make([]byte, pageSize)
		if _, err := f.ReadAt(buf, 4*pageSize); err != nil {
			t.Fatalf("read page 5 after pendingReplace sync: %v", err)
		}
		if buf[0] != 'd' {
			t.Fatalf("page 5 marker = %q, want 'd'", buf[0])
		}
	})
}

func TestHydrator_WritePage_InvalidatesMetaAndTaintsOnFailure(t *testing.T) {
	const pageSize = 4096
	dir := t.TempDir()
	path := filepath.Join(dir, "hydration.db")

	client := newWriteTestReplicaClient()
	createTestLTXFile(t, client, 1, pageSize, 2, map[uint32][]byte{
		1: bytes.Repeat([]byte{'a'}, pageSize),
		2: bytes.Repeat([]byte{'a'}, pageSize),
	})

	h1 := NewHydrator(path, true, pageSize, client, slog.Default())
	if err := h1.Init(); err != nil {
		t.Fatalf("init h1: %v", err)
	}
	if err := h1.Restore(t.Context(), client.ltxFiles[0]); err != nil {
		t.Fatalf("restore h1: %v", err)
	}
	if err := h1.Close(); err != nil {
		t.Fatalf("close h1: %v", err)
	}

	// Reopen persistent hydrator; .meta exists at TXID 1.
	h2 := NewHydrator(path, true, pageSize, client, slog.Default())
	if err := h2.Init(); err != nil {
		t.Fatalf("init h2: %v", err)
	}
	if _, err := os.Stat(h2.metaPath()); err != nil {
		t.Fatalf("expected .meta to exist before WritePage: %v", err)
	}

	// Writing a page must invalidate .meta before mutating the hydration file.
	if err := h2.WritePage(2, bytes.Repeat([]byte{'b'}, pageSize)); err != nil {
		t.Fatalf("WritePage: %v", err)
	}
	if _, err := os.Stat(h2.metaPath()); !os.IsNotExist(err) {
		t.Fatalf(".meta still exists after WritePage: err=%v", err)
	}

	// Force a WritePage failure by closing the underlying file.
	if err := h2.file.Close(); err != nil {
		t.Fatalf("close underlying file: %v", err)
	}
	if err := h2.WritePage(1, bytes.Repeat([]byte{'c'}, pageSize)); err == nil {
		t.Fatal("expected WritePage to fail on closed file")
	}
	if !h2.tainted.Load() {
		t.Fatal("expected hydrator to be tainted after WritePage failure")
	}
	_ = h2.Close()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("tainted persistent hydration file still exists after Close: err=%v", err)
	}
}

func TestVFSFile_WritableSync_HydratorWritePageFailure(t *testing.T) {
	const pageSize = 4096
	dir := t.TempDir()
	hydrationPath := filepath.Join(dir, "hydration.db")

	client := newWriteTestReplicaClient()
	createTestLTXFile(t, client, 1, pageSize, 2, map[uint32][]byte{
		1: bytes.Repeat([]byte{'a'}, pageSize),
		2: bytes.Repeat([]byte{'a'}, pageSize),
	})

	// Seed a persistent hydration file at TXID 1 so .meta exists on disk.
	seed := NewHydrator(hydrationPath, true, pageSize, client, slog.Default())
	if err := seed.Init(); err != nil {
		t.Fatalf("init seed hydrator: %v", err)
	}
	if err := seed.Restore(t.Context(), client.ltxFiles[0]); err != nil {
		t.Fatalf("restore seed hydrator: %v", err)
	}
	if err := seed.Close(); err != nil {
		t.Fatalf("close seed hydrator: %v", err)
	}

	f := setupWriteableVFSFile(t, client)
	f.PollInterval = time.Hour
	if err := f.Open(); err != nil {
		t.Fatal(err)
	}

	h := NewHydrator(hydrationPath, true, pageSize, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatalf("init hydrator: %v", err)
	}
	h.SetComplete()
	f.mu.Lock()
	f.hydrator = h
	f.mu.Unlock()

	// Write two dirty pages.
	if _, err := f.WriteAt(bytes.Repeat([]byte{'b'}, pageSize), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(bytes.Repeat([]byte{'b'}, pageSize), pageSize); err != nil {
		t.Fatal(err)
	}

	// Close the underlying hydration file so WritePage fails during Sync.
	if err := h.file.Close(); err != nil {
		t.Fatalf("close hydration file: %v", err)
	}

	// Sync must surface the hydration apply failure while still clearing f.dirty
	// so the already-committed remote upload is not retried.
	if err := f.Sync(0); err == nil {
		t.Fatal("expected Sync to return error when Hydrator.WritePage fails")
	}

	f.mu.Lock()
	dirtyN := len(f.dirty)
	f.mu.Unlock()
	if dirtyN != 0 {
		t.Fatalf("dirty pages after failed hydration apply = %d, want 0", dirtyN)
	}
	if h.Complete() {
		t.Fatal("expected hydrator to be disabled after WritePage failure")
	}
	if !h.tainted.Load() {
		t.Fatal("expected hydrator to be tainted after WritePage failure")
	}
	if h.Err() == nil {
		t.Fatal("expected hydrator Err() to be recorded after WritePage failure")
	}
	if _, err := os.Stat(h.metaPath()); !os.IsNotExist(err) {
		t.Fatalf(".meta still exists after WritePage failure: err=%v", err)
	}

	// A subsequent Sync must be a no-op and must not retry uploading the committed TXID.
	client.mu.Lock()
	l0CountBefore := len(client.ltxFiles[0])
	client.mu.Unlock()
	if l0CountBefore != 2 {
		t.Fatalf("remote L0 count = %d, want 2", l0CountBefore)
	}
	if err := f.Sync(0); err != nil {
		t.Fatalf("second Sync after cleared dirty state failed: %v", err)
	}
	client.mu.Lock()
	l0CountAfter := len(client.ltxFiles[0])
	client.mu.Unlock()
	if l0CountAfter != l0CountBefore {
		t.Fatalf("remote L0 count after second Sync = %d, want %d (must not retry committed upload)", l0CountAfter, l0CountBefore)
	}

	// Reads must fall back to cache/index and return the synced 'b' page, not stale 'a'.
	buf := make([]byte, pageSize)
	if _, err := f.ReadAt(buf, pageSize); err != nil {
		t.Fatalf("ReadAt fallback after hydration failure: %v", err)
	}
	if buf[100] != 'b' {
		t.Fatalf("ReadAt page 2 = %q, want 'b'", buf[100])
	}

	// Close must remove the tainted hydration file instead of persisting stale .meta.
	_ = f.Close()
	if _, err := os.Stat(hydrationPath); !os.IsNotExist(err) {
		t.Fatalf("tainted hydration file was not removed on Close: err=%v", err)
	}
	if _, err := os.Stat(h.metaPath()); !os.IsNotExist(err) {
		t.Fatalf("tainted hydration .meta was not removed on Close: err=%v", err)
	}
}

func TestVFSFile_WritableTruncate_HydratorFailureDisablesAndTaints(t *testing.T) {
	const pageSize = 4096
	dir := t.TempDir()
	hydrationPath := filepath.Join(dir, "hydration.db")

	client := newWriteTestReplicaClient()
	createTestLTXFile(t, client, 1, pageSize, 3, map[uint32][]byte{
		1: bytes.Repeat([]byte{'a'}, pageSize),
		2: bytes.Repeat([]byte{'a'}, pageSize),
		3: bytes.Repeat([]byte{'a'}, pageSize),
	})

	f := setupWriteableVFSFile(t, client)
	f.PollInterval = time.Hour
	if err := f.Open(); err != nil {
		t.Fatal(err)
	}

	h := NewHydrator(hydrationPath, true, pageSize, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatalf("init hydrator: %v", err)
	}
	if err := h.Restore(t.Context(), client.ltxFiles[0]); err != nil {
		t.Fatalf("restore hydrator: %v", err)
	}
	h.SetComplete()
	f.mu.Lock()
	f.hydrator = h
	f.mu.Unlock()

	if err := h.file.Close(); err != nil {
		t.Fatalf("close hydration file: %v", err)
	}

	if err := f.Truncate(pageSize); err == nil {
		t.Fatal("expected Truncate to return error when Hydrator.Truncate fails")
	}
	if h.Complete() {
		t.Fatal("expected hydrator to be disabled after Truncate failure")
	}
	if !h.tainted.Load() {
		t.Fatal("expected hydrator to be tainted after Truncate failure")
	}
	_ = f.Close()
}

func TestVFSFile_WritableDeferredShrink(t *testing.T) {
	const pageSize = 4096

	for _, hydrated := range []bool{false, true} {
		for _, regrow := range []bool{false, true} {
			name := fmt.Sprintf("hydrated=%t/regrow=%t", hydrated, regrow)
			t.Run(name, func(t *testing.T) {
				client := newWriteTestReplicaClient()
				createTestLTXFile(t, client, 1, pageSize, 4, map[uint32][]byte{
					1: bytes.Repeat([]byte{'a'}, pageSize),
					2: bytes.Repeat([]byte{'a'}, pageSize),
					3: bytes.Repeat([]byte{'a'}, pageSize),
					4: bytes.Repeat([]byte{'a'}, pageSize),
				})

				vfs := NewVFS(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
				vfs.WriteEnabled = true
				vfs.PollInterval = time.Hour
				vfs.WriteSyncInterval = 0
				vfs.HydrationEnabled = hydrated
				vfs.WriteBufferPath = filepath.Join(t.TempDir(), "write-buffer")

				a := openWriteVFSFile(t, vfs)
				b := openWriteVFSFile(t, vfs)
				if hydrated {
					waitForHydration(t, a)
					waitForHydration(t, b)
				}

				// A holds SHARED pinned at TXID 1 (4 pages).
				if err := a.Lock(sqlite3vfs.LockShared); err != nil {
					t.Fatal(err)
				}

				// B shrinks to 2 pages, writes page 1, and syncs TXID 2.
				if err := b.Lock(sqlite3vfs.LockShared); err != nil {
					t.Fatal(err)
				}
				if err := b.Lock(sqlite3vfs.LockReserved); err != nil {
					t.Fatal(err)
				}
				if err := b.Lock(sqlite3vfs.LockExclusive); err != nil {
					t.Fatal(err)
				}
				if err := b.Truncate(2 * pageSize); err != nil {
					t.Fatal(err)
				}
				if _, err := b.WriteAt(bytes.Repeat([]byte{'b'}, pageSize), 0); err != nil {
					t.Fatal(err)
				}
				if err := b.Unlock(sqlite3vfs.LockShared); err != nil {
					t.Fatal(err)
				}
				if err := b.Sync(0); err != nil {
					t.Fatal(err)
				}
				if err := b.Unlock(sqlite3vfs.LockNone); err != nil {
					t.Fatal(err)
				}

				// A polls while holding SHARED; TXID 2 shrink is deferred.
				if err := a.pollReplicaClient(t.Context()); err != nil {
					t.Fatal(err)
				}

				// Stale upgrade on A must be rejected with BusyError so A cannot
				// encode against the pre-shrink 4-page base.
				if err := a.Lock(sqlite3vfs.LockReserved); !errors.Is(err, sqlite3vfs.BusyError) {
					t.Fatalf("stale Lock(RESERVED) = %v, want BusyError", err)
				}

				// A releases SHARED to NONE, applying the deferred shrink to 2 pages.
				if err := a.Unlock(sqlite3vfs.LockNone); err != nil {
					t.Fatal(err)
				}

				// A retries from the refreshed 2-page base.
				if err := a.Lock(sqlite3vfs.LockShared); err != nil {
					t.Fatal(err)
				}
				if err := a.Lock(sqlite3vfs.LockReserved); err != nil {
					t.Fatal(err)
				}
				if err := a.Lock(sqlite3vfs.LockExclusive); err != nil {
					t.Fatal(err)
				}
				if regrow {
					if _, err := a.WriteAt(bytes.Repeat([]byte{'d'}, pageSize), 3*pageSize); err != nil {
						t.Fatal(err)
					}
				} else {
					if _, err := a.WriteAt(bytes.Repeat([]byte{'c'}, pageSize), pageSize); err != nil {
						t.Fatal(err)
					}
				}
				if err := a.Unlock(sqlite3vfs.LockShared); err != nil {
					t.Fatal(err)
				}
				if err := a.Sync(0); err != nil {
					t.Fatal(err)
				}
				if err := a.Unlock(sqlite3vfs.LockNone); err != nil {
					t.Fatal(err)
				}

				wantPages := uint32(2)
				if regrow {
					wantPages = 4
				}
				wantSize := int64(wantPages) * pageSize

				// 1. LTX header for TXID 3 must agree on commit size.
				hdr, err := FetchLTXHeader(t.Context(), client, &ltx.FileInfo{Level: 0, MinTXID: 3, MaxTXID: 3})
				if err != nil {
					t.Fatalf("fetch TXID 3 header: %v", err)
				}
				if hdr.Commit != wantPages {
					t.Fatalf("TXID 3 header commit = %d, want %d", hdr.Commit, wantPages)
				}

				// 2. FileSize() must agree.
				gotSize, err := a.FileSize()
				if err != nil {
					t.Fatal(err)
				}
				if gotSize != wantSize {
					t.Fatalf("FileSize() = %d, want %d", gotSize, wantSize)
				}

				// 3. Index and hydrated file must agree on page 4.
				a.mu.Lock()
				_, hasPage4 := a.index[4]
				a.mu.Unlock()
				if hasPage4 != regrow {
					t.Fatalf("index contains page 4 = %t, want %t", hasPage4, regrow)
				}
				if hydrated {
					fi, err := os.Stat(a.hydrator.path)
					if err != nil {
						t.Fatalf("stat hydrated file: %v", err)
					}
					if fi.Size() != wantSize {
						t.Fatalf("hydrated file size = %d, want %d", fi.Size(), wantSize)
					}
				}

				// 4. ReadAt on page 4 must never expose stale TXID 1 'a' data.
				buf := make([]byte, pageSize)
				n, err := a.ReadAt(buf, 3*pageSize)
				if err != nil {
					t.Fatalf("ReadAt page 4: %v", err)
				}
				if regrow {
					if n != pageSize || buf[0] != 'd' {
						t.Fatalf("regrown page 4: n=%d marker=%q, want n=%d marker='d'", n, buf[0], pageSize)
					}
				} else {
					if hydrated {
						if n != 0 {
							t.Fatalf("hydrated ReadAt beyond shrunk end: n=%d first=%q, want 0", n, buf[0])
						}
					} else if bytes.Contains(buf[:n], []byte{'a'}) {
						t.Fatalf("unhydrated ReadAt beyond shrunk end leaked stale TXID 1 data")
					}
				}
			})
		}
	}
}

func TestVFSFile_WritableSyncPreservesSharedSnapshot(t *testing.T) {
	const pageSize = 4096

	client := newWriteTestReplicaClient()
	createTestLTXFile(t, client, 1, pageSize, 3, map[uint32][]byte{
		1: bytes.Repeat([]byte{'a'}, pageSize),
		2: bytes.Repeat([]byte{'a'}, pageSize),
		3: bytes.Repeat([]byte{'a'}, pageSize),
	})

	vfs := NewVFS(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	vfs.WriteEnabled = true
	vfs.PollInterval = time.Hour
	vfs.WriteSyncInterval = 0
	vfs.WriteBufferPath = filepath.Join(t.TempDir(), "write-buffer")

	a := openWriteVFSFile(t, vfs)
	b := openWriteVFSFile(t, vfs)

	readPage2 := func(label string) byte {
		t.Helper()
		buf := make([]byte, pageSize)
		if _, err := a.ReadAt(buf, pageSize); err != nil {
			t.Fatalf("%s: ReadAt page 2: %v", label, err)
		}
		return buf[0]
	}

	// A acquires SHARED and reads page 2 -> 'a'.
	if err := a.Lock(sqlite3vfs.LockShared); err != nil {
		t.Fatal(err)
	}
	if got := readPage2("before poll"); got != 'a' {
		t.Fatalf("before poll: page 2 = %q, want 'a'", got)
	}

	// B updates page 2 -> 'b' and syncs TXID 2.
	if err := b.Lock(sqlite3vfs.LockShared); err != nil {
		t.Fatal(err)
	}
	if err := b.Lock(sqlite3vfs.LockReserved); err != nil {
		t.Fatal(err)
	}
	if err := b.Lock(sqlite3vfs.LockExclusive); err != nil {
		t.Fatal(err)
	}
	if _, err := b.WriteAt(bytes.Repeat([]byte{'b'}, pageSize), pageSize); err != nil {
		t.Fatal(err)
	}
	if err := b.Unlock(sqlite3vfs.LockShared); err != nil {
		t.Fatal(err)
	}
	if err := b.Sync(0); err != nil {
		t.Fatal(err)
	}
	if err := b.Unlock(sqlite3vfs.LockNone); err != nil {
		t.Fatal(err)
	}

	// A polls while holding SHARED; page 2 update is deferred in f.pending.
	if err := a.pollReplicaClient(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := readPage2("after poll"); got != 'a' {
		t.Fatalf("after poll: page 2 = %q, want 'a'", got)
	}

	// Stale RESERVED upgrade on A must be rejected with BusyError.
	if err := a.Lock(sqlite3vfs.LockReserved); !errors.Is(err, sqlite3vfs.BusyError) {
		t.Fatalf("stale Lock(RESERVED) = %v, want BusyError", err)
	}

	// Even if a local write and Sync occur while SHARED is held (bypassing LockReserved),
	// sync must NOT publish B's deferred page 2 into A's pinned SHARED snapshot.
	a.mu.Lock()
	a.expectedTXID = 2
	a.pendingTXID = 3
	a.mu.Unlock()
	if _, err := a.WriteAt(bytes.Repeat([]byte{'c'}, pageSize), 2*pageSize); err != nil {
		t.Fatal(err)
	}
	if err := a.Sync(0); err != nil {
		t.Fatal(err)
	}
	if got := readPage2("after sync under SHARED"); got != 'a' {
		t.Fatalf("after sync under SHARED: page 2 = %q, want 'a'", got)
	}

	// Releasing SHARED to NONE publishes B's deferred page 2 while preserving A's page 3.
	if err := a.Unlock(sqlite3vfs.LockNone); err != nil {
		t.Fatal(err)
	}
	if got := readPage2("after unlock"); got != 'b' {
		t.Fatalf("after unlock: page 2 = %q, want 'b'", got)
	}
	a.cache.Purge()
	buf := make([]byte, pageSize)
	if _, err := a.ReadAt(buf, 2*pageSize); err != nil {
		t.Fatalf("after unlock: ReadAt page 3: %v", err)
	}
	if buf[0] != 'c' {
		t.Fatalf("after unlock: page 3 = %q, want 'c'", buf[0])
	}
}

func TestVFSFile_WritableSQLSameTXIDCompactionRepoint(t *testing.T) {
	client := newWriteTestReplicaClient()
	vfs := &snapshotTestVFS{VFS: NewVFS(client, slog.New(slog.NewTextHandler(io.Discard, nil)))}
	vfs.WriteEnabled = true
	vfs.WriteSyncInterval = 0
	vfs.PollInterval = time.Hour
	vfs.WriteBufferPath = filepath.Join(t.TempDir(), "write-buffer")

	vfsName := fmt.Sprintf("litestream-repoint-%d", time.Now().UnixNano())
	if err := sqlite3vfs.RegisterVFS(vfsName, vfs); err != nil {
		t.Fatalf("register vfs: %v", err)
	}

	db, err := sql.Open("sqlite3", "file:db.sqlite?vfs="+vfsName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })

	if _, err := db.Exec(`CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO items (id, val) VALUES (1, 'a')`); err != nil {
		t.Fatalf("insert row 1: %v", err)
	}
	if vfs.file == nil {
		t.Fatal("VFSFile was not captured")
	}
	if err := vfs.file.Sync(0); err != nil {
		t.Fatalf("sync TXID 1: %v", err)
	}

	// Copy the exact L0 TXID 1 bytes into L1 to simulate same-TXID compaction.
	client.mu.Lock()
	if len(client.ltxFiles[0]) != 1 {
		client.mu.Unlock()
		t.Fatalf("expected 1 L0 file, got %d", len(client.ltxFiles[0]))
	}
	l0Info := client.ltxFiles[0][0]
	client.mu.Unlock()

	rc, err := client.OpenLTXFile(t.Context(), l0Info.Level, l0Info.MinTXID, l0Info.MaxTXID, 0, 0)
	if err != nil {
		t.Fatalf("open L0 file: %v", err)
	}
	l0Bytes, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatalf("read L0 file: %v", err)
	}

	if _, err := client.WriteLTXFile(t.Context(), 1, l0Info.MinTXID, l0Info.MaxTXID, bytes.NewReader(l0Bytes)); err != nil {
		t.Fatalf("write L1 repoint: %v", err)
	}

	// Begin a transaction and SELECT so SQLite holds SHARED.
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	var val string
	if err := tx.QueryRow(`SELECT val FROM items WHERE id = 1`).Scan(&val); err != nil {
		_ = tx.Rollback()
		t.Fatalf("select under SHARED: %v", err)
	}
	if val != "a" {
		_ = tx.Rollback()
		t.Fatalf("val = %q, want 'a'", val)
	}

	// Poll while SHARED is held: same-TXID L1 repoint queues f.pendingReplace
	// without advancing TXID or pendingCommit.
	if err := vfs.file.pollReplicaClient(t.Context()); err != nil {
		_ = tx.Rollback()
		t.Fatalf("poll under SHARED: %v", err)
	}
	vfs.file.mu.Lock()
	posTXID := vfs.file.pos.TXID
	pendingReplace := vfs.file.pendingReplace
	pendingCommit := vfs.file.pendingCommit
	pendingLen := len(vfs.file.pending)
	vfs.file.mu.Unlock()
	if posTXID != l0Info.MaxTXID || !pendingReplace || pendingCommit != 0 || pendingLen == 0 {
		_ = tx.Rollback()
		t.Fatalf("unexpected pending state after same-TXID repoint: pos=%s pendingReplace=%t pendingCommit=%d pendingLen=%d",
			posTXID, pendingReplace, pendingCommit, pendingLen)
	}

	// Upgrading SHARED -> RESERVED inside the same transaction must succeed
	// because the logical database state has not changed.
	if _, err := tx.Exec(`INSERT INTO items (id, val) VALUES (2, 'b')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("insert after same-TXID repoint: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit after same-TXID repoint: %v", err)
	}

	// Sync TXID 2, purge cache, and verify both rows and integrity.
	if err := vfs.file.Sync(0); err != nil {
		t.Fatalf("sync TXID 2: %v", err)
	}
	vfs.file.cache.Purge()

	var count int
	if err := db.QueryRow(`SELECT count(*) FROM items`).Scan(&count); err != nil {
		t.Fatalf("select count: %v", err)
	}
	if count != 2 {
		t.Fatalf("count = %d, want 2", count)
	}
	var integrity string
	if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&integrity); err != nil {
		t.Fatalf("integrity_check: %v", err)
	}
	if integrity != "ok" {
		t.Fatalf("integrity_check = %q, want ok", integrity)
	}
}
