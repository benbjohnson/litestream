package litestream

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc64"
	"io"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream/internal"

	_ "modernc.org/sqlite"
)

func TestReplica_ApplyNewLTXFiles_FillGapWithOverlappingCompactedFile(t *testing.T) {
	const pageSize = 4096

	compactedInfo := &ltx.FileInfo{Level: 1, MinTXID: 100, MaxTXID: 200}
	l0Info := &ltx.FileInfo{Level: 0, MinTXID: 201, MaxTXID: 201}

	fixtures := map[string][]byte{
		ltxFixtureKey(compactedInfo.Level, compactedInfo.MinTXID, compactedInfo.MaxTXID): mustBuildIncrementalLTX(t, compactedInfo.MinTXID, compactedInfo.MaxTXID, pageSize, 1, 0xA1),
		ltxFixtureKey(l0Info.Level, l0Info.MinTXID, l0Info.MaxTXID):                      mustBuildIncrementalLTX(t, l0Info.MinTXID, l0Info.MaxTXID, pageSize, 1, 0xB2),
	}

	client := &followTestReplicaClient{}
	client.LTXFilesFunc = func(_ context.Context, level int, seek ltx.TXID, _ bool) (ltx.FileIterator, error) {
		var all []*ltx.FileInfo
		switch level {
		case 0:
			all = []*ltx.FileInfo{l0Info}
		case 1:
			all = []*ltx.FileInfo{compactedInfo}
		default:
			all = nil
		}

		infos := make([]*ltx.FileInfo, 0, len(all))
		for _, info := range all {
			if info.MinTXID >= seek {
				infos = append(infos, info)
			}
		}
		return ltx.NewFileInfoSliceIterator(infos), nil
	}
	client.OpenLTXFileFunc = func(_ context.Context, level int, minTXID, maxTXID ltx.TXID, _, _ int64) (io.ReadCloser, error) {
		key := ltxFixtureKey(level, minTXID, maxTXID)
		data, ok := fixtures[key]
		if !ok {
			return nil, os.ErrNotExist
		}
		return io.NopCloser(bytes.NewReader(data)), nil
	}

	r := NewReplicaWithClient(nil, client)
	f := mustCreateWritableDBFile(t)
	defer func() { _ = f.Close() }()

	got, err := r.applyNewLTXFiles(context.Background(), f, 150, pageSize, 0)
	if err != nil {
		t.Fatalf("apply new ltx files: %v", err)
	}
	if got != 201 {
		t.Fatalf("txid=%s, want %s", got, ltx.TXID(201))
	}
}

func TestReplica_ApplyNewLTXFiles_LevelZeroEmptyFallsBackToCompaction(t *testing.T) {
	const pageSize = 4096

	compactedInfo := &ltx.FileInfo{Level: 1, MinTXID: 11, MaxTXID: 12}
	fixtures := map[string][]byte{
		ltxFixtureKey(compactedInfo.Level, compactedInfo.MinTXID, compactedInfo.MaxTXID): mustBuildIncrementalLTX(t, compactedInfo.MinTXID, compactedInfo.MaxTXID, pageSize, 1, 0xC3),
	}

	client := &followTestReplicaClient{}
	client.LTXFilesFunc = func(_ context.Context, level int, seek ltx.TXID, _ bool) (ltx.FileIterator, error) {
		switch level {
		case 0:
			return ltx.NewFileInfoSliceIterator(nil), nil
		case 1:
			if compactedInfo.MinTXID < seek {
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
			return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{compactedInfo}), nil
		default:
			return ltx.NewFileInfoSliceIterator(nil), nil
		}
	}
	client.OpenLTXFileFunc = func(_ context.Context, level int, minTXID, maxTXID ltx.TXID, _, _ int64) (io.ReadCloser, error) {
		key := ltxFixtureKey(level, minTXID, maxTXID)
		data, ok := fixtures[key]
		if !ok {
			return nil, os.ErrNotExist
		}
		return io.NopCloser(bytes.NewReader(data)), nil
	}

	r := NewReplicaWithClient(nil, client)
	f := mustCreateWritableDBFile(t)
	defer func() { _ = f.Close() }()

	got, err := r.applyNewLTXFiles(context.Background(), f, 10, pageSize, 0)
	if err != nil {
		t.Fatalf("apply new ltx files: %v", err)
	}
	if got != 12 {
		t.Fatalf("txid=%s, want %s", got, ltx.TXID(12))
	}
}

func TestReplica_ApplyNewLTXFiles_IdleSkipsHigherLevels(t *testing.T) {
	// The follower is caught up: level 0 still holds the file it applied last
	// and nothing newer. Higher levels must not be listed on such a tick.
	l0Info := &ltx.FileInfo{Level: 0, MinTXID: 10, MaxTXID: 10}
	compactedInfo := &ltx.FileInfo{Level: 1, MinTXID: 1, MaxTXID: 10}

	listed := make(map[int]int)
	client := &followTestReplicaClient{}
	client.LTXFilesFunc = func(_ context.Context, level int, seek ltx.TXID, _ bool) (ltx.FileIterator, error) {
		listed[level]++

		var all []*ltx.FileInfo
		switch level {
		case 0:
			all = []*ltx.FileInfo{l0Info}
		case 1:
			all = []*ltx.FileInfo{compactedInfo}
		}

		infos := make([]*ltx.FileInfo, 0, len(all))
		for _, info := range all {
			if info.MinTXID >= seek {
				infos = append(infos, info)
			}
		}
		return ltx.NewFileInfoSliceIterator(infos), nil
	}
	client.OpenLTXFileFunc = func(_ context.Context, _ int, _, _ ltx.TXID, _, _ int64) (io.ReadCloser, error) {
		return nil, fmt.Errorf("unexpected open")
	}

	r := NewReplicaWithClient(nil, client)
	f := mustCreateWritableDBFile(t)
	defer func() { _ = f.Close() }()

	got, err := r.applyNewLTXFiles(context.Background(), f, 10, 4096, 0)
	if err != nil {
		t.Fatalf("apply new ltx files: %v", err)
	}
	if got != 10 {
		t.Fatalf("txid=%s, want %s", got, ltx.TXID(10))
	}
	if len(listed) != 1 || listed[0] != 1 {
		t.Fatalf("listings per level=%v, want only level 0 once", listed)
	}
}

// TestReplica_ApplyNewLTXFiles_BridgesSnapshotHole reproduces the follow-mode
// stall reported against the compaction-based-snapshot branch. Snapshots are
// written to L9 and Compact seeks past them, so a ladder level can cover only
// part of the history (here L1 = [6,12]) while the range [1,5] lives solely in
// the L9 snapshot. With the follower's L0 files pruned by retention, the only
// way past TXID 5 is the snapshot. A follower parked at TXID 3 must bridge the
// hole via L9 and then let the ladder resume, ultimately reaching 12.
func TestReplica_ApplyNewLTXFiles_BridgesSnapshotHole(t *testing.T) {
	const pageSize = 4096

	l1Info := &ltx.FileInfo{Level: 1, MinTXID: 6, MaxTXID: 12}
	snapInfo := &ltx.FileInfo{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 5}

	fixtures := map[string][]byte{
		ltxFixtureKey(l1Info.Level, l1Info.MinTXID, l1Info.MaxTXID): mustBuildIncrementalLTX(t, l1Info.MinTXID, l1Info.MaxTXID, pageSize, 1, 0xE5),
		ltxFixtureKey(snapInfo.Level, snapInfo.MinTXID, snapInfo.MaxTXID): mustBuildSnapshotLTX(t, snapInfo.MinTXID, snapInfo.MaxTXID, pageSize, [][]byte{
			newSQLiteHeaderPage(pageSize),
			bytes.Repeat([]byte{0xF6}, pageSize),
		}),
	}

	client := &followTestReplicaClient{}
	client.LTXFilesFunc = func(_ context.Context, level int, seek ltx.TXID, _ bool) (ltx.FileIterator, error) {
		var all []*ltx.FileInfo
		switch level {
		case 0:
			all = nil // pruned by retention
		case 1:
			all = []*ltx.FileInfo{l1Info}
		case SnapshotLevel:
			all = []*ltx.FileInfo{snapInfo}
		}
		infos := make([]*ltx.FileInfo, 0, len(all))
		for _, info := range all {
			if info.MinTXID >= seek {
				infos = append(infos, info)
			}
		}
		return ltx.NewFileInfoSliceIterator(infos), nil
	}
	client.OpenLTXFileFunc = func(_ context.Context, level int, minTXID, maxTXID ltx.TXID, _, _ int64) (io.ReadCloser, error) {
		data, ok := fixtures[ltxFixtureKey(level, minTXID, maxTXID)]
		if !ok {
			return nil, os.ErrNotExist
		}
		return io.NopCloser(bytes.NewReader(data)), nil
	}

	r := NewReplicaWithClient(nil, client)
	f := mustCreateWritableDBFile(t)
	defer func() { _ = f.Close() }()

	// First poll bridges the hole via the L9 snapshot, reaching its TXID.
	got, err := r.applyNewLTXFiles(t.Context(), f, 3, pageSize, 0)
	if err != nil {
		t.Fatalf("apply new ltx files (poll 1): %v", err)
	}
	if got != 5 {
		t.Fatalf("poll 1 txid=%s, want %s", got, ltx.TXID(5))
	}

	// Second poll resumes the ladder from L1 and catches up.
	got, err = r.applyNewLTXFiles(t.Context(), f, got, pageSize, 0)
	if err != nil {
		t.Fatalf("apply new ltx files (poll 2): %v", err)
	}
	if got != 12 {
		t.Fatalf("poll 2 txid=%s, want %s", got, ltx.TXID(12))
	}
}

// TestReplica_ApplyNewLTXFiles_StallWarnsWhenUnbridgeable verifies that a
// follower with data ahead it genuinely cannot reach (a ladder hole with no
// covering snapshot) makes no progress and emits a WARN, rather than stalling
// silently.
func TestReplica_ApplyNewLTXFiles_StallWarnsWhenUnbridgeable(t *testing.T) {
	const pageSize = 4096

	l1Info := &ltx.FileInfo{Level: 1, MinTXID: 6, MaxTXID: 12}

	client := &followTestReplicaClient{}
	client.LTXFilesFunc = func(_ context.Context, level int, seek ltx.TXID, _ bool) (ltx.FileIterator, error) {
		var all []*ltx.FileInfo
		if level == 1 {
			all = []*ltx.FileInfo{l1Info}
		}
		infos := make([]*ltx.FileInfo, 0, len(all))
		for _, info := range all {
			if info.MinTXID >= seek {
				infos = append(infos, info)
			}
		}
		return ltx.NewFileInfoSliceIterator(infos), nil
	}
	client.OpenLTXFileFunc = func(_ context.Context, _ int, _, _ ltx.TXID, _, _ int64) (io.ReadCloser, error) {
		return nil, os.ErrNotExist
	}

	var logs bytes.Buffer
	db := NewDB(filepath.Join(t.TempDir(), "test.db"))
	db.Logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
	r := NewReplicaWithClient(db, client)
	f := mustCreateWritableDBFile(t)
	defer func() { _ = f.Close() }()

	got, err := r.applyNewLTXFiles(t.Context(), f, 3, pageSize, 0)
	if err != nil {
		t.Fatalf("apply new ltx files: %v", err)
	}
	if got != 3 {
		t.Fatalf("txid=%s, want %s (no progress)", got, ltx.TXID(3))
	}
	if !bytes.Contains(logs.Bytes(), []byte("follower stalled")) {
		t.Fatalf("expected stall WARN, got logs: %q", logs.String())
	}
}

// TestReplica_ApplyNewLTXFiles_CaughtUpDoesNotWarn ensures the stall WARN does
// not fire on the steady-state idle path, where L0 is empty simply because the
// follower is already at the head with no data ahead.
func TestReplica_ApplyNewLTXFiles_CaughtUpDoesNotWarn(t *testing.T) {
	const pageSize = 4096

	client := &followTestReplicaClient{}
	client.LTXFilesFunc = func(_ context.Context, _ int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
		return ltx.NewFileInfoSliceIterator(nil), nil
	}
	client.OpenLTXFileFunc = func(_ context.Context, _ int, _, _ ltx.TXID, _, _ int64) (io.ReadCloser, error) {
		return nil, os.ErrNotExist
	}

	var logs bytes.Buffer
	db := NewDB(filepath.Join(t.TempDir(), "test.db"))
	db.Logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
	r := NewReplicaWithClient(db, client)
	f := mustCreateWritableDBFile(t)
	defer func() { _ = f.Close() }()

	got, err := r.applyNewLTXFiles(t.Context(), f, 12, pageSize, 0)
	if err != nil {
		t.Fatalf("apply new ltx files: %v", err)
	}
	if got != 12 {
		t.Fatalf("txid=%s, want %s (unchanged)", got, ltx.TXID(12))
	}
	if bytes.Contains(logs.Bytes(), []byte("follower stalled")) {
		t.Fatalf("unexpected stall WARN on idle path: %q", logs.String())
	}
}

func TestReplica_ApplyNewLTXFiles_IteratorCloseError(t *testing.T) {
	client := &followTestReplicaClient{}
	client.LTXFilesFunc = func(_ context.Context, level int, seek ltx.TXID, _ bool) (ltx.FileIterator, error) {
		if level == 0 {
			return &errorFileIterator{closeErr: fmt.Errorf("level 0 listing failed")}, nil
		}
		return ltx.NewFileInfoSliceIterator(nil), nil
	}
	client.OpenLTXFileFunc = func(_ context.Context, _ int, _, _ ltx.TXID, _, _ int64) (io.ReadCloser, error) {
		return nil, fmt.Errorf("unexpected open")
	}

	r := NewReplicaWithClient(nil, client)
	f := mustCreateWritableDBFile(t)
	defer func() { _ = f.Close() }()

	_, err := r.applyNewLTXFiles(context.Background(), f, 10, 4096, 0)
	if err == nil {
		t.Fatal("expected error")
	}
	if got, want := err.Error(), "level 0 listing failed"; !bytes.Contains([]byte(got), []byte(want)) {
		t.Fatalf("error=%q, want substring %q", got, want)
	}
}

func TestReplica_UploadLTXFile_OpenErrorReturnsLTXError(t *testing.T) {
	t.Run("MissingFile", func(t *testing.T) {
		db := NewDB(filepath.Join(t.TempDir(), "test.db"))
		r := NewReplicaWithClient(db, &followTestReplicaClient{})

		err := r.uploadLTXFile(context.Background(), 0, 0, 1, 1)
		if err == nil {
			t.Fatal("expected error for missing LTX file")
		}

		var ltxErr *LTXError
		if !errors.As(err, &ltxErr) {
			t.Fatalf("expected *LTXError, got %T: %v", err, err)
		}
		if ltxErr.Op != "open" {
			t.Fatalf("expected op=open, got %q", ltxErr.Op)
		}
	})

	t.Run("PermissionDenied", func(t *testing.T) {
		dir := t.TempDir()
		db := NewDB(filepath.Join(dir, "test.db"))
		r := NewReplicaWithClient(db, &followTestReplicaClient{})

		ltxDir := db.LTXLevelDir(0)
		if err := os.MkdirAll(ltxDir, 0o755); err != nil {
			t.Fatal(err)
		}
		ltxPath := db.LTXPath(0, 1, 1)
		if err := os.WriteFile(ltxPath, []byte("data"), 0o000); err != nil {
			t.Fatal(err)
		}

		err := r.uploadLTXFile(context.Background(), 0, 0, 1, 1)
		if err == nil {
			t.Fatal("expected error for permission denied")
		}

		var ltxErr *LTXError
		if !errors.As(err, &ltxErr) {
			t.Fatalf("expected *LTXError, got %T: %v", err, err)
		}
		if ltxErr.Op != "open" {
			t.Fatalf("expected op=open, got %q", ltxErr.Op)
		}
	})
}

func TestReplica_ApplyLTXFile_VerifiesChecksumOnClose(t *testing.T) {
	const pageSize = 4096

	info := &ltx.FileInfo{Level: 0, MinTXID: 20, MaxTXID: 20}
	data := mustBuildIncrementalLTX(t, info.MinTXID, info.MaxTXID, pageSize, 1, 0xD4)
	data[len(data)-1] ^= 0xFF

	client := &followTestReplicaClient{}
	client.OpenLTXFileFunc = func(_ context.Context, level int, minTXID, maxTXID ltx.TXID, _, _ int64) (io.ReadCloser, error) {
		if level != info.Level || minTXID != info.MinTXID || maxTXID != info.MaxTXID {
			return nil, os.ErrNotExist
		}
		return io.NopCloser(bytes.NewReader(data)), nil
	}

	r := NewReplicaWithClient(nil, client)
	f := mustCreateWritableDBFile(t)
	defer func() { _ = f.Close() }()

	err := r.applyLTXFile(context.Background(), f, info, pageSize, 0)
	if err == nil {
		t.Fatal("expected checksum validation error")
	}
}

type errorFileIterator struct {
	closeErr error
}

type followTestReplicaClient struct {
	LTXFilesFunc       func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error)
	OpenLTXFileFunc    func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error)
	WriteLTXFileFunc   func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error)
	DeleteLTXFilesFunc func(ctx context.Context, a []*ltx.FileInfo) error
	DeleteAllFunc      func(ctx context.Context) error
}

func (*followTestReplicaClient) Type() string { return "test" }

func (*followTestReplicaClient) Init(context.Context) error { return nil }

func (*followTestReplicaClient) SetLogger(*slog.Logger) {}

func (c *followTestReplicaClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	if c.LTXFilesFunc != nil {
		return c.LTXFilesFunc(ctx, level, seek, useMetadata)
	}
	return ltx.NewFileInfoSliceIterator(nil), nil
}

func (c *followTestReplicaClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	if c.OpenLTXFileFunc != nil {
		return c.OpenLTXFileFunc(ctx, level, minTXID, maxTXID, offset, size)
	}
	return nil, os.ErrNotExist
}

func (c *followTestReplicaClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if c.WriteLTXFileFunc != nil {
		return c.WriteLTXFileFunc(ctx, level, minTXID, maxTXID, r)
	}
	return nil, fmt.Errorf("not implemented")
}

func (c *followTestReplicaClient) DeleteLTXFiles(ctx context.Context, a []*ltx.FileInfo) error {
	if c.DeleteLTXFilesFunc != nil {
		return c.DeleteLTXFilesFunc(ctx, a)
	}
	return nil
}

func (c *followTestReplicaClient) DeleteAll(ctx context.Context) error {
	if c.DeleteAllFunc != nil {
		return c.DeleteAllFunc(ctx)
	}
	return nil
}

func (itr *errorFileIterator) Close() error {
	return itr.closeErr
}

func (itr *errorFileIterator) Next() bool {
	return false
}

func (itr *errorFileIterator) Err() error {
	return itr.closeErr
}

func (itr *errorFileIterator) Item() *ltx.FileInfo {
	return nil
}

func mustBuildIncrementalLTX(tb testing.TB, minTXID, maxTXID ltx.TXID, pageSize, pgno uint32, fill byte) []byte {
	tb.Helper()

	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		tb.Fatal(err)
	}

	hdr := ltx.Header{
		Version:   ltx.Version,
		Flags:     ltx.HeaderFlagNoChecksum,
		PageSize:  pageSize,
		Commit:    pgno,
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Timestamp: time.Now().UnixMilli(),
	}
	if err := enc.EncodeHeader(hdr); err != nil {
		tb.Fatal(err)
	}
	page := bytes.Repeat([]byte{fill}, int(pageSize))
	if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, page); err != nil {
		tb.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		tb.Fatal(err)
	}

	return buf.Bytes()
}

// mustBuildSnapshotLTX encodes an LTX file containing the given pages
// numbered sequentially from pgno 1 with commit set to the page count.
func mustBuildSnapshotLTX(tb testing.TB, minTXID, maxTXID ltx.TXID, pageSize uint32, pages [][]byte) []byte {
	tb.Helper()

	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		tb.Fatal(err)
	}

	hdr := ltx.Header{
		Version:   ltx.Version,
		Flags:     ltx.HeaderFlagNoChecksum,
		PageSize:  pageSize,
		Commit:    uint32(len(pages)),
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Timestamp: time.Now().UnixMilli(),
	}
	if err := enc.EncodeHeader(hdr); err != nil {
		tb.Fatal(err)
	}
	for i, page := range pages {
		if err := enc.EncodePage(ltx.PageHeader{Pgno: uint32(i + 1)}, page); err != nil {
			tb.Fatal(err)
		}
	}
	if err := enc.Close(); err != nil {
		tb.Fatal(err)
	}

	return buf.Bytes()
}

// newSQLiteHeaderPage returns a page containing a minimal SQLite file header.
func newSQLiteHeaderPage(pageSize uint32) []byte {
	page := make([]byte, pageSize)
	copy(page, "SQLite format 3\x00")
	binary.BigEndian.PutUint16(page[16:18], uint16(pageSize))
	page[18], page[19] = 0x01, 0x01
	return page
}

func mustCreateWritableDBFile(tb testing.TB) *os.File {
	tb.Helper()

	path := filepath.Join(tb.TempDir(), "follower.db")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		tb.Fatal(err)
	}
	if err := f.Truncate(128 * 1024); err != nil {
		_ = f.Close()
		tb.Fatal(err)
	}
	return f
}

func ltxFixtureKey(level int, minTXID, maxTXID ltx.TXID) string {
	return fmt.Sprintf("%d:%s:%s", level, minTXID, maxTXID)
}

func mustCreateValidSQLiteDB(tb testing.TB) string {
	tb.Helper()
	dbPath := filepath.Join(tb.TempDir(), "test.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		tb.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)"); err != nil {
		tb.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO t (name) VALUES ('a'), ('b'), ('c')"); err != nil {
		tb.Fatal(err)
	}
	if _, err := db.Exec("CREATE INDEX idx_t_name ON t(name)"); err != nil {
		tb.Fatal(err)
	}
	return dbPath
}

func TestCheckIntegrity_Quick_ValidDB(t *testing.T) {
	dbPath := mustCreateValidSQLiteDB(t)
	if err := checkIntegrity(context.Background(), dbPath, IntegrityCheckQuick); err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
}

func TestCheckIntegrity_Full_ValidDB(t *testing.T) {
	dbPath := mustCreateValidSQLiteDB(t)
	if err := checkIntegrity(context.Background(), dbPath, IntegrityCheckFull); err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
}

func TestCheckIntegrity_None_Skips(t *testing.T) {
	if err := checkIntegrity(context.Background(), "/nonexistent/path.db", IntegrityCheckNone); err != nil {
		t.Fatalf("expected nil for IntegrityCheckNone, got: %v", err)
	}
}

func TestCheckIntegrity_LiteralFilename(t *testing.T) {
	dir := t.TempDir()
	filename := "restored#%23.db"
	if runtime.GOOS != "windows" {
		filename = "restored?#%23.db"
	}
	path := filepath.Join(dir, filename)
	if err := os.WriteFile(path, []byte("invalid SQLite database"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []IntegrityCheckMode{IntegrityCheckQuick, IntegrityCheckFull} {
		if err := checkIntegrity(t.Context(), path, mode); err == nil {
			t.Errorf("integrity check mode %d passed for corrupt database %q", mode, filename)
		}
	}
}

func TestCheckIntegrity_CorruptDB(t *testing.T) {
	dbPath := mustCreateValidSQLiteDB(t)

	// Remove any WAL/SHM files so we have a clean single-file database.
	_ = os.Remove(dbPath + "-wal")
	_ = os.Remove(dbPath + "-shm")

	// Read the page size from the database header (bytes 16-17, big-endian).
	f, err := os.OpenFile(dbPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}

	// Corrupt page 2 onwards. Page 1 is the header/schema page. Corrupting
	// pages that contain table/index data triggers integrity check failures.
	// We overwrite from byte offset 4096 (start of page 2 for 4096-byte pages,
	// which is the default) with garbage data.
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}

	// Overwrite everything after the first page with garbage to ensure corruption.
	pageSize := int64(4096)
	if info.Size() > pageSize {
		garbage := bytes.Repeat([]byte{0xDE}, int(info.Size()-pageSize))
		if _, err := f.WriteAt(garbage, pageSize); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
	}
	_ = f.Close()

	err = checkIntegrity(context.Background(), dbPath, IntegrityCheckFull)
	if err == nil {
		t.Fatal("expected integrity check to fail on corrupt database")
	}
}

func TestApplyLTXFile_ChangeCounter(t *testing.T) {
	const pageSize = 4096
	for _, withPage1 := range []bool{false, true} {
		for _, counter := range []uint32{41, ^uint32(0)} {
			t.Run(fmt.Sprintf("page1=%t/counter=%d", withPage1, counter), func(t *testing.T) {
				header := newSQLiteHeaderPage(pageSize)
				binary.BigEndian.PutUint32(header[24:28], counter)
				f := mustCreateWritableDBFile(t)
				defer f.Close()
				if _, err := f.WriteAt(header, 0); err != nil {
					t.Fatal(err)
				}
				info := &ltx.FileInfo{Level: 0, MinTXID: 2, MaxTXID: 2}
				data := mustBuildIncrementalLTX(t, 2, 2, pageSize, 2, 0xCD)
				if withPage1 {
					incoming := newSQLiteHeaderPage(pageSize)
					incoming[18], incoming[19] = 2, 2
					binary.BigEndian.PutUint32(incoming[24:28], counter-1)
					data = mustBuildSnapshotLTX(t, 2, 2, pageSize, [][]byte{incoming, make([]byte, pageSize)})
				}
				client := &followTestReplicaClient{}
				client.OpenLTXFileFunc = func(context.Context, int, ltx.TXID, ltx.TXID, int64, int64) (io.ReadCloser, error) {
					return io.NopCloser(bytes.NewReader(data)), nil
				}
				r := NewReplicaWithClient(nil, client)
				for i := uint32(1); i <= 2; i++ {
					if err := r.applyLTXFile(context.Background(), f, info, pageSize, 0); err != nil {
						t.Fatal(err)
					}
					if _, err := f.ReadAt(header, 0); err != nil {
						t.Fatal(err)
					}
					if got := binary.BigEndian.Uint32(header[24:28]); got != counter+i {
						t.Fatalf("change counter=%d, want %d", got, counter+i)
					}
					if got := binary.BigEndian.Uint32(header[92:96]); got != counter+i {
						t.Fatalf("version-valid-for=%d, want %d", got, counter+i)
					}
					if got := binary.BigEndian.Uint32(header[28:32]); got != 2 {
						t.Fatalf("database size=%d, want 2", got)
					}
					if header[18] != 1 || header[19] != 1 {
						t.Fatal("expected DELETE journal mode")
					}
				}
			})
		}
	}
}

func TestApplyLTXFile_OpenConnection(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "source.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`PRAGMA page_size=4096; PRAGMA journal_mode=WAL; CREATE TABLE test (value TEXT); INSERT INTO test VALUES ('before'); PRAGMA wal_checkpoint(TRUNCATE)`); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	f := mustCreateWritableDBFile(t)
	defer f.Close()
	replicaData := bytes.Clone(before)
	replicaData[18], replicaData[19] = 1, 1
	if _, err := f.WriteAt(replicaData, 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(int64(len(replicaData))); err != nil {
		t.Fatal(err)
	}
	reader, err := sql.Open("sqlite", f.Name())
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	conn, err := reader.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var value string
	if err := conn.QueryRowContext(ctx, "SELECT value FROM test").Scan(&value); err != nil {
		t.Fatal(err)
	}
	if value != "before" {
		t.Fatalf("value=%q, want before", value)
	}
	if _, err := db.Exec(`UPDATE test SET value='after!'; PRAGMA wal_checkpoint(TRUNCATE)`); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before[:4096], after[:4096]) {
		t.Fatal("update unexpectedly changed page 1")
	}
	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.EncodeHeader(ltx.Header{Version: ltx.Version, Flags: ltx.HeaderFlagNoChecksum, PageSize: 4096, Commit: uint32(len(after) / 4096), MinTXID: 2, MaxTXID: 2}); err != nil {
		t.Fatal(err)
	}
	var changed int
	for off := 4096; off < len(after); off += 4096 {
		if bytes.Equal(before[off:off+4096], after[off:off+4096]) {
			continue
		}
		changed++
		if err := enc.EncodePage(ltx.PageHeader{Pgno: uint32(off/4096 + 1)}, after[off:off+4096]); err != nil {
			t.Fatal(err)
		}
	}
	if changed == 0 {
		t.Fatal("update did not change any pages")
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	client := &followTestReplicaClient{}
	client.OpenLTXFileFunc = func(context.Context, int, ltx.TXID, ltx.TXID, int64, int64) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(buf.Bytes())), nil
	}
	r := NewReplicaWithClient(nil, client)
	if err := r.applyLTXFile(ctx, f, &ltx.FileInfo{MinTXID: 2, MaxTXID: 2}, 4096, 0); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRowContext(ctx, "SELECT value FROM test").Scan(&value); err != nil {
		t.Fatal(err)
	}
	if value != "after!" {
		t.Fatalf("value=%q, want after!", value)
	}
}

func TestApplyLTXFile_TruncatesAfterWrite(t *testing.T) {
	const pageSize = 4096

	info := &ltx.FileInfo{Level: 0, MinTXID: 10, MaxTXID: 10}

	page2 := bytes.Repeat([]byte{0xAB}, pageSize)
	ltxData := mustBuildSnapshotLTX(t, info.MinTXID, info.MaxTXID, pageSize, [][]byte{
		newSQLiteHeaderPage(pageSize),
		page2,
	})
	client := &followTestReplicaClient{}
	client.OpenLTXFileFunc = func(context.Context, int, ltx.TXID, ltx.TXID, int64, int64) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(ltxData)), nil
	}

	r := NewReplicaWithClient(nil, client)
	f := mustCreateWritableDBFile(t)
	defer func() { _ = f.Close() }()

	if err := r.applyLTXFile(context.Background(), f, info, pageSize, 0); err != nil {
		t.Fatalf("applyLTXFile: %v", err)
	}

	fi, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	expectedSize := int64(2) * int64(pageSize)
	if fi.Size() != expectedSize {
		t.Fatalf("file size=%d, want %d", fi.Size(), expectedSize)
	}

	readBuf := make([]byte, pageSize)
	if _, err := f.ReadAt(readBuf, int64(pageSize)); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(readBuf, page2) {
		t.Fatal("page 2 data mismatch after applyLTXFile")
	}
}

func TestApplyLTXFile_MultiplePages(t *testing.T) {
	const pageSize = 4096
	const numPages = 5

	info := &ltx.FileInfo{Level: 0, MinTXID: 1, MaxTXID: 1}

	pages := make([][]byte, numPages)
	for i := range pages {
		pages[i] = bytes.Repeat([]byte{byte(0x10 + i)}, pageSize)
	}
	pages[0] = newSQLiteHeaderPage(pageSize)
	ltxData := mustBuildSnapshotLTX(t, info.MinTXID, info.MaxTXID, pageSize, pages)
	client := &followTestReplicaClient{}
	client.OpenLTXFileFunc = func(context.Context, int, ltx.TXID, ltx.TXID, int64, int64) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(ltxData)), nil
	}

	r := NewReplicaWithClient(nil, client)
	f := mustCreateWritableDBFile(t)
	defer func() { _ = f.Close() }()

	if err := r.applyLTXFile(context.Background(), f, info, pageSize, 0); err != nil {
		t.Fatalf("applyLTXFile: %v", err)
	}

	fi, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	expectedSize := int64(numPages) * int64(pageSize)
	if fi.Size() != expectedSize {
		t.Fatalf("file size=%d, want %d", fi.Size(), expectedSize)
	}

	readBuf := make([]byte, pageSize)
	for i := range uint32(numPages) {
		if _, err := f.ReadAt(readBuf, int64(i)*int64(pageSize)); err != nil {
			t.Fatalf("read page %d: %v", i+1, err)
		}
		if i > 0 && !bytes.Equal(readBuf, pages[i]) {
			t.Fatalf("page %d data mismatch", i+1)
		}
	}
}

func TestNewRestoreDecoder(t *testing.T) {
	const pageSize = 4096
	pages := [][]byte{
		newSQLiteHeaderPage(pageSize),
		bytes.Repeat([]byte{0xC3}, pageSize),
		bytes.Repeat([]byte{0xD4}, pageSize),
	}
	data := mustBuildSnapshotLTX(t, 1, 5, pageSize, pages)

	t.Run("DoesNotRetainPageIndex", func(t *testing.T) {
		dec := newRestoreDecoder(bytes.NewReader(data))
		var db bytes.Buffer
		if err := dec.DecodeDatabaseTo(&db); err != nil {
			t.Fatal(err)
		}
		if dec.PageIndex() != nil {
			t.Fatalf("expected nil page index, got %d entries", len(dec.PageIndex()))
		}
		if got, want := db.Len(), len(pages)*pageSize; got != want {
			t.Fatalf("decoded database size=%d, want %d", got, want)
		}
		for i, page := range pages {
			if got := db.Bytes()[i*pageSize : (i+1)*pageSize]; !bytes.Equal(got, page) {
				t.Fatalf("page %d data mismatch", i+1)
			}
		}
	})

	t.Run("DefaultDecoderRetainsPageIndex", func(t *testing.T) {
		dec := ltx.NewDecoder(bytes.NewReader(data))
		var db bytes.Buffer
		if err := dec.DecodeDatabaseTo(&db); err != nil {
			t.Fatal(err)
		}
		if got, want := len(dec.PageIndex()), len(pages); got != want {
			t.Fatalf("page index entries=%d, want %d", got, want)
		}
	})

	t.Run("StillValidatesCorruptPageIndex", func(t *testing.T) {
		corrupt := bytes.Clone(data)
		corrupt[len(corrupt)-ltx.TrailerSize-1] ^= 0xFF
		dec := newRestoreDecoder(bytes.NewReader(corrupt))
		if err := dec.DecodeDatabaseTo(io.Discard); err == nil {
			t.Fatal("expected error decoding LTX file with corrupt page index")
		}
	})

	// Overwrite the first index entry's page number so the index no longer
	// matches the decoded pages. This is rejected by the structural index
	// validation in Close, which runs before any checksum comparison, so a
	// pass here proves validation is not skipped when retention is off.
	t.Run("StillValidatesIndexStructure", func(t *testing.T) {
		sizeField := binary.BigEndian.Uint64(data[len(data)-ltx.TrailerSize-8:])
		indexStart := len(data) - ltx.TrailerSize - 8 - int(sizeField)
		if got := data[indexStart]; got != 0x01 {
			t.Fatalf("expected first index entry pgno varint 0x01 at offset %d, got %#x", indexStart, got)
		}

		corrupt := bytes.Clone(data)
		corrupt[indexStart] = 0x03

		dec := newRestoreDecoder(bytes.NewReader(corrupt))
		err := dec.DecodeDatabaseTo(io.Discard)
		if err == nil {
			t.Fatal("expected error decoding LTX file with out-of-order page index")
		}
		if !strings.Contains(err.Error(), "page index") {
			t.Fatalf("expected structural page index error, got: %v", err)
		}

		retainDec := ltx.NewDecoder(bytes.NewReader(corrupt))
		retainErr := retainDec.DecodeDatabaseTo(io.Discard)
		if retainErr == nil {
			t.Fatal("expected error from retaining decoder on same corrupt input")
		}
		if err.Error() != retainErr.Error() {
			t.Fatalf("validation parity broken: retain=false err %q, retain=true err %q", err, retainErr)
		}
	})

	t.Run("StillValidatesPostApplyChecksum", func(t *testing.T) {
		valid := mustBuildChecksummedSnapshotLTX(t, pageSize, pages, 0)
		dec := newRestoreDecoder(bytes.NewReader(valid))
		var db bytes.Buffer
		if err := dec.DecodeDatabaseTo(&db); err != nil {
			t.Fatal(err)
		}
		if dec.PageIndex() != nil {
			t.Fatal("expected nil page index for checksummed snapshot")
		}

		invalid := mustBuildChecksummedSnapshotLTX(t, pageSize, pages, 1<<1)
		dec = newRestoreDecoder(bytes.NewReader(invalid))
		err := dec.DecodeDatabaseTo(io.Discard)
		if err == nil {
			t.Fatal("expected error decoding snapshot with wrong post-apply checksum")
		}
		if !strings.Contains(err.Error(), "post-apply checksum") {
			t.Fatalf("expected post-apply checksum error, got: %v", err)
		}
	})
}

// mustBuildChecksummedSnapshotLTX encodes a snapshot LTX file with checksum
// tracking enabled, XORing xor into the post-apply checksum so callers can
// produce an otherwise-valid file whose post-apply checksum is wrong.
func mustBuildChecksummedSnapshotLTX(tb testing.TB, pageSize uint32, pages [][]byte, xor uint64) []byte {
	tb.Helper()

	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		tb.Fatal(err)
	}

	hdr := ltx.Header{
		Version:   ltx.Version,
		PageSize:  pageSize,
		Commit:    uint32(len(pages)),
		MinTXID:   1,
		MaxTXID:   1,
		Timestamp: time.Now().UnixMilli(),
	}
	if err := enc.EncodeHeader(hdr); err != nil {
		tb.Fatal(err)
	}

	chksum := ltx.ChecksumFlag
	for i, page := range pages {
		pgno := uint32(i + 1)
		if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, page); err != nil {
			tb.Fatal(err)
		}
		chksum = ltx.ChecksumFlag | (chksum ^ ltx.ChecksumPage(pgno, page))
	}

	enc.SetPostApplyChecksum(ltx.ChecksumFlag | (chksum ^ ltx.Checksum(xor)))
	if err := enc.Close(); err != nil {
		tb.Fatal(err)
	}

	return buf.Bytes()
}

func TestNewRestoreCompactor(t *testing.T) {
	const pageSize = 4096
	pages := [][]byte{newSQLiteHeaderPage(pageSize), bytes.Repeat([]byte{0xE5}, pageSize)}
	snapshot := mustBuildSnapshotLTX(t, 1, 1, pageSize, pages)
	update := mustBuildIncrementalLTX(t, 2, 2, pageSize, 2, 0xF6)
	spillDir := t.TempDir()
	var output bytes.Buffer
	writer := &spillObservingWriter{Writer: &output, dir: spillDir}
	c, err := newRestoreCompactor(writer, []io.Reader{bytes.NewReader(snapshot), bytes.NewReader(update)}, spillDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Cleanup(); err != nil {
			t.Error(err)
		}
	})
	c.SetSpillThreshold(1)
	if err := c.Compact(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !writer.observed {
		t.Fatal("compactor never created a spill file in the configured directory")
	}
	dec := newRestoreDecoder(bytes.NewReader(output.Bytes()))
	var db bytes.Buffer
	if err := dec.DecodeDatabaseTo(&db); err != nil {
		t.Fatal(err)
	}
	if got, want := db.Len(), len(pages)*pageSize; got != want {
		t.Fatalf("decoded database size=%d, want %d", got, want)
	}
	if !bytes.Equal(db.Bytes()[pageSize:], bytes.Repeat([]byte{0xF6}, pageSize)) {
		t.Fatal("page 2 does not contain compacted update")
	}
	if err := c.Cleanup(); err != nil {
		t.Fatal(err)
	}
	ents, err := os.ReadDir(spillDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(ents) != 0 {
		t.Fatalf("spill dir not empty after cleanup: %d entries", len(ents))
	}
}

func TestNewRestoreCompactor_ConsumerAbort(t *testing.T) {
	const pageSize = 4096
	pages := [][]byte{newSQLiteHeaderPage(pageSize), bytes.Repeat([]byte{0xA7}, pageSize)}
	snapshot := mustBuildSnapshotLTX(t, 1, 1, pageSize, pages)
	spillDir := t.TempDir()
	pr, pw := io.Pipe()
	abortErr := errors.New("consumer aborted")
	writer := &spillObservingWriter{Writer: pw, dir: spillDir, onSpill: func() { _ = pr.CloseWithError(abortErr) }}
	c, err := newRestoreCompactor(writer, []io.Reader{bytes.NewReader(snapshot)}, spillDir)
	if err != nil {
		t.Fatal(err)
	}
	c.SetSpillThreshold(1)
	done := make(chan error, 1)
	go func() { err := c.Compact(t.Context()); _ = pw.CloseWithError(err); done <- err }()
	_, _ = io.Copy(io.Discard, pr)
	select {
	case err := <-done:
		if !errors.Is(err, abortErr) {
			t.Fatalf("expected consumer abort, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("compactor still blocked after pipe reader closed")
	}
	if !writer.observed {
		t.Fatal("consumer aborted without an existing spill file")
	}
	if err := c.Cleanup(); err != nil {
		t.Fatal(err)
	}
	ents, err := os.ReadDir(spillDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(ents) != 0 {
		t.Fatalf("spill dir not empty after cleanup: %d entries", len(ents))
	}
}

func TestNewRestoreCompactor_InvalidSpillDir(t *testing.T) {
	const pageSize = 4096
	snapshot := mustBuildSnapshotLTX(t, 1, 1, pageSize, [][]byte{newSQLiteHeaderPage(pageSize), make([]byte, pageSize)})
	c, err := newRestoreCompactor(io.Discard, []io.Reader{bytes.NewReader(snapshot)}, filepath.Join(t.TempDir(), "missing"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Cleanup(); err != nil {
			t.Error(err)
		}
	})
	c.SetSpillThreshold(1)
	if err := c.Compact(t.Context()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected spill directory error, got %v", err)
	}
}

type spillObservingWriter struct {
	io.Writer
	dir      string
	observed bool
	onSpill  func()
}

func (w *spillObservingWriter) Write(p []byte) (int, error) {
	if !w.observed {
		entries, err := os.ReadDir(w.dir)
		if err != nil {
			return 0, err
		}
		if len(entries) > 0 {
			w.observed = true
			if w.onSpill != nil {
				w.onSpill()
			}
		}
	}
	return w.Writer.Write(p)
}

func TestApplyLTXFile_Readers(t *testing.T) {
	if i := slices.Index(os.Args, "--follow-reader"); i >= 0 {
		db, err := sql.Open("sqlite", os.Args[i+1])
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		conns := make([]*sql.Conn, 2)
		for j := range conns {
			conns[j], err = db.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer conns[j].Close()
			if _, err := conns[j].ExecContext(context.Background(), "PRAGMA cache_size=2; PRAGMA mmap_size=0; PRAGMA busy_timeout=0"); err != nil {
				t.Fatal(err)
			}
		}
		var lockFile *os.File
		defer func() {
			if lockFile != nil {
				if err := lockFile.Close(); err != nil {
					t.Error(err)
				}
			}
		}()
		scanner := bufio.NewScanner(os.Stdin)
		for scanner.Scan() {
			var index int
			var command string
			if _, err := fmt.Sscanf(scanner.Text(), "%s %d", &command, &index); err != nil {
				t.Fatal(err)
			}
			conn := conns[index]
			var lo, hi int
			var err error
			switch command {
			case "begin":
				_, err = conn.ExecContext(context.Background(), "BEGIN")
				if err == nil {
					err = conn.QueryRowContext(context.Background(), "SELECT min(generation), max(generation) FROM test").Scan(&lo, &hi)
				}
			case "read":
				err = conn.QueryRowContext(context.Background(), "SELECT min(generation), max(generation) FROM test").Scan(&lo, &hi)
			case "end":
				_, err = conn.ExecContext(context.Background(), "ROLLBACK")
			case "lock":
				lockFile, err = os.OpenFile(os.Args[i+1], os.O_RDWR, 0)
				if err == nil {
					err = internal.LockFileExclusive(context.Background(), lockFile)
				}
			case "unlock":
				err = internal.UnlockFile(lockFile)
			case "wal":
				_, err = conn.ExecContext(context.Background(), "PRAGMA journal_mode=WAL")
			default:
				t.Fatalf("unknown command: %s", command)
			}
			message := ""
			if err != nil {
				message = err.Error()
			}
			if err := json.NewEncoder(os.Stdout).Encode(struct {
				Lo, Hi int
				Error  string
			}{lo, hi, message}); err != nil {
				t.Fatal(err)
			}
		}
		if err := scanner.Err(); err != nil {
			t.Fatal(err)
		}
		return
	}
	for _, mode := range []string{"drain", "timeout", "cancel", "pool", "wal", "pending", "deadline", "custom_timeout"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "pool" && runtime.GOOS == "windows" {
				t.Skip("Unix process-wide shared-lock reuse")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			path := filepath.Join(t.TempDir(), "source.db")
			source, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			defer source.Close()
			source.SetMaxOpenConns(1)
			if _, err := source.Exec("PRAGMA page_size=4096; CREATE TABLE test (id INTEGER PRIMARY KEY, generation INTEGER, padding BLOB); WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<128) INSERT INTO test SELECT x, 0, zeroblob(3000) FROM n"); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			f := mustCreateWritableDBFile(t)
			defer f.Close()
			if _, err := f.WriteAt(before, 0); err != nil {
				t.Fatal(err)
			}
			if _, err := source.Exec("UPDATE test SET generation=1"); err != nil {
				t.Fatal(err)
			}
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var pages [][]byte
			for off := 0; off < len(after); off += 4096 {
				pages = append(pages, after[off:off+4096])
			}
			data := mustBuildSnapshotLTX(t, 2, 2, 4096, pages)
			client := &followTestReplicaClient{}
			client.OpenLTXFileFunc = func(context.Context, int, ltx.TXID, ltx.TXID, int64, int64) (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(data)), nil
			}
			r := NewReplicaWithClient(nil, client)
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestApplyLTXFile_Readers$", "--", "--follow-reader", f.Name())
			input, err := cmd.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			output, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := input.Close(); err != nil {
					t.Error(err)
				}
				if err := cmd.Wait(); err != nil {
					t.Errorf("reader: %v: %s", err, stderr.String())
				}
			}()
			decoder := json.NewDecoder(output)
			request := func(command string, index, generation int) {
				t.Helper()
				if _, err := fmt.Fprintf(input, "%s %d\n", command, index); err != nil {
					t.Fatal(err)
				}
				var reply struct {
					Lo, Hi int
					Error  string
				}
				if err := decoder.Decode(&reply); err != nil {
					t.Fatal(err)
				}
				if reply.Error != "" {
					t.Fatalf("%s: %s", command, reply.Error)
				}
				if reply.Lo != generation || reply.Hi != generation {
					t.Fatalf("%s: generations %d..%d, want %d", command, reply.Lo, reply.Hi, generation)
				}
			}
			if mode == "wal" {
				request("wal", 0, 0)
			}
			if mode == "pending" {
				request("lock", 0, 0)
			} else {
				request("begin", 0, 0)
			}
			if mode == "pool" {
				request("begin", 1, 0)
			}
			if mode == "wal" {
				request("end", 0, 0)
			}
			applyCtx, cancelApply := context.WithCancel(ctx)
			defer cancelApply()
			if mode == "deadline" {
				var cancelDeadline context.CancelFunc
				applyCtx, cancelDeadline = context.WithTimeout(applyCtx, 200*time.Millisecond)
				defer cancelDeadline()
			}
			var lockTimeout time.Duration
			if mode == "custom_timeout" {
				lockTimeout = 250 * time.Millisecond
			}
			done := make(chan error, 1)
			start := time.Now()
			go func() {
				done <- r.applyLTXFile(applyCtx, f, &ltx.FileInfo{MinTXID: 2, MaxTXID: 2}, 4096, lockTimeout)
			}()
			time.Sleep(100 * time.Millisecond)
			if mode == "drain" {
				request("read", 0, 0)
				select {
				case err := <-done:
					t.Fatalf("apply completed inside read transaction: %v", err)
				default:
				}
				request("end", 0, 0)
				select {
				case err := <-done:
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal("apply did not finish after reader drained")
				}
				request("read", 0, 1)
				return
			}
			if mode == "cancel" {
				cancelApply()
			}
			var applyErr error
			if mode == "pool" {
				ticker := time.NewTicker(20 * time.Millisecond)
				defer ticker.Stop()
				cycles := 0
			loop:
				for {
					select {
					case applyErr = <-done:
						break loop
					case <-ctx.Done():
						t.Fatal("overlapping pool stalled apply")
					case <-ticker.C:
						index := cycles % 2
						request("end", index, 0)
						request("begin", index, 0)
						cycles++
					}
				}
				if cycles < 5 {
					t.Fatalf("only %d reader turnovers", cycles)
				}
				request("end", 1, 0)
			} else {
				select {
				case applyErr = <-done:
				case <-ctx.Done():
					t.Fatal("apply ignored its wait bound")
				}
			}
			want := context.DeadlineExceeded
			if mode == "cancel" {
				want = context.Canceled
			}
			if !errors.Is(applyErr, want) {
				t.Fatalf("apply error=%v, want %v", applyErr, want)
			}
			elapsed := time.Since(start)
			if (mode == "cancel" || mode == "deadline" || mode == "custom_timeout") && elapsed > time.Second {
				t.Fatalf("cancellation/custom timeout took %s", elapsed)
			}
			if mode != "cancel" && mode != "deadline" && mode != "custom_timeout" && (elapsed < 4*time.Second || elapsed > 7*time.Second) {
				t.Fatalf("lock timeout took %s", elapsed)
			}
			if mode == "pending" {
				request("unlock", 0, 0)
			}
			request("read", 0, 0)
			if mode != "wal" && mode != "pending" {
				request("end", 0, 0)
			}
			request("begin", 0, 0)
			request("end", 0, 0)
			if mode != "wal" {
				if err := r.applyLTXFile(ctx, f, &ltx.FileInfo{MinTXID: 2, MaxTXID: 2}, 4096, 0); err != nil {
					t.Fatalf("retry after releasing readers: %v", err)
				}
				request("read", 0, 1)
			}
		})
	}
}

func TestReplica_Follow_ApplyError(t *testing.T) {
	f := mustCreateWritableDBFile(t)
	defer f.Close()
	if _, err := f.WriteAt(newSQLiteHeaderPage(4096), 0); err != nil {
		t.Fatal(err)
	}
	want := errors.New("apply failure")
	client := &followTestReplicaClient{}
	client.LTXFilesFunc = func(context.Context, int, ltx.TXID, bool) (ltx.FileIterator, error) {
		return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{{MinTXID: 2, MaxTXID: 2}}), nil
	}
	client.OpenLTXFileFunc = func(context.Context, int, ltx.TXID, ltx.TXID, int64, int64) (io.ReadCloser, error) { return nil, want }
	r := NewReplicaWithClient(nil, client)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := r.follow(ctx, f.Name(), 1, time.Millisecond, 0); !errors.Is(err, want) {
		t.Fatalf("follow error=%v, want %v", err, want)
	}
}

type closeErrorFileIterator struct {
	ltx.FileIterator
	err error
}

func (itr closeErrorFileIterator) Close() error {
	return errors.Join(itr.err, itr.FileIterator.Close())
}

func TestReplica_Follow_PartialProgressPersisted(t *testing.T) {
	const pageSize = 4096
	file2 := mustBuildIncrementalLTX(t, 2, 2, pageSize, 2, 0xB2)
	applyErr := errors.New("open failed")
	closeErr := errors.New("iterator close failed")
	for _, tt := range []struct {
		name         string
		cancelOnOpen bool
		failSidecar  bool
		failClose    bool
	}{
		{name: "ApplyError"},
		{name: "Canceled", cancelOnOpen: true},
		{name: "ApplyAndSidecarErrors", failSidecar: true},
		{name: "CanceledAndSidecarError", cancelOnOpen: true, failSidecar: true},
		{name: "CanceledAndIteratorError", cancelOnOpen: true, failClose: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dbPath := filepath.Join(t.TempDir(), "follow.db")
			if err := os.WriteFile(dbPath, newSQLiteHeaderPage(pageSize), 0o600); err != nil {
				t.Fatal(err)
			}
			if tt.failSidecar {
				if err := os.Mkdir(TXIDPath(dbPath), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			client := &followTestReplicaClient{}
			client.LTXFilesFunc = func(context.Context, int, ltx.TXID, bool) (ltx.FileIterator, error) {
				itr := ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{{MinTXID: 2, MaxTXID: 2}, {MinTXID: 3, MaxTXID: 3}})
				if tt.failClose {
					return closeErrorFileIterator{itr, closeErr}, nil
				}
				return itr, nil
			}
			client.OpenLTXFileFunc = func(_ context.Context, _ int, minTXID, _ ltx.TXID, _, _ int64) (io.ReadCloser, error) {
				if minTXID == 2 {
					return io.NopCloser(bytes.NewReader(file2)), nil
				}
				if tt.cancelOnOpen {
					cancel()
					return nil, ctx.Err()
				}
				return nil, applyErr
			}
			err := NewReplicaWithClient(nil, client).follow(ctx, dbPath, 1, time.Millisecond, 0)
			switch {
			case !tt.cancelOnOpen && !errors.Is(err, applyErr):
				t.Fatalf("follow error = %v, want %v", err, applyErr)
			case tt.failClose && !errors.Is(err, closeErr):
				t.Fatalf("follow error = %v, want %v", err, closeErr)
			case tt.cancelOnOpen && !tt.failClose && !tt.failSidecar && err != nil:
				t.Fatalf("follow after cancellation: %v", err)
			}
			if tt.failSidecar {
				if _, ok := errors.AsType[*os.LinkError](err); !ok {
					t.Fatalf("follow error = %v, want sidecar rename error", err)
				}
				return
			}
			if got, err := ReadTXIDFile(dbPath); err != nil || got != 2 {
				t.Fatalf("saved TXID = %s, %v; want 2", got, err)
			}
		})
	}
}

func TestReplica_Follow_GapFillPartialProgress(t *testing.T) {
	const pageSize = 4096
	file := mustBuildIncrementalLTX(t, 2, 3, pageSize, 2, 0xB3)
	closeErr := errors.New("compaction iterator close failed")
	for _, tt := range []struct {
		name   string
		level0 []*ltx.FileInfo
	}{
		{"EmptyLevelZero", nil},
		{"GapAtLevelZero", []*ltx.FileInfo{{MinTXID: 4, MaxTXID: 4}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dbPath := filepath.Join(t.TempDir(), "follow.db")
			if err := os.WriteFile(dbPath, newSQLiteHeaderPage(pageSize), 0o600); err != nil {
				t.Fatal(err)
			}
			client := &followTestReplicaClient{}
			client.LTXFilesFunc = func(_ context.Context, level int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
				if level == 0 {
					return ltx.NewFileInfoSliceIterator(tt.level0), nil
				}
				itr := ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{{Level: 1, MinTXID: 2, MaxTXID: 3}})
				return closeErrorFileIterator{itr, closeErr}, nil
			}
			client.OpenLTXFileFunc = func(context.Context, int, ltx.TXID, ltx.TXID, int64, int64) (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(file)), nil
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if err := NewReplicaWithClient(nil, client).follow(ctx, dbPath, 1, time.Millisecond, 0); !errors.Is(err, closeErr) {
				t.Fatalf("follow error = %v, want %v", err, closeErr)
			}
			if got, err := ReadTXIDFile(dbPath); err != nil || got != 3 {
				t.Fatalf("saved TXID = %s, %v; want 3", got, err)
			}
		})
	}
}

type followSpoolReader struct {
	io.Reader
	close func() error
}

func (r followSpoolReader) Close() error { return r.close() }

func TestApplyLTXFile_Spool(t *testing.T) {
	const pageSize = 4096
	for _, storage := range []string{"Memory", "Disk"} {
		t.Run(storage, func(t *testing.T) {
			pages := [][]byte{newSQLiteHeaderPage(pageSize)}
			if storage == "Disk" {
				random := rand.NewChaCha8([32]byte{})
				for range followMemorySpoolLimit/pageSize + 2 {
					page := make([]byte, pageSize)
					_, _ = random.Read(page)
					pages = append(pages, page)
				}
			}
			valid := mustBuildSnapshotLTX(t, 2, 2, pageSize, pages)
			corrupt := bytes.Clone(valid)
			corrupt[len(corrupt)-1] ^= 0xff
			for _, tc := range []struct {
				name string
				data []byte
			}{
				{"Valid", valid},
				{"CorruptChecksum", corrupt},
				{"TruncatedStream", valid[:len(valid)-8]},
			} {
				t.Run(tc.name, func(t *testing.T) {
					wantDisk := storage == "Disk"
					if (len(tc.data) > followMemorySpoolLimit) != wantDisk {
						t.Fatalf("unexpected fixture size %d", len(tc.data))
					}
					dir := t.TempDir()
					dbPath := filepath.Join(dir, "follower.db")
					original := bytes.Repeat([]byte{0xab}, pageSize*2)
					if err := os.WriteFile(dbPath, original, 0o600); err != nil {
						t.Fatal(err)
					}
					f, err := os.OpenFile(dbPath, os.O_RDWR, 0)
					if err != nil {
						t.Fatal(err)
					}
					defer f.Close()

					closed := false
					client := &followTestReplicaClient{}
					client.OpenLTXFileFunc = func(context.Context, int, ltx.TXID, ltx.TXID, int64, int64) (io.ReadCloser, error) {
						return followSpoolReader{bytes.NewReader(tc.data), func() error {
							closed = true
							if tc.name == "Valid" {
								entries, err := os.ReadDir(dir)
								if err != nil {
									return err
								}
								if wantDisk && (len(entries) != 2 || !strings.HasPrefix(entries[0].Name(), followSpoolPrefix(dbPath))) {
									t.Errorf("expected disk spool beside database, got %v", entries)
								} else if !wantDisk && len(entries) != 1 {
									t.Errorf("unexpected disk spool: %v", entries)
								}
							}
							return nil
						}}, nil
					}
					r := NewReplicaWithClient(nil, client)
					err = r.applyLTXFile(t.Context(), f, &ltx.FileInfo{MinTXID: 2, MaxTXID: 2}, pageSize, 0)
					if (err == nil) != (tc.name == "Valid") || !closed {
						t.Fatalf("apply error=%v, reader closed=%t", err, closed)
					}
					got, err := os.ReadFile(dbPath)
					if err != nil {
						t.Fatal(err)
					}
					if tc.name == "Valid" {
						if len(got) != len(pages)*pageSize || !bytes.Equal(got[:24], pages[0][:24]) || !bytes.Equal(got[pageSize:], bytes.Join(pages[1:], nil)) {
							t.Fatal("applied database does not match LTX pages")
						}
					} else if !bytes.Equal(got, original) {
						t.Fatal("invalid LTX stream modified database")
					}
					if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 {
						t.Fatalf("after apply: entries=%v, err=%v", entries, err)
					}
				})
			}
		})
	}
}

func TestReplica_Follow_Startup(t *testing.T) {
	for _, wal := range []string{"Absent", "Empty", "NonEmpty"} {
		t.Run(wal, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "follow[1].db")
			page := newSQLiteHeaderPage(4096)
			page[18], page[19] = 2, 2
			if err := os.WriteFile(path, page, 0o600); err != nil {
				t.Fatal(err)
			}
			if wal != "Absent" {
				var data []byte
				if wal == "NonEmpty" {
					data = []byte("stale frames")
				}
				if err := os.WriteFile(path+"-wal", data, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			orphan := followSpoolPrefix(path) + "123.ltx"
			keep := []string{followSpoolPrefix("other.db") + "456.ltx", ".litestream-follow-789.ltx", orphan + ".bak", "unrelated"}
			for _, name := range append(slices.Clone(keep), orphan) {
				if err := os.WriteFile(filepath.Join(dir, name), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			polled := false
			client := &followTestReplicaClient{}
			client.LTXFilesFunc = func(context.Context, int, ltx.TXID, bool) (ltx.FileIterator, error) {
				polled = true
				cancel()
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
			err := NewReplicaWithClient(nil, client).follow(ctx, path, 1, time.Millisecond, 0)
			if wal == "NonEmpty" {
				if err == nil || !strings.Contains(err.Error(), "non-empty WAL") || polled {
					t.Fatalf("follow error=%v, polled=%t", err, polled)
				}
				if data, err := os.ReadFile(path); err != nil || !bytes.Equal(data, page) {
					t.Fatalf("expected unchanged database, read error=%v", err)
				}
				return
			}
			if err != nil || !polled {
				t.Fatalf("follow error=%v, polled=%t", err, polled)
			}
			if _, err := os.Stat(filepath.Join(dir, orphan)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("stat orphan: %v", err)
			}
			for _, name := range keep {
				if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestReplica_Follow_NormalizesWALHeaderOnResume(t *testing.T) {
	const pageSize = 4096

	dbPath := filepath.Join(t.TempDir(), "follower.db")
	page1 := newSQLiteHeaderPage(pageSize)
	page1[18], page1[19] = 0x02, 0x02 // Simulate pre-fix follower DB in WAL mode.
	if err := os.WriteFile(dbPath, page1, 0o600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	client := &followTestReplicaClient{}
	client.LTXFilesFunc = func(_ context.Context, level int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
		cancel()
		if level == 0 {
			return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{{Level: 0, MinTXID: 1, MaxTXID: 1}}), nil
		}
		return ltx.NewFileInfoSliceIterator(nil), nil
	}

	if err := NewReplicaWithClient(nil, client).follow(ctx, dbPath, 1, time.Millisecond, 0); err != nil {
		t.Fatalf("follow error = %v, want nil", err)
	}

	got, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if got[18] != 0x01 || got[19] != 0x01 {
		t.Fatalf("journal mode bytes after resume = %#x,%#x, want 0x01,0x01", got[18], got[19])
	}
}

func TestReplica_CalcPos(t *testing.T) {
	l0 := func(txIDs ...ltx.TXID) []*ltx.FileInfo {
		infos := make([]*ltx.FileInfo, 0, len(txIDs))
		for _, txID := range txIDs {
			infos = append(infos, &ltx.FileInfo{Level: 0, MinTXID: txID, MaxTXID: txID})
		}
		return infos
	}

	for _, tt := range []struct {
		name         string
		l1           []*ltx.FileInfo
		l0           []*ltx.FileInfo
		want         ltx.TXID
		wantSeek     ltx.TXID
		wantAboveGap []ltx.TXID
	}{
		{name: "Empty"},
		{name: "NoGapResumesAtMax", l0: l0(1, 2, 3), want: 3},
		{name: "EmptyL1InteriorGapStopsBeforeGap", l0: l0(1, 2, 4, 5), want: 2, wantAboveGap: []ltx.TXID{4, 5}},
		{name: "EmptyL1LeadingFilesAcceptedAsIs", l0: l0(3, 4, 5), want: 5},
		{name: "L0BelowL1Ignored", l1: []*ltx.FileInfo{{Level: 1, MinTXID: 1, MaxTXID: 3}}, l0: l0(1, 2, 3), want: 3, wantSeek: 4},
		{name: "GapAboveL1BoundaryResumesAtL1", l1: []*ltx.FileInfo{{Level: 1, MinTXID: 1, MaxTXID: 3}}, l0: l0(1, 2, 3, 5, 6), want: 3, wantSeek: 4, wantAboveGap: []ltx.TXID{5, 6}},
		{name: "InteriorGapAboveL1StopsBeforeGap", l1: []*ltx.FileInfo{{Level: 1, MinTXID: 1, MaxTXID: 3}}, l0: l0(4, 5, 7), want: 5, wantSeek: 4, wantAboveGap: []ltx.TXID{7}},
		{name: "UnsortedListingWithGap", l0: l0(4, 1, 2), want: 2, wantAboveGap: []ltx.TXID{4}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var gotSeek ltx.TXID
			client := &followTestReplicaClient{}
			client.LTXFilesFunc = func(_ context.Context, level int, seek ltx.TXID, _ bool) (ltx.FileIterator, error) {
				switch level {
				case 0:
					gotSeek = seek
					return ltx.NewFileInfoSliceIterator(tt.l0), nil
				case 1:
					return ltx.NewFileInfoSliceIterator(tt.l1), nil
				default:
					return ltx.NewFileInfoSliceIterator(nil), nil
				}
			}

			r := NewReplicaWithClient(nil, client)
			pos, l0Files, err := r.calcPos(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if got := pos.TXID; got != tt.want {
				t.Fatalf("pos=%s, want %s", got, tt.want)
			}
			if gotSeek != tt.wantSeek {
				t.Fatalf("l0 seek=%s, want %s", gotSeek, tt.wantSeek)
			}
			var gotAboveGap []ltx.TXID
			for _, f := range l0Files {
				gotAboveGap = append(gotAboveGap, f.MinTXID)
			}
			if !slices.Equal(gotAboveGap, tt.wantAboveGap) {
				t.Fatalf("l0Files=%v, want %v", gotAboveGap, tt.wantAboveGap)
			}
		})
	}

	t.Run("L0ListingErrorPropagates", func(t *testing.T) {
		want := errors.New("level 0 listing failed")
		client := &followTestReplicaClient{}
		client.LTXFilesFunc = func(_ context.Context, level int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
			if level == 0 {
				return &errorFileIterator{closeErr: want}, nil
			}
			return ltx.NewFileInfoSliceIterator(nil), nil
		}

		r := NewReplicaWithClient(nil, client)
		if _, _, err := r.calcPos(t.Context()); !errors.Is(err, want) {
			t.Fatalf("err=%v, want %v", err, want)
		}
	})

	t.Run("UnattachedDBFallsBackToReplica", func(t *testing.T) {
		client := &followTestReplicaClient{}
		client.LTXFilesFunc = func(_ context.Context, level int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
			if level == 1 {
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{{Level: 1, MinTXID: 1, MaxTXID: 5}}), nil
			}
			return ltx.NewFileInfoSliceIterator(nil), nil
		}

		// db.Replica is intentionally left nil to ensure calcPos does not panic.
		db := NewDB(filepath.Join(t.TempDir(), "db"))
		r := NewReplicaWithClient(db, client)
		pos, _, err := r.calcPos(t.Context())
		if err != nil {
			t.Fatalf("calcPos() error = %v", err)
		}
		if pos.TXID != 5 {
			t.Fatalf("pos=%s, want 5", pos.TXID)
		}
	})

	t.Run("DifferentAttachedReplicaFallsBackToSelf", func(t *testing.T) {
		otherClient := &followTestReplicaClient{}
		otherClient.LTXFilesFunc = func(_ context.Context, level int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
			if level == 1 {
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{{Level: 1, MinTXID: 1, MaxTXID: 99}}), nil
			}
			return ltx.NewFileInfoSliceIterator(nil), nil
		}

		selfClient := &followTestReplicaClient{}
		selfClient.LTXFilesFunc = func(_ context.Context, level int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
			if level == 1 {
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{{Level: 1, MinTXID: 1, MaxTXID: 7}}), nil
			}
			return ltx.NewFileInfoSliceIterator(nil), nil
		}

		db := NewDB(filepath.Join(t.TempDir(), "db"))
		db.Replica = NewReplicaWithClient(db, otherClient)
		r := NewReplicaWithClient(db, selfClient)

		pos, _, err := r.calcPos(t.Context())
		if err != nil {
			t.Fatalf("calcPos() error = %v", err)
		}
		if pos.TXID != 7 {
			t.Fatalf("pos=%s, want 7 (must query self, not db.Replica)", pos.TXID)
		}
	})

	t.Run("AttachedDBPopulatesAndReusesL1Cache", func(t *testing.T) {
		var l1Calls int
		client := &followTestReplicaClient{}
		client.LTXFilesFunc = func(_ context.Context, level int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
			if level == 1 {
				l1Calls++
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{{Level: 1, MinTXID: 1, MaxTXID: 5}}), nil
			}
			return ltx.NewFileInfoSliceIterator(nil), nil
		}

		db := NewDB(filepath.Join(t.TempDir(), "db"))
		r := NewReplicaWithClient(db, client)
		db.Replica = r

		pos, _, err := r.calcPos(t.Context())
		if err != nil {
			t.Fatalf("calcPos() error = %v", err)
		}
		if pos.TXID != 5 {
			t.Fatalf("pos=%s, want 5", pos.TXID)
		}

		info, err := db.MaxLTXFileInfo(t.Context(), 1)
		if err != nil {
			t.Fatalf("MaxLTXFileInfo(1) error = %v", err)
		}
		if info.MaxTXID != 5 {
			t.Fatalf("cached MaxTXID=%s, want 5", info.MaxTXID)
		}
		if l1Calls != 1 {
			t.Fatalf("L1 LTXFiles calls = %d, want 1", l1Calls)
		}
	})
}

type gapHealRecordingClient struct {
	*testReplicaClient
	l0ListCalls int
	l0Writes    []ltx.TXID
	failTXID    ltx.TXID
	failErr     error
}

func (c *gapHealRecordingClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	if level == 0 {
		c.l0ListCalls++
	}
	return c.testReplicaClient.LTXFiles(ctx, level, seek, useMetadata)
}

func (c *gapHealRecordingClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if level == 0 {
		if c.failErr != nil && minTXID == c.failTXID {
			return nil, c.failErr
		}
		c.l0Writes = append(c.l0Writes, minTXID)
	}
	return c.testReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
}

func (c *gapHealRecordingClient) DeleteLTXFiles(_ context.Context, infos []*ltx.FileInfo) error {
	for _, info := range infos {
		path := filepath.Join(c.dir, fmt.Sprintf("l%d", info.Level), ltx.FormatFilename(info.MinTXID, info.MaxTXID))
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

func setupGapHealInternalDB(t *testing.T, txCount int) (*DB, *Replica, *gapHealRecordingClient, ltx.TXID) {
	t.Helper()

	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	client := &gapHealRecordingClient{testReplicaClient: &testReplicaClient{dir: t.TempDir()}}
	r := NewReplicaWithClient(db, client)
	r.MonitorEnabled = false
	db.Replica = r
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	})

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqldb.Close() })

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY);`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	for range txCount - 1 {
		if _, err := sqldb.Exec(`INSERT INTO t DEFAULT VALUES;`); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	dpos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	if int(dpos.TXID) < txCount {
		t.Fatalf("db txid=%s, want at least %d", dpos.TXID, txCount)
	}

	// Reset counters after initial sync.
	client.l0ListCalls = 0
	client.l0Writes = nil

	return db, r, client, dpos.TXID
}

func TestReplica_SyncOnce_GapHealLimitedBatches(t *testing.T) {
	_, r, client, maxTXID := setupGapHealInternalDB(t, 6)

	// Delete two non-adjacent interior L0 files so remote has two gaps
	// with existing files between and after them.
	gap1 := maxTXID - 3
	gap2 := maxTXID - 1
	if err := client.DeleteLTXFiles(t.Context(), []*ltx.FileInfo{
		{Level: 0, MinTXID: gap1, MaxTXID: gap1},
		{Level: 0, MinTXID: gap2, MaxTXID: gap2},
	}); err != nil {
		t.Fatal(err)
	}

	r.InvalidatePos()

	// Batch 1 (limit 1): uploads gap1, skips the existing file between gaps,
	// then stops at gap2 while retaining remoteL0Files for the next batch.
	result, err := r.syncOnce(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if !result.synced || !result.limited {
		t.Fatalf("batch 1 result=%+v, want synced=true limited=true", result)
	}
	if got, want := r.Pos().TXID, gap2-1; got != want {
		t.Fatalf("batch 1 pos=%s, want %s", got, want)
	}
	if !slices.Equal(client.l0Writes, []ltx.TXID{gap1}) {
		t.Fatalf("batch 1 writes=%v, want [%s]", client.l0Writes, gap1)
	}
	if len(r.remoteL0Files) == 0 {
		t.Fatal("expected remoteL0Files to be retained across limited batch")
	}

	// Batch 2 (limit 1): reuses retained remoteL0Files without re-listing,
	// uploads gap2, skips maxTXID, and clears remoteL0Files on catch-up.
	result, err = r.syncOnce(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if !result.synced || result.limited {
		t.Fatalf("batch 2 result=%+v, want synced=true limited=false", result)
	}
	if got, want := r.Pos().TXID, maxTXID; got != want {
		t.Fatalf("batch 2 pos=%s, want %s", got, want)
	}
	if !slices.Equal(client.l0Writes, []ltx.TXID{gap1, gap2}) {
		t.Fatalf("total writes=%v, want [%s %s]", client.l0Writes, gap1, gap2)
	}
	if got, want := client.l0ListCalls, 1; got != want {
		t.Fatalf("L0 list calls=%d, want %d", got, want)
	}
	if r.remoteL0Files != nil {
		t.Fatalf("expected remoteL0Files to be cleared after catch-up, got %d entries", len(r.remoteL0Files))
	}
}

func TestReplica_SyncOnce_GapHealClearsListingOnError(t *testing.T) {
	_, r, client, maxTXID := setupGapHealInternalDB(t, 6)

	gap1 := maxTXID - 3
	gap2 := maxTXID - 1
	if err := client.DeleteLTXFiles(t.Context(), []*ltx.FileInfo{
		{Level: 0, MinTXID: gap1, MaxTXID: gap1},
		{Level: 0, MinTXID: gap2, MaxTXID: gap2},
	}); err != nil {
		t.Fatal(err)
	}

	writeErr := errors.New("transient upload failure")
	client.failTXID = gap2
	client.failErr = writeErr

	r.InvalidatePos()
	_, err := r.syncOnce(t.Context(), 0)
	if !errors.Is(err, writeErr) {
		t.Fatalf("err=%v, want %v", err, writeErr)
	}
	if !r.Pos().IsZero() {
		t.Fatalf("expected zero pos after error, got %s", r.Pos())
	}
	if r.remoteL0Files != nil {
		t.Fatalf("expected remoteL0Files to be cleared on error, got %d entries", len(r.remoteL0Files))
	}

	// Retry succeeds by re-listing L0 and uploading only the remaining gap.
	client.failErr = nil
	result, err := r.syncOnce(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if !result.synced || result.limited {
		t.Fatalf("retry result=%+v, want synced=true limited=false", result)
	}
	if got, want := r.Pos().TXID, maxTXID; got != want {
		t.Fatalf("retry pos=%s, want %s", got, want)
	}
	if !slices.Equal(client.l0Writes, []ltx.TXID{gap1, gap2}) {
		t.Fatalf("total writes=%v, want [%s %s]", client.l0Writes, gap1, gap2)
	}
	if got, want := client.l0ListCalls, 2; got != want {
		t.Fatalf("L0 list calls=%d, want %d", got, want)
	}
	if r.remoteL0Files != nil {
		t.Fatalf("expected remoteL0Files to be cleared after retry catch-up, got %d entries", len(r.remoteL0Files))
	}
}

func TestCompactor_Compact_SourceListingError(t *testing.T) {
	want := errors.New("source listing failed")
	client := &followTestReplicaClient{}
	client.LTXFilesFunc = func(_ context.Context, level int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
		if level == 0 {
			return &errorFileIterator{closeErr: want}, nil
		}
		return ltx.NewFileInfoSliceIterator(nil), nil
	}
	if _, err := NewCompactor(client, nil).Compact(t.Context(), 1); !errors.Is(err, want) {
		t.Fatalf("compaction error=%v, want %v", err, want)
	}
}

func TestReplica_CalcPosSnapshotWarnsOnce(t *testing.T) {
	client := &followTestReplicaClient{}
	client.LTXFilesFunc = func(_ context.Context, level int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
		var infos []*ltx.FileInfo
		switch level {
		case 0:
			infos = []*ltx.FileInfo{{Level: 0, MinTXID: 6, MaxTXID: 6}}
		case 1:
			infos = []*ltx.FileInfo{{Level: 1, MinTXID: 1, MaxTXID: 2}}
		case SnapshotLevel:
			infos = []*ltx.FileInfo{{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 5}}
		}
		return ltx.NewFileInfoSliceIterator(infos), nil
	}
	var logs bytes.Buffer
	db := NewDB(filepath.Join(t.TempDir(), "test.db"))
	db.SetLogger(slog.New(slog.NewTextHandler(&logs, nil)).With(LogKeyDB, "test.db"))
	r := NewReplicaWithClient(db, client)
	for range 3 {
		pos, _, err := r.calcPos(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if pos.TXID != 6 {
			t.Fatalf("pos=%s", pos.TXID)
		}
	}
	if n := strings.Count(logs.String(), "historical continuity abandoned"); n != 1 {
		t.Fatalf("warning count=%d: %s", n, logs.String())
	}
	if n := strings.Count(logs.String(), "db=test.db"); n != 1 {
		t.Fatalf("db attribute count=%d: %s", n, logs.String())
	}
	for _, field := range []string{"level=WARN", "db=test.db", "src_level=0", "dst_level=9", "expected_txid=0000000000000003", "actual_txid=0000000000000006", "snapshot_max_txid=0000000000000005", "retired_min_txid=0000000000000003", "retired_max_txid=0000000000000005", "local healing unavailable"} {
		if !strings.Contains(logs.String(), field) {
			t.Fatalf("missing %q: %s", field, logs.String())
		}
	}
}

func TestReplica_CalcPosPeriodicSnapshotDoesNotSkipIncrements(t *testing.T) {
	t.Run("EmptyL0ReturnsBaseTXID1", func(t *testing.T) {
		client := &followTestReplicaClient{}
		client.LTXFilesFunc = func(_ context.Context, level int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
			if level == SnapshotLevel {
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 5}}), nil
			}
			return ltx.NewFileInfoSliceIterator(nil), nil
		}

		r := NewReplicaWithClient(nil, client)
		pos, l0Files, err := r.calcPos(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if pos.TXID != 1 {
			t.Fatalf("pos=%s, want 1 (periodic L9 snapshot must not skip increments 2..5)", pos.TXID)
		}
		if len(l0Files) != 0 {
			t.Fatalf("l0Files=%v, want empty", l0Files)
		}
	})

	t.Run("LocalTX2StillHealedDespitePeriodicL9Snapshot", func(t *testing.T) {
		db := NewDB(filepath.Join(t.TempDir(), "test.db"))
		if err := os.MkdirAll(db.LTXLevelDir(0), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(db.LTXPath(0, 2, 2), []byte("stub"), 0o600); err != nil {
			t.Fatal(err)
		}

		client := &followTestReplicaClient{}
		client.LTXFilesFunc = func(_ context.Context, level int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
			switch level {
			case 0:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 0, MinTXID: 3, MaxTXID: 3},
					{Level: 0, MinTXID: 4, MaxTXID: 4},
				}), nil
			case SnapshotLevel:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 5}}), nil
			default:
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
		}

		r := NewReplicaWithClient(db, client)
		pos, l0Files, err := r.calcPos(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if pos.TXID != 1 {
			t.Fatalf("pos=%s, want 1", pos.TXID)
		}
		if len(l0Files) != 2 || l0Files[0].MinTXID != 3 || l0Files[1].MinTXID != 4 {
			t.Fatalf("l0Files=%v, want [3, 4]", l0Files)
		}
	})
}

func TestRestoreInputBufferSizes(t *testing.T) {
	t.Run("CapsByMaxAndFileSize", func(t *testing.T) {
		infos := []*ltx.FileInfo{
			{Size: 100 << 20}, // large snapshot -> capped at 64 KiB
			{Size: 4096},      // small incremental -> capped at file size
		}
		got := restoreInputBufferSizes(infos)
		want := []int{restoreInputMaxBufferSize, 4096}
		if !slices.Equal(got, want) {
			t.Fatalf("got=%v, want %v", got, want)
		}
	})

	t.Run("BoundsLongRestorePlans", func(t *testing.T) {
		// 1 large snapshot + 1,000 large incrementals would be 64 MiB unbounded.
		infos := make([]*ltx.FileInfo, 1001)
		for i := range infos {
			infos[i] = &ltx.FileInfo{Size: 10 << 20}
		}
		got := restoreInputBufferSizes(infos)
		var total int64
		for _, sz := range got {
			if sz <= 0 || sz > restoreInputMaxBufferSize {
				t.Fatalf("unexpected buffer size %d", sz)
			}
			total += int64(sz)
		}
		if total > restoreInputBufferBudget {
			t.Fatalf("total input buffer memory %d exceeds budget %d", total, restoreInputBufferBudget)
		}
	})

	t.Run("ProportionalScalingPreservesLargerSnapshot", func(t *testing.T) {
		// 1 large snapshot + 2,000 8 KiB incrementals -> snapshot keeps larger buffer than incrementals.
		infos := make([]*ltx.FileInfo, 2001)
		infos[0] = &ltx.FileInfo{Size: 200 << 20}
		for i := 1; i < len(infos); i++ {
			infos[i] = &ltx.FileInfo{Size: 8192}
		}
		got := restoreInputBufferSizes(infos)
		var total int64
		for _, sz := range got {
			total += int64(sz)
		}
		if total > restoreInputBufferBudget {
			t.Fatalf("total=%d exceeds budget %d", total, restoreInputBufferBudget)
		}
		if got[0] <= got[1] {
			t.Fatalf("snapshot buffer %d should exceed incremental buffer %d", got[0], got[1])
		}
	})

	t.Run("SkipsSubMinimumBuffers", func(t *testing.T) {
		// 300,000 files * 64 KiB exceeds budget so per-file scaled size < 16 -> skipped (0).
		infos := make([]*ltx.FileInfo, 300_000)
		info := &ltx.FileInfo{Size: 64 << 10}
		for i := range infos {
			infos[i] = info
		}
		got := restoreInputBufferSizes(infos)
		for i, sz := range got {
			if sz != 0 {
				t.Fatalf("sizes[%d]=%d, want 0", i, sz)
			}
		}
	})
}

type shortReadCloser struct {
	r        io.Reader
	maxChunk int
}

func (s *shortReadCloser) Read(p []byte) (int, error) {
	if len(p) > s.maxChunk {
		p = p[:s.maxChunk]
	}
	return s.r.Read(p)
}

func (s *shortReadCloser) Close() error { return nil }

type preBufferedReadCloser struct {
	*bufio.Reader
	closed bool
}

func (p *preBufferedReadCloser) Close() error {
	p.closed = true
	return nil
}

type failAfterNWriter struct {
	w         io.Writer
	failAfter int
	written   int
	err       error
}

func (f *failAfterNWriter) Write(p []byte) (int, error) {
	if f.written >= f.failAfter {
		return 0, f.err
	}
	rem := f.failAfter - f.written
	if len(p) > rem {
		n, _ := f.w.Write(p[:rem])
		f.written += n
		return n, f.err
	}
	n, err := f.w.Write(p)
	f.written += n
	return n, err
}

type blockingReadCloser struct {
	ctx     context.Context
	prefix  []byte
	offset  int
	blocked chan struct{}
	once    bool
}

func (b *blockingReadCloser) Read(p []byte) (int, error) {
	if b.offset < len(b.prefix) {
		n := copy(p, b.prefix[b.offset:])
		b.offset += n
		return n, nil
	}
	if !b.once {
		b.once = true
		close(b.blocked)
	}
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (b *blockingReadCloser) Close() error { return nil }

func TestReplica_RestorePlan_BufferedIO(t *testing.T) {
	const pageSize = 4096

	t.Run("ShortReadsAndPreBufferedReaders", func(t *testing.T) {
		pages := [][]byte{
			newSQLiteHeaderPage(pageSize),
			bytes.Repeat([]byte{0x11}, pageSize),
			bytes.Repeat([]byte{0x22}, pageSize),
		}
		snap := mustBuildSnapshotLTX(t, 1, 1, pageSize, pages)
		inc := mustBuildIncrementalLTX(t, 2, 2, pageSize, 3, 0x99)
		fixtures := map[string][]byte{
			ltxFixtureKey(SnapshotLevel, 1, 1): snap,
			ltxFixtureKey(0, 2, 2):             inc,
		}
		infos := []*ltx.FileInfo{
			{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 1, Size: int64(len(snap))},
			{Level: 0, MinTXID: 2, MaxTXID: 2, Size: int64(len(inc))},
		}

		for _, mode := range []string{"short_reads", "pre_buffered"} {
			t.Run(mode, func(t *testing.T) {
				preBufCh := make(chan *preBufferedReadCloser, len(infos))
				client := &followTestReplicaClient{
					OpenLTXFileFunc: func(_ context.Context, level int, minTXID, maxTXID ltx.TXID, offset, _ int64) (io.ReadCloser, error) {
						data, ok := fixtures[ltxFixtureKey(level, minTXID, maxTXID)]
						if !ok {
							return nil, os.ErrNotExist
						}
						r := bytes.NewReader(data[offset:])
						if mode == "short_reads" {
							return &shortReadCloser{r: r, maxChunk: 7}, nil
						}
						pb := &preBufferedReadCloser{Reader: bufio.NewReaderSize(r, 256*1024)}
						preBufCh <- pb
						return pb, nil
					},
				}
				r := NewReplicaWithClient(nil, client)
				var out bytes.Buffer
				if err := r.restorePlanTo(t.Context(), &out, t.TempDir(), infos); err != nil {
					t.Fatalf("restorePlanTo: %v", err)
				}
				if got, want := out.Len(), len(pages)*pageSize; got != want {
					t.Fatalf("output size=%d, want %d", got, want)
				}
				if !bytes.Equal(out.Bytes()[:pageSize], pages[0]) {
					t.Fatal("page 1 mismatch")
				}
				if !bytes.Equal(out.Bytes()[pageSize:2*pageSize], pages[1]) {
					t.Fatal("page 2 mismatch")
				}
				if !bytes.Equal(out.Bytes()[2*pageSize:3*pageSize], bytes.Repeat([]byte{0x99}, pageSize)) {
					t.Fatal("page 3 does not contain incremental update")
				}
				close(preBufCh)
				for pb := range preBufCh {
					if !pb.closed {
						t.Fatal("pre-buffered reader was not closed")
					}
				}
			})
		}
	})

	t.Run("OutputFlushFailure", func(t *testing.T) {
		// Small DB fits entirely within restoreOutputBufferSize (256 KiB), so
		// DecodeDatabaseTo writes only to bufio.Writer and the error surfaces
		// exclusively during out.Flush().
		pages := [][]byte{
			newSQLiteHeaderPage(pageSize),
			bytes.Repeat([]byte{0xAA}, pageSize),
		}
		snap := mustBuildSnapshotLTX(t, 1, 1, pageSize, pages)
		client := &followTestReplicaClient{
			OpenLTXFileFunc: func(_ context.Context, level int, minTXID, maxTXID ltx.TXID, offset, _ int64) (io.ReadCloser, error) {
				if level == SnapshotLevel && minTXID == 1 && maxTXID == 1 {
					return io.NopCloser(bytes.NewReader(snap[offset:])), nil
				}
				return nil, os.ErrNotExist
			},
		}
		infos := []*ltx.FileInfo{
			{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 1, Size: int64(len(snap))},
		}
		r := NewReplicaWithClient(nil, client)
		flushErr := errors.New("disk full on flush")
		w := &failAfterNWriter{w: io.Discard, failAfter: 0, err: flushErr}
		err := r.restorePlanTo(t.Context(), w, t.TempDir(), infos)
		if !errors.Is(err, flushErr) {
			t.Fatalf("expected flush error %v, got: %v", flushErr, err)
		}
	})

	t.Run("EarlyDecoderExitUnblocksProducer", func(t *testing.T) {
		// Build a snapshot larger than 2 * restorePipeBufferSize so the
		// producer must block on pw.Write when the consumer exits early.
		const numPages = 300 // ~1.2 MiB uncompressed, >512 KiB compressed with random payload
		rng := rand.New(rand.NewPCG(1, 2))
		pages := make([][]byte, numPages)
		pages[0] = newSQLiteHeaderPage(pageSize)
		for i := 1; i < numPages; i++ {
			p := make([]byte, pageSize)
			for j := 0; j < len(p); j += 8 {
				binary.LittleEndian.PutUint64(p[j:j+8], rng.Uint64())
			}
			pages[i] = p
		}
		snap := mustBuildSnapshotLTX(t, 1, 1, pageSize, pages)
		client := &followTestReplicaClient{
			OpenLTXFileFunc: func(_ context.Context, level int, minTXID, maxTXID ltx.TXID, offset, _ int64) (io.ReadCloser, error) {
				if level == SnapshotLevel && minTXID == 1 && maxTXID == 1 {
					return io.NopCloser(bytes.NewReader(snap[offset:])), nil
				}
				return nil, os.ErrNotExist
			},
		}
		infos := []*ltx.FileInfo{
			{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 1, Size: int64(len(snap))},
		}
		r := NewReplicaWithClient(nil, client)
		spillDir := t.TempDir()
		writeErr := errors.New("injected write error")
		// Fail on the first flush of the output buffer (mid-stream).
		w := &failAfterNWriter{w: io.Discard, failAfter: 4096, err: writeErr}

		done := make(chan error, 1)
		go func() {
			done <- r.restorePlanTo(t.Context(), w, spillDir, infos)
		}()

		select {
		case err := <-done:
			if !errors.Is(err, writeErr) {
				t.Fatalf("expected writeErr, got: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("restorePlanTo hung after early decoder exit")
		}

		entries, err := os.ReadDir(spillDir)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Fatalf("spill dir not clean after early exit: %d entries", len(entries))
		}
	})

	t.Run("ContextCancellation", func(t *testing.T) {
		pages := [][]byte{
			newSQLiteHeaderPage(pageSize),
			bytes.Repeat([]byte{0xBB}, pageSize),
		}
		snap := mustBuildSnapshotLTX(t, 1, 1, pageSize, pages)
		blocked := make(chan struct{})
		client := &followTestReplicaClient{
			OpenLTXFileFunc: func(ctx context.Context, _ int, _, _ ltx.TXID, _ int64, _ int64) (io.ReadCloser, error) {
				return &blockingReadCloser{
					ctx:     ctx,
					prefix:  snap[:ltx.HeaderSize],
					blocked: blocked,
				}, nil
			},
		}
		client.LTXFilesFunc = func(_ context.Context, level int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
			if level == SnapshotLevel {
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 1, Size: int64(len(snap)), CreatedAt: time.Now()},
				}), nil
			}
			return ltx.NewFileInfoSliceIterator(nil), nil
		}

		ctx, cancel := context.WithCancel(t.Context())
		outPath := filepath.Join(t.TempDir(), "restored.db")
		r := NewReplicaWithClient(nil, client)

		errCh := make(chan error, 1)
		go func() {
			errCh <- r.Restore(ctx, RestoreOptions{OutputPath: outPath})
		}()

		select {
		case <-blocked:
		case <-time.After(5 * time.Second):
			cancel()
			t.Fatal("timed out waiting for restore reader to block")
		}
		cancel()

		select {
		case err := <-errCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("expected context.Canceled, got: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Restore did not exit after context cancellation")
		}

		if _, err := os.Stat(outPath); !os.IsNotExist(err) {
			t.Fatalf("incomplete output published at %s", outPath)
		}
		if _, err := os.Stat(outPath + ".tmp"); !os.IsNotExist(err) {
			t.Fatalf("temp file left behind at %s.tmp", outPath)
		}
	})

	t.Run("IncompleteOutputNeverPublishedOnCorruptInput", func(t *testing.T) {
		pages := [][]byte{
			newSQLiteHeaderPage(pageSize),
			bytes.Repeat([]byte{0xCC}, pageSize),
		}
		snap := mustBuildSnapshotLTX(t, 1, 1, pageSize, pages)
		corrupt := bytes.Clone(snap)
		corrupt[len(corrupt)-1] ^= 0xFF // corrupt trailer checksum

		client := &followTestReplicaClient{
			OpenLTXFileFunc: func(_ context.Context, level int, minTXID, maxTXID ltx.TXID, offset, _ int64) (io.ReadCloser, error) {
				if level == SnapshotLevel && minTXID == 1 && maxTXID == 1 {
					return io.NopCloser(bytes.NewReader(corrupt[offset:])), nil
				}
				return nil, os.ErrNotExist
			},
		}
		client.LTXFilesFunc = func(_ context.Context, level int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
			if level == SnapshotLevel {
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 1, Size: int64(len(corrupt)), CreatedAt: time.Now()},
				}), nil
			}
			return ltx.NewFileInfoSliceIterator(nil), nil
		}

		outPath := filepath.Join(t.TempDir(), "restored.db")
		r := NewReplicaWithClient(nil, client)
		if err := r.Restore(t.Context(), RestoreOptions{OutputPath: outPath}); err == nil {
			t.Fatal("expected error restoring corrupt snapshot")
		}
		if _, err := os.Stat(outPath); !os.IsNotExist(err) {
			t.Fatalf("corrupt output published at %s", outPath)
		}
		if _, err := os.Stat(outPath + ".tmp"); !os.IsNotExist(err) {
			t.Fatalf("temp file left behind at %s.tmp", outPath)
		}
	})
}

func TestIsDirectSnapshotRestore(t *testing.T) {
	validHdr := ltx.Header{
		Version:  ltx.Version,
		PageSize: 4096,
		Commit:   2,
		MinTXID:  1,
		MaxTXID:  5,
	}
	validInfo := &ltx.FileInfo{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 5, Size: 1024}

	tests := []struct {
		name string
		info *ltx.FileInfo
		hdr  ltx.Header
		want bool
	}{
		{
			name: "valid snapshot matching plan",
			info: validInfo,
			hdr:  validHdr,
			want: true,
		},
		{
			name: "valid level 0 snapshot matching plan",
			info: &ltx.FileInfo{Level: 0, MinTXID: 1, MaxTXID: 1, Size: 1024},
			hdr:  ltx.Header{Version: ltx.Version, PageSize: 4096, Commit: 2, MinTXID: 1, MaxTXID: 1},
			want: true,
		},
		{
			name: "lone delta in plan and header",
			info: &ltx.FileInfo{Level: 0, MinTXID: 2, MaxTXID: 5, Size: 1024},
			hdr:  ltx.Header{Version: ltx.Version, Flags: ltx.HeaderFlagNoChecksum, PageSize: 4096, Commit: 2, MinTXID: 2, MaxTXID: 5},
			want: false,
		},
		{
			name: "non-snapshot header despite plan min txid 1",
			info: validInfo,
			hdr:  ltx.Header{Version: ltx.Version, Flags: ltx.HeaderFlagNoChecksum, PageSize: 4096, Commit: 2, MinTXID: 2, MaxTXID: 5},
			want: false,
		},
		{
			name: "header max txid disagrees with plan",
			info: validInfo,
			hdr:  ltx.Header{Version: ltx.Version, PageSize: 4096, Commit: 2, MinTXID: 1, MaxTXID: 4},
			want: false,
		},
		{
			name: "invalid header pre-apply checksum on snapshot",
			info: validInfo,
			hdr:  ltx.Header{Version: ltx.Version, PageSize: 4096, Commit: 2, MinTXID: 1, MaxTXID: 5, PreApplyChecksum: ltx.ChecksumFlag | 1},
			want: false,
		},
		{
			name: "invalid header page size",
			info: validInfo,
			hdr:  ltx.Header{Version: ltx.Version, PageSize: 1234, Commit: 2, MinTXID: 1, MaxTXID: 5},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isDirectSnapshotRestore(tt.info, tt.hdr); got != tt.want {
				t.Fatalf("isDirectSnapshotRestore() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestReplica_Restore_DirectSnapshot(t *testing.T) {
	const pageSize = 4096
	pages := [][]byte{
		newSQLiteHeaderPage(pageSize),
		bytes.Repeat([]byte{0xA1}, pageSize),
		bytes.Repeat([]byte{0xB2}, pageSize),
		bytes.Repeat([]byte{0xC3}, pageSize),
	}
	wantDB := bytes.Join(pages, nil)

	newSingleFileClient := func(info *ltx.FileInfo, data []byte) *followTestReplicaClient {
		infoCopy := *info
		infoCopy.Size = int64(len(data))
		return &followTestReplicaClient{
			LTXFilesFunc: func(_ context.Context, level int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
				if level == infoCopy.Level {
					return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{&infoCopy}), nil
				}
				return ltx.NewFileInfoSliceIterator(nil), nil
			},
			OpenLTXFileFunc: func(_ context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
				if level != infoCopy.Level || minTXID != infoCopy.MinTXID || maxTXID != infoCopy.MaxTXID {
					return nil, os.ErrNotExist
				}
				if offset > int64(len(data)) {
					return io.NopCloser(bytes.NewReader(nil)), nil
				}
				rem := data[offset:]
				if size > 0 && int64(len(rem)) > size {
					rem = rem[:size]
				}
				return io.NopCloser(bytes.NewReader(rem)), nil
			},
		}
	}

	newLoggingReplica := func(t *testing.T, client ReplicaClient) (*Replica, *bytes.Buffer) {
		t.Helper()
		db := NewDB(filepath.Join(t.TempDir(), "test.db"))
		var logBuf bytes.Buffer
		db.Logger = slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		return NewReplicaWithClient(db, client), &logBuf
	}

	t.Run("ChecksummedMatchesCompactorByteForByte", func(t *testing.T) {
		snap := mustBuildChecksummedSnapshotLTX(t, pageSize, pages, 0)
		client := newSingleFileClient(&ltx.FileInfo{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 1}, snap)

		outPath := filepath.Join(t.TempDir(), "restored.db")
		r, logBuf := newLoggingReplica(t, client)
		if err := r.Restore(t.Context(), RestoreOptions{OutputPath: outPath}); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(logBuf.String(), "decoding snapshot directly") {
			t.Fatalf("expected direct snapshot decode path, logs:\n%s", logBuf.String())
		}

		got, err := os.ReadFile(outPath)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, wantDB) {
			t.Fatalf("restored db mismatch: got %d bytes, want %d bytes", len(got), len(wantDB))
		}

		// Verify byte-for-byte parity with the compactor path.
		var compacted bytes.Buffer
		c, err := newRestoreCompactor(&compacted, []io.Reader{bytes.NewReader(snap)}, t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Compact(t.Context()); err != nil {
			t.Fatal(err)
		}
		var compactedDB bytes.Buffer
		if err := newRestoreDecoder(bytes.NewReader(compacted.Bytes())).DecodeDatabaseTo(&compactedDB); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, compactedDB.Bytes()) {
			t.Fatal("direct snapshot restore differs from compacted restore")
		}
	})

	t.Run("NoChecksumSnapshot", func(t *testing.T) {
		snap := mustBuildSnapshotLTX(t, 1, 5, pageSize, pages)
		client := newSingleFileClient(&ltx.FileInfo{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 5}, snap)

		outPath := filepath.Join(t.TempDir(), "restored.db")
		r, logBuf := newLoggingReplica(t, client)
		if err := r.Restore(t.Context(), RestoreOptions{OutputPath: outPath}); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(logBuf.String(), "decoding snapshot directly") {
			t.Fatalf("expected direct snapshot decode path, logs:\n%s", logBuf.String())
		}

		got, err := os.ReadFile(outPath)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, wantDB) {
			t.Fatalf("restored db mismatch: got %d bytes, want %d bytes", len(got), len(wantDB))
		}
	})

	t.Run("NoChecksumSnapshotWithNonZeroPostApplyChecksumRejected", func(t *testing.T) {
		// Build a HeaderFlagNoChecksum snapshot with a valid FileChecksum but a
		// non-zero PostApplyChecksum in the trailer. Decoder.Close validates
		// FileChecksum, and Trailer.Validate must reject the non-zero PostApplyChecksum.
		snap := bytes.Clone(mustBuildSnapshotLTX(t, 1, 5, pageSize, pages))
		trailerOff := len(snap) - ltx.TrailerSize
		postBytes := make([]byte, 8)
		binary.BigEndian.PutUint64(postBytes, uint64(ltx.ChecksumFlag|1))
		copy(snap[trailerOff:trailerOff+8], postBytes)

		tab := crc64.MakeTable(crc64.ISO)
		oldFileChksum := binary.BigEndian.Uint64(snap[trailerOff+8:]) &^ uint64(ltx.ChecksumFlag)
		newFileChksum := uint64(ltx.ChecksumFlag) | (oldFileChksum ^ crc64.Checksum(postBytes, tab) ^ crc64.Checksum(make([]byte, 8), tab))
		binary.BigEndian.PutUint64(snap[trailerOff+8:], newFileChksum)

		outPath := filepath.Join(t.TempDir(), "restored.db")
		r, logBuf := newLoggingReplica(t, newSingleFileClient(&ltx.FileInfo{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 5}, snap))
		err := r.Restore(t.Context(), RestoreOptions{OutputPath: outPath})
		if err == nil || !strings.Contains(err.Error(), "post-apply checksum not allowed") {
			t.Fatalf("expected post-apply checksum not allowed error, got: %v", err)
		}
		if !strings.Contains(logBuf.String(), "decoding snapshot directly") {
			t.Fatalf("expected direct snapshot decode path, logs:\n%s", logBuf.String())
		}
		if _, statErr := os.Stat(outPath); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("output file should not exist after invalid trailer: %v", statErr)
		}
	})

	t.Run("CorruptFileChecksumTrailer", func(t *testing.T) {
		snap := mustBuildChecksummedSnapshotLTX(t, pageSize, pages, 0)
		corrupt := bytes.Clone(snap)
		corrupt[len(corrupt)-1] ^= 0xFF

		dir := t.TempDir()
		outPath := filepath.Join(dir, "restored.db")
		r := NewReplicaWithClient(nil, newSingleFileClient(&ltx.FileInfo{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 1}, corrupt))
		err := r.Restore(t.Context(), RestoreOptions{OutputPath: outPath})
		if !errors.Is(err, ltx.ErrChecksumMismatch) {
			t.Fatalf("expected ErrChecksumMismatch, got: %v", err)
		}
		if _, statErr := os.Stat(outPath); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("output file should not exist after corrupt restore: %v", statErr)
		}
		if _, statErr := os.Stat(outPath + ".tmp"); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("temp file should be cleaned up after corrupt restore: %v", statErr)
		}
	})

	t.Run("CorruptPostApplyChecksumTrailer", func(t *testing.T) {
		corrupt := mustBuildChecksummedSnapshotLTX(t, pageSize, pages, 1<<1)
		outPath := filepath.Join(t.TempDir(), "restored.db")
		r := NewReplicaWithClient(nil, newSingleFileClient(&ltx.FileInfo{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 1}, corrupt))
		err := r.Restore(t.Context(), RestoreOptions{OutputPath: outPath})
		if err == nil || !strings.Contains(err.Error(), "post-apply checksum") {
			t.Fatalf("expected post-apply checksum error, got: %v", err)
		}
		if _, statErr := os.Stat(outPath); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("output file should not exist after corrupt restore: %v", statErr)
		}
	})

	t.Run("TruncatedTrailer", func(t *testing.T) {
		snap := mustBuildChecksummedSnapshotLTX(t, pageSize, pages, 0)
		truncated := snap[:len(snap)-4]
		outPath := filepath.Join(t.TempDir(), "restored.db")
		r := NewReplicaWithClient(nil, newSingleFileClient(&ltx.FileInfo{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 1}, truncated))
		if err := r.Restore(t.Context(), RestoreOptions{OutputPath: outPath}); err == nil {
			t.Fatal("expected error for truncated trailer")
		}
		if _, statErr := os.Stat(outPath); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("output file should not exist: %v", statErr)
		}
	})

	t.Run("TrailingDataAfterTrailer", func(t *testing.T) {
		snap := mustBuildChecksummedSnapshotLTX(t, pageSize, pages, 0)
		withTrailing := append(bytes.Clone(snap), 0x01)
		outPath := filepath.Join(t.TempDir(), "restored.db")
		r := NewReplicaWithClient(nil, newSingleFileClient(&ltx.FileInfo{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 1}, withTrailing))
		if err := r.Restore(t.Context(), RestoreOptions{OutputPath: outPath}); err == nil {
			t.Fatal("expected error for trailing data after trailer")
		}
	})

	t.Run("CorruptPageIndex", func(t *testing.T) {
		snap := mustBuildChecksummedSnapshotLTX(t, pageSize, pages, 0)
		sizeField := binary.BigEndian.Uint64(snap[len(snap)-ltx.TrailerSize-8:])
		indexStart := len(snap) - ltx.TrailerSize - 8 - int(sizeField)
		corrupt := bytes.Clone(snap)
		corrupt[indexStart] = 0x03

		outPath := filepath.Join(t.TempDir(), "restored.db")
		r := NewReplicaWithClient(nil, newSingleFileClient(&ltx.FileInfo{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 1}, corrupt))
		err := r.Restore(t.Context(), RestoreOptions{OutputPath: outPath})
		if err == nil || !strings.Contains(err.Error(), "page index") {
			t.Fatalf("expected page index error, got: %v", err)
		}
	})

	t.Run("LoneDeltaRejected", func(t *testing.T) {
		delta := mustBuildIncrementalLTX(t, 2, 2, pageSize, 2, 0xEE)
		info := &ltx.FileInfo{Level: 0, MinTXID: 2, MaxTXID: 2, Size: int64(len(delta))}
		r, logBuf := newLoggingReplica(t, newSingleFileClient(info, delta))

		f, err := os.Create(filepath.Join(t.TempDir(), "restored.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = f.Close() }()

		err = r.restorePlan(t.Context(), f, []*ltx.FileInfo{info})
		if err == nil || !strings.Contains(err.Error(), "non-snapshot") {
			t.Fatalf("expected non-snapshot error for lone delta, got: %v", err)
		}
		if strings.Contains(logBuf.String(), "decoding snapshot directly") {
			t.Fatalf("lone delta should not take direct snapshot path, logs:\n%s", logBuf.String())
		}
	})

	t.Run("DeltaMasqueradingAsSnapshotRejected", func(t *testing.T) {
		delta := mustBuildIncrementalLTX(t, 2, 5, pageSize, 2, 0xEE)
		outPath := filepath.Join(t.TempDir(), "restored.db")
		r, logBuf := newLoggingReplica(t, newSingleFileClient(&ltx.FileInfo{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 5}, delta))
		err := r.Restore(t.Context(), RestoreOptions{OutputPath: outPath})
		if err == nil || !strings.Contains(err.Error(), "non-snapshot") {
			t.Fatalf("expected non-snapshot error, got: %v", err)
		}
		if strings.Contains(logBuf.String(), "decoding snapshot directly") {
			t.Fatalf("masquerading delta should not take direct snapshot path, logs:\n%s", logBuf.String())
		}
	})

	t.Run("MismatchedHeaderMaxTXIDFallsBackToCompactor", func(t *testing.T) {
		// Header says MaxTXID=4 while plan FileInfo says MaxTXID=5; direct path
		// must decline and fall back to the existing compactor path.
		snap := mustBuildSnapshotLTX(t, 1, 4, pageSize, pages)
		info := &ltx.FileInfo{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 5, Size: int64(len(snap))}
		r, logBuf := newLoggingReplica(t, newSingleFileClient(info, snap))

		outPath := filepath.Join(t.TempDir(), "restored.db")
		f, err := os.Create(outPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := r.restorePlan(t.Context(), f, []*ltx.FileInfo{info}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(logBuf.String(), "decoding snapshot directly") {
			t.Fatalf("mismatched MaxTXID should fall back to compactor, logs:\n%s", logBuf.String())
		}

		got, err := os.ReadFile(outPath)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, wantDB) {
			t.Fatal("fallback restore db mismatch")
		}
	})

	t.Run("ResumableReadMidTransfer", func(t *testing.T) {
		snap := mustBuildChecksummedSnapshotLTX(t, pageSize, pages, 0)
		var opens int
		splitAt := len(snap) / 2
		client := &followTestReplicaClient{
			LTXFilesFunc: func(_ context.Context, level int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
				if level == SnapshotLevel {
					return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{{
						Level:   SnapshotLevel,
						MinTXID: 1,
						MaxTXID: 1,
						Size:    int64(len(snap)),
					}}), nil
				}
				return ltx.NewFileInfoSliceIterator(nil), nil
			},
			OpenLTXFileFunc: func(_ context.Context, _ int, _, _ ltx.TXID, offset, _ int64) (io.ReadCloser, error) {
				opens++
				if opens == 1 {
					// Return a premature EOF halfway through the snapshot.
					return io.NopCloser(bytes.NewReader(snap[offset:splitAt])), nil
				}
				return io.NopCloser(bytes.NewReader(snap[offset:])), nil
			},
		}

		outPath := filepath.Join(t.TempDir(), "restored.db")
		r := NewReplicaWithClient(nil, client)
		if err := r.Restore(t.Context(), RestoreOptions{OutputPath: outPath}); err != nil {
			t.Fatal(err)
		}
		if opens < 2 {
			t.Fatalf("expected resumable reconnect (>=2 opens), got %d", opens)
		}
		got, err := os.ReadFile(outPath)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, wantDB) {
			t.Fatal("restored db mismatch after resumable reconnect")
		}
	})

	t.Run("ContextCancellation", func(t *testing.T) {
		snap := mustBuildChecksummedSnapshotLTX(t, pageSize, pages, 0)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		blocked := make(chan struct{})
		closed := make(chan struct{})
		client := &followTestReplicaClient{
			LTXFilesFunc: func(_ context.Context, level int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
				if level == SnapshotLevel {
					return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{{
						Level:   SnapshotLevel,
						MinTXID: 1,
						MaxTXID: 1,
						Size:    int64(len(snap)),
					}}), nil
				}
				return ltx.NewFileInfoSliceIterator(nil), nil
			},
			OpenLTXFileFunc: func(openCtx context.Context, _ int, _, _ ltx.TXID, _, _ int64) (io.ReadCloser, error) {
				return &blockingSnapshotReader{
					ctx:     openCtx,
					prefix:  snap[:ltx.HeaderSize],
					blocked: blocked,
					closed:  closed,
				}, nil
			},
		}

		outPath := filepath.Join(t.TempDir(), "restored.db")
		r := NewReplicaWithClient(nil, client)
		errCh := make(chan error, 1)
		go func() {
			errCh <- r.Restore(ctx, RestoreOptions{OutputPath: outPath})
		}()

		select {
		case <-blocked:
		case <-time.After(5 * time.Second):
			t.Fatal("reader did not reach blocking read after header")
		}
		cancel()

		select {
		case err := <-errCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Restore() error = %v, want context.Canceled", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Restore() did not return after context cancellation")
		}

		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Fatal("underlying reader was not closed on cancellation")
		}
	})

	t.Run("ContextCancellationNonBlockingReader", func(t *testing.T) {
		// Exercises contextReader.Read for backends whose Read ignores ctx (e.g. local files).
		// Build a snapshot larger than restoreInputMaxBufferSize (64 KiB) so reading pages
		// requires multiple reads after PeekHeader.
		const numPages = 32
		bigPages := make([][]byte, numPages)
		bigPages[0] = newSQLiteHeaderPage(pageSize)
		rng := rand.New(rand.NewPCG(1801, 99))
		for i := 1; i < numPages; i++ {
			p := make([]byte, pageSize)
			for off := 0; off < pageSize; off += 8 {
				binary.LittleEndian.PutUint64(p[off:], rng.Uint64())
			}
			bigPages[i] = p
		}
		snap := mustBuildChecksummedSnapshotLTX(t, pageSize, bigPages, 0)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var reads int
		client := &followTestReplicaClient{
			LTXFilesFunc: func(_ context.Context, level int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
				if level == SnapshotLevel {
					return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{{
						Level:   SnapshotLevel,
						MinTXID: 1,
						MaxTXID: 1,
						Size:    int64(len(snap)),
					}}), nil
				}
				return ltx.NewFileInfoSliceIterator(nil), nil
			},
			OpenLTXFileFunc: func(_ context.Context, _ int, _, _ ltx.TXID, offset, _ int64) (io.ReadCloser, error) {
				return &cancelOnReadCloser{
					r: bytes.NewReader(snap[offset:]),
					onRead: func() {
						reads++
						if reads == 1 {
							cancel()
						}
					},
				}, nil
			},
		}

		outPath := filepath.Join(t.TempDir(), "restored.db")
		r := NewReplicaWithClient(nil, client)
		err := r.Restore(ctx, RestoreOptions{OutputPath: outPath})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Restore() error = %v, want context.Canceled", err)
		}
	})

	t.Run("FollowInitializationAndAtomicPublication", func(t *testing.T) {
		walPages := [][]byte{
			newSQLiteHeaderPage(pageSize),
			bytes.Repeat([]byte{0xD4}, pageSize),
		}
		// Mark header as WAL mode (0x02, 0x02) so we verify follow init rewrites it to DELETE (0x01, 0x01).
		walPages[0][18] = 0x02
		walPages[0][19] = 0x02

		snap := mustBuildChecksummedSnapshotLTX(t, pageSize, walPages, 0)
		client := newSingleFileClient(&ltx.FileInfo{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 1}, snap)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		outPath := filepath.Join(t.TempDir(), "follow.db")
		var onRestoredCalled bool
		r := NewReplicaWithClient(nil, client)
		err := r.Restore(ctx, RestoreOptions{
			OutputPath:     outPath,
			Follow:         true,
			FollowInterval: 50 * time.Millisecond,
			OnRestored: func() error {
				onRestoredCalled = true
				cancel()
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if !onRestoredCalled {
			t.Fatal("expected OnRestored callback to be invoked")
		}

		got, err := os.ReadFile(outPath)
		if err != nil {
			t.Fatal(err)
		}
		if got[18] != 0x01 || got[19] != 0x01 {
			t.Fatalf("expected DELETE journal mode (0x01, 0x01), got (%#x, %#x)", got[18], got[19])
		}
		txid, err := ReadTXIDFile(outPath)
		if err != nil {
			t.Fatal(err)
		}
		if txid != 1 {
			t.Fatalf("saved txid = %s, want 1", txid)
		}
	})

	t.Run("SpanningLockPage", func(t *testing.T) {
		if testing.Short() {
			t.Skip("skipping >1GB lock-page restore test in short mode")
		}

		const bigPageSize = 65536
		lockPgno := ltx.LockPgno(bigPageSize) // 16385
		commit := lockPgno + 1                // 16386 (>1 GiB)

		// Build a checksum-enabled snapshot spanning SQLite's lock page.
		var snapBuf bytes.Buffer
		enc, err := ltx.NewEncoder(&snapBuf)
		if err != nil {
			t.Fatal(err)
		}
		if err := enc.EncodeHeader(ltx.Header{
			Version:   ltx.Version,
			PageSize:  bigPageSize,
			Commit:    commit,
			MinTXID:   1,
			MaxTXID:   1,
			Timestamp: time.Now().UnixMilli(),
		}); err != nil {
			t.Fatal(err)
		}

		page1 := newSQLiteHeaderPage(bigPageSize)
		zeroPage := make([]byte, bigPageSize)
		beforeLock := bytes.Repeat([]byte{0x5A}, bigPageSize)
		afterLock := bytes.Repeat([]byte{0xA5}, bigPageSize)

		chksum := ltx.ChecksumFlag
		for pgno := uint32(1); pgno <= commit; pgno++ {
			if pgno == lockPgno {
				continue
			}
			var data []byte
			switch pgno {
			case 1:
				data = page1
			case lockPgno - 1:
				data = beforeLock
			case lockPgno + 1:
				data = afterLock
			default:
				data = zeroPage
			}
			if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, data); err != nil {
				t.Fatal(err)
			}
			chksum = ltx.ChecksumFlag | (chksum ^ ltx.ChecksumPage(pgno, data))
		}
		enc.SetPostApplyChecksum(chksum)
		if err := enc.Close(); err != nil {
			t.Fatal(err)
		}

		snap := snapBuf.Bytes()
		client := newSingleFileClient(&ltx.FileInfo{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 1}, snap)

		outPath := filepath.Join(t.TempDir(), "lockpage.db")
		r := NewReplicaWithClient(nil, client)
		if err := r.Restore(t.Context(), RestoreOptions{OutputPath: outPath}); err != nil {
			t.Fatal(err)
		}

		f, err := os.Open(outPath)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = f.Close() }()

		fi, err := f.Stat()
		if err != nil {
			t.Fatal(err)
		}
		wantSize := int64(commit) * int64(bigPageSize)
		if fi.Size() != wantSize {
			t.Fatalf("restored size = %d, want %d", fi.Size(), wantSize)
		}

		buf := make([]byte, bigPageSize)
		checkPage := func(pgno uint32, want []byte) {
			t.Helper()
			off := int64(pgno-1) * int64(bigPageSize)
			if _, err := f.ReadAt(buf, off); err != nil {
				t.Fatalf("read page %d: %v", pgno, err)
			}
			if !bytes.Equal(buf, want) {
				t.Fatalf("page %d mismatch", pgno)
			}
		}
		checkPage(1, page1)
		checkPage(lockPgno-1, beforeLock)
		checkPage(lockPgno, zeroPage)
		checkPage(lockPgno+1, afterLock)
	})
}

type blockingSnapshotReader struct {
	ctx     context.Context
	prefix  []byte
	pos     int
	blocked chan struct{}
	closed  chan struct{}
	isClose bool
}

func (r *blockingSnapshotReader) Read(p []byte) (int, error) {
	if r.pos < len(r.prefix) {
		n := copy(p, r.prefix[r.pos:])
		r.pos += n
		return n, nil
	}
	select {
	case <-r.blocked:
	default:
		close(r.blocked)
	}
	select {
	case <-r.ctx.Done():
		return 0, r.ctx.Err()
	case <-r.closed:
		return 0, os.ErrClosed
	}
}

func (r *blockingSnapshotReader) Close() error {
	if !r.isClose {
		r.isClose = true
		close(r.closed)
	}
	return nil
}

type cancelOnReadCloser struct {
	r      io.Reader
	onRead func()
}

func (c *cancelOnReadCloser) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if c.onRead != nil {
		c.onRead()
	}
	return n, err
}

func (c *cancelOnReadCloser) Close() error { return nil }

func BenchmarkReplica_RestorePlan_SingleSnapshot(b *testing.B) {
	const (
		pageSize = 4096
		numPages = 8192 // 32 MiB database
	)

	rng := rand.New(rand.NewPCG(1801, 42))
	pages := make([][]byte, numPages)
	pages[0] = newSQLiteHeaderPage(pageSize)
	for i := 1; i < numPages; i++ {
		page := make([]byte, pageSize)
		// Mix repeated and pseudo-random bytes so LZ4 compression/decompression
		// does realistic work comparable to a SQLite B-tree page.
		for off := 0; off < pageSize; off += 64 {
			binary.LittleEndian.PutUint64(page[off:], rng.Uint64())
			binary.LittleEndian.PutUint64(page[off+8:], uint64(i))
		}
		pages[i] = page
	}

	for _, tc := range []struct {
		name       string
		noChecksum bool
	}{
		{name: "Checksummed", noChecksum: false},
		{name: "NoChecksum", noChecksum: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var snapBytes []byte
			if tc.noChecksum {
				snapBytes = mustBuildSnapshotLTX(b, 1, 1, pageSize, pages)
			} else {
				snapBytes = mustBuildChecksummedSnapshotLTX(b, pageSize, pages, 0)
			}

			snapPath := filepath.Join(b.TempDir(), "0000000000000001-0000000000000001.ltx")
			if err := os.WriteFile(snapPath, snapBytes, 0o600); err != nil {
				b.Fatal(err)
			}

			client := &followTestReplicaClient{
				OpenLTXFileFunc: func(_ context.Context, _ int, _, _ ltx.TXID, offset, size int64) (io.ReadCloser, error) {
					f, err := os.Open(snapPath)
					if err != nil {
						return nil, err
					}
					if offset > 0 {
						if _, err := f.Seek(offset, io.SeekStart); err != nil {
							_ = f.Close()
							return nil, err
						}
					}
					if size > 0 {
						return internal.NewReadCloser(io.LimitReader(f, size), f), nil
					}
					return f, nil
				},
			}

			r := NewReplicaWithClient(nil, client)
			infos := []*ltx.FileInfo{{
				Level:   SnapshotLevel,
				MinTXID: 1,
				MaxTXID: 1,
				Size:    int64(len(snapBytes)),
			}}

			outPath := filepath.Join(b.TempDir(), "restored.db")
			f, err := os.Create(outPath)
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = f.Close() })

			b.Run("Direct", func(b *testing.B) {
				b.SetBytes(int64(numPages * pageSize))
				b.ReportAllocs()
				b.ResetTimer()

				for b.Loop() {
					if err := f.Truncate(0); err != nil {
						b.Fatal(err)
					}
					if _, err := f.Seek(0, io.SeekStart); err != nil {
						b.Fatal(err)
					}
					if err := r.restorePlan(b.Context(), f, infos); err != nil {
						b.Fatal(err)
					}
				}
			})

			b.Run("Compactor", func(b *testing.B) {
				b.SetBytes(int64(numPages * pageSize))
				b.ReportAllocs()
				b.ResetTimer()

				for b.Loop() {
					if err := f.Truncate(0); err != nil {
						b.Fatal(err)
					}
					if _, err := f.Seek(0, io.SeekStart); err != nil {
						b.Fatal(err)
					}
					readers, err := r.openRestoreFiles(b.Context(), infos)
					if err != nil {
						b.Fatal(err)
					}
					bufSizes := restoreInputBufferSizes(infos)
					rdrs := []io.Reader{bufio.NewReaderSize(readers[0], bufSizes[0])}
					pr, pw := io.Pipe()
					done := make(chan struct{})
					go func() {
						defer close(done)
						bw := bufio.NewWriterSize(pw, restorePipeBufferSize)
						c, err := newRestoreCompactor(bw, rdrs, filepath.Dir(f.Name()))
						if err != nil {
							_ = pw.CloseWithError(err)
							return
						}
						err = c.Compact(b.Context())
						if err == nil {
							if ferr := bw.Flush(); ferr != nil {
								err = ferr
							}
						}
						if cerr := c.Cleanup(); cerr != nil {
							err = errors.Join(err, cerr)
						}
						_ = pw.CloseWithError(err)
					}()
					out := bufio.NewWriterSize(f, restoreOutputBufferSize)
					decodeErr := newRestoreDecoder(bufio.NewReaderSize(pr, restorePipeBufferSize)).DecodeDatabaseTo(out)
					if decodeErr == nil {
						decodeErr = out.Flush()
					}
					_ = pr.Close()
					<-done
					_ = readers[0].Close()
					if decodeErr != nil {
						b.Fatal(decodeErr)
					}
				}
			})
		})
	}
}
func mustBuildLTXFile(tb testing.TB, hdr ltx.Header, pgnos []uint32, pages [][]byte, postApplyChecksum ltx.Checksum) []byte {
	tb.Helper()
	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		tb.Fatal(err)
	}
	if err := enc.EncodeHeader(hdr); err != nil {
		tb.Fatal(err)
	}
	for i, pgno := range pgnos {
		if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, pages[i]); err != nil {
			tb.Fatal(err)
		}
	}
	enc.SetPostApplyChecksum(postApplyChecksum)
	if err := enc.Close(); err != nil {
		tb.Fatal(err)
	}
	return buf.Bytes()
}

func calcDatabaseChecksum(pageSize uint32, pages [][]byte) ltx.Checksum {
	lockPgno := ltx.LockPgno(pageSize)
	chksum := ltx.ChecksumFlag
	for i, page := range pages {
		pgno := uint32(i + 1)
		if pgno == lockPgno {
			continue
		}
		chksum = ltx.ChecksumFlag | (chksum ^ ltx.ChecksumPage(pgno, page))
	}
	return chksum
}

func TestRestoreMergedDatabaseTo(t *testing.T) {
	t.Run("SparseUpdatesAndRepeatedOverwrites", func(t *testing.T) {
		const pageSize = 4096
		p1v0 := bytes.Repeat([]byte{0x01}, pageSize)
		p2v0 := bytes.Repeat([]byte{0x02}, pageSize)
		p3v0 := bytes.Repeat([]byte{0x03}, pageSize)
		p4v0 := bytes.Repeat([]byte{0x04}, pageSize)

		p2v1 := bytes.Repeat([]byte{0x21}, pageSize)
		p2v2 := bytes.Repeat([]byte{0x22}, pageSize)
		p4v2 := bytes.Repeat([]byte{0x42}, pageSize)
		p2v3 := bytes.Repeat([]byte{0x23}, pageSize)

		c0 := calcDatabaseChecksum(pageSize, [][]byte{p1v0, p2v0, p3v0, p4v0})
		c1 := calcDatabaseChecksum(pageSize, [][]byte{p1v0, p2v1, p3v0, p4v0})
		c2 := calcDatabaseChecksum(pageSize, [][]byte{p1v0, p2v2, p3v0, p4v2})
		c3 := calcDatabaseChecksum(pageSize, [][]byte{p1v0, p2v3, p3v0, p4v2})

		f0 := mustBuildLTXFile(t, ltx.Header{
			Version: ltx.Version, PageSize: pageSize, Commit: 4, MinTXID: 1, MaxTXID: 1, Timestamp: 1000,
		}, []uint32{1, 2, 3, 4}, [][]byte{p1v0, p2v0, p3v0, p4v0}, c0)
		f1 := mustBuildLTXFile(t, ltx.Header{
			Version: ltx.Version, PageSize: pageSize, Commit: 4, MinTXID: 2, MaxTXID: 3, Timestamp: 2000, PreApplyChecksum: c0,
		}, []uint32{2}, [][]byte{p2v1}, c1)
		// Overlapping TXID range (3..4 after 2..3) is valid under ltx.IsContiguous.
		f2 := mustBuildLTXFile(t, ltx.Header{
			Version: ltx.Version, PageSize: pageSize, Commit: 4, MinTXID: 3, MaxTXID: 4, Timestamp: 3000, PreApplyChecksum: c1,
		}, []uint32{2, 4}, [][]byte{p2v2, p4v2}, c2)
		f3 := mustBuildLTXFile(t, ltx.Header{
			Version: ltx.Version, PageSize: pageSize, Commit: 4, MinTXID: 5, MaxTXID: 5, Timestamp: 4000, PreApplyChecksum: c2,
		}, []uint32{2}, [][]byte{p2v3}, c3)

		var got bytes.Buffer
		err := restoreMergedDatabaseTo(t.Context(), &got, []io.Reader{
			bytes.NewReader(f0), bytes.NewReader(f1), bytes.NewReader(f2), bytes.NewReader(f3),
		})
		if err != nil {
			t.Fatal(err)
		}

		// Compare with reference ltx.Compactor + DecodeDatabaseTo output.
		var compacted, want bytes.Buffer
		c, err := newRestoreCompactor(&compacted, []io.Reader{
			bytes.NewReader(f0), bytes.NewReader(f1), bytes.NewReader(f2), bytes.NewReader(f3),
		}, t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Compact(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := newRestoreDecoder(&compacted).DecodeDatabaseTo(&want); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got.Bytes(), want.Bytes()) {
			t.Fatalf("merged output differs from compactor+decoder output (got %d bytes, want %d bytes)", got.Len(), want.Len())
		}
	})

	t.Run("PageSizes", func(t *testing.T) {
		for pageSize := uint32(512); pageSize <= ltx.MaxPageSize; pageSize *= 2 {
			t.Run(fmt.Sprintf("%d", pageSize), func(t *testing.T) {
				p1 := bytes.Repeat([]byte{0x11}, int(pageSize))
				p2 := bytes.Repeat([]byte{0x22}, int(pageSize))
				p2New := bytes.Repeat([]byte{0x33}, int(pageSize))
				c0 := calcDatabaseChecksum(pageSize, [][]byte{p1, p2})
				c1 := calcDatabaseChecksum(pageSize, [][]byte{p1, p2New})

				snap := mustBuildLTXFile(t, ltx.Header{
					Version: ltx.Version, PageSize: pageSize, Commit: 2, MinTXID: 1, MaxTXID: 1, Timestamp: 1000,
				}, []uint32{1, 2}, [][]byte{p1, p2}, c0)
				incr := mustBuildLTXFile(t, ltx.Header{
					Version: ltx.Version, PageSize: pageSize, Commit: 2, MinTXID: 2, MaxTXID: 2, Timestamp: 2000, PreApplyChecksum: c0,
				}, []uint32{2}, [][]byte{p2New}, c1)

				var out bytes.Buffer
				if err := restoreMergedDatabaseTo(t.Context(), &out, []io.Reader{bytes.NewReader(snap), bytes.NewReader(incr)}); err != nil {
					t.Fatal(err)
				}
				want := append(append([]byte(nil), p1...), p2New...)
				if !bytes.Equal(out.Bytes(), want) {
					t.Fatalf("pageSize=%d output mismatch", pageSize)
				}
			})
		}
	})

	t.Run("MismatchedPageSizes", func(t *testing.T) {
		snap := mustBuildSnapshotLTX(t, 1, 1, 4096, [][]byte{bytes.Repeat([]byte{0x11}, 4096)})
		incr := mustBuildIncrementalLTX(t, 2, 2, 8192, 1, 0x22)
		err := restoreMergedDatabaseTo(t.Context(), io.Discard, []io.Reader{bytes.NewReader(snap), bytes.NewReader(incr)})
		if err == nil || !strings.Contains(err.Error(), "mismatched page sizes") {
			t.Fatalf("expected mismatched page sizes error, got: %v", err)
		}
	})

	t.Run("TransactionContinuity", func(t *testing.T) {
		const pageSize = 4096
		snap := mustBuildSnapshotLTX(t, 1, 2, pageSize, [][]byte{bytes.Repeat([]byte{0x11}, pageSize)})

		// Gap: 1-2 -> 4-4
		gap := mustBuildIncrementalLTX(t, 4, 4, pageSize, 1, 0x22)
		if err := restoreMergedDatabaseTo(t.Context(), io.Discard, []io.Reader{bytes.NewReader(snap), bytes.NewReader(gap)}); err == nil || !strings.Contains(err.Error(), "non-contiguous") {
			t.Fatalf("expected non-contiguous error for gap, got: %v", err)
		}

		// Non-advancing: 1-2 -> 2-2
		stale := mustBuildIncrementalLTX(t, 2, 2, pageSize, 1, 0x22)
		if err := restoreMergedDatabaseTo(t.Context(), io.Discard, []io.Reader{bytes.NewReader(snap), bytes.NewReader(stale)}); err == nil || !strings.Contains(err.Error(), "non-contiguous") {
			t.Fatalf("expected non-contiguous error for stale range, got: %v", err)
		}

		// Non-snapshot first input: 2-2 -> 3-3
		nonSnap := mustBuildIncrementalLTX(t, 2, 2, pageSize, 1, 0x11)
		next := mustBuildIncrementalLTX(t, 3, 3, pageSize, 1, 0x22)
		if err := restoreMergedDatabaseTo(t.Context(), io.Discard, []io.Reader{bytes.NewReader(nonSnap), bytes.NewReader(next)}); err == nil || !strings.Contains(err.Error(), "non-snapshot") {
			t.Fatalf("expected non-snapshot error, got: %v", err)
		}
	})

	t.Run("TruncationAndRegrowth", func(t *testing.T) {
		const pageSize = 512
		makeP := func(b byte) []byte { return bytes.Repeat([]byte{b}, pageSize) }

		// Snapshot: 6 pages.
		snapPages := [][]byte{makeP(1), makeP(2), makeP(3), makeP(4), makeP(5), makeP(6)}
		c0 := calcDatabaseChecksum(pageSize, snapPages)
		snap := mustBuildLTXFile(t, ltx.Header{
			Version: ltx.Version, PageSize: pageSize, Commit: 6, MinTXID: 1, MaxTXID: 1, Timestamp: 1000,
		}, []uint32{1, 2, 3, 4, 5, 6}, snapPages, c0)

		// Truncate to 2 pages, updating page 2.
		p2v1 := makeP(0x21)
		c1 := calcDatabaseChecksum(pageSize, [][]byte{snapPages[0], p2v1})
		trunc := mustBuildLTXFile(t, ltx.Header{
			Version: ltx.Version, PageSize: pageSize, Commit: 2, MinTXID: 2, MaxTXID: 2, Timestamp: 2000, PreApplyChecksum: c0,
		}, []uint32{2}, [][]byte{p2v1}, c1)

		// Verify pure truncation (pages 3..6 from snapshot must be drained and validated).
		var truncOut bytes.Buffer
		if err := restoreMergedDatabaseTo(t.Context(), &truncOut, []io.Reader{bytes.NewReader(snap), bytes.NewReader(trunc)}); err != nil {
			t.Fatal(err)
		}
		wantTrunc := append(append([]byte(nil), snapPages[0]...), p2v1...)
		if !bytes.Equal(truncOut.Bytes(), wantTrunc) {
			t.Fatalf("truncated output mismatch: got %d bytes, want %d bytes", truncOut.Len(), len(wantTrunc))
		}

		// Regrow to 4 pages, updating page 1 and writing new pages 3 and 4.
		p1v2, p3v2, p4v2 := makeP(0x12), makeP(0x32), makeP(0x42)
		c2 := calcDatabaseChecksum(pageSize, [][]byte{p1v2, p2v1, p3v2, p4v2})
		regrow := mustBuildLTXFile(t, ltx.Header{
			Version: ltx.Version, PageSize: pageSize, Commit: 4, MinTXID: 3, MaxTXID: 3, Timestamp: 3000, PreApplyChecksum: c1,
		}, []uint32{1, 3, 4}, [][]byte{p1v2, p3v2, p4v2}, c2)

		var regrowOut bytes.Buffer
		if err := restoreMergedDatabaseTo(t.Context(), &regrowOut, []io.Reader{
			bytes.NewReader(snap), bytes.NewReader(trunc), bytes.NewReader(regrow),
		}); err != nil {
			t.Fatal(err)
		}
		var wantRegrow bytes.Buffer
		for _, p := range [][]byte{p1v2, p2v1, p3v2, p4v2} {
			wantRegrow.Write(p)
		}
		if !bytes.Equal(regrowOut.Bytes(), wantRegrow.Bytes()) {
			t.Fatalf("regrown output mismatch: got %d bytes, want %d bytes", regrowOut.Len(), wantRegrow.Len())
		}

		// Truncate to 0 pages (deleted database).
		del := mustBuildLTXFile(t, ltx.Header{
			Version: ltx.Version, PageSize: pageSize, Commit: 0, MinTXID: 2, MaxTXID: 2, Timestamp: 2000, PreApplyChecksum: c0,
		}, nil, nil, ltx.ChecksumFlag)
		var delOut bytes.Buffer
		if err := restoreMergedDatabaseTo(t.Context(), &delOut, []io.Reader{bytes.NewReader(snap), bytes.NewReader(del)}); err != nil {
			t.Fatal(err)
		}
		if delOut.Len() != 0 {
			t.Fatalf("expected 0-byte deleted db, got %d bytes", delOut.Len())
		}
	})

	t.Run("LockPageHandling", func(t *testing.T) {
		if testing.Short() {
			t.Skip("skipping >1GiB lock-page restore test in short mode")
		}
		// Use 65536-byte pages so LockPgno(65536) == 16385 (at 1 GiB).
		// Uniform pages LZ4-compress to ~270 bytes each, keeping this >1 GiB test fast and small.
		const pageSize = 65536
		lockPgno := ltx.LockPgno(pageSize) // 16385
		commit := lockPgno + 1             // 16386

		basePage := bytes.Repeat([]byte{0x11}, pageSize)
		beforeLockNew := bytes.Repeat([]byte{0xAA}, pageSize)
		afterLockNew := bytes.Repeat([]byte{0xBB}, pageSize)

		// Build snapshot spanning lockPgno (skipping lockPgno).
		var snapBuf bytes.Buffer
		enc, err := ltx.NewEncoder(&snapBuf)
		if err != nil {
			t.Fatal(err)
		}
		if err := enc.EncodeHeader(ltx.Header{
			Version: ltx.Version, PageSize: pageSize, Commit: commit, MinTXID: 1, MaxTXID: 1, Timestamp: 1000,
		}); err != nil {
			t.Fatal(err)
		}
		snapChksum := ltx.ChecksumFlag
		for pgno := uint32(1); pgno <= commit; pgno++ {
			if pgno == lockPgno {
				continue
			}
			if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, basePage); err != nil {
				t.Fatal(err)
			}
			snapChksum = ltx.ChecksumFlag | (snapChksum ^ ltx.ChecksumPage(pgno, basePage))
		}
		enc.SetPostApplyChecksum(snapChksum)
		if err := enc.Close(); err != nil {
			t.Fatal(err)
		}

		// Incremental updates lockPgno-1 and lockPgno+1.
		postChksum := snapChksum
		postChksum = ltx.ChecksumFlag | (postChksum ^ ltx.ChecksumPage(lockPgno-1, basePage) ^ ltx.ChecksumPage(lockPgno-1, beforeLockNew))
		postChksum = ltx.ChecksumFlag | (postChksum ^ ltx.ChecksumPage(lockPgno+1, basePage) ^ ltx.ChecksumPage(lockPgno+1, afterLockNew))
		incr := mustBuildLTXFile(t, ltx.Header{
			Version: ltx.Version, PageSize: pageSize, Commit: commit, MinTXID: 2, MaxTXID: 2, Timestamp: 2000, PreApplyChecksum: snapChksum,
		}, []uint32{lockPgno - 1, lockPgno + 1}, [][]byte{beforeLockNew, afterLockNew}, postChksum)

		// Stream output through a verifier writer without retaining 1 GiB in memory.
		var writtenPages uint32
		zeroPage := make([]byte, pageSize)
		w := &pageCheckingWriter{
			pageSize: pageSize,
			onPage: func(pgno uint32, data []byte) error {
				writtenPages++
				switch pgno {
				case lockPgno - 1:
					if !bytes.Equal(data, beforeLockNew) {
						return fmt.Errorf("page %d mismatch", pgno)
					}
				case lockPgno:
					if !bytes.Equal(data, zeroPage) {
						return fmt.Errorf("lock page %d is not zeroed", pgno)
					}
				case lockPgno + 1:
					if !bytes.Equal(data, afterLockNew) {
						return fmt.Errorf("page %d mismatch", pgno)
					}
				default:
					if !bytes.Equal(data, basePage) {
						return fmt.Errorf("page %d mismatch", pgno)
					}
				}
				return nil
			},
		}

		if err := restoreMergedDatabaseTo(t.Context(), w, []io.Reader{
			bytes.NewReader(snapBuf.Bytes()), bytes.NewReader(incr),
		}); err != nil {
			t.Fatal(err)
		}
		if writtenPages != commit {
			t.Fatalf("writtenPages=%d, want %d", writtenPages, commit)
		}
	})

	t.Run("ChecksumValidation", func(t *testing.T) {
		const pageSize = 512
		p1 := bytes.Repeat([]byte{0x11}, pageSize)
		p2 := bytes.Repeat([]byte{0x22}, pageSize)
		p2New := bytes.Repeat([]byte{0x33}, pageSize)
		c0 := calcDatabaseChecksum(pageSize, [][]byte{p1, p2})
		c1 := calcDatabaseChecksum(pageSize, [][]byte{p1, p2New})

		validSnap := mustBuildLTXFile(t, ltx.Header{
			Version: ltx.Version, PageSize: pageSize, Commit: 2, MinTXID: 1, MaxTXID: 1, Timestamp: 1000,
		}, []uint32{1, 2}, [][]byte{p1, p2}, c0)
		validIncr := mustBuildLTXFile(t, ltx.Header{
			Version: ltx.Version, PageSize: pageSize, Commit: 2, MinTXID: 2, MaxTXID: 2, Timestamp: 2000, PreApplyChecksum: c0,
		}, []uint32{2}, [][]byte{p2New}, c1)

		// Corrupt file checksum in snapshot.
		corruptSnap := bytes.Clone(validSnap)
		corruptSnap[len(corruptSnap)-1] ^= 0xFF
		if err := restoreMergedDatabaseTo(t.Context(), io.Discard, []io.Reader{bytes.NewReader(corruptSnap), bytes.NewReader(validIncr)}); !errors.Is(err, ltx.ErrChecksumMismatch) {
			t.Fatalf("expected ErrChecksumMismatch for corrupt snapshot, got: %v", err)
		}

		// Corrupt file checksum in incremental.
		corruptIncr := bytes.Clone(validIncr)
		corruptIncr[len(corruptIncr)-1] ^= 0xFF
		if err := restoreMergedDatabaseTo(t.Context(), io.Discard, []io.Reader{bytes.NewReader(validSnap), bytes.NewReader(corruptIncr)}); !errors.Is(err, ltx.ErrChecksumMismatch) {
			t.Fatalf("expected ErrChecksumMismatch for corrupt incremental, got: %v", err)
		}

		// Wrong final post-apply checksum in incremental.
		badPostIncr := mustBuildLTXFile(t, ltx.Header{
			Version: ltx.Version, PageSize: pageSize, Commit: 2, MinTXID: 2, MaxTXID: 2, Timestamp: 2000, PreApplyChecksum: c0,
		}, []uint32{2}, [][]byte{p2New}, ltx.ChecksumFlag|(c1^0x1))
		if err := restoreMergedDatabaseTo(t.Context(), io.Discard, []io.Reader{bytes.NewReader(validSnap), bytes.NewReader(badPostIncr)}); err == nil || !strings.Contains(err.Error(), "post-apply checksum") {
			t.Fatalf("expected post-apply checksum mismatch error, got: %v", err)
		}

		// Wrong snapshot post-apply checksum (even when final incremental is NoChecksum).
		badSnap := mustBuildChecksummedSnapshotLTX(t, pageSize, [][]byte{p1, p2}, 0x2)
		noChkIncr := mustBuildLTXFile(t, ltx.Header{
			Version: ltx.Version, Flags: ltx.HeaderFlagNoChecksum, PageSize: pageSize, Commit: 2, MinTXID: 2, MaxTXID: 2, Timestamp: 2000,
		}, []uint32{2}, [][]byte{p2New}, 0)
		if err := restoreMergedDatabaseTo(t.Context(), io.Discard, []io.Reader{bytes.NewReader(badSnap), bytes.NewReader(noChkIncr)}); err == nil || !strings.Contains(err.Error(), "post-apply checksum") {
			t.Fatalf("expected snapshot post-apply checksum error, got: %v", err)
		}

		// Legacy (NoChecksum) snapshot + tracked incremental: succeeds when final checksum matches.
		noChkSnap := mustBuildLTXFile(t, ltx.Header{
			Version: ltx.Version, Flags: ltx.HeaderFlagNoChecksum, PageSize: pageSize, Commit: 2, MinTXID: 1, MaxTXID: 1, Timestamp: 1000,
		}, []uint32{1, 2}, [][]byte{p1, p2}, 0)
		var mixedOut bytes.Buffer
		if err := restoreMergedDatabaseTo(t.Context(), &mixedOut, []io.Reader{bytes.NewReader(noChkSnap), bytes.NewReader(validIncr)}); err != nil {
			t.Fatalf("legacy snapshot + tracked incremental failed: %v", err)
		}
		if want := append(append([]byte(nil), p1...), p2New...); !bytes.Equal(mixedOut.Bytes(), want) {
			t.Fatal("legacy snapshot + tracked incremental output mismatch")
		}

		// Tracked snapshot + legacy (NoChecksum) incremental: succeeds when snapshot checksum is valid.
		mixedOut.Reset()
		if err := restoreMergedDatabaseTo(t.Context(), &mixedOut, []io.Reader{bytes.NewReader(validSnap), bytes.NewReader(noChkIncr)}); err != nil {
			t.Fatalf("tracked snapshot + legacy incremental failed: %v", err)
		}
		if want := append(append([]byte(nil), p1...), p2New...); !bytes.Equal(mixedOut.Bytes(), want) {
			t.Fatal("tracked snapshot + legacy incremental output mismatch")
		}

		// Corrupt snapshot truncated after page 2 when incremental truncates DB to 1 page:
		// draining snapshot must still catch the corrupt file checksum.
		truncIncr := mustBuildLTXFile(t, ltx.Header{
			Version: ltx.Version, PageSize: pageSize, Commit: 1, MinTXID: 2, MaxTXID: 2, Timestamp: 2000, PreApplyChecksum: c0,
		}, nil, nil, calcDatabaseChecksum(pageSize, [][]byte{p1}))
		if err := restoreMergedDatabaseTo(t.Context(), io.Discard, []io.Reader{bytes.NewReader(corruptSnap), bytes.NewReader(truncIncr)}); !errors.Is(err, ltx.ErrChecksumMismatch) {
			t.Fatalf("expected ErrChecksumMismatch when draining truncated snapshot, got: %v", err)
		}
	})

	t.Run("MissingPageAndErrorWrapping", func(t *testing.T) {
		const pageSize = 512
		p1 := bytes.Repeat([]byte{0x11}, pageSize)
		p2 := bytes.Repeat([]byte{0x22}, pageSize)
		c0 := calcDatabaseChecksum(pageSize, [][]byte{p1, p2})
		snap := mustBuildLTXFile(t, ltx.Header{
			Version: ltx.Version, PageSize: pageSize, Commit: 2, MinTXID: 1, MaxTXID: 1, Timestamp: 1000,
		}, []uint32{1, 2}, [][]byte{p1, p2}, c0)

		// Incremental grows commit to 4 but only supplies page 4 (page 3 missing).
		p4 := bytes.Repeat([]byte{0x44}, pageSize)
		incrMissing := mustBuildLTXFile(t, ltx.Header{
			Version: ltx.Version, Flags: ltx.HeaderFlagNoChecksum, PageSize: pageSize, Commit: 4, MinTXID: 2, MaxTXID: 2, Timestamp: 2000,
		}, []uint32{4}, [][]byte{p4}, 0)
		if err := restoreMergedDatabaseTo(t.Context(), io.Discard, []io.Reader{bytes.NewReader(snap), bytes.NewReader(incrMissing)}); err == nil || !strings.Contains(err.Error(), "unexpected pgno") {
			t.Fatalf("expected unexpected pgno error for missing page 3, got: %v", err)
		}

		// Preserves os.ErrNotExist wrapping for replan retry.
		errReader := errAfterReader{err: os.ErrNotExist}
		if err := restoreMergedDatabaseTo(t.Context(), io.Discard, []io.Reader{bytes.NewReader(snap), errReader}); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected wrapped os.ErrNotExist, got: %v", err)
		}

		// Respects cancelled context.
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := restoreMergedDatabaseTo(ctx, io.Discard, []io.Reader{bytes.NewReader(snap), bytes.NewReader(snap)}); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got: %v", err)
		}
	})

	t.Run("RestorePlanToMultiFileOutputFlushFailure", func(t *testing.T) {
		const pageSize = 4096
		pages := [][]byte{
			newSQLiteHeaderPage(pageSize),
			bytes.Repeat([]byte{0xAA}, pageSize),
		}
		snap := mustBuildSnapshotLTX(t, 1, 1, pageSize, pages)
		incr := mustBuildIncrementalLTX(t, 2, 2, pageSize, 2, 0xBB)

		client := &followTestReplicaClient{
			OpenLTXFileFunc: func(_ context.Context, level int, minTXID, maxTXID ltx.TXID, offset, _ int64) (io.ReadCloser, error) {
				if level == SnapshotLevel && minTXID == 1 && maxTXID == 1 {
					return io.NopCloser(bytes.NewReader(snap[offset:])), nil
				}
				if level == 0 && minTXID == 2 && maxTXID == 2 {
					return io.NopCloser(bytes.NewReader(incr[offset:])), nil
				}
				return nil, os.ErrNotExist
			},
		}
		infos := []*ltx.FileInfo{
			{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 1, Size: int64(len(snap))},
			{Level: 0, MinTXID: 2, MaxTXID: 2, Size: int64(len(incr))},
		}
		r := NewReplicaWithClient(nil, client)
		flushErr := errors.New("disk full on multi-file flush")
		w := &failAfterNWriter{w: io.Discard, failAfter: 0, err: flushErr}
		if err := r.restorePlanTo(t.Context(), w, t.TempDir(), infos); !errors.Is(err, flushErr) {
			t.Fatalf("expected flush error %v, got: %v", flushErr, err)
		}
	})
}

type pageCheckingWriter struct {
	pageSize int
	pgno     uint32
	onPage   func(pgno uint32, data []byte) error
}

func (w *pageCheckingWriter) Write(p []byte) (int, error) {
	if len(p) != w.pageSize {
		return 0, fmt.Errorf("unexpected write size %d, want %d", len(p), w.pageSize)
	}
	w.pgno++
	if err := w.onPage(w.pgno, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

type errAfterReader struct {
	err error
}

func (r errAfterReader) Read([]byte) (int, error) {
	return 0, r.err
}
