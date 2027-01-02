package litestream

import (
	"context"
	"database/sql"
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/superfly/ltx"
)

func writeTestL0File(t testing.TB, db *DB, minTXID, maxTXID ltx.TXID, pageCount int) ltx.Pos {
	t.Helper()

	const pageSize = 4096
	if err := os.MkdirAll(db.LTXLevelDir(0), 0o755); err != nil {
		t.Fatalf("mkdir l0 dir: %v", err)
	}

	path := db.LTXPath(0, minTXID, maxTXID)
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create ltx file: %v", err)
	}
	defer func() { _ = f.Close() }()

	enc, err := ltx.NewEncoder(f)
	if err != nil {
		t.Fatalf("new encoder: %v", err)
	}
	if err := enc.EncodeHeader(ltx.Header{
		Version:   ltx.Version,
		Flags:     ltx.HeaderFlagNoChecksum,
		PageSize:  pageSize,
		Commit:    uint32(pageCount),
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Timestamp: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("encode header: %v", err)
	}

	page := make([]byte, pageSize)
	lockPgno := ltx.LockPgno(pageSize)
	for i := 1; i <= pageCount; i++ {
		pgno := uint32(i)
		if pgno == lockPgno {
			continue
		}
		binary.BigEndian.PutUint32(page[0:4], pgno)
		binary.BigEndian.PutUint64(page[4:12], uint64(maxTXID))
		for off := 16; off < pageSize; off += 64 {
			binary.LittleEndian.PutUint64(page[off:off+8], uint64(i*31+off))
		}
		if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, page); err != nil {
			t.Fatalf("encode page %d: %v", pgno, err)
		}
	}

	if err := enc.Close(); err != nil {
		t.Fatalf("close encoder: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close file: %v", err)
	}
	return enc.PostApplyPos()
}

func TestDB_DeleteLocalLTXFile_PosCache(t *testing.T) {
	t.Run("OlderL0PreservesPosCache", func(t *testing.T) {
		db := NewDB(filepath.Join(t.TempDir(), "db"))
		writeTestL0File(t, db, 1, 1, 2)
		writeTestL0File(t, db, 2, 2, 2)
		writeTestL0File(t, db, 3, 3, 2)
		wantPos := writeTestL0File(t, db, 4, 4, 2)

		pos, err := db.Pos()
		if err != nil {
			t.Fatalf("Pos() error = %v", err)
		}
		if pos != wantPos {
			t.Fatalf("Pos() = %v, want %v", pos, wantPos)
		}

		// Deleting older L0 files below the cached position must keep the cache warm.
		for _, txid := range []ltx.TXID{1, 2, 3} {
			if err := db.deleteLocalLTXFile(0, txid, txid); err != nil {
				t.Fatalf("deleteLocalLTXFile(0, %d, %d) error = %v", txid, txid, err)
			}

			db.pos.Lock()
			cached := db.pos.value
			db.pos.Unlock()
			if cached == nil || *cached != wantPos {
				t.Fatalf("after deleting L0 %d: cached pos = %v, want %v", txid, cached, wantPos)
			}
		}

		got, err := db.Pos()
		if err != nil {
			t.Fatalf("Pos() after older deletes error = %v", err)
		}
		if got != wantPos {
			t.Fatalf("Pos() after older deletes = %v, want %v", got, wantPos)
		}
	})

	t.Run("AnchorFileDeletionInvalidatesPosCache", func(t *testing.T) {
		db := NewDB(filepath.Join(t.TempDir(), "db"))
		writeTestL0File(t, db, 1, 1, 2)
		prevPos := writeTestL0File(t, db, 2, 2, 2)
		anchorPos := writeTestL0File(t, db, 3, 3, 2)

		pos, err := db.Pos()
		if err != nil {
			t.Fatalf("Pos() error = %v", err)
		}
		if pos != anchorPos {
			t.Fatalf("Pos() = %v, want %v", pos, anchorPos)
		}

		if err := db.deleteLocalLTXFile(0, 3, 3); err != nil {
			t.Fatalf("deleteLocalLTXFile(0, 3, 3) error = %v", err)
		}

		db.pos.Lock()
		cached := db.pos.value
		db.pos.Unlock()
		if cached != nil {
			t.Fatalf("cached pos = %v, want nil after anchor deletion", *cached)
		}

		got, err := db.Pos()
		if err != nil {
			t.Fatalf("Pos() after anchor deletion error = %v", err)
		}
		if got != prevPos {
			t.Fatalf("Pos() after anchor deletion = %v, want %v", got, prevPos)
		}
	})

	t.Run("HigherTXIDDeletionInvalidatesPosCache", func(t *testing.T) {
		db := NewDB(filepath.Join(t.TempDir(), "db"))
		writeTestL0File(t, db, 1, 1, 2)
		wantPos := writeTestL0File(t, db, 2, 2, 2)

		if _, err := db.Pos(); err != nil {
			t.Fatalf("Pos() error = %v", err)
		}

		if err := db.deleteLocalLTXFile(0, 5, 5); err != nil {
			t.Fatalf("deleteLocalLTXFile(0, 5, 5) error = %v", err)
		}

		db.pos.Lock()
		cached := db.pos.value
		db.pos.Unlock()
		if cached != nil {
			t.Fatalf("cached pos = %v, want nil after deleting maxTXID > cached TXID", *cached)
		}

		got, err := db.Pos()
		if err != nil {
			t.Fatalf("Pos() recompute error = %v", err)
		}
		if got != wantPos {
			t.Fatalf("Pos() recompute = %v, want %v", got, wantPos)
		}
	})

	t.Run("SnapshotAnchorDeletionInvalidatesPosCache", func(t *testing.T) {
		db := NewDB(filepath.Join(t.TempDir(), "db"))
		snapPos := writeTestL0File(t, db, 1, 10, 4)

		pos, err := db.Pos()
		if err != nil {
			t.Fatalf("Pos() error = %v", err)
		}
		if pos != snapPos {
			t.Fatalf("Pos() = %v, want %v", pos, snapPos)
		}

		if err := db.deleteLocalLTXFile(0, 1, 10); err != nil {
			t.Fatalf("deleteLocalLTXFile(0, 1, 10) error = %v", err)
		}

		db.pos.Lock()
		cached := db.pos.value
		db.pos.Unlock()
		if cached != nil {
			t.Fatalf("cached pos = %v, want nil after snapshot anchor deletion", *cached)
		}

		got, err := db.Pos()
		if err != nil {
			t.Fatalf("Pos() after snapshot anchor deletion error = %v", err)
		}
		if got != (ltx.Pos{}) {
			t.Fatalf("Pos() after snapshot anchor deletion = %v, want zero pos", got)
		}
	})

	t.Run("NonL0DeletionPreservesPosCache", func(t *testing.T) {
		db := NewDB(filepath.Join(t.TempDir(), "db"))
		wantPos := writeTestL0File(t, db, 1, 1, 2)

		if _, err := db.Pos(); err != nil {
			t.Fatalf("Pos() error = %v", err)
		}

		if err := db.deleteLocalLTXFile(1, 1, 10); err != nil {
			t.Fatalf("deleteLocalLTXFile(1, 1, 10) error = %v", err)
		}

		db.pos.Lock()
		cached := db.pos.value
		db.pos.Unlock()
		if cached == nil || *cached != wantPos {
			t.Fatalf("cached pos = %v, want %v", cached, wantPos)
		}
	})
}

func TestDB_PosCache_ResetLocalState(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.CheckpointInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer func() { _ = db.Close(context.Background()) }()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open() error = %v", err)
	}
	defer func() { _ = sqldb.Close() }()

	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatalf("create table: %v", err)
	}

	ctx := t.Context()
	if err := db.Sync(ctx); err != nil {
		t.Fatalf("Sync() error = %v", err)
	}

	pos, err := db.Pos()
	if err != nil {
		t.Fatalf("Pos() error = %v", err)
	}
	if pos.TXID == 0 {
		t.Fatal("expected non-zero TXID after sync")
	}

	if err := db.ResetLocalState(ctx); err != nil {
		t.Fatalf("ResetLocalState() error = %v", err)
	}

	db.pos.Lock()
	cached := db.pos.value
	db.pos.Unlock()
	if cached != nil {
		t.Fatalf("cached pos = %v, want nil after ResetLocalState", *cached)
	}

	pos, err = db.Pos()
	if err != nil {
		t.Fatalf("Pos() after reset error = %v", err)
	}
	if pos != (ltx.Pos{}) {
		t.Fatalf("Pos() after reset = %v, want zero pos", pos)
	}
}

func TestDB_PosCache_RenameFailureInvalidates(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.CheckpointInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer func() { _ = db.Close(context.Background()) }()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open() error = %v", err)
	}
	defer func() { _ = sqldb.Close() }()

	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}

	ctx := t.Context()
	if err := db.Sync(ctx); err != nil {
		t.Fatalf("initial Sync() error = %v", err)
	}

	pos1, err := db.Pos()
	if err != nil {
		t.Fatalf("Pos() error = %v", err)
	}

	// Write a new transaction and place a non-empty directory at the next L0 target
	// path so os.Rename(tmpFilename, filename) fails.
	if _, err := sqldb.Exec(`INSERT INTO t (v) VALUES ('a')`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	nextTXID := pos1.TXID + 1
	blockerDir := db.LTXPath(0, nextTXID, nextTXID)
	if err := os.MkdirAll(filepath.Join(blockerDir, "keep"), 0o755); err != nil {
		t.Fatalf("create blocker dir: %v", err)
	}
	defer func() { _ = os.RemoveAll(blockerDir) }()

	err = db.Sync(ctx)
	if err == nil || !strings.Contains(err.Error(), "rename ltx file") {
		t.Fatalf("Sync() error = %v, want rename ltx file error", err)
	}

	db.pos.Lock()
	cached := db.pos.value
	db.pos.Unlock()
	if cached != nil {
		t.Fatalf("cached pos = %v, want nil after rename failure", *cached)
	}

	if err := os.RemoveAll(blockerDir); err != nil {
		t.Fatalf("remove blocker dir: %v", err)
	}
	got, err := db.Pos()
	if err != nil {
		t.Fatalf("Pos() after rename failure cleanup error = %v", err)
	}
	if got != pos1 {
		t.Fatalf("Pos() after rename failure = %v, want %v", got, pos1)
	}
}

func TestDB_PosCache_ConcurrentRetentionAndSync(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.CheckpointInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer func() { _ = db.Close(context.Background()) }()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open() error = %v", err)
	}
	defer func() { _ = sqldb.Close() }()

	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, v INT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}

	ctx := t.Context()
	// Seed a few L0 files so retention has older files to delete.
	for i := range 5 {
		if _, err := sqldb.Exec(`INSERT INTO t (v) VALUES (?)`, i); err != nil {
			t.Fatalf("seed insert %d: %v", i, err)
		}
		if err := db.Sync(ctx); err != nil {
			t.Fatalf("seed Sync %d: %v", i, err)
		}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 3)

	// Writer + Sync loop.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 5; i < 35; i++ {
			if _, err := sqldb.Exec(`INSERT INTO t (v) VALUES (?)`, i); err != nil {
				errCh <- err
				return
			}
			if err := db.Sync(ctx); err != nil {
				errCh <- err
				return
			}
		}
	}()

	// Concurrent retention deleting older L0 files strictly below current pos.
	wg.Add(1)
	go func() {
		defer wg.Done()
		nextDelete := ltx.TXID(1)
		for range 100 {
			pos, err := db.Pos()
			if err != nil {
				errCh <- err
				return
			}
			for nextDelete+1 < pos.TXID {
				if err := db.deleteLocalLTXFile(0, nextDelete, nextDelete); err != nil {
					errCh <- err
					return
				}
				nextDelete++
			}
			time.Sleep(time.Millisecond)
		}
	}()

	// Concurrent Pos() reader.
	wg.Add(1)
	go func() {
		defer wg.Done()
		var lastTXID ltx.TXID
		for range 200 {
			pos, err := db.Pos()
			if err != nil {
				errCh <- err
				return
			}
			if pos.TXID < lastTXID {
				errCh <- os.ErrInvalid
				return
			}
			lastTXID = pos.TXID
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent error: %v", err)
	}
}

func TestDB_PosCache_ConcurrentColdPosAndAnchorDelete(t *testing.T) {
	for range 25 {
		db := NewDB(filepath.Join(t.TempDir(), "db"))
		prevPos := writeTestL0File(t, db, 1, 1, 2)
		writeTestL0File(t, db, 2, 2, 64)

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)

		go func() {
			defer wg.Done()
			<-start
			_, _ = db.Pos()
		}()
		go func() {
			defer wg.Done()
			<-start
			if err := db.deleteLocalLTXFile(0, 2, 2); err != nil {
				t.Errorf("deleteLocalLTXFile(0, 2, 2) error = %v", err)
			}
		}()

		close(start)
		wg.Wait()

		// After the anchor file [2,2] is deleted, the cache must never hold TXID 2.
		db.pos.Lock()
		cached := db.pos.value
		db.pos.Unlock()
		if cached != nil && cached.TXID >= 2 {
			t.Fatalf("stale cached pos %v survived deletion of anchor file 2", *cached)
		}

		got, err := db.Pos()
		if err != nil {
			t.Fatalf("Pos() after concurrent anchor delete error = %v", err)
		}
		if got != prevPos {
			t.Fatalf("Pos() = %v, want %v", got, prevPos)
		}
	}
}

func BenchmarkDB_Pos_ColdVerify(b *testing.B) {
	db := NewDB(filepath.Join(b.TempDir(), "db"))
	// 8,192 x 4 KiB = 32 MiB uncompressed snapshot L0 anchor.
	writeTestL0File(b, db, 1, 10, 8192)

	b.ReportAllocs()
	for b.Loop() {
		db.invalidatePosCache()
		if _, err := db.Pos(); err != nil {
			b.Fatalf("Pos() error = %v", err)
		}
	}
}

func BenchmarkDB_Pos_AfterOlderL0Delete(b *testing.B) {
	db := NewDB(filepath.Join(b.TempDir(), "db"))
	// 8,192 x 4 KiB = 32 MiB uncompressed snapshot L0 anchor at TXID 10.
	writeTestL0File(b, db, 1, 10, 8192)
	if _, err := db.Pos(); err != nil {
		b.Fatalf("warm Pos() error = %v", err)
	}

	b.ReportAllocs()
	for b.Loop() {
		if err := db.deleteLocalLTXFile(0, 1, 1); err != nil {
			b.Fatalf("deleteLocalLTXFile() error = %v", err)
		}
		if _, err := db.Pos(); err != nil {
			b.Fatalf("Pos() error = %v", err)
		}
	}
}
