package litestream_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/crc64"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/internal/testingutil"
	"github.com/benbjohnson/litestream/mock"
)

type snapshotCountingClient struct {
	litestream.ReplicaClient
	mu sync.Mutex
	n  int
}

func (c *snapshotCountingClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if level == litestream.SnapshotLevel {
		c.mu.Lock()
		c.n++
		c.mu.Unlock()
	}
	return c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
}

func (c *snapshotCountingClient) writeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

type listCountingClient struct {
	litestream.ReplicaClient
	mu sync.Mutex
	n  int
}

func (c *listCountingClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	c.mu.Lock()
	c.n++
	c.mu.Unlock()
	return c.ReplicaClient.LTXFiles(ctx, level, seek, useMetadata)
}

func (c *listCountingClient) listCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

func (c *listCountingClient) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n = 0
}

func TestDB_Path(t *testing.T) {
	db := testingutil.NewDB(t, "/tmp/db")
	if got, want := db.Path(), `/tmp/db`; got != want {
		t.Fatalf("Path()=%v, want %v", got, want)
	}
}

func TestDB_WALPath(t *testing.T) {
	db := testingutil.NewDB(t, "/tmp/db")
	if got, want := db.WALPath(), `/tmp/db-wal`; got != want {
		t.Fatalf("WALPath()=%v, want %v", got, want)
	}
}

func TestDB_MetaPath(t *testing.T) {
	t.Run("Absolute", func(t *testing.T) {
		db := testingutil.NewDB(t, "/tmp/db")
		if got, want := db.MetaPath(), `/tmp/.db-litestream`; got != want {
			t.Fatalf("MetaPath()=%v, want %v", got, want)
		}
	})
	t.Run("Relative", func(t *testing.T) {
		db := testingutil.NewDB(t, "db")
		if got, want := db.MetaPath(), `.db-litestream`; got != want {
			t.Fatalf("MetaPath()=%v, want %v", got, want)
		}
	})
}

// Ensure we can compute a checksum on the real database.
func TestDB_CRC64(t *testing.T) {
	t.Run("ErrNotExist", func(t *testing.T) {
		db := testingutil.MustOpenDB(t)
		defer testingutil.MustCloseDB(t, db)
		if _, _, err := db.CRC64(context.Background()); !os.IsNotExist(err) {
			t.Fatalf("unexpected error: %#v", err)
		}
	})

	t.Run("DB", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		t.Log("sync database")

		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
		t.Log("compute crc64")

		chksum0, _, err := db.CRC64(context.Background())
		if err != nil {
			t.Fatal(err)
		}

		t.Log("issue change")

		// Issue change that is applied to the WAL. Checksum should not change.
		if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT);`); err != nil {
			t.Fatal(err)
		} else if chksum1, _, err := db.CRC64(context.Background()); err != nil {
			t.Fatal(err)
		} else if chksum0 == chksum1 {
			t.Fatal("expected different checksum event after WAL change")
		}

		t.Log("checkpointing database")

		// Checkpoint change into database. Checksum should change.
		if err := db.Checkpoint(context.Background(), litestream.CheckpointModeTruncate); err != nil {
			t.Fatal(err)
		}

		t.Log("compute crc64 again")

		if chksum2, _, err := db.CRC64(context.Background()); err != nil {
			t.Fatal(err)
		} else if chksum0 == chksum2 {
			t.Fatal("expected different checksums after checkpoint")
		}
	})
}

// Ensure we can sync the real WAL to the shadow WAL.
func TestDB_Sync(t *testing.T) {
	// Ensure sync is skipped if no database exists.
	t.Run("NoDB", func(t *testing.T) {
		db := testingutil.MustOpenDB(t)
		defer testingutil.MustCloseDB(t, db)
		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
	})

	// Ensure sync can successfully run on the initial sync.
	t.Run("Initial", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}

		// Verify page size if now available.
		if db.PageSize() == 0 {
			t.Fatal("expected page size after initial sync")
		}

		// Obtain real WAL size.
		fi, err := os.Stat(db.WALPath())
		if err != nil {
			t.Fatal(err)
		} else if fi.Size() == 0 {
			t.Fatal("expected wal")
		}

		// Ensure position now available.
		if pos, err := db.Pos(); err != nil {
			t.Fatal(err)
		} else if got, want := pos.TXID, ltx.TXID(1); got != want {
			t.Fatalf("pos.Index=%v, want %v", got, want)
		}
	})

	// Ensure DB can keep in sync across multiple Sync() invocations.
	t.Run("MultiSync", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		// Execute a query to force a write to the WAL.
		if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE foo (bar TEXT);`); err != nil {
			t.Fatal(err)
		}

		// Perform initial sync & grab initial position.
		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}

		pos0, err := db.Pos()
		if err != nil {
			t.Fatal(err)
		}

		// Insert into table.
		if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO foo (bar) VALUES ('baz');`); err != nil {
			t.Fatal(err)
		}

		// Sync to ensure position moves forward one page.
		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		} else if pos1, err := db.Pos(); err != nil {
			t.Fatal(err)
		} else if got, want := pos1.TXID, pos0.TXID+1; got != want {
			t.Fatalf("TXID=%v, want %v", got, want)
		}
	})

	// Ensure a WAL file is created if one does not already exist.
	t.Run("NoWAL", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		// Issue initial sync and truncate WAL.
		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}

		// Obtain initial position.
		if _, err := db.Pos(); err != nil {
			t.Fatal(err)
		}

		// Checkpoint & fully close which should close WAL file.
		if err := db.Checkpoint(context.Background(), litestream.CheckpointModeTruncate); err != nil {
			t.Fatal(err)
		}

		// Reconnecting to the same remote target on reopen (below) is the
		// realistic restart scenario -- calcPos recovers the resume position
		// from that target's own listing, so no historical local file (e.g. a
		// superseded snapshot's local copy, already cleaned up once uploaded)
		// is ever needed. A fresh, unrelated remote target would need the full
		// history replayed from TXID 1, which is a distinct, unsupported
		// scenario this test isn't about.
		replicaClient := db.Replica.Client

		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		} else if err := sqldb.Close(); err != nil {
			t.Fatal(err)
		}

		// Remove WAL file.
		if err := os.Remove(db.WALPath()); err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}

		// Reopen the managed database, reconnecting to the same remote target.
		db = testingutil.MustOpenDBAt(t, db.Path())
		db.Replica.Client = replicaClient
		defer testingutil.MustCloseDB(t, db)

		// Re-sync and ensure new generation has been created.
		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}

		// Obtain initial position.
		if _, err := db.Pos(); err != nil {
			t.Fatal(err)
		}
	})

	// Ensure DB can start new generation if it detects it cannot verify last position.
	t.Run("OverwritePrevPosition", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		// Execute a query to force a write to the WAL.
		if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE foo (bar TEXT);`); err != nil {
			t.Fatal(err)
		}

		// Issue initial sync and truncate WAL.
		if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		// Obtain initial position.
		if _, err := db.Pos(); err != nil {
			t.Fatal(err)
		}

		// Fully close which should close WAL file.
		if err := db.Close(t.Context()); err != nil {
			t.Fatal(err)
		} else if err := sqldb.Close(); err != nil {
			t.Fatal(err)
		}

		// Verify WAL does not exist.
		if _, err := os.Stat(db.WALPath()); !os.IsNotExist(err) {
			t.Fatal(err)
		}

		// Insert into table multiple times to move past old offset
		sqldb = testingutil.MustOpenSQLDB(t, db.Path())
		defer testingutil.MustCloseSQLDB(t, sqldb)
		for range 100 {
			if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO foo (bar) VALUES ('baz');`); err != nil {
				t.Fatal(err)
			}
		}

		// Reopen the managed database.
		db = testingutil.MustOpenDBAt(t, db.Path())
		defer testingutil.MustCloseDB(t, db)

		// Re-sync and ensure new generation has been created.
		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}

		// Obtain initial position.
		if _, err := db.Pos(); err != nil {
			t.Fatal(err)
		}
	})

	// Ensure DB checkpoints after minimum number of pages.
	t.Run("MinCheckpointPageN", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		// Execute a query to force a write to the WAL and then sync.
		if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE foo (bar TEXT);`); err != nil {
			t.Fatal(err)
		} else if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		// Write at least minimum number of pages to trigger rollover.
		for i := 0; i < db.MinCheckpointPageN; i++ {
			if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO foo (bar) VALUES ('baz');`); err != nil {
				t.Fatal(err)
			}
		}

		// Sync to shadow WAL. This should trigger a PASSIVE checkpoint because
		// we've exceeded MinCheckpointPageN threshold.
		if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		// Ensure position is now on the third index (TXID 1 = initial,
		// TXID 2 = after inserts, TXID 3 = after PASSIVE checkpoint).
		if pos, err := db.Pos(); err != nil {
			t.Fatal(err)
		} else if got, want := pos.TXID, ltx.TXID(3); got != want {
			t.Fatalf("Index=%v, want %v", got, want)
		}
	})

	// Ensure DB forces a truncate checkpoint once WAL exceeds the threshold.
	t.Run("TruncatePageN", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)
		db.TruncatePageN = 1

		if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE foo (bar TEXT);`); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		payloadSize := db.PageSize()
		if payloadSize == 0 {
			payloadSize = 4096
		}
		payload := strings.Repeat("x", payloadSize)

		// Grow the WAL until we have more than one full page worth of changes.
		for walPageCountForTest(t, db) <= 1 {
			if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO foo (bar) VALUES (?);`, payload); err != nil {
				t.Fatal(err)
			}
		}

		if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		if got := walPageCountForTest(t, db); got > 1 {
			t.Fatalf("expected truncate checkpoint to shrink wal, pages=%d", got)
		}
	})

	// Ensure DB checkpoints after interval.
	t.Run("CheckpointInterval", func(t *testing.T) {
		t.Skip("TODO(ltx)")

		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		// Execute a query to force a write to the WAL and then sync.
		if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE foo (bar TEXT);`); err != nil {
			t.Fatal(err)
		} else if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		// Reduce checkpoint interval to ensure a rollover is triggered.
		db.CheckpointInterval = 1 * time.Nanosecond

		// Write to WAL & sync.
		if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO foo (bar) VALUES ('baz');`); err != nil {
			t.Fatal(err)
		} else if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		// Ensure position is now on the second index.
		if pos, err := db.Pos(); err != nil {
			t.Fatal(err)
		} else if got, want := pos.TXID, ltx.TXID(1); got != want {
			t.Fatalf("Index=%v, want %v", got, want)
		}
	})
}

func TestDB_SyncPathWithHash(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	path := filepath.Join(dir, "app#1.db")
	primary := testingutil.MustOpenSQLDB(t, path)
	defer testingutil.MustCloseSQLDB(t, primary)
	if _, err := primary.ExecContext(ctx, `CREATE TABLE marker AS SELECT 'from primary' AS value`); err != nil {
		t.Fatal(err)
	}

	db := testingutil.MustOpenDBAt(t, path)
	t.Cleanup(func() { testingutil.MustCloseDB(t, db) })
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "app")); !os.IsNotExist(err) {
		t.Fatalf("expected no database at truncated path, stat returned %v", err)
	}
	if err := db.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	restoredPath := filepath.Join(t.TempDir(), "restored.db")
	if err := db.Replica.Restore(ctx, litestream.RestoreOptions{OutputPath: restoredPath}); err != nil {
		t.Fatal(err)
	}
	restored := testingutil.MustOpenSQLDB(t, restoredPath)
	defer testingutil.MustCloseSQLDB(t, restored)
	var value string
	if err := restored.QueryRowContext(ctx, `SELECT value FROM marker`).Scan(&value); err != nil {
		t.Fatal(err)
	}
	if value != "from primary" {
		t.Fatalf("restored value = %q, want %q", value, "from primary")
	}
}

func TestDB_Compact(t *testing.T) {
	// Ensure that raw L0 transactions can be compacted into the first level.
	t.Run("L1", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := db.Replica.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		// The base (TXID 1) must be captured in a snapshot before an empty L1's
		// first compaction: Compact defers (ErrNoCompaction) until a snapshot
		// exists, rather than pulling the DB-sized base into L1's first file.
		if _, err := db.Snapshot(t.Context()); err != nil {
			t.Fatal(err)
		}

		if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT);`); err != nil {
			t.Fatal(err)
		}
		if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (100)`); err != nil {
			t.Fatal(err)
		}

		if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		if err := db.Replica.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		info, err := db.Compact(t.Context(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := info.Level, 1; got != want {
			t.Fatalf("Level=%v, want %v", got, want)
		}
		if got, want := info.MinTXID, ltx.TXID(2); got != want {
			t.Fatalf("MinTXID=%s, want %s", got, want)
		}
		if got, want := info.MaxTXID, ltx.TXID(2); got != want {
			t.Fatalf("MaxTXID=%s, want %s", got, want)
		}
		if info.Size == 0 {
			t.Fatalf("expected non-zero size")
		}
	})

	// Ensure a TXID gap in remote L0 heals through replica re-upload so
	// compaction can complete on the next pass. See issue #1151.
	t.Run("L0GapHealsViaReplica", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		gapTXID, maxTXID := setupRemoteL0Gap(t, db, sqldb)

		// Compaction stops at the gap and compacts only the contiguous prefix.
		info, err := db.Compact(t.Context(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := info.MaxTXID, gapTXID-1; got != want {
			t.Fatalf("compacted MaxTXID=%s, want %s", got, want)
		}

		// The gap must have invalidated the replica position so the next
		// sync re-uploads the missing file from disk.
		if err := db.Replica.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
		rd, err := db.Replica.Client.OpenLTXFile(t.Context(), 0, gapTXID, gapTXID, 0, 0)
		if err != nil {
			t.Fatalf("missing L0 file was not re-uploaded: %v", err)
		}
		_ = rd.Close()

		// The next compaction pass covers the remainder.
		info, err = db.Compact(t.Context(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := info.MinTXID, gapTXID; got != want {
			t.Fatalf("compacted MinTXID=%s, want %s", got, want)
		}
		if got, want := info.MaxTXID, maxTXID; got != want {
			t.Fatalf("compacted MaxTXID=%s, want %s", got, want)
		}
	})

	// Ensure that higher level compactions pull from the correct levels.
	t.Run("L2+", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := db.Replica.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		// The base (TXID 1) must be captured in a snapshot before an empty L1's
		// first compaction: Compact defers (ErrNoCompaction) until a snapshot
		// exists, rather than pulling the DB-sized base into L1's first file.
		if _, err := db.Snapshot(t.Context()); err != nil {
			t.Fatal(err)
		}

		if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT);`); err != nil {
			t.Fatal(err)
		}

		// TXID 2
		if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (100)`); err != nil {
			t.Fatal(err)
		} else if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		if err := db.Replica.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		// Compact to L1:2-2 (base at TXID 1 is skipped: already in the snapshot)
		if info, err := db.Compact(t.Context(), 1); err != nil {
			t.Fatal(err)
		} else if got, want := ltx.FormatFilename(info.MinTXID, info.MaxTXID), `0000000000000002-0000000000000002.ltx`; got != want {
			t.Fatalf("Filename=%s, want %s", got, want)
		}

		// TXID 3
		if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (100)`); err != nil {
			t.Fatal(err)
		} else if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		if err := db.Replica.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		// Compact to L1:3-3
		if info, err := db.Compact(t.Context(), 1); err != nil {
			t.Fatal(err)
		} else if got, want := ltx.FormatFilename(info.MinTXID, info.MaxTXID), `0000000000000003-0000000000000003.ltx`; got != want {
			t.Fatalf("Filename=%s, want %s", got, want)
		}

		// Compact to L2:2-3 (empty L2 also seeks past the snapshot at TXID 1,
		// pulling both L1 files -- [2,2] and [3,3] -- which both start at or
		// after snapMax+1)
		if info, err := db.Compact(t.Context(), 2); err != nil {
			t.Fatal(err)
		} else if got, want := info.Level, 2; got != want {
			t.Fatalf("Level=%v, want %v", got, want)
		} else if got, want := ltx.FormatFilename(info.MinTXID, info.MaxTXID), `0000000000000002-0000000000000003.ltx`; got != want {
			t.Fatalf("Filename=%s, want %s", got, want)
		}
	})
}

func TestDB_CompactInputCloseError(t *testing.T) {
	closeErr := errors.New("injected input close failure")
	writeErr := errors.New("injected publication failure")
	deleteErr := errors.New("injected retention failure")

	for _, tt := range []struct {
		name      string
		writeErr  error
		deleteErr error
	}{
		{name: "Published"},
		{name: "RetentionFailed", deleteErr: deleteErr},
		{name: "PublicationFailed", writeErr: writeErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			client := file.NewReplicaClient(t.TempDir())
			createTestLTXFile(t, client, 1, 1, 1)
			old := time.Now().Add(-time.Hour)
			for txid := ltx.TXID(1); txid <= 3; txid++ {
				createTestLTXFile(t, client, 0, txid, txid)
				if err := os.Chtimes(client.LTXFilePath(0, txid, txid), old, old); err != nil {
					t.Fatal(err)
				}
			}

			var retentionCalls int
			db := testingutil.NewDB(t, filepath.Join(t.TempDir(), "db"))
			sqldb := testingutil.MustOpenSQLDB(t, db.Path())
			defer testingutil.MustCloseSQLDB(t, sqldb)
			db.MonitorInterval = 0
			db.L0Retention = time.Minute
			db.Replica = litestream.NewReplicaWithClient(db, &mock.ReplicaClient{
				LTXFilesFunc: client.LTXFiles,
				OpenLTXFileFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
					r, err := client.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
					if err != nil {
						return nil, err
					}
					return &compactionInputCloser{ReadCloser: r, err: closeErr}, nil
				},
				WriteLTXFileFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
					if tt.writeErr != nil && level == 1 {
						return nil, tt.writeErr
					}
					return client.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
				},
				DeleteLTXFilesFunc: func(ctx context.Context, infos []*ltx.FileInfo) error {
					retentionCalls++
					if tt.deleteErr != nil {
						return tt.deleteErr
					}
					return client.DeleteLTXFiles(ctx, infos)
				},
			})
			db.Replica.MonitorEnabled = false
			if err := db.Open(); err != nil {
				t.Fatal(err)
			}
			defer testingutil.MustCloseDB(t, db)
			if err := db.Sync(ctx); err != nil {
				t.Fatal(err)
			}

			info, err := db.Compact(ctx, 1)
			for _, want := range []error{closeErr, tt.writeErr, tt.deleteErr} {
				if want != nil && !errors.Is(err, want) {
					t.Errorf("Compact() error = %v, want %v", err, want)
				}
			}

			if tt.writeErr != nil {
				if info != nil || retentionCalls != 0 {
					t.Errorf("Compact() info = %+v, retention calls = %d, want nil and 0", info, retentionCalls)
				}
				return
			}
			if info == nil || info.Level != 1 || info.MinTXID != 2 || info.MaxTXID != 3 || info.Size == 0 {
				t.Errorf("Compact() info = %+v, want published L1 range 2-3 with nonzero size", info)
			}
			if retentionCalls != 1 {
				t.Errorf("retention calls = %d, want 1", retentionCalls)
			}
			for txid := ltx.TXID(1); txid <= 3; txid++ {
				_, err := os.Stat(client.LTXFilePath(0, txid, txid))
				if tt.deleteErr == nil && txid < 3 {
					if !errors.Is(err, os.ErrNotExist) {
						t.Errorf("stat expired L0 TXID %d = %v, want file removed", txid, err)
					}
				} else if err != nil {
					t.Errorf("stat retained L0 TXID %d = %v", txid, err)
				}
			}
		})
	}
}

func TestDB_Compact_LaterBatchFailureRunsL0Retention(t *testing.T) {
	openErr := errors.New("injected second-batch open failure")
	writeErr := errors.New("injected second-batch write failure")
	const firstBatchMax = ltx.TXID(litestream.DefaultCompactionMaxSourceFiles)
	const secondBatchMin = firstBatchMax + 1
	const totalL0 = firstBatchMax + 3

	for _, tt := range []struct {
		name      string
		failOpen  bool
		failWrite bool
		wantErr   error
	}{
		{name: "OpenFailure", failOpen: true, wantErr: openErr},
		{name: "WriteFailure", failWrite: true, wantErr: writeErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			client := file.NewReplicaClient(t.TempDir())
			old := time.Now().Add(-time.Hour)
			for txid := ltx.TXID(1); txid <= totalL0; txid++ {
				createTestLTXFile(t, client, 0, txid, txid)
				if err := os.Chtimes(client.LTXFilePath(0, txid, txid), old, old); err != nil {
					t.Fatal(err)
				}
			}

			var deletedCount int
			db := testingutil.NewDB(t, filepath.Join(t.TempDir(), "db"))
			sqldb := testingutil.MustOpenSQLDB(t, db.Path())
			defer testingutil.MustCloseSQLDB(t, sqldb)
			db.MonitorInterval = 0
			db.L0Retention = time.Minute
			db.Replica = litestream.NewReplicaWithClient(db, &mock.ReplicaClient{
				LTXFilesFunc: client.LTXFiles,
				OpenLTXFileFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
					if tt.failOpen && level == 0 && minTXID == secondBatchMin {
						return nil, openErr
					}
					return client.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
				},
				WriteLTXFileFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
					if tt.failWrite && level == 1 && minTXID == secondBatchMin {
						return nil, writeErr
					}
					return client.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
				},
				DeleteLTXFilesFunc: func(ctx context.Context, infos []*ltx.FileInfo) error {
					deletedCount += len(infos)
					return client.DeleteLTXFiles(ctx, infos)
				},
			})
			db.Replica.MonitorEnabled = false
			if err := db.Open(); err != nil {
				t.Fatal(err)
			}
			defer testingutil.MustCloseDB(t, db)
			if err := db.Sync(ctx); err != nil {
				t.Fatal(err)
			}

			info, err := db.Compact(ctx, 1)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Compact() error = %v, want %v", err, tt.wantErr)
			}
			if info == nil || info.Level != 1 || info.MinTXID != 1 || info.MaxTXID != firstBatchMax || info.Size == 0 {
				t.Fatalf("Compact() info = %+v, want published L1 1-%d with nonzero size", info, firstBatchMax)
			}
			if deletedCount != int(firstBatchMax) {
				t.Errorf("deleted L0 count = %d, want %d", deletedCount, firstBatchMax)
			}
			for txid := ltx.TXID(1); txid <= totalL0; txid++ {
				_, statErr := os.Stat(client.LTXFilePath(0, txid, txid))
				if txid <= firstBatchMax {
					if !errors.Is(statErr, os.ErrNotExist) {
						t.Errorf("stat expired L0 TXID %d = %v, want file removed", txid, statErr)
					}
				} else if statErr != nil {
					t.Errorf("stat retained L0 TXID %d = %v", txid, statErr)
				}
			}
		})
	}
}

type compactionInputCloser struct {
	io.ReadCloser
	err error
}

func (r *compactionInputCloser) Close() error {
	return errors.Join(r.ReadCloser.Close(), r.err)
}

func walPageCountForTest(tb testing.TB, db *litestream.DB) int64 {
	tb.Helper()

	fi, err := os.Stat(db.WALPath())
	if err != nil {
		if os.IsNotExist(err) {
			return 0
		}
		tb.Fatalf("stat wal: %v", err)
	}

	pageSize := db.PageSize()
	if pageSize <= 0 || fi.Size() <= litestream.WALHeaderSize {
		return 0
	}

	frameSize := int64(litestream.WALFrameHeaderSize + pageSize)
	return (fi.Size() - litestream.WALHeaderSize) / frameSize
}

func TestDB_Snapshot(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT);`); err != nil {
		t.Fatal(err)
	} else if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (100)`); err != nil {
		t.Fatal(err)
	} else if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	info, err := db.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got, want := ltx.FormatFilename(info.MinTXID, info.MaxTXID), `0000000000000001-0000000000000002.ltx`; got != want {
		t.Fatalf("Filename=%s, want %s", got, want)
	}

	// Calculate local checksum
	chksum0, _, err := db.CRC64(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	// Fetch remote LTX snapshot file and ensure it matches the checksum of the local database.
	rc, err := db.Replica.Client.OpenLTXFile(t.Context(), litestream.SnapshotLevel, 1, 2, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()

	h := crc64.New(crc64.MakeTable(crc64.ISO))
	if err := ltx.NewDecoder(rc).DecodeDatabaseTo(h); err != nil {
		t.Fatal(err)
	} else if got, want := h.Sum64(), chksum0; got != want {
		t.Fatal("snapshot checksum mismatch")
	}
}

func TestDB_SnapshotExcludesUnsyncedWALFrames(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INTEGER PRIMARY KEY);`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (1);`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	pos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}

	if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (2);`); err != nil {
		t.Fatal(err)
	}

	info, err := db.Snapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if info.MaxTXID != pos.TXID {
		t.Fatalf("snapshot txid=%s, want %s", info.MaxTXID, pos.TXID)
	}

	rc, err := db.Replica.Client.OpenLTXFile(t.Context(), litestream.SnapshotLevel, 1, pos.TXID, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()

	restorePath := filepath.Join(t.TempDir(), "snapshot.db")
	f, err := os.Create(restorePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := ltx.NewDecoder(rc).DecodeDatabaseTo(f); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	restored := testingutil.MustOpenSQLDB(t, restorePath)
	defer testingutil.MustCloseSQLDB(t, restored)

	var count int
	if err := restored.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM t;`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("restored row count=%d, want 1", count)
	}
}

// TestDB_ResumeFromSnapshotHeadAfterRestore exercises the fresh-volume restore
// path when the replica's head lives only at the snapshot level (L9) with an
// empty increment level (L0) -- the state left by a freshly-snapshotted or
// idle-then-pruned database. Opening a restored copy must recover the head
// position from L9 (via remoteHead) rather than treating the replica as empty,
// which would leave the DB at TXID 0 and re-snapshot from scratch on the next
// write, rewinding the backup onto a divergent lineage.
func TestDB_ResumeFromSnapshotHeadAfterRestore(t *testing.T) {
	db0, sqldb0 := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db0, sqldb0)

	ctx := t.Context()

	// Build a remote whose head is a snapshot at L9 with an empty L0.
	if _, err := sqldb0.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
		t.Fatal(err)
	} else if err := db0.Sync(ctx); err != nil { // base [1,1] -> L9
		t.Fatal(err)
	}
	if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (1);`); err != nil {
		t.Fatal(err)
	} else if err := db0.Sync(ctx); err != nil { // increment [2,2] -> L0
		t.Fatal(err)
	}
	if _, err := db0.Snapshot(ctx); err != nil { // boundary snapshot [1,2] -> L9
		t.Fatal(err)
	}

	client := db0.Replica.Client

	// Drop the L0 increment so the head lives only at L9, as retention would.
	if err := client.DeleteLTXFiles(ctx, []*ltx.FileInfo{{Level: 0, MinTXID: 2, MaxTXID: 2}}); err != nil {
		t.Fatal(err)
	}

	// Sanity-check the remote shape: head at TXID 2 in L9, nothing in L0.
	if info, err := db0.Replica.MaxLTXFileInfo(ctx, litestream.SnapshotLevel); err != nil {
		t.Fatal(err)
	} else if info.MaxTXID != 2 {
		t.Fatalf("snapshot head TXID=%d, want 2", info.MaxTXID)
	}
	if info, err := db0.Replica.MaxLTXFileInfo(ctx, 0); err != nil {
		t.Fatal(err)
	} else if info.MaxTXID != 0 {
		t.Fatalf("L0 head TXID=%d, want 0 (empty)", info.MaxTXID)
	}

	// Restore to a brand-new volume: a plain DB file with no litestream meta.
	restoredPath := filepath.Join(t.TempDir(), "restored", "db")
	if err := db0.Replica.Restore(ctx, litestream.RestoreOptions{
		OutputPath:     restoredPath,
		IntegrityCheck: litestream.IntegrityCheckNone,
	}); err != nil {
		t.Fatal(err)
	}

	// Open the restored DB against the same remote.
	db1 := testingutil.NewDB(t, restoredPath)
	db1.MonitorInterval = 0     // init runs lazily on first Sync
	db1.ShutdownSyncTimeout = 0 // no shutdown sync retry
	db1.Replica = litestream.NewReplica(db1)
	db1.Replica.Client = client
	db1.Replica.MonitorEnabled = false
	if err := db1.Open(); err != nil {
		t.Fatal(err)
	}
	defer testingutil.MustCloseDB(t, db1)

	// First DB sync triggers init -> checkDatabaseBehindReplica (restore recovery)
	// then captures locally; force the replica upload afterward since the
	// background monitor is disabled in tests.
	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db1.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// The restore must recover its position from the replica's head and continue
	// forward on the SAME lineage. Without the fix, checkDatabaseBehindReplica
	// sees an empty L0, treats the replica as empty, leaves the DB at TXID 0, and
	// the next sync re-snapshots from TXID 1 -- a rewind onto a divergent lineage
	// whose head never advances past 2. With the fix it recovers the head (TXID 2)
	// and replication moves monotonically forward. (A restored database has a
	// fresh WAL, so that forward step is written as a boundary snapshot at the
	// next TXID rather than a plain increment -- still the same lineage, not a new
	// base.)
	if pos, err := db1.Pos(); err != nil {
		t.Fatal(err)
	} else if pos.TXID < 2 {
		t.Fatalf("resumed TXID=%d, want >= 2 (a lower value means it rewound and re-snapshotted from scratch)", pos.TXID)
	}
	if st, err := db1.SyncStatus(ctx); err != nil {
		t.Fatal(err)
	} else if !st.InSync || st.RemoteTXID <= 2 {
		t.Fatalf("post-resume sync status=%+v, want InSync with RemoteTXID > 2 (replication did not continue forward on the same backup)", st)
	}

	// The restored + resumed database still holds the original row.
	verifyPath := filepath.Join(t.TempDir(), "verify", "db")
	if err := db1.Replica.Restore(ctx, litestream.RestoreOptions{
		OutputPath:     verifyPath,
		IntegrityCheck: litestream.IntegrityCheckNone,
	}); err != nil {
		t.Fatal(err)
	}
	verifyDB := testingutil.MustOpenSQLDB(t, verifyPath)
	defer testingutil.MustCloseSQLDB(t, verifyDB)
	var count int
	if err := verifyDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM t;`).Scan(&count); err != nil {
		t.Fatal(err)
	} else if count != 1 {
		t.Fatalf("restored row count=%d, want 1", count)
	}
}

func TestDB_ResumeFromCompactedL1HeadWithEmptyL0(t *testing.T) {
	ctx := t.Context()
	db0, sqldb0 := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db0, sqldb0)

	// Build L9 [1,1], L0 [2..4], compact to L1 [2,4], then expire all L0.
	if _, err := sqldb0.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
		t.Fatal(err)
	} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 1 -> L9
		t.Fatal(err)
	}
	for id := 1; id <= 3; id++ {
		if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
			t.Fatal(err)
		} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 2, 3, 4 -> L0
			t.Fatal(err)
		}
	}
	if _, err := db0.Compact(ctx, 1); err != nil {
		t.Fatal(err)
	}

	client := db0.Replica.Client
	if err := client.DeleteLTXFiles(ctx, []*ltx.FileInfo{
		{Level: 0, MinTXID: 2, MaxTXID: 2},
		{Level: 0, MinTXID: 3, MaxTXID: 3},
		{Level: 0, MinTXID: 4, MaxTXID: 4},
	}); err != nil {
		t.Fatal(err)
	}

	// Restore to a fresh volume with no local litestream state.
	restoredPath := filepath.Join(t.TempDir(), "restored", "db")
	if err := db0.Replica.Restore(ctx, litestream.RestoreOptions{
		OutputPath:     restoredPath,
		IntegrityCheck: litestream.IntegrityCheckQuick,
	}); err != nil {
		t.Fatal(err)
	}

	db1 := testingutil.NewDB(t, restoredPath)
	db1.MonitorInterval = 0
	db1.ShutdownSyncTimeout = 0
	db1.Replica = litestream.NewReplica(db1)
	db1.Replica.Client = client
	db1.Replica.MonitorEnabled = false
	if err := db1.Open(); err != nil {
		t.Fatal(err)
	}
	defer testingutil.MustCloseDB(t, db1)

	sqldb1 := testingutil.MustOpenSQLDB(t, restoredPath)
	defer testingutil.MustCloseSQLDB(t, sqldb1)

	if _, err := sqldb1.ExecContext(ctx, `INSERT INTO t (id) VALUES (4);`); err != nil {
		t.Fatal(err)
	}
	if err := db1.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}

	pos, err := db1.Pos()
	if err != nil {
		t.Fatal(err)
	}
	if pos.TXID != 5 {
		t.Fatalf("resumed TXID = %d, want 5", pos.TXID)
	}
	st, err := db1.SyncStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !st.InSync || st.LocalTXID != 5 || st.RemoteTXID != 5 {
		t.Fatalf("SyncStatus = %+v, want {LocalTXID:5 RemoteTXID:5 InSync:true}", st)
	}

	// Staged local compacted anchor [2,4] must be cleaned up once [5,5] is durable.
	if _, err := os.Stat(db1.LTXPath(0, 2, 4)); !os.IsNotExist(err) {
		t.Fatalf("expected staged local compacted anchor [2,4] to be removed, stat err = %v", err)
	}

	// Verify restore includes both original rows and the new write.
	verifyPath := filepath.Join(t.TempDir(), "verify", "db")
	if err := db1.Replica.Restore(ctx, litestream.RestoreOptions{
		OutputPath:     verifyPath,
		IntegrityCheck: litestream.IntegrityCheckQuick,
	}); err != nil {
		t.Fatal(err)
	}
	verifyDB := testingutil.MustOpenSQLDB(t, verifyPath)
	defer testingutil.MustCloseSQLDB(t, verifyDB)
	var count int
	if err := verifyDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM t;`).Scan(&count); err != nil {
		t.Fatal(err)
	} else if count != 4 {
		t.Fatalf("restored row count = %d, want 4", count)
	}
}

func TestDB_ResumeFromCompactedL2HeadWithStaleL0(t *testing.T) {
	ctx := t.Context()
	db0, sqldb0 := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db0, sqldb0)

	// Build L9 [1,1], L0 [2..10], compact to L1 and L2 [2,10].
	if _, err := sqldb0.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
		t.Fatal(err)
	} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 1 -> L9
		t.Fatal(err)
	}
	for id := 1; id <= 9; id++ {
		if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
			t.Fatal(err)
		} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 2..10 -> L0
			t.Fatal(err)
		}
	}
	if _, err := db0.Compact(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := db0.Compact(ctx, 2); err != nil {
		t.Fatal(err)
	}

	// Leave stale L0 [2,2], delete L0 [3..10] and L1 so head lives only at L2 [2,10].
	client := db0.Replica.Client
	var toDelete []*ltx.FileInfo
	for txid := ltx.TXID(3); txid <= 10; txid++ {
		toDelete = append(toDelete, &ltx.FileInfo{Level: 0, MinTXID: txid, MaxTXID: txid})
	}
	toDelete = append(toDelete, &ltx.FileInfo{Level: 1, MinTXID: 2, MaxTXID: 10})
	if err := client.DeleteLTXFiles(ctx, toDelete); err != nil {
		t.Fatal(err)
	}

	// Restore to a fresh volume with no local litestream state.
	restoredPath := filepath.Join(t.TempDir(), "restored", "db")
	if err := db0.Replica.Restore(ctx, litestream.RestoreOptions{
		OutputPath:     restoredPath,
		IntegrityCheck: litestream.IntegrityCheckQuick,
	}); err != nil {
		t.Fatal(err)
	}

	db1 := testingutil.NewDB(t, restoredPath)
	db1.MonitorInterval = 0
	db1.ShutdownSyncTimeout = 0
	db1.Replica = litestream.NewReplica(db1)
	db1.Replica.Client = client
	db1.Replica.MonitorEnabled = false
	if err := db1.Open(); err != nil {
		t.Fatal(err)
	}
	defer testingutil.MustCloseDB(t, db1)

	sqldb1 := testingutil.MustOpenSQLDB(t, restoredPath)
	defer testingutil.MustCloseSQLDB(t, sqldb1)

	if _, err := sqldb1.ExecContext(ctx, `INSERT INTO t (id) VALUES (10);`); err != nil {
		t.Fatal(err)
	}
	if err := db1.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}

	pos, err := db1.Pos()
	if err != nil {
		t.Fatal(err)
	}
	if pos.TXID != 11 {
		t.Fatalf("resumed TXID = %d, want 11", pos.TXID)
	}
	st, err := db1.SyncStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !st.InSync || st.LocalTXID != 11 || st.RemoteTXID != 11 {
		t.Fatalf("SyncStatus = %+v, want {LocalTXID:11 RemoteTXID:11 InSync:true}", st)
	}

	// Staged local compacted anchor [2,10] must be cleaned up once [11,11] is durable.
	if _, err := os.Stat(db1.LTXPath(0, 2, 10)); !os.IsNotExist(err) {
		t.Fatalf("expected staged local compacted anchor [2,10] to be removed, stat err = %v", err)
	}

	// Verify restore includes all 10 rows (original 9 + new write).
	verifyPath := filepath.Join(t.TempDir(), "verify", "db")
	if err := db1.Replica.Restore(ctx, litestream.RestoreOptions{
		OutputPath:     verifyPath,
		IntegrityCheck: litestream.IntegrityCheckQuick,
	}); err != nil {
		t.Fatal(err)
	}
	verifyDB := testingutil.MustOpenSQLDB(t, verifyPath)
	defer testingutil.MustCloseSQLDB(t, verifyDB)
	var count int
	if err := verifyDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM t;`).Scan(&count); err != nil {
		t.Fatal(err)
	} else if count != 10 {
		t.Fatalf("restored row count = %d, want 10", count)
	}
}

func TestDB_ResumeFromCompactedL2Head_RetryAfterInvalidatePos(t *testing.T) {
	for _, keepStaleL0 := range []bool{false, true} {
		name := "EmptyL0"
		if keepStaleL0 {
			name = "StaleL0"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			db0, sqldb0 := testingutil.MustOpenDBs(t)
			defer testingutil.MustCloseDBs(t, db0, sqldb0)

			if _, err := sqldb0.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
				t.Fatal(err)
			} else if err := db0.SyncAndWait(ctx); err != nil {
				t.Fatal(err)
			}
			for id := 1; id <= 9; id++ {
				if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
					t.Fatal(err)
				} else if err := db0.SyncAndWait(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := db0.Compact(ctx, 1); err != nil {
				t.Fatal(err)
			}
			if _, err := db0.Compact(ctx, 2); err != nil {
				t.Fatal(err)
			}

			client := db0.Replica.Client
			var toDelete []*ltx.FileInfo
			startDel := ltx.TXID(2)
			if keepStaleL0 {
				startDel = 3
			}
			for txid := startDel; txid <= 10; txid++ {
				toDelete = append(toDelete, &ltx.FileInfo{Level: 0, MinTXID: txid, MaxTXID: txid})
			}
			toDelete = append(toDelete, &ltx.FileInfo{Level: 1, MinTXID: 2, MaxTXID: 10})
			if err := client.DeleteLTXFiles(ctx, toDelete); err != nil {
				t.Fatal(err)
			}

			restoredPath := filepath.Join(t.TempDir(), "restored", "db")
			if err := db0.Replica.Restore(ctx, litestream.RestoreOptions{
				OutputPath:     restoredPath,
				IntegrityCheck: litestream.IntegrityCheckQuick,
			}); err != nil {
				t.Fatal(err)
			}

			db1 := testingutil.NewDB(t, restoredPath)
			db1.MonitorInterval = 0
			db1.ShutdownSyncTimeout = 0
			db1.Replica = litestream.NewReplica(db1)
			db1.Replica.Client = client
			db1.Replica.MonitorEnabled = false
			if err := db1.Open(); err != nil {
				t.Fatal(err)
			}
			defer testingutil.MustCloseDB(t, db1)

			sqldb1 := testingutil.MustOpenSQLDB(t, restoredPath)
			defer testingutil.MustCloseSQLDB(t, sqldb1)

			if _, err := sqldb1.ExecContext(ctx, `INSERT INTO t (id) VALUES (10);`); err != nil {
				t.Fatal(err)
			}
			// Local sync stages [2,10] and writes [11,11] locally, without uploading yet.
			if err := db1.Sync(ctx); err != nil {
				t.Fatal(err)
			}

			// Invalidate replica position before upload (simulating failed upload retry).
			// Replica.Sync must recalculate from L2 [2,10] and upload [11,11], not seek [2,2]/[3,3].
			db1.Replica.InvalidatePos()
			if err := db1.Replica.Sync(ctx); err != nil {
				t.Fatalf("Replica.Sync() after InvalidatePos failed: %v", err)
			}

			st, err := db1.SyncStatus(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !st.InSync || st.LocalTXID != 11 || st.RemoteTXID != 11 {
				t.Fatalf("SyncStatus = %+v, want {LocalTXID:11 RemoteTXID:11 InSync:true}", st)
			}

			verifyPath := filepath.Join(t.TempDir(), "verify", "db")
			if err := db1.Replica.Restore(ctx, litestream.RestoreOptions{
				OutputPath:     verifyPath,
				IntegrityCheck: litestream.IntegrityCheckQuick,
			}); err != nil {
				t.Fatal(err)
			}
			verifyDB := testingutil.MustOpenSQLDB(t, verifyPath)
			defer testingutil.MustCloseSQLDB(t, verifyDB)
			var count int
			if err := verifyDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM t;`).Scan(&count); err != nil {
				t.Fatal(err)
			} else if count != 10 {
				t.Fatalf("restored row count = %d, want 10", count)
			}
		})
	}
}

func TestDB_ResumeFromCompactedHead_SnapshotAfterAdoption(t *testing.T) {
	ctx := t.Context()
	db0, sqldb0 := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db0, sqldb0)

	if _, err := sqldb0.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
		t.Fatal(err)
	} else if err := db0.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	for id := 1; id <= 3; id++ {
		if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
			t.Fatal(err)
		} else if err := db0.SyncAndWait(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db0.Compact(ctx, 1); err != nil {
		t.Fatal(err)
	}

	client := db0.Replica.Client
	if err := client.DeleteLTXFiles(ctx, []*ltx.FileInfo{
		{Level: 0, MinTXID: 2, MaxTXID: 2},
		{Level: 0, MinTXID: 3, MaxTXID: 3},
		{Level: 0, MinTXID: 4, MaxTXID: 4},
	}); err != nil {
		t.Fatal(err)
	}

	restoredPath := filepath.Join(t.TempDir(), "restored", "db")
	if err := db0.Replica.Restore(ctx, litestream.RestoreOptions{
		OutputPath:     restoredPath,
		IntegrityCheck: litestream.IntegrityCheckQuick,
	}); err != nil {
		t.Fatal(err)
	}

	db1 := testingutil.NewDB(t, restoredPath)
	db1.MonitorInterval = 0
	db1.ShutdownSyncTimeout = 0
	db1.Replica = litestream.NewReplica(db1)
	db1.Replica.Client = client
	db1.Replica.MonitorEnabled = false
	if err := db1.Open(); err != nil {
		t.Fatal(err)
	}
	defer testingutil.MustCloseDB(t, db1)

	sqldb1 := testingutil.MustOpenSQLDB(t, restoredPath)
	defer testingutil.MustCloseSQLDB(t, sqldb1)

	if _, err := sqldb1.ExecContext(ctx, `INSERT INTO t (id) VALUES (4);`); err != nil {
		t.Fatal(err)
	}
	if err := db1.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}

	info, err := db1.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot() after compacted anchor adoption failed: %v", err)
	}
	if info.Level != litestream.SnapshotLevel || info.MinTXID != 1 || info.MaxTXID != 5 {
		t.Fatalf("Snapshot() info = %+v, want L9 [1,5]", info)
	}
}

func TestDB_BehindReplica_UnresolvedRemoteGapFailsWithoutWipingLocalL0(t *testing.T) {
	t.Run("GapBetweenL9AndL1PreservesLocalL0", func(t *testing.T) {
		ctx := t.Context()
		db0, sqldb0 := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db0, sqldb0)

		if _, err := sqldb0.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
			t.Fatal(err)
		} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 1 -> L9
			t.Fatal(err)
		}
		for id := 1; id <= 5; id++ {
			if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
				t.Fatal(err)
			} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 2..6 -> L0
				t.Fatal(err)
			}
		}
		if _, err := db0.Compact(ctx, 1); err != nil {
			t.Fatal(err)
		}

		// Create a second remote with L9 [1,1] and an orphan L1 [4,6] (gap at 2..3).
		// Copy L9 [1,1] and L1 [2,6] -> wait, to get an L1 file starting at 4,
		// compact in two batches below instead.
		client := db0.Replica.Client
		// Remove L0 [2..6] and L1 [2,6], then write an orphan L1 [5,6] (copy of L0 [5,5] doesn't matter for header check,
		// use real L0 [5,5] as L1 [5,5] to have a valid LTX file).
		l0Five, err := client.OpenLTXFile(ctx, 0, 5, 5, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.WriteLTXFile(ctx, 1, 5, 5, l0Five); err != nil {
			_ = l0Five.Close()
			t.Fatal(err)
		}
		_ = l0Five.Close()

		if err := client.DeleteLTXFiles(ctx, []*ltx.FileInfo{
			{Level: 0, MinTXID: 2, MaxTXID: 2},
			{Level: 0, MinTXID: 3, MaxTXID: 3},
			{Level: 0, MinTXID: 4, MaxTXID: 4},
			{Level: 0, MinTXID: 5, MaxTXID: 5},
			{Level: 0, MinTXID: 6, MaxTXID: 6},
			{Level: 1, MinTXID: 2, MaxTXID: 6},
		}); err != nil {
			t.Fatal(err)
		}

		// Create a local DB with local L0 state at TXID 2 ([1,1] and [2,2]).
		localDir := t.TempDir()
		localPath := filepath.Join(localDir, "db")
		localDB, localSQL := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, localDB, localSQL)
		_ = localPath
		if _, err := localSQL.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
			t.Fatal(err)
		} else if err := localDB.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := localSQL.ExecContext(ctx, `INSERT INTO t (id) VALUES (1);`); err != nil {
			t.Fatal(err)
		} else if err := localDB.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		localDBPath := localDB.Path()
		localL0Two := localDB.LTXPath(0, 2, 2)
		if err := localDB.Close(ctx); err != nil {
			t.Fatal(err)
		}

		// Reopen against the gapped remote: Sync must fail BEFORE wiping local L0 [2,2].
		reopened := testingutil.NewDB(t, localDBPath)
		reopened.MonitorInterval = 0
		reopened.ShutdownSyncTimeout = 0
		reopened.Replica = litestream.NewReplica(reopened)
		reopened.Replica.Client = client
		reopened.Replica.MonitorEnabled = false
		if err := reopened.Open(); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = reopened.Close(ctx) }()

		if err := reopened.Sync(ctx); err == nil {
			t.Fatal("expected Sync() to fail on unresolved remote gap, got nil")
		} else if !strings.Contains(err.Error(), "non-contiguous ltx files") {
			t.Fatalf("Sync() error = %v, want non-contiguous ltx files", err)
		}
		if _, err := os.Stat(localL0Two); err != nil {
			t.Fatalf("local L0 [2,2] was wiped despite unresolved remote gap: %v", err)
		}
	})

	t.Run("OrphanOnlyRemoteWithoutBaseFails", func(t *testing.T) {
		ctx := t.Context()
		db0, sqldb0 := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db0, sqldb0)

		if _, err := sqldb0.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
			t.Fatal(err)
		} else if err := db0.SyncAndWait(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (1);`); err != nil {
			t.Fatal(err)
		} else if err := db0.SyncAndWait(ctx); err != nil {
			t.Fatal(err)
		}

		client := db0.Replica.Client
		// Copy L0 [2,2] to L1 [2,2], then remove L9 [1,1] and L0 [2,2] leaving only orphan L1 [2,2].
		l0Two, err := client.OpenLTXFile(ctx, 0, 2, 2, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.WriteLTXFile(ctx, 1, 2, 2, l0Two); err != nil {
			_ = l0Two.Close()
			t.Fatal(err)
		}
		_ = l0Two.Close()
		if err := client.DeleteLTXFiles(ctx, []*ltx.FileInfo{
			{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 1},
			{Level: 0, MinTXID: 2, MaxTXID: 2},
		}); err != nil {
			t.Fatal(err)
		}

		freshPath := filepath.Join(t.TempDir(), "db")
		freshSQL := testingutil.MustOpenSQLDB(t, freshPath)
		defer testingutil.MustCloseSQLDB(t, freshSQL)
		if _, err := freshSQL.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
			t.Fatal(err)
		}

		db1 := testingutil.NewDB(t, freshPath)
		db1.MonitorInterval = 0
		db1.ShutdownSyncTimeout = 0
		db1.Replica = litestream.NewReplica(db1)
		db1.Replica.Client = client
		db1.Replica.MonitorEnabled = false
		if err := db1.Open(); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db1.Close(ctx) }()

		if err := db1.Sync(ctx); err == nil {
			t.Fatal("expected Sync() to fail on orphan-only remote without TXID 1 base, got nil")
		} else if !strings.Contains(err.Error(), "non-contiguous ltx files") {
			t.Fatalf("Sync() error = %v, want non-contiguous ltx files", err)
		}
	})

	t.Run("ExternalRetentionWithStaleL0AndL2GapPreservesLocalL0", func(t *testing.T) {
		ctx := t.Context()
		db0, sqldb0 := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db0, sqldb0)

		if _, err := sqldb0.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
			t.Fatal(err)
		} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 1 -> L9
			t.Fatal(err)
		}
		for id := 1; id <= 5; id++ {
			if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
				t.Fatal(err)
			} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 2..6 -> L0
				t.Fatal(err)
			}
		}

		client := db0.Replica.Client
		// Write orphan L2 [5,5] (gap at 3..4) while keeping L9 [1,1] and L0 [2,2].
		l0Five, err := client.OpenLTXFile(ctx, 0, 5, 5, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.WriteLTXFile(ctx, 2, 5, 5, l0Five); err != nil {
			_ = l0Five.Close()
			t.Fatal(err)
		}
		_ = l0Five.Close()
		if err := client.DeleteLTXFiles(ctx, []*ltx.FileInfo{
			{Level: 0, MinTXID: 3, MaxTXID: 3},
			{Level: 0, MinTXID: 4, MaxTXID: 4},
			{Level: 0, MinTXID: 5, MaxTXID: 5},
			{Level: 0, MinTXID: 6, MaxTXID: 6},
		}); err != nil {
			t.Fatal(err)
		}

		// Local DB at TXID 2 with local L0 [2,2] and external retention (RetentionEnabled: false).
		localDB, localSQL := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, localDB, localSQL)
		if _, err := localSQL.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
			t.Fatal(err)
		} else if err := localDB.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := localSQL.ExecContext(ctx, `INSERT INTO t (id) VALUES (1);`); err != nil {
			t.Fatal(err)
		} else if err := localDB.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		localDBPath := localDB.Path()
		localL0Two := localDB.LTXPath(0, 2, 2)
		if err := localDB.Close(ctx); err != nil {
			t.Fatal(err)
		}

		reopened := testingutil.NewDB(t, localDBPath)
		reopened.MonitorInterval = 0
		reopened.ShutdownSyncTimeout = 0
		reopened.RetentionEnabled = false
		reopened.Replica = litestream.NewReplica(reopened)
		reopened.Replica.Client = client
		reopened.Replica.MonitorEnabled = false
		if err := reopened.Open(); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = reopened.Close(ctx) }()

		if err := reopened.Sync(ctx); err == nil {
			t.Fatal("expected Sync() to fail on L2 gap with RetentionEnabled=false, got nil")
		} else if !strings.Contains(err.Error(), "non-contiguous ltx files") {
			t.Fatalf("Sync() error = %v, want non-contiguous ltx files", err)
		}
		if _, err := os.Stat(localL0Two); err != nil {
			t.Fatalf("local L0 [2,2] was wiped despite unresolved L2 gap: %v", err)
		}
	})

	t.Run("EqualOrAheadLocalWithOrphanL1Fails", func(t *testing.T) {
		for _, tc := range []struct {
			name             string
			localWrites      int
			retentionEnabled bool
		}{
			{name: "EqualManaged", localWrites: 4, retentionEnabled: true},
			{name: "AheadManaged", localWrites: 5, retentionEnabled: true},
			{name: "EqualExternalRetention", localWrites: 4, retentionEnabled: false},
			{name: "AheadExternalRetention", localWrites: 5, retentionEnabled: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				db0, sqldb0 := testingutil.MustOpenDBs(t)
				defer testingutil.MustCloseDBs(t, db0, sqldb0)

				if _, err := sqldb0.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
					t.Fatal(err)
				} else if err := db0.SyncAndWait(ctx); err != nil {
					t.Fatal(err)
				}
				for id := 1; id <= 4; id++ {
					if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
						t.Fatal(err)
					} else if err := db0.SyncAndWait(ctx); err != nil {
						t.Fatal(err)
					}
				}

				// Leave L9 [1,1], empty L0, and orphan L1 [5,5] (gap at 2..4).
				client := db0.Replica.Client
				l0Five, err := client.OpenLTXFile(ctx, 0, 5, 5, 0, 0)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := client.WriteLTXFile(ctx, 1, 5, 5, l0Five); err != nil {
					_ = l0Five.Close()
					t.Fatal(err)
				}
				_ = l0Five.Close()
				if err := client.DeleteLTXFiles(ctx, []*ltx.FileInfo{
					{Level: 0, MinTXID: 2, MaxTXID: 2},
					{Level: 0, MinTXID: 3, MaxTXID: 3},
					{Level: 0, MinTXID: 4, MaxTXID: 4},
					{Level: 0, MinTXID: 5, MaxTXID: 5},
				}); err != nil {
					t.Fatal(err)
				}

				// Build a local DB at TXID 5 (equal) or TXID 6 (ahead).
				localDB, localSQL := testingutil.MustOpenDBs(t)
				defer testingutil.MustCloseDBs(t, localDB, localSQL)
				if _, err := localSQL.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
					t.Fatal(err)
				} else if err := localDB.Sync(ctx); err != nil {
					t.Fatal(err)
				}
				for id := 1; id <= tc.localWrites; id++ {
					if _, err := localSQL.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
						t.Fatal(err)
					} else if err := localDB.Sync(ctx); err != nil {
						t.Fatal(err)
					}
				}
				localDBPath := localDB.Path()
				if err := localDB.Close(ctx); err != nil {
					t.Fatal(err)
				}

				reopened := testingutil.NewDB(t, localDBPath)
				reopened.MonitorInterval = 0
				reopened.ShutdownSyncTimeout = 0
				reopened.RetentionEnabled = tc.retentionEnabled
				reopened.Replica = litestream.NewReplica(reopened)
				reopened.Replica.Client = client
				reopened.Replica.MonitorEnabled = false
				if err := reopened.Open(); err != nil {
					t.Fatal(err)
				}
				defer func() { _ = reopened.Close(ctx) }()

				if err := reopened.SyncAndWait(ctx); err == nil {
					t.Fatal("expected SyncAndWait() to fail on orphan L1 gap, got nil")
				} else if !strings.Contains(err.Error(), "non-contiguous ltx files") {
					t.Fatalf("SyncAndWait() error = %v, want non-contiguous ltx files", err)
				}

				// Rejected orphan validation must also block SyncStatus and Close uploads.
				if st, err := reopened.SyncStatus(ctx); err == nil {
					t.Fatalf("expected SyncStatus() to fail after orphan rejection, got %+v", st)
				} else if !strings.Contains(err.Error(), "non-contiguous ltx files") {
					t.Fatalf("SyncStatus() error = %v, want non-contiguous ltx files", err)
				}
				if err := reopened.Close(ctx); err == nil {
					t.Fatal("expected Close() to fail after orphan rejection, got nil")
				}
				if l0Info, err := db0.Replica.MaxLTXFileInfo(ctx, 0); err != nil {
					t.Fatal(err)
				} else if l0Info.MaxTXID != 0 {
					t.Fatalf("Close() unexpectedly published remote L0 %+v after orphan rejection", l0Info)
				}
			})
		}
	})

	t.Run("MissingBaseWithLocalBaseAndRemoteL0Fails", func(t *testing.T) {
		ctx := t.Context()
		db0, sqldb0 := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db0, sqldb0)

		if _, err := sqldb0.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
			t.Fatal(err)
		} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 1 -> L9
			t.Fatal(err)
		}
		if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (1);`); err != nil {
			t.Fatal(err)
		} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 2 -> L0
			t.Fatal(err)
		}

		// Delete remote L9 [1,1] so remote has only L0 [2,2] with no base.
		client := db0.Replica.Client
		if err := client.DeleteLTXFiles(ctx, []*ltx.FileInfo{
			{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 1},
		}); err != nil {
			t.Fatal(err)
		}

		dbPath := db0.Path()
		if err := db0.Close(ctx); err != nil {
			t.Fatal(err)
		}

		reopened := testingutil.NewDB(t, dbPath)
		reopened.MonitorInterval = 0
		reopened.ShutdownSyncTimeout = 5 * time.Second
		reopened.ShutdownSyncInterval = 50 * time.Millisecond
		reopened.RetentionEnabled = false
		reopened.Replica = litestream.NewReplica(reopened)
		reopened.Replica.Client = client
		reopened.Replica.MonitorEnabled = false
		if err := reopened.Open(); err != nil {
			t.Fatal(err)
		}

		if err := reopened.SyncAndWait(ctx); err == nil {
			t.Fatal("expected SyncAndWait() to fail when remote base TXID 1 is missing, got nil")
		} else if !strings.Contains(err.Error(), "non-contiguous ltx files") {
			t.Fatalf("SyncAndWait() error = %v, want non-contiguous ltx files", err)
		}

		// Close must fail promptly on the rejected head instead of retrying for ShutdownSyncTimeout.
		closeStart := time.Now()
		if err := reopened.Close(ctx); err == nil {
			t.Fatal("expected Close() to fail on rejected remote head")
		} else if !strings.Contains(err.Error(), "non-contiguous ltx files") {
			t.Fatalf("Close() error = %v, want non-contiguous ltx files", err)
		}
		if elapsed := time.Since(closeStart); elapsed >= 2*time.Second {
			t.Fatalf("Close() retried rejected head for %v, expected prompt failure", elapsed)
		}
	})
}

type failOnceWriteClient struct {
	litestream.ReplicaClient
	failed atomic.Bool
}

func (c *failOnceWriteClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if c.failed.CompareAndSwap(false, true) {
		return nil, errors.New("injected upload failure")
	}
	return c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
}

func TestDB_ResumeFromSnapshotToCompactedL2Chain_RetryAndUploadError(t *testing.T) {
	for _, keepStaleL0 := range []bool{false, true} {
		name := "EmptyL0"
		if keepStaleL0 {
			name = "StaleL0"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			db0, sqldb0 := testingutil.MustOpenDBs(t)
			defer testingutil.MustCloseDBs(t, db0, sqldb0)

			// Build L9 [1,1], L0 [2..4], snapshot L9 [1,4], then L0 [5..10] -> L1 [5,10] -> L2 [5,10].
			if _, err := sqldb0.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
				t.Fatal(err)
			} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 1 -> L9 [1,1]
				t.Fatal(err)
			}
			for id := 1; id <= 3; id++ {
				if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
					t.Fatal(err)
				} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 2..4 -> L0
					t.Fatal(err)
				}
			}
			if _, err := db0.Snapshot(ctx); err != nil { // L9 [1,4]
				t.Fatal(err)
			}
			if _, err := db0.Compact(ctx, 1); err != nil { // L1 [2,4]
				t.Fatal(err)
			}
			for id := 4; id <= 9; id++ {
				if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
					t.Fatal(err)
				} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 5..10 -> L0
					t.Fatal(err)
				}
			}
			if _, err := db0.Compact(ctx, 1); err != nil { // L1 [5,10]
				t.Fatal(err)
			}
			// Remove L1 [2,4] before compacting L2 so L2 is specifically [5,10].
			client := db0.Replica.Client
			if err := client.DeleteLTXFiles(ctx, []*ltx.FileInfo{
				{Level: 1, MinTXID: 2, MaxTXID: 4},
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := db0.Compact(ctx, 2); err != nil { // L2 [5,10]
				t.Fatal(err)
			}

			// Retain L9 [1,1] & [1,4], L2 [5,10], empty L1, and optionally stale L0 [2,2].
			var toDelete []*ltx.FileInfo
			startDel := ltx.TXID(2)
			if keepStaleL0 {
				startDel = 3
			}
			for txid := startDel; txid <= 10; txid++ {
				toDelete = append(toDelete, &ltx.FileInfo{Level: 0, MinTXID: txid, MaxTXID: txid})
			}
			toDelete = append(toDelete, &ltx.FileInfo{Level: 1, MinTXID: 5, MaxTXID: 10})
			if err := client.DeleteLTXFiles(ctx, toDelete); err != nil {
				t.Fatal(err)
			}

			restoredPath := filepath.Join(t.TempDir(), "restored", "db")
			if err := db0.Replica.Restore(ctx, litestream.RestoreOptions{
				OutputPath:     restoredPath,
				IntegrityCheck: litestream.IntegrityCheckQuick,
			}); err != nil {
				t.Fatal(err)
			}

			flakyClient := &failOnceWriteClient{ReplicaClient: client}
			db1 := testingutil.NewDB(t, restoredPath)
			db1.MonitorInterval = 0
			db1.ShutdownSyncTimeout = 0
			db1.Replica = litestream.NewReplica(db1)
			db1.Replica.Client = flakyClient
			db1.Replica.MonitorEnabled = false
			if err := db1.Open(); err != nil {
				t.Fatal(err)
			}
			defer testingutil.MustCloseDB(t, db1)

			sqldb1 := testingutil.MustOpenSQLDB(t, restoredPath)
			defer testingutil.MustCloseSQLDB(t, sqldb1)

			if _, err := sqldb1.ExecContext(ctx, `INSERT INTO t (id) VALUES (10);`); err != nil {
				t.Fatal(err)
			}
			// Local sync stages L2 [5,10] and writes [11,11] locally.
			if err := db1.Sync(ctx); err != nil {
				t.Fatal(err)
			}

			// Before upload, SyncStatus must report RemoteTXID == 10 (via L9 [1,4] -> L2 [5,10]).
			st, err := db1.SyncStatus(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if st.InSync || st.LocalTXID != 11 || st.RemoteTXID != 10 {
				t.Fatalf("SyncStatus before upload = %+v, want {LocalTXID:11 RemoteTXID:10 InSync:false}", st)
			}

			// First Replica.Sync fails upload and clears r.pos; retry must recalculate
			// through L9 [1,4] -> L2 [5,10] and upload [11,11] without seeking [2,2]/[3,3].
			if err := db1.Replica.Sync(ctx); err == nil {
				t.Fatal("expected injected upload failure")
			}
			if err := db1.Replica.Sync(ctx); err != nil {
				t.Fatalf("Replica.Sync() retry failed: %v", err)
			}

			st, err = db1.SyncStatus(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !st.InSync || st.LocalTXID != 11 || st.RemoteTXID != 11 {
				t.Fatalf("SyncStatus after retry = %+v, want {LocalTXID:11 RemoteTXID:11 InSync:true}", st)
			}

			verifyPath := filepath.Join(t.TempDir(), "verify", "db")
			if err := db1.Replica.Restore(ctx, litestream.RestoreOptions{
				OutputPath:     verifyPath,
				IntegrityCheck: litestream.IntegrityCheckQuick,
			}); err != nil {
				t.Fatal(err)
			}
			verifyDB := testingutil.MustOpenSQLDB(t, verifyPath)
			defer testingutil.MustCloseSQLDB(t, verifyDB)
			var count int
			if err := verifyDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM t;`).Scan(&count); err != nil {
				t.Fatal(err)
			} else if count != 10 {
				t.Fatalf("restored row count = %d, want 10", count)
			}
		})
	}
}

func TestDB_ResumeFromCompactedL2Head_InterruptedProcessCleansStagedAnchor(t *testing.T) {
	ctx := t.Context()
	db0, sqldb0 := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db0, sqldb0)

	if _, err := sqldb0.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
		t.Fatal(err)
	} else if err := db0.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	for id := 1; id <= 9; id++ {
		if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
			t.Fatal(err)
		} else if err := db0.SyncAndWait(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db0.Compact(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := db0.Compact(ctx, 2); err != nil {
		t.Fatal(err)
	}

	client := db0.Replica.Client
	var toDelete []*ltx.FileInfo
	for txid := ltx.TXID(2); txid <= 10; txid++ {
		toDelete = append(toDelete, &ltx.FileInfo{Level: 0, MinTXID: txid, MaxTXID: txid})
	}
	toDelete = append(toDelete, &ltx.FileInfo{Level: 1, MinTXID: 2, MaxTXID: 10})
	if err := client.DeleteLTXFiles(ctx, toDelete); err != nil {
		t.Fatal(err)
	}

	restoredPath := filepath.Join(t.TempDir(), "restored", "db")
	if err := db0.Replica.Restore(ctx, litestream.RestoreOptions{
		OutputPath:     restoredPath,
		IntegrityCheck: litestream.IntegrityCheckQuick,
	}); err != nil {
		t.Fatal(err)
	}

	// Process 1: stage [2,10] and create [11,11] locally, then stop BEFORE uploading [11,11].
	sqldb1 := testingutil.MustOpenSQLDB(t, restoredPath)
	defer testingutil.MustCloseSQLDB(t, sqldb1)
	{
		db1 := testingutil.NewDB(t, restoredPath)
		db1.MonitorInterval = 0
		db1.ShutdownSyncTimeout = 0
		db1.Replica = litestream.NewReplica(db1)
		db1.Replica.Client = client
		db1.Replica.MonitorEnabled = false
		if err := db1.Open(); err != nil {
			t.Fatal(err)
		}
		if _, err := sqldb1.ExecContext(ctx, `INSERT INTO t (id) VALUES (10);`); err != nil {
			t.Fatal(err)
		}
		if err := db1.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		// Close with canceled context so shutdown does not upload [11,11].
		cancelCtx, cancel := context.WithCancel(ctx)
		cancel()
		_ = db1.Close(cancelCtx)
	}

	// Process 2: fresh DB and Replica (in-memory stagedAnchor is nil).
	db2 := testingutil.NewDB(t, restoredPath)
	db2.MonitorInterval = 0
	db2.ShutdownSyncTimeout = 0
	db2.Replica = litestream.NewReplica(db2)
	db2.Replica.Client = client
	db2.Replica.MonitorEnabled = false
	if err := db2.Open(); err != nil {
		t.Fatal(err)
	}
	defer testingutil.MustCloseDB(t, db2)

	// Before upload, staged [2,10] must still be present on disk.
	anchorPath := db2.LTXPath(0, 2, 10)
	if _, err := os.Stat(anchorPath); err != nil {
		t.Fatalf("expected staged anchor [2,10] to exist before upload: %v", err)
	}

	if err := db2.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db2.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// After durable upload of [11,11], [2,10] must be cleaned up.
	if _, err := os.Stat(anchorPath); !os.IsNotExist(err) {
		t.Fatalf("expected staged anchor [2,10] to be removed after upload, stat err = %v", err)
	}
}

func TestDB_ResumeFromCompactedL2HeadWithStaleL0_CompactsL1(t *testing.T) {
	ctx := t.Context()
	db0, sqldb0 := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db0, sqldb0)

	if _, err := sqldb0.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
		t.Fatal(err)
	} else if err := db0.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	for id := 1; id <= 9; id++ {
		if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
			t.Fatal(err)
		} else if err := db0.SyncAndWait(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db0.Compact(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := db0.Compact(ctx, 2); err != nil {
		t.Fatal(err)
	}

	// Keep stale L0 [2,2], delete L0 [3..10] and L1 so head is L2 [2,10].
	client := db0.Replica.Client
	var toDelete []*ltx.FileInfo
	for txid := ltx.TXID(3); txid <= 10; txid++ {
		toDelete = append(toDelete, &ltx.FileInfo{Level: 0, MinTXID: txid, MaxTXID: txid})
	}
	toDelete = append(toDelete, &ltx.FileInfo{Level: 1, MinTXID: 2, MaxTXID: 10})
	if err := client.DeleteLTXFiles(ctx, toDelete); err != nil {
		t.Fatal(err)
	}

	restoredPath := filepath.Join(t.TempDir(), "restored", "db")
	if err := db0.Replica.Restore(ctx, litestream.RestoreOptions{
		OutputPath:     restoredPath,
		IntegrityCheck: litestream.IntegrityCheckQuick,
	}); err != nil {
		t.Fatal(err)
	}

	db1 := testingutil.NewDB(t, restoredPath)
	db1.MonitorInterval = 0
	db1.ShutdownSyncTimeout = 0
	db1.Replica = litestream.NewReplica(db1)
	db1.Replica.Client = client
	db1.Replica.MonitorEnabled = false
	if err := db1.Open(); err != nil {
		t.Fatal(err)
	}
	defer testingutil.MustCloseDB(t, db1)

	sqldb1 := testingutil.MustOpenSQLDB(t, restoredPath)
	defer testingutil.MustCloseSQLDB(t, sqldb1)

	if _, err := sqldb1.ExecContext(ctx, `INSERT INTO t (id) VALUES (10);`); err != nil {
		t.Fatal(err)
	}
	if err := db1.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}

	// Compact L1: first compacts stale L0 [2,2], second bridges 3..10 via L2 [2,10]
	// and compacts [11,11] instead of stalling on the gap.
	if _, err := db1.Compact(ctx, 1); err != nil {
		t.Fatalf("first Compact(1) error = %v", err)
	}
	info, err := db1.Compact(ctx, 1)
	if err != nil {
		t.Fatalf("second Compact(1) error = %v", err)
	}
	if info.MaxTXID != 11 {
		t.Fatalf("Compact(1) MaxTXID = %d, want 11", info.MaxTXID)
	}
}

type perLevelCountingClient struct {
	litestream.ReplicaClient
	calls [litestream.SnapshotLevel + 1]atomic.Int64
}

func (c *perLevelCountingClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	if level >= 0 && level < len(c.calls) {
		c.calls[level].Add(1)
	}
	return c.ReplicaClient.LTXFiles(ctx, level, seek, useMetadata)
}

func TestDB_HealthyRestart_ZeroCompactedLevelListings(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db")
	replicaDir := filepath.Join(t.TempDir(), "replica")

	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	{
		db := litestream.NewDB(dbPath)
		db.MonitorInterval = 0
		db.Replica = litestream.NewReplicaWithClient(db, file.NewReplicaClient(replicaDir))
		db.Replica.MonitorEnabled = false
		if err := db.Open(); err != nil {
			t.Fatal(err)
		}
		if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
			t.Fatal(err)
		} else if err := db.SyncAndWait(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := sqldb.ExecContext(ctx, `INSERT INTO t (id) VALUES (1);`); err != nil {
			t.Fatal(err)
		} else if err := db.SyncAndWait(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}

	client := &perLevelCountingClient{ReplicaClient: file.NewReplicaClient(replicaDir)}
	db := litestream.NewDB(dbPath)
	db.MonitorInterval = 0
	db.Replica = litestream.NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer testingutil.MustCloseDB(t, db)

	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Healthy managed restart must only list L0 and L9 during checkDatabaseBehindReplica.
	for lvl := 1; lvl < litestream.SnapshotLevel; lvl++ {
		if got := client.calls[lvl].Load(); got != 0 {
			t.Fatalf("L%d LTXFiles calls after healthy restart DB.Sync = %d, want 0", lvl, got)
		}
	}
	if err := db.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if got := client.calls[1].Load(); got != 1 {
		t.Fatalf("L1 LTXFiles calls after Replica.Sync = %d, want 1", got)
	}
	for lvl := 2; lvl < litestream.SnapshotLevel; lvl++ {
		if got := client.calls[lvl].Load(); got != 0 {
			t.Fatalf("L%d LTXFiles calls after healthy restart Replica.Sync = %d, want 0", lvl, got)
		}
	}
}

func TestDB_HealthyRestartAfterSnapshotRecovery_ZeroCompactedLevelListings(t *testing.T) {
	ctx := t.Context()
	db0, sqldb0 := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db0, sqldb0)

	// Build L9 [1,2] with empty L0.
	if _, err := sqldb0.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
		t.Fatal(err)
	} else if err := db0.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (1);`); err != nil {
		t.Fatal(err)
	} else if err := db0.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db0.Snapshot(ctx); err != nil {
		t.Fatal(err)
	}
	baseClient := db0.Replica.Client
	if err := baseClient.DeleteLTXFiles(ctx, []*ltx.FileInfo{{Level: 0, MinTXID: 2, MaxTXID: 2}}); err != nil {
		t.Fatal(err)
	}

	// Restore to a fresh volume and publish TXID 3 (L0 [3,3]), then close cleanly.
	restoredPath := filepath.Join(t.TempDir(), "restored", "db")
	if err := db0.Replica.Restore(ctx, litestream.RestoreOptions{
		OutputPath:     restoredPath,
		IntegrityCheck: litestream.IntegrityCheckNone,
	}); err != nil {
		t.Fatal(err)
	}
	{
		db1 := testingutil.NewDB(t, restoredPath)
		db1.MonitorInterval = 0
		db1.ShutdownSyncTimeout = 0
		db1.Replica = litestream.NewReplica(db1)
		db1.Replica.Client = baseClient
		db1.Replica.MonitorEnabled = false
		if err := db1.Open(); err != nil {
			t.Fatal(err)
		}
		if err := db1.SyncAndWait(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db1.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}

	// Reopen the resumed publisher with a counting client: L9 [1,2], L0 [3,3], local TXID 3.
	// Managed restart + Replica.Sync must issue ZERO L2-L8 LTXFiles calls.
	counting := &perLevelCountingClient{ReplicaClient: baseClient}
	db2 := testingutil.NewDB(t, restoredPath)
	db2.MonitorInterval = 0
	db2.ShutdownSyncTimeout = 0
	db2.Replica = litestream.NewReplica(db2)
	db2.Replica.Client = counting
	db2.Replica.MonitorEnabled = false
	if err := db2.Open(); err != nil {
		t.Fatal(err)
	}
	defer testingutil.MustCloseDB(t, db2)

	if err := db2.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	for lvl := 2; lvl < litestream.SnapshotLevel; lvl++ {
		if got := counting.calls[lvl].Load(); got != 0 {
			t.Fatalf("L%d LTXFiles calls after snapshot-recovery restart = %d, want 0", lvl, got)
		}
	}
}

func TestStore_SetRetentionEnabled_ConcurrentWithSyncStatus(t *testing.T) {
	ctx := t.Context()
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
		t.Fatal(err)
	} else if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}

	store := litestream.NewStore([]*litestream.DB{db}, litestream.DefaultCompactionLevels)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			store.SetRetentionEnabled(i%2 == 0)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			if _, err := db.SyncStatus(ctx); err != nil {
				t.Errorf("SyncStatus() error = %v", err)
				return
			}
		}
	}()
	wg.Wait()
}

func TestDB_PeriodicSnapshot_ExternalRetentionPreservesLocalIncrements(t *testing.T) {
	for _, retentionEnabled := range []bool{true, false} {
		name := "ManagedRetention"
		if !retentionEnabled {
			name = "ExternalRetention"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			db, sqldb := testingutil.MustOpenDBs(t)
			defer testingutil.MustCloseDBs(t, db, sqldb)
			db.SetRetentionEnabled(retentionEnabled)

			// Upload base L9 [1,1].
			if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
				t.Fatal(err)
			} else if err := db.SyncAndWait(ctx); err != nil {
				t.Fatal(err)
			}

			// Stage local increments [2,2] and [3,3] without uploading L0 yet.
			if _, err := sqldb.ExecContext(ctx, `INSERT INTO t (id) VALUES (1);`); err != nil {
				t.Fatal(err)
			} else if err := db.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := sqldb.ExecContext(ctx, `INSERT INTO t (id) VALUES (2);`); err != nil {
				t.Fatal(err)
			} else if err := db.Sync(ctx); err != nil {
				t.Fatal(err)
			}

			// Write periodic snapshot L9 [1,3] before L0 [2,2] & [3,3] upload.
			if _, err := db.Snapshot(ctx); err != nil {
				t.Fatal(err)
			}

			db.Replica.InvalidatePos()
			if err := db.SyncAndWait(ctx); err != nil {
				t.Fatal(err)
			}

			// Pinned restore to TXID 2 must succeed because [2,2] was uploaded, not skipped.
			if _, err := litestream.CalcRestorePlan(ctx, db.Replica.Client, 2, time.Time{}, slog.Default()); err != nil {
				t.Fatalf("CalcRestorePlan(txID=2) failed: %v", err)
			}
		})
	}
}

func TestDB_ResumeFromCompactedL8Head(t *testing.T) {
	ctx := t.Context()
	db0, sqldb0 := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db0, sqldb0)

	if _, err := sqldb0.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
		t.Fatal(err)
	} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 1 -> L9
		t.Fatal(err)
	}
	for id := 1; id <= 3; id++ {
		if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
			t.Fatal(err)
		} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 2..4 -> L0
			t.Fatal(err)
		}
	}
	if _, err := db0.Compact(ctx, 1); err != nil {
		t.Fatal(err)
	}

	// Promote compacted [2,4] to L8 and remove L0 & L1 so head lives only at L8.
	client := db0.Replica.Client
	l1Reader, err := client.OpenLTXFile(ctx, 1, 2, 4, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.WriteLTXFile(ctx, 8, 2, 4, l1Reader); err != nil {
		_ = l1Reader.Close()
		t.Fatal(err)
	}
	_ = l1Reader.Close()
	if err := client.DeleteLTXFiles(ctx, []*ltx.FileInfo{
		{Level: 0, MinTXID: 2, MaxTXID: 2},
		{Level: 0, MinTXID: 3, MaxTXID: 3},
		{Level: 0, MinTXID: 4, MaxTXID: 4},
		{Level: 1, MinTXID: 2, MaxTXID: 4},
	}); err != nil {
		t.Fatal(err)
	}

	restoredPath := filepath.Join(t.TempDir(), "restored", "db")
	if err := db0.Replica.Restore(ctx, litestream.RestoreOptions{
		OutputPath:     restoredPath,
		IntegrityCheck: litestream.IntegrityCheckQuick,
	}); err != nil {
		t.Fatal(err)
	}

	db1 := testingutil.NewDB(t, restoredPath)
	db1.MonitorInterval = 0
	db1.ShutdownSyncTimeout = 0
	db1.Replica = litestream.NewReplica(db1)
	db1.Replica.Client = client
	db1.Replica.MonitorEnabled = false
	if err := db1.Open(); err != nil {
		t.Fatal(err)
	}
	defer testingutil.MustCloseDB(t, db1)

	sqldb1 := testingutil.MustOpenSQLDB(t, restoredPath)
	defer testingutil.MustCloseSQLDB(t, sqldb1)

	if _, err := sqldb1.ExecContext(ctx, `INSERT INTO t (id) VALUES (4);`); err != nil {
		t.Fatal(err)
	}
	if err := db1.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}

	st, err := db1.SyncStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !st.InSync || st.LocalTXID != 5 || st.RemoteTXID != 5 {
		t.Fatalf("SyncStatus = %+v, want {LocalTXID:5 RemoteTXID:5 InSync:true}", st)
	}

	verifyPath := filepath.Join(t.TempDir(), "verify", "db")
	if err := db1.Replica.Restore(ctx, litestream.RestoreOptions{
		OutputPath:     verifyPath,
		IntegrityCheck: litestream.IntegrityCheckQuick,
	}); err != nil {
		t.Fatal(err)
	}
	verifyDB := testingutil.MustOpenSQLDB(t, verifyPath)
	defer testingutil.MustCloseSQLDB(t, verifyDB)
	var count int
	if err := verifyDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM t;`).Scan(&count); err != nil {
		t.Fatal(err)
	} else if count != 4 {
		t.Fatalf("restored row count = %d, want 4", count)
	}
}

func TestStore_RegisterDB_ConcurrentWithSetRetentionEnabled(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db")
	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
		t.Fatal(err)
	}

	store := litestream.NewStore(nil, litestream.DefaultCompactionLevels)
	store.CompactionMonitorEnabled = false
	store.SnapshotInterval = 0
	if err := store.Open(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := store.Close(ctx); err != nil {
			t.Errorf("close store: %v", err)
		}
	}()

	db := litestream.NewDB(dbPath)
	db.MonitorInterval = 0
	db.Replica = litestream.NewReplicaWithClient(db, file.NewReplicaClient(t.TempDir()))
	db.Replica.MonitorEnabled = false

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			store.SetRetentionEnabled(i%2 == 0)
		}
		store.SetRetentionEnabled(false)
	}()
	go func() {
		defer wg.Done()
		if err := store.RegisterDB(db); err != nil {
			t.Errorf("RegisterDB() error = %v", err)
		}
	}()
	wg.Wait()

	if db.RetentionEnabled != store.RetentionEnabled {
		t.Fatalf("db.RetentionEnabled = %v, want %v", db.RetentionEnabled, store.RetentionEnabled)
	}
}

func TestDB_ResumeFromSnapshotToCompactedL2Chain_SnapshotBetweenRetries(t *testing.T) {
	for _, keepStaleL0 := range []bool{false, true} {
		name := "EmptyL0"
		if keepStaleL0 {
			name = "StaleL0"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			db0, sqldb0 := testingutil.MustOpenDBs(t)
			defer testingutil.MustCloseDBs(t, db0, sqldb0)

			if _, err := sqldb0.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
				t.Fatal(err)
			} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 1 -> L9 [1,1]
				t.Fatal(err)
			}
			for id := 1; id <= 3; id++ {
				if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
					t.Fatal(err)
				} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 2..4 -> L0
					t.Fatal(err)
				}
			}
			if _, err := db0.Snapshot(ctx); err != nil { // L9 [1,4]
				t.Fatal(err)
			}
			if _, err := db0.Compact(ctx, 1); err != nil { // L1 [2,4]
				t.Fatal(err)
			}
			for id := 4; id <= 9; id++ {
				if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
					t.Fatal(err)
				} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 5..10 -> L0
					t.Fatal(err)
				}
			}
			if _, err := db0.Compact(ctx, 1); err != nil { // L1 [5,10]
				t.Fatal(err)
			}
			client := db0.Replica.Client
			if err := client.DeleteLTXFiles(ctx, []*ltx.FileInfo{
				{Level: 1, MinTXID: 2, MaxTXID: 4},
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := db0.Compact(ctx, 2); err != nil { // L2 [5,10]
				t.Fatal(err)
			}

			var toDelete []*ltx.FileInfo
			startDel := ltx.TXID(2)
			if keepStaleL0 {
				startDel = 3
			}
			for txid := startDel; txid <= 10; txid++ {
				toDelete = append(toDelete, &ltx.FileInfo{Level: 0, MinTXID: txid, MaxTXID: txid})
			}
			toDelete = append(toDelete, &ltx.FileInfo{Level: 1, MinTXID: 5, MaxTXID: 10})
			if err := client.DeleteLTXFiles(ctx, toDelete); err != nil {
				t.Fatal(err)
			}

			restoredPath := filepath.Join(t.TempDir(), "restored", "db")
			if err := db0.Replica.Restore(ctx, litestream.RestoreOptions{
				OutputPath:     restoredPath,
				IntegrityCheck: litestream.IntegrityCheckQuick,
			}); err != nil {
				t.Fatal(err)
			}

			flakyClient := &failOnceWriteClient{ReplicaClient: client}
			db1 := testingutil.NewDB(t, restoredPath)
			db1.MonitorInterval = 0
			db1.ShutdownSyncTimeout = 0
			db1.Replica = litestream.NewReplica(db1)
			db1.Replica.Client = flakyClient
			db1.Replica.MonitorEnabled = false
			if err := db1.Open(); err != nil {
				t.Fatal(err)
			}
			defer testingutil.MustCloseDB(t, db1)

			sqldb1 := testingutil.MustOpenSQLDB(t, restoredPath)
			defer testingutil.MustCloseSQLDB(t, sqldb1)

			if _, err := sqldb1.ExecContext(ctx, `INSERT INTO t (id) VALUES (10);`); err != nil {
				t.Fatal(err)
			}
			if err := db1.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			// Inject upload failure on [11,11], clearing r.pos.
			if err := db1.Replica.Sync(ctx); err == nil {
				t.Fatal("expected injected upload failure")
			}

			// Publish L9 [1,11] between retries.
			if _, err := db1.Snapshot(ctx); err != nil {
				t.Fatalf("Snapshot() between retries failed: %v", err)
			}
			if st, err := db1.SyncStatus(ctx); err != nil {
				t.Fatal(err)
			} else if !st.InSync || st.LocalTXID != 11 || st.RemoteTXID != 11 {
				t.Fatalf("SyncStatus after Snapshot = %+v, want {LocalTXID:11 RemoteTXID:11 InSync:true}", st)
			}

			// Stage TXID 12 and verify SyncStatus + Replica.Sync advance from 11 -> 12.
			if _, err := sqldb1.ExecContext(ctx, `INSERT INTO t (id) VALUES (11);`); err != nil {
				t.Fatal(err)
			}
			if err := db1.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if st, err := db1.SyncStatus(ctx); err != nil {
				t.Fatal(err)
			} else if st.InSync || st.LocalTXID != 12 || st.RemoteTXID != 11 {
				t.Fatalf("SyncStatus before TX12 upload = %+v, want {LocalTXID:12 RemoteTXID:11 InSync:false}", st)
			}
			if err := db1.Replica.Sync(ctx); err != nil {
				t.Fatalf("Replica.Sync() for TX12 failed: %v", err)
			}
			if st, err := db1.SyncStatus(ctx); err != nil {
				t.Fatal(err)
			} else if !st.InSync || st.LocalTXID != 12 || st.RemoteTXID != 12 {
				t.Fatalf("SyncStatus after TX12 upload = %+v, want {LocalTXID:12 RemoteTXID:12 InSync:true}", st)
			}
			if _, err := os.Stat(db1.LTXPath(0, 5, 10)); !os.IsNotExist(err) {
				t.Fatalf("expected staged anchor [5,10] to be removed, stat err = %v", err)
			}

			verifyPath := filepath.Join(t.TempDir(), "verify", "db")
			if err := db1.Replica.Restore(ctx, litestream.RestoreOptions{
				OutputPath:     verifyPath,
				IntegrityCheck: litestream.IntegrityCheckQuick,
			}); err != nil {
				t.Fatal(err)
			}
			verifyDB := testingutil.MustOpenSQLDB(t, verifyPath)
			defer testingutil.MustCloseSQLDB(t, verifyDB)
			var count int
			if err := verifyDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM t;`).Scan(&count); err != nil {
				t.Fatal(err)
			} else if count != 11 {
				t.Fatalf("restored row count = %d, want 11", count)
			}
		})
	}
}

func TestDB_ResumeFromSnapshotToCompactedL2Chain_SnapshotCoversBacklogPreservesPinnedRestore(t *testing.T) {
	for _, tc := range []struct {
		name           string
		keepL0         []ltx.TXID
		secondSnapshot bool
	}{
		{name: "EmptyL0"},
		{name: "StaleL0_2", keepL0: []ltx.TXID{2}},
		{name: "EmptyL0_SecondSnapshot", secondSnapshot: true},
		{name: "StaleL0_2_SecondSnapshot", keepL0: []ltx.TXID{2}, secondSnapshot: true},
		{name: "InteriorL0_4", keepL0: []ltx.TXID{4}},
		{name: "StaleL0_2_And_InteriorL0_4", keepL0: []ltx.TXID{2, 4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db0, sqldb0 := testingutil.MustOpenDBs(t)
			defer testingutil.MustCloseDBs(t, db0, sqldb0)

			if _, err := sqldb0.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
				t.Fatal(err)
			} else if err := db0.SyncAndWait(ctx); err != nil {
				t.Fatal(err)
			}
			for id := 1; id <= 3; id++ {
				if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
					t.Fatal(err)
				} else if err := db0.SyncAndWait(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := db0.Snapshot(ctx); err != nil { // L9 [1,4]
				t.Fatal(err)
			}
			if _, err := db0.Compact(ctx, 1); err != nil {
				t.Fatal(err)
			}
			for id := 4; id <= 9; id++ {
				if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
					t.Fatal(err)
				} else if err := db0.SyncAndWait(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := db0.Compact(ctx, 1); err != nil {
				t.Fatal(err)
			}
			client := db0.Replica.Client
			if err := client.DeleteLTXFiles(ctx, []*ltx.FileInfo{
				{Level: 1, MinTXID: 2, MaxTXID: 4},
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := db0.Compact(ctx, 2); err != nil { // L2 [5,10]
				t.Fatal(err)
			}

			keepSet := make(map[ltx.TXID]bool, len(tc.keepL0))
			for _, id := range tc.keepL0 {
				keepSet[id] = true
			}
			var toDelete []*ltx.FileInfo
			for txid := ltx.TXID(2); txid <= 10; txid++ {
				if !keepSet[txid] {
					toDelete = append(toDelete, &ltx.FileInfo{Level: 0, MinTXID: txid, MaxTXID: txid})
				}
			}
			toDelete = append(toDelete, &ltx.FileInfo{Level: 1, MinTXID: 5, MaxTXID: 10})
			if err := client.DeleteLTXFiles(ctx, toDelete); err != nil {
				t.Fatal(err)
			}

			restoredPath := filepath.Join(t.TempDir(), "restored", "db")
			if err := db0.Replica.Restore(ctx, litestream.RestoreOptions{
				OutputPath:     restoredPath,
				IntegrityCheck: litestream.IntegrityCheckQuick,
			}); err != nil {
				t.Fatal(err)
			}

			flakyClient := &failOnceWriteClient{ReplicaClient: client}
			db1 := testingutil.NewDB(t, restoredPath)
			db1.MonitorInterval = 0
			db1.ShutdownSyncTimeout = 0
			db1.Replica = litestream.NewReplica(db1)
			db1.Replica.Client = flakyClient
			db1.Replica.MonitorEnabled = false
			if err := db1.Open(); err != nil {
				t.Fatal(err)
			}
			defer testingutil.MustCloseDB(t, db1)

			sqldb1 := testingutil.MustOpenSQLDB(t, restoredPath)
			defer testingutil.MustCloseSQLDB(t, sqldb1)

			// Stage TXID 11 (row 10) and inject upload failure.
			if _, err := sqldb1.ExecContext(ctx, `INSERT INTO t (id) VALUES (10);`); err != nil {
				t.Fatal(err)
			}
			if err := db1.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := db1.Replica.Sync(ctx); err == nil {
				t.Fatal("expected injected upload failure")
			}

			// Stage TXID 12 (row 11), then publish L9 [1,12] before retrying.
			if _, err := sqldb1.ExecContext(ctx, `INSERT INTO t (id) VALUES (11);`); err != nil {
				t.Fatal(err)
			}
			if err := db1.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := db1.Snapshot(ctx); err != nil { // L9 [1,12]
				t.Fatal(err)
			}

			wantTXID := ltx.TXID(12)
			wantLatestRows := 11
			if tc.secondSnapshot {
				if _, err := sqldb1.ExecContext(ctx, `INSERT INTO t (id) VALUES (12);`); err != nil {
					t.Fatal(err)
				}
				if err := db1.Sync(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err := db1.Snapshot(ctx); err != nil { // L9 [1,13]
					t.Fatal(err)
				}
				wantTXID = 13
				wantLatestRows = 12
			}

			// Retry must preserve predecessor 10 and upload [11,11]..[wantTXID,wantTXID].
			if err := db1.Replica.Sync(ctx); err != nil {
				t.Fatalf("Replica.Sync() retry failed: %v", err)
			}
			if st, err := db1.SyncStatus(ctx); err != nil {
				t.Fatal(err)
			} else if !st.InSync || st.LocalTXID != wantTXID || st.RemoteTXID != wantTXID {
				t.Fatalf("SyncStatus = %+v, want {LocalTXID:%d RemoteTXID:%d InSync:true}", st, wantTXID, wantTXID)
			}

			// Pinned restore at TXID 11 must succeed with 10 rows.
			pinnedPath := filepath.Join(t.TempDir(), "pinned11", "db")
			if err := db1.Replica.Restore(ctx, litestream.RestoreOptions{
				OutputPath:     pinnedPath,
				TXID:           11,
				IntegrityCheck: litestream.IntegrityCheckQuick,
			}); err != nil {
				t.Fatalf("Restore(TXID=11) failed: %v", err)
			}
			pinnedDB := testingutil.MustOpenSQLDB(t, pinnedPath)
			defer testingutil.MustCloseSQLDB(t, pinnedDB)
			var count int
			if err := pinnedDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM t;`).Scan(&count); err != nil {
				t.Fatal(err)
			} else if count != 10 {
				t.Fatalf("pinned TXID 11 row count = %d, want 10", count)
			}

			// Latest restore must succeed with all rows.
			latestPath := filepath.Join(t.TempDir(), "latest", "db")
			if err := db1.Replica.Restore(ctx, litestream.RestoreOptions{
				OutputPath:     latestPath,
				IntegrityCheck: litestream.IntegrityCheckQuick,
			}); err != nil {
				t.Fatalf("Restore(latest) failed: %v", err)
			}
			latestDB := testingutil.MustOpenSQLDB(t, latestPath)
			defer testingutil.MustCloseSQLDB(t, latestDB)
			if err := latestDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM t;`).Scan(&count); err != nil {
				t.Fatal(err)
			} else if count != wantLatestRows {
				t.Fatalf("latest row count = %d, want %d", count, wantLatestRows)
			}
		})
	}
}

type writeRecordingClient struct {
	litestream.ReplicaClient
	mu     sync.Mutex
	writes []ltx.FileInfo
}

func (c *writeRecordingClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	info, err := c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
	if err == nil && info != nil {
		c.mu.Lock()
		c.writes = append(c.writes, *info)
		c.mu.Unlock()
	}
	return info, err
}

func (c *writeRecordingClient) reset() {
	c.mu.Lock()
	c.writes = nil
	c.mu.Unlock()
}

func (c *writeRecordingClient) recorded() []ltx.FileInfo {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]ltx.FileInfo, len(c.writes))
	copy(out, c.writes)
	return out
}

func TestDB_ResumeFromCompactedL2_HealsMissingIncrementsBeforeSurvivingL0(t *testing.T) {
	for _, withSnapshotAt12 := range []bool{false, true} {
		name := "CompactedPrefix"
		if withSnapshotAt12 {
			name = "SnapshotImmediatelyBeforeL0"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			db0, sqldb0 := testingutil.MustOpenDBs(t)
			defer testingutil.MustCloseDBs(t, db0, sqldb0)

			// Build L9 [1,1] & [1,4], L2 [5,10], empty L0/L1.
			if _, err := sqldb0.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
				t.Fatal(err)
			} else if err := db0.SyncAndWait(ctx); err != nil {
				t.Fatal(err)
			}
			for id := 1; id <= 3; id++ {
				if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
					t.Fatal(err)
				} else if err := db0.SyncAndWait(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := db0.Snapshot(ctx); err != nil { // L9 [1,4]
				t.Fatal(err)
			}
			if _, err := db0.Compact(ctx, 1); err != nil {
				t.Fatal(err)
			}
			for id := 4; id <= 9; id++ {
				if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
					t.Fatal(err)
				} else if err := db0.SyncAndWait(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := db0.Compact(ctx, 1); err != nil {
				t.Fatal(err)
			}
			baseClient := db0.Replica.Client
			if err := baseClient.DeleteLTXFiles(ctx, []*ltx.FileInfo{
				{Level: 1, MinTXID: 2, MaxTXID: 4},
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := db0.Compact(ctx, 2); err != nil { // L2 [5,10]
				t.Fatal(err)
			}
			var toDelete []*ltx.FileInfo
			for txid := ltx.TXID(2); txid <= 10; txid++ {
				toDelete = append(toDelete, &ltx.FileInfo{Level: 0, MinTXID: txid, MaxTXID: txid})
			}
			toDelete = append(toDelete, &ltx.FileInfo{Level: 1, MinTXID: 5, MaxTXID: 10})
			if err := baseClient.DeleteLTXFiles(ctx, toDelete); err != nil {
				t.Fatal(err)
			}

			restoredPath := filepath.Join(t.TempDir(), "restored", "db")
			if err := db0.Replica.Restore(ctx, litestream.RestoreOptions{
				OutputPath:     restoredPath,
				IntegrityCheck: litestream.IntegrityCheckQuick,
			}); err != nil {
				t.Fatal(err)
			}

			recorder := &writeRecordingClient{ReplicaClient: baseClient}
			db1 := testingutil.NewDB(t, restoredPath)
			db1.MonitorInterval = 0
			db1.ShutdownSyncTimeout = 0
			db1.Replica = litestream.NewReplica(db1)
			db1.Replica.Client = recorder
			db1.Replica.MonitorEnabled = false
			if err := db1.Open(); err != nil {
				t.Fatal(err)
			}
			defer testingutil.MustCloseDB(t, db1)

			sqldb1 := testingutil.MustOpenSQLDB(t, restoredPath)
			defer testingutil.MustCloseSQLDB(t, sqldb1)

			// Publish TXID 11 (row 10) and TXID 12 (row 11).
			if _, err := sqldb1.ExecContext(ctx, `INSERT INTO t (id) VALUES (10);`); err != nil {
				t.Fatal(err)
			} else if err := db1.SyncAndWait(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := sqldb1.ExecContext(ctx, `INSERT INTO t (id) VALUES (11);`); err != nil {
				t.Fatal(err)
			} else if err := db1.SyncAndWait(ctx); err != nil {
				t.Fatal(err)
			}
			if withSnapshotAt12 {
				if _, err := db1.Snapshot(ctx); err != nil { // L9 [1,12]
					t.Fatal(err)
				}
			}

			// Disable retention and publish TXID 13 (row 12).
			db1.SetRetentionEnabled(false)
			if _, err := sqldb1.ExecContext(ctx, `INSERT INTO t (id) VALUES (12);`); err != nil {
				t.Fatal(err)
			} else if err := db1.SyncAndWait(ctx); err != nil {
				t.Fatal(err)
			}

			// Expire remote L0 [11,11] and [12,12], leaving local copies intact and remote [13,13] surviving.
			if err := baseClient.DeleteLTXFiles(ctx, []*ltx.FileInfo{
				{Level: 0, MinTXID: 11, MaxTXID: 11},
				{Level: 0, MinTXID: 12, MaxTXID: 12},
			}); err != nil {
				t.Fatal(err)
			}

			recorder.reset()
			db1.Replica.InvalidatePos()
			if err := db1.SyncAndWait(ctx); err != nil {
				t.Fatalf("SyncAndWait() failed: %v", err)
			}

			// Must upload ONLY [11,11] and [12,12], skipping existing [13,13] and avoiding any forced snapshot.
			gotWrites := recorder.recorded()
			if len(gotWrites) != 2 ||
				gotWrites[0].Level != 0 || gotWrites[0].MinTXID != 11 || gotWrites[0].MaxTXID != 11 ||
				gotWrites[1].Level != 0 || gotWrites[1].MinTXID != 12 || gotWrites[1].MaxTXID != 12 {
				t.Fatalf("unexpected retry uploads = %+v, want [L0 11..11, L0 12..12]", gotWrites)
			}

			if st, err := db1.SyncStatus(ctx); err != nil {
				t.Fatal(err)
			} else if !st.InSync || st.LocalTXID != 13 || st.RemoteTXID != 13 {
				t.Fatalf("SyncStatus = %+v, want {LocalTXID:13 RemoteTXID:13 InSync:true}", st)
			}

			// Pinned restore at TXID 11 must return 10 rows.
			pinnedPath := filepath.Join(t.TempDir(), "pinned11", "db")
			if err := db1.Replica.Restore(ctx, litestream.RestoreOptions{
				OutputPath:     pinnedPath,
				TXID:           11,
				IntegrityCheck: litestream.IntegrityCheckQuick,
			}); err != nil {
				t.Fatalf("Restore(TXID=11) failed: %v", err)
			}
			pinnedDB := testingutil.MustOpenSQLDB(t, pinnedPath)
			defer testingutil.MustCloseSQLDB(t, pinnedDB)
			var count int
			if err := pinnedDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM t;`).Scan(&count); err != nil {
				t.Fatal(err)
			} else if count != 10 {
				t.Fatalf("pinned TXID 11 row count = %d, want 10", count)
			}

			// Latest restore must return 12 rows.
			latestPath := filepath.Join(t.TempDir(), "latest", "db")
			if err := db1.Replica.Restore(ctx, litestream.RestoreOptions{
				OutputPath:     latestPath,
				IntegrityCheck: litestream.IntegrityCheckQuick,
			}); err != nil {
				t.Fatalf("Restore(latest) failed: %v", err)
			}
			latestDB := testingutil.MustOpenSQLDB(t, latestPath)
			defer testingutil.MustCloseSQLDB(t, latestDB)
			if err := latestDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM t;`).Scan(&count); err != nil {
				t.Fatal(err)
			} else if count != 12 {
				t.Fatalf("latest row count = %d, want 12", count)
			}
		})
	}
}

func TestDB_ExternalRetention_CompactedExtendsSnapshotPreservesLocalIncrements(t *testing.T) {
	ctx := t.Context()
	db0, sqldb0 := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db0, sqldb0)

	// Build L9 [1,1], L0 [2,3], L9 [1,3], L0 [4,5], L1 [4,5] -> L2 [4,5].
	if _, err := sqldb0.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
		t.Fatal(err)
	} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 1 -> L9 [1,1]
		t.Fatal(err)
	}
	for id := 1; id <= 2; id++ {
		if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
			t.Fatal(err)
		} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 2, 3 -> L0
			t.Fatal(err)
		}
	}
	if _, err := db0.Snapshot(ctx); err != nil { // L9 [1,3]
		t.Fatal(err)
	}
	if _, err := db0.Compact(ctx, 1); err != nil { // L1 [2,3]
		t.Fatal(err)
	}
	for id := 3; id <= 4; id++ {
		if _, err := sqldb0.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
			t.Fatal(err)
		} else if err := db0.SyncAndWait(ctx); err != nil { // TXID 4, 5 -> L0
			t.Fatal(err)
		}
	}
	if _, err := db0.Compact(ctx, 1); err != nil { // L1 [4,5]
		t.Fatal(err)
	}
	client := db0.Replica.Client
	if err := client.DeleteLTXFiles(ctx, []*ltx.FileInfo{
		{Level: 1, MinTXID: 2, MaxTXID: 3},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db0.Compact(ctx, 2); err != nil { // L2 [4,5]
		t.Fatal(err)
	}

	// Remove remote L0 [2..5] and L1 [4,5], keeping local increments [2..5] on disk.
	if err := client.DeleteLTXFiles(ctx, []*ltx.FileInfo{
		{Level: 0, MinTXID: 2, MaxTXID: 2},
		{Level: 0, MinTXID: 3, MaxTXID: 3},
		{Level: 0, MinTXID: 4, MaxTXID: 4},
		{Level: 0, MinTXID: 5, MaxTXID: 5},
		{Level: 1, MinTXID: 4, MaxTXID: 5},
	}); err != nil {
		t.Fatal(err)
	}

	dbPath := db0.Path()
	if err := db0.Close(ctx); err != nil {
		t.Fatal(err)
	}

	reopened := testingutil.NewDB(t, dbPath)
	reopened.MonitorInterval = 0
	reopened.ShutdownSyncTimeout = 0
	reopened.RetentionEnabled = false
	reopened.Replica = litestream.NewReplica(reopened)
	reopened.Replica.Client = client
	reopened.Replica.MonitorEnabled = false
	if err := reopened.Open(); err != nil {
		t.Fatal(err)
	}
	defer testingutil.MustCloseDB(t, reopened)

	reopened.Replica.InvalidatePos()
	if err := reopened.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}

	// Pinned restore to TXID 2 must succeed because local [2,2] was uploaded instead of skipped.
	if _, err := litestream.CalcRestorePlan(ctx, client, 2, time.Time{}, slog.Default()); err != nil {
		t.Fatalf("CalcRestorePlan(txID=2) failed: %v", err)
	}
	// Latest restore must also succeed with all 4 rows.
	verifyPath := filepath.Join(t.TempDir(), "verify", "db")
	if err := reopened.Replica.Restore(ctx, litestream.RestoreOptions{
		OutputPath:     verifyPath,
		IntegrityCheck: litestream.IntegrityCheckQuick,
	}); err != nil {
		t.Fatal(err)
	}
	verifyDB := testingutil.MustOpenSQLDB(t, verifyPath)
	defer testingutil.MustCloseSQLDB(t, verifyDB)
	var count int
	if err := verifyDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM t;`).Scan(&count); err != nil {
		t.Fatal(err)
	} else if count != 4 {
		t.Fatalf("restored row count = %d, want 4", count)
	}
}

func TestDB_SnapshotAlwaysWrites(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	client := &snapshotCountingClient{ReplicaClient: db.Replica.Client}
	db.Replica.Client = client

	if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT);`); err != nil {
		t.Fatal(err)
	} else if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (100)`); err != nil {
		t.Fatal(err)
	} else if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Snapshot is a primitive that always writes, even at the same
	// position, so -force-snapshot can re-upload a suspect snapshot.
	// Duplicate skipping belongs to callers like Store.CompactDB.
	info0, err := db.Snapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	info1, err := db.Snapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	if got, want := ltx.FormatFilename(info1.MinTXID, info1.MaxTXID), ltx.FormatFilename(info0.MinTXID, info0.MaxTXID); got != want {
		t.Fatalf("Filename=%s, want %s", got, want)
	}
	if got, want := client.writeCount(), 2; got != want {
		t.Fatalf("WriteLTXFile count=%d, want %d", got, want)
	}
}

func TestDB_EnforceRetention(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	// Create table and sync initial state
	if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT);`); err != nil {
		t.Fatal(err)
	} else if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Create multiple snapshots with delays to test retention
	for i := range 3 {
		if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (?)`, i); err != nil {
			t.Fatal(err)
		} else if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		if _, err := db.Snapshot(t.Context()); err != nil {
			t.Fatal(err)
		}

		// Sleep between snapshots to create time differences
		time.Sleep(100 * time.Millisecond)
	}

	// Get list of snapshots before retention
	itr, err := db.Replica.Client.LTXFiles(t.Context(), litestream.SnapshotLevel, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	var beforeCount int
	for itr.Next() {
		beforeCount++
	}
	itr.Close()

	if beforeCount != 3 {
		t.Fatalf("expected 3 snapshots before retention, got %d", beforeCount)
	}

	// Enforce retention to remove older snapshots
	retentionTime := time.Now().Add(-150 * time.Millisecond)
	if minSnapshotTXID, err := db.EnforceSnapshotRetention(t.Context(), retentionTime); err != nil {
		t.Fatal(err)
	} else if got, want := minSnapshotTXID, ltx.TXID(3); got != want {
		t.Fatalf("MinSnapshotTXID=%s, want %s", got, want)
	}

	// Verify snapshots after retention
	itr, err = db.Replica.Client.LTXFiles(t.Context(), litestream.SnapshotLevel, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	var afterCount int
	for itr.Next() {
		afterCount++
	}
	itr.Close()

	// Should have at least one snapshot remaining
	if afterCount < 1 {
		t.Fatal("expected at least 1 snapshot after retention")
	}

	// Should have fewer snapshots than before
	if afterCount >= beforeCount {
		t.Fatalf("expected fewer snapshots after retention, before=%d after=%d", beforeCount, afterCount)
	}
}

func TestDB_EnforceSnapshotRetention_ReturnsZeroWithoutPriorSnapshot(t *testing.T) {
	dir := t.TempDir()
	db := testingutil.NewDB(t, filepath.Join(dir, "db"))
	client := file.NewReplicaClient(filepath.Join(dir, "replica"))
	db.Replica = litestream.NewReplicaWithClient(db, client)

	createTestLTXFileWithTimestamp(t, client, litestream.SnapshotLevel, 1, 5, time.Now().Add(-time.Hour))

	minSnapshotTXID, err := db.EnforceSnapshotRetention(t.Context(), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if got, want := minSnapshotTXID, ltx.TXID(0); got != want {
		t.Fatalf("MinSnapshotTXID=%s, want %s", got, want)
	}
}

func TestDB_EnforceSnapshotRetention_RetentionDisabled(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	// Disable retention (let cloud provider handle it).
	db.RetentionEnabled = false

	// Create table and sync initial state.
	if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT);`); err != nil {
		t.Fatal(err)
	} else if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Create multiple snapshots with delays.
	for i := range 3 {
		if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (?)`, i); err != nil {
			t.Fatal(err)
		} else if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Snapshot(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
	}

	// Count snapshots before retention.
	countFiles := func() int {
		t.Helper()
		itr, err := db.Replica.Client.LTXFiles(t.Context(), litestream.SnapshotLevel, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		var n int
		for itr.Next() {
			n++
		}
		itr.Close()
		return n
	}

	beforeCount := countFiles()
	if beforeCount != 3 {
		t.Fatalf("expected 3 snapshots before retention, got %d", beforeCount)
	}

	// Enforce retention with skip remote deletion enabled.
	retentionTime := time.Now().Add(-150 * time.Millisecond)
	if _, err := db.EnforceSnapshotRetention(t.Context(), retentionTime); err != nil {
		t.Fatal(err)
	}

	// Remote files should all still exist.
	afterCount := countFiles()
	if afterCount != beforeCount {
		t.Fatalf("expected %d remote snapshots (no remote deletion), got %d", beforeCount, afterCount)
	}
}

func TestStore_EnforceSnapshotRetention_RetainsInFlightRestorePlanFiles(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db := testingutil.NewDB(t, filepath.Join(dir, "db"))
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	client := file.NewReplicaClient(filepath.Join(dir, "replica"))
	db.Replica = litestream.NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer testingutil.MustCloseDB(t, db)

	oldTime := time.Now().Add(-2 * time.Hour)
	createTestLTXFileWithTimestamp(t, client, litestream.SnapshotLevel, 1, 5, oldTime)
	createTestLTXFileWithTimestamp(t, client, 1, 6, 10, oldTime.Add(time.Minute))

	plan, err := litestream.CalcRestorePlan(ctx, client, 10, time.Time{}, db.Logger)
	if err != nil {
		t.Fatalf("calc restore plan: %v", err)
	}

	var plannedInfo *ltx.FileInfo
	for _, info := range plan {
		if info.Level == 1 && info.MinTXID == 6 && info.MaxTXID == 10 {
			plannedInfo = info
			break
		}
	}
	if plannedInfo == nil {
		t.Fatalf("restore plan does not include L1 6-10: %#v", plan)
	}

	createTestLTXFileWithTimestamp(t, client, litestream.SnapshotLevel, 1, 11, time.Now())
	createTestLTXFileWithTimestamp(t, client, 1, 11, 11, time.Now())

	store := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{
		{Level: 0},
		{Level: 1, Interval: time.Hour},
	})
	store.SnapshotRetention = time.Hour

	if err := store.EnforceSnapshotRetention(ctx, db); err != nil {
		t.Fatalf("enforce snapshot retention: %v", err)
	}

	rc, err := client.OpenLTXFile(ctx, plannedInfo.Level, plannedInfo.MinTXID, plannedInfo.MaxTXID, 0, 0)
	if err != nil {
		t.Fatalf("planned LTX file was deleted by retention: level=%d min=%s max=%s: %v", plannedInfo.Level, plannedInfo.MinTXID, plannedInfo.MaxTXID, err)
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("close planned LTX file: %v", err)
	}
}

func TestDB_EnforceL0RetentionByTime_RetentionDisabled(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	// Disable retention and set a short L0 retention.
	db.RetentionEnabled = false
	db.L0Retention = time.Nanosecond

	// Create table and sync to create L0 files.
	if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT);`); err != nil {
		t.Fatal(err)
	} else if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	// The base (TXID 1, above) must be captured in a snapshot before an empty
	// L1's first compaction: Compact defers (ErrNoCompaction) until a snapshot
	// exists. Snapshotting right after the base (rather than after the loop
	// below) leaves TXID 2-4 as genuine increments for L1 to compact. db.Snapshot
	// reads the live DB directly, so this doesn't need db.Replica.Sync first.
	if _, err := db.Snapshot(t.Context()); err != nil {
		t.Fatal(err)
	}

	for i := range 3 {
		if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (?)`, i); err != nil {
			t.Fatal(err)
		} else if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
	}

	// Sync replica to upload L0 files to remote storage.
	if err := db.Replica.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Count L0 files before.
	countL0 := func() int {
		t.Helper()
		itr, err := db.Replica.Client.LTXFiles(t.Context(), 0, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		var n int
		for itr.Next() {
			n++
		}
		itr.Close()
		return n
	}

	beforeCount := countL0()
	if beforeCount < 2 {
		t.Fatalf("expected at least 2 L0 files, got %d", beforeCount)
	}

	// Compact L0 to L1 so files become eligible for L0 retention. The base was
	// already captured in a snapshot above.
	store := litestream.NewStore([]*litestream.DB{db}, litestream.DefaultCompactionLevels)
	if _, err := store.CompactDB(t.Context(), db, &litestream.CompactionLevel{Level: 1, Interval: time.Nanosecond}); err != nil {
		t.Fatal(err)
	}

	// Wait a moment for files to become old enough.
	time.Sleep(10 * time.Millisecond)

	// Enforce L0 retention.
	if err := db.EnforceL0RetentionByTime(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Remote L0 files should all still exist.
	afterCount := countL0()
	if afterCount != beforeCount {
		t.Fatalf("expected %d remote L0 files (no remote deletion), got %d", beforeCount, afterCount)
	}
}

// TestDB_ConcurrentMapWrite tests for race conditions in maxLTXFileInfos map access.
// This test specifically targets the concurrent map write issue found in db.go
// where sync() method writes to the map without proper locking.
// Run with: go test -race -run TestDB_ConcurrentMapWrite
func TestDB_ConcurrentMapWrite(t *testing.T) {
	// Use the standard test helpers
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	// Enable monitoring to trigger background operations
	db.MonitorInterval = 10 * time.Millisecond

	// Create a table
	if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INTEGER PRIMARY KEY, value TEXT)`); err != nil {
		t.Fatal(err)
	}

	// Start multiple goroutines to trigger concurrent map access
	var wg sync.WaitGroup

	// Number of concurrent operations
	const numGoroutines = 10

	// Channel to signal start
	start := make(chan struct{})

	for i := range numGoroutines {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			// Wait for signal to start all goroutines simultaneously
			<-start

			// Perform operations that trigger map access
			for range 5 {
				// This triggers sync() which had unprotected map access
				if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (value) VALUES (?)`, "test"); err != nil {
					t.Logf("Goroutine %d: insert error: %v", id, err)
				}

				// Trigger Sync manually which accesses the map
				if err := db.Sync(t.Context()); err != nil {
					t.Logf("Goroutine %d: sync error: %v", id, err)
				}

				// Small delay to allow race to manifest
				time.Sleep(time.Millisecond)
			}
		}(i)
	}

	// Additional goroutine for snapshot operations
	wg.Go(func() {
		<-start

		for range 3 {
			// This triggers Snapshot() which has protected map access
			if _, err := db.Snapshot(t.Context()); err != nil {
				t.Logf("Snapshot error: %v", err)
			}
			time.Sleep(5 * time.Millisecond)
		}
	})

	// Start all goroutines
	close(start)

	// Wait for completion
	wg.Wait()

	t.Log("Test completed without race condition")
}

// TestCompaction_PreservesLastTimestamp verifies that after compaction,
// the resulting file's timestamp reflects the last source file timestamp
// as recorded in the LTX headers. This ensures point-in-time restoration
// continues to work after compaction (issue #771).
func TestCompaction_PreservesLastTimestamp(t *testing.T) {
	ctx := context.Background()

	dir := t.TempDir()
	db := testingutil.NewDB(t, filepath.Join(dir, "db"))
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	replicaPath := filepath.Join(dir, "replica")
	client := file.NewReplicaClient(replicaPath)
	db.Replica = litestream.NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	sqldb := testingutil.MustOpenSQLDB(t, db.Path())
	defer testingutil.MustCloseDBs(t, db, sqldb)

	// Create some transactions
	for i := range 10 {
		if _, err := sqldb.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, val TEXT)`); err != nil {
			t.Fatalf("create table: %v", err)
		}
		if _, err := sqldb.ExecContext(ctx, `INSERT INTO t (val) VALUES (?)`, fmt.Sprintf("value-%d", i)); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}

		// Sync to create L0 files
		if err := db.Sync(ctx); err != nil {
			t.Fatalf("sync db: %v", err)
		}
		if err := db.Replica.Sync(ctx); err != nil {
			t.Fatalf("sync replica: %v", err)
		}

		// The base (TXID 1, the first iteration above) must be captured in a
		// snapshot before an empty L1's first compaction: Compact defers
		// (ErrNoCompaction) until a snapshot exists, rather than pulling the
		// DB-sized base into L1's first file. Snapshotting right after the base
		// (rather than after the whole loop) leaves TXID 2-10 as genuine
		// increments for L1 to compact.
		if i == 0 {
			if _, err := db.Snapshot(ctx); err != nil {
				t.Fatalf("snapshot: %v", err)
			}
		}
	}

	// Record the last L0 file timestamp before compaction
	itr, err := client.LTXFiles(ctx, 0, 0, false)
	if err != nil {
		t.Fatalf("list L0 files: %v", err)
	}
	defer itr.Close()

	l0Files, err := ltx.SliceFileIterator(itr)
	if err != nil {
		t.Fatalf("convert iterator: %v", err)
	}
	if err := itr.Close(); err != nil {
		t.Fatalf("close iterator: %v", err)
	}

	var lastTime time.Time
	for _, info := range l0Files {
		if lastTime.IsZero() || info.CreatedAt.After(lastTime) {
			lastTime = info.CreatedAt
		}
	}

	if len(l0Files) == 0 {
		t.Fatal("expected L0 files before compaction")
	}
	t.Logf("Found %d L0 files, last timestamp: %v", len(l0Files), lastTime)

	// Perform compaction from L0 to L1
	levels := litestream.CompactionLevels{
		{Level: 0},
		{Level: 1, Interval: time.Second},
	}
	store := litestream.NewStore([]*litestream.DB{db}, levels)
	store.CompactionMonitorEnabled = false

	if err := store.Open(ctx); err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() {
		if err := store.Close(ctx); err != nil {
			t.Fatalf("close store: %v", err)
		}
	}()

	_, err = store.CompactDB(ctx, db, levels[1])
	if err != nil {
		t.Fatalf("compact: %v", err)
	}

	// Verify L1 file has the last timestamp from L0 files
	itr, err = client.LTXFiles(ctx, 1, 0, false)
	if err != nil {
		t.Fatalf("list L1 files: %v", err)
	}
	defer itr.Close()

	l1Files, err := ltx.SliceFileIterator(itr)
	if err != nil {
		t.Fatalf("convert L1 iterator: %v", err)
	}
	if err := itr.Close(); err != nil {
		t.Fatalf("close L1 iterator: %v", err)
	}

	if len(l1Files) == 0 {
		t.Fatal("expected L1 file after compaction")
	}

	l1Info := l1Files[0]

	// The L1 file's CreatedAt should be the last timestamp from the L0 files
	// Allow for some drift due to millisecond precision in LTX headers
	timeDiff := l1Info.CreatedAt.Sub(lastTime)
	if timeDiff.Abs() > time.Second {
		t.Errorf("L1 CreatedAt = %v, last L0 = %v (diff: %v)", l1Info.CreatedAt, lastTime, timeDiff)
		t.Error("L1 file timestamp should preserve last source file timestamp")
	}
}

func TestDB_EnforceRetentionByTXID_LocalCleanup(t *testing.T) {
	ctx := context.Background()

	dir := t.TempDir()
	db := testingutil.NewDB(t, filepath.Join(dir, "db"))
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	replicaPath := filepath.Join(dir, "replica")
	client := file.NewReplicaClient(replicaPath)
	db.Replica = litestream.NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	sqldb := testingutil.MustOpenSQLDB(t, db.Path())
	defer testingutil.MustCloseDBs(t, db, sqldb)

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}

	type localFile struct {
		path    string
		minTXID ltx.TXID
		maxTXID ltx.TXID
	}
	var firstBatchL0Files []localFile

	for i := range 3 {
		if _, err := sqldb.ExecContext(ctx, `INSERT INTO t (val) VALUES (?)`, fmt.Sprintf("batch1-value-%d", i)); err != nil {
			t.Fatalf("insert batch1 %d: %v", i, err)
		}
		if err := db.Sync(ctx); err != nil {
			t.Fatalf("sync db batch1 %d: %v", i, err)
		}

		minTXID, maxTXID, err := db.MaxLTX()
		if err != nil {
			t.Fatalf("get max ltx: %v", err)
		}
		// The base (i == 0, TXID 1) is a snapshotting write: its local file is
		// proactively removed by the replica once superseded by the next
		// upload (see the cleanup in Replica.syncOnce), since its data already
		// lives durably at the remote snapshot level and no anchor ever needs
		// it again locally. It is never visible to EnforceRetentionByTXID
		// (level 0, ...), which only sees files present in the remote L0
		// listing. So only genuine increments (i >= 1) are tracked here as
		// files that retention is responsible for.
		if i > 0 {
			localPath := db.LTXPath(0, minTXID, maxTXID)
			firstBatchL0Files = append(firstBatchL0Files, localFile{
				path:    localPath,
				minTXID: minTXID,
				maxTXID: maxTXID,
			})
		}

		if err := db.Replica.Sync(ctx); err != nil {
			t.Fatalf("sync replica batch1 %d: %v", i, err)
		}
	}

	// The base's local file is proactively cleaned up once superseded -- it
	// never lingers for EnforceRetentionByTXID to find.
	if _, err := os.Stat(db.LTXPath(0, 1, 1)); !os.IsNotExist(err) {
		t.Fatalf("base local file should have been proactively removed once superseded")
	}

	for _, lf := range firstBatchL0Files {
		if _, err := os.Stat(lf.path); os.IsNotExist(err) {
			t.Fatalf("local L0 file should exist before first compaction: %s", lf.path)
		}
	}

	if _, err := db.Compact(ctx, 1); err != nil {
		t.Fatalf("compact batch1 to L1: %v", err)
	}

	for i := range 3 {
		if _, err := sqldb.ExecContext(ctx, `INSERT INTO t (val) VALUES (?)`, fmt.Sprintf("batch2-value-%d", i)); err != nil {
			t.Fatalf("insert batch2 %d: %v", i, err)
		}
		if err := db.Sync(ctx); err != nil {
			t.Fatalf("sync db batch2 %d: %v", i, err)
		}
		if err := db.Replica.Sync(ctx); err != nil {
			t.Fatalf("sync replica batch2 %d: %v", i, err)
		}
	}

	secondCompactInfo, err := db.Compact(ctx, 1)
	if err != nil {
		t.Fatalf("compact batch2 to L1: %v", err)
	}

	if err := db.EnforceRetentionByTXID(ctx, 0, secondCompactInfo.MinTXID); err != nil {
		t.Fatalf("enforce retention: %v", err)
	}

	for _, lf := range firstBatchL0Files {
		if lf.maxTXID < secondCompactInfo.MinTXID {
			if _, err := os.Stat(lf.path); err == nil {
				t.Errorf("local L0 file should be removed after second compaction: %s (maxTXID=%s < minTXID=%s)",
					lf.path, lf.maxTXID, secondCompactInfo.MinTXID)
			} else if !os.IsNotExist(err) {
				t.Fatalf("unexpected error checking local file: %v", err)
			}
		}
	}
}

func TestDB_EnforceL0RetentionByTime(t *testing.T) {
	ctx := context.Background()

	dir := t.TempDir()
	db := testingutil.NewDB(t, filepath.Join(dir, "db"))
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	replicaPath := filepath.Join(dir, "replica")
	client := file.NewReplicaClient(replicaPath)
	db.Replica = litestream.NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	sqldb := testingutil.MustOpenSQLDB(t, db.Path())
	defer testingutil.MustCloseDBs(t, db, sqldb)

	// Use a long retention initially so compaction does not immediately clean up files.
	db.L0Retention = 30 * time.Minute

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}

	for i := range 3 {
		if _, err := sqldb.ExecContext(ctx, `INSERT INTO t (val) VALUES (?)`, fmt.Sprintf("value-%d", i)); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
		if err := db.Sync(ctx); err != nil {
			t.Fatalf("sync db %d: %v", i, err)
		}
		if err := db.Replica.Sync(ctx); err != nil {
			t.Fatalf("sync replica %d: %v", i, err)
		}

		// The base (TXID 1, the first iteration above) must be captured in a
		// snapshot before an empty L1's first compaction: Compact defers
		// (ErrNoCompaction) until a snapshot exists. Snapshotting right after the
		// base (rather than after the whole loop) leaves TXID 2-3 as genuine
		// increments for L1 to compact.
		if i == 0 {
			if _, err := db.Snapshot(ctx); err != nil {
				t.Fatalf("snapshot: %v", err)
			}
		}
	}

	if _, err := db.Compact(ctx, 1); err != nil {
		t.Fatalf("compact L0 -> L1: %v", err)
	}

	itr, err := client.LTXFiles(ctx, 0, 0, false)
	if err != nil {
		t.Fatalf("list L0 files: %v", err)
	}
	l0Files, err := ltx.SliceFileIterator(itr)
	if err != nil {
		t.Fatalf("slice iterator: %v", err)
	}
	if err := itr.Close(); err != nil {
		t.Fatalf("close iterator: %v", err)
	}
	if len(l0Files) < 2 {
		t.Fatalf("expected at least two L0 files, got %d", len(l0Files))
	}

	checkExists := func(expectMissing bool) {
		for idx, info := range l0Files {
			remotePath := client.LTXFilePath(0, info.MinTXID, info.MaxTXID)
			localPath := db.LTXPath(0, info.MinTXID, info.MaxTXID)
			_, remoteErr := os.Stat(remotePath)
			_, localErr := os.Stat(localPath)
			if expectMissing && idx < len(l0Files)-1 {
				if !os.IsNotExist(remoteErr) {
					t.Fatalf("expected remote file removed: %s", remotePath)
				}
				if !os.IsNotExist(localErr) {
					t.Fatalf("expected local file removed: %s", localPath)
				}
			}
			if !expectMissing || idx == len(l0Files)-1 {
				if remoteErr != nil {
					t.Fatalf("expected remote file to exist: %s (%v)", remotePath, remoteErr)
				}
				if localErr != nil {
					t.Fatalf("expected local file to exist: %s (%v)", localPath, localErr)
				}
			}
		}
	}

	// Files should still exist immediately after compaction since they are new.
	if err := db.EnforceL0RetentionByTime(ctx); err != nil {
		t.Fatalf("enforce recent retention: %v", err)
	}
	checkExists(false)

	// Age the files so they exceed the retention threshold.
	oldTime := time.Now().Add(-1 * time.Hour)
	for _, info := range l0Files {
		remotePath := client.LTXFilePath(0, info.MinTXID, info.MaxTXID)
		if err := os.Chtimes(remotePath, oldTime, oldTime); err != nil {
			t.Fatalf("chtimes remote: %v", err)
		}
		localPath := db.LTXPath(0, info.MinTXID, info.MaxTXID)
		if err := os.Chtimes(localPath, oldTime, oldTime); err != nil {
			t.Fatalf("chtimes local: %v", err)
		}
	}

	// Shorten retention so aged files qualify for deletion.
	db.L0Retention = time.Second
	if err := db.EnforceL0RetentionByTime(ctx); err != nil {
		t.Fatalf("enforce aged retention: %v", err)
	}
	checkExists(true)
}

// TestDB_SyncAfterVacuum verifies that syncing works correctly after a database
// shrinks via VACUUM. This tests the fix for issue #875 where page numbers from
// earlier transactions in the WAL could exceed the new commit size after shrinking.
func TestDB_SyncAfterVacuum(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	// Create a table and insert enough data to create multiple pages
	if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INTEGER PRIMARY KEY, data BLOB)`); err != nil {
		t.Fatal(err)
	}

	// Insert enough rows to create many pages
	for range 100 {
		if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (data) VALUES (?)`, strings.Repeat("x", 4000)); err != nil {
			t.Fatal(err)
		}
	}

	// Initial sync
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Get initial page count
	var initialPageCount int
	if err := sqldb.QueryRowContext(t.Context(), `PRAGMA page_count`).Scan(&initialPageCount); err != nil {
		t.Fatal(err)
	}
	t.Logf("Initial page count: %d", initialPageCount)

	// Delete most data and VACUUM to shrink the database
	if _, err := sqldb.ExecContext(t.Context(), `DELETE FROM t WHERE id > 10`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(t.Context(), `VACUUM`); err != nil {
		t.Fatal(err)
	}

	// Get new page count
	var newPageCount int
	if err := sqldb.QueryRowContext(t.Context(), `PRAGMA page_count`).Scan(&newPageCount); err != nil {
		t.Fatal(err)
	}
	t.Logf("Page count after VACUUM: %d", newPageCount)

	if newPageCount >= initialPageCount {
		t.Skip("VACUUM did not shrink database, skipping test")
	}

	// This sync should succeed without "page number out-of-bounds" error
	if err := db.Sync(t.Context()); err != nil {
		t.Fatalf("sync after VACUUM failed: %v", err)
	}

	// Verify position advanced
	pos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	if pos.TXID < 2 {
		t.Fatalf("expected TXID >= 2, got %d", pos.TXID)
	}
	t.Logf("Final position: TXID=%d", pos.TXID)
}

// TestDB_NoLTXFilesOnIdleSync verifies that syncing an idle database does not
// create new LTX files when no external changes have been made. This tests the
// fix for issue #896 where time-based checkpoints were creating LTX files even
// when no actual database changes occurred.
func TestDB_NoLTXFilesOnIdleSync(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	// Set CheckpointInterval to trigger time-based checkpoints
	db.CheckpointInterval = time.Millisecond

	// Create a table and insert some data to ensure we have WAL activity
	if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INTEGER PRIMARY KEY, data TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (data) VALUES ('test')`); err != nil {
		t.Fatal(err)
	}

	// Initial sync to create first LTX file(s)
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Wait for checkpoint interval to pass
	time.Sleep(10 * time.Millisecond)

	// Sync again to trigger checkpoint (this will write to _litestream_seq)
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Record the current TXID after checkpoint
	posAfterCheckpoint, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("TXID after checkpoint: %d", posAfterCheckpoint.TXID)

	// Wait for checkpoint interval to pass again
	time.Sleep(10 * time.Millisecond)

	// Now sync multiple times without any external database changes
	// This is the key part of the test - with the bug, each sync would create
	// a new LTX file because the time-based checkpoint would trigger
	for i := range 3 {
		if err := db.Sync(t.Context()); err != nil {
			t.Fatalf("sync %d failed: %v", i, err)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Check final position - it should NOT have advanced significantly
	// With the bug, TXID would increase by 3 (one for each sync)
	posAfterIdle, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("TXID after idle syncs: %d", posAfterIdle.TXID)

	// The TXID should not have advanced more than 1 from the checkpoint
	// (accounting for the checkpoint's own _litestream_seq write)
	if posAfterIdle.TXID > posAfterCheckpoint.TXID+1 {
		t.Fatalf("expected TXID to stay at or below %d, got %d (bug: LTX files created without changes)",
			posAfterCheckpoint.TXID+1, posAfterIdle.TXID)
	}
}

// TestDB_DelayedCheckpointAfterWrite verifies that writes that happen before
// the checkpoint interval elapses will still trigger a checkpoint later when
// the interval does elapse. This ensures the syncedSinceCheckpoint flag
// persists across sync calls. See issue #896.
func TestDB_DelayedCheckpointAfterWrite(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	db.CheckpointInterval = time.Hour

	if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INTEGER PRIMARY KEY, data TEXT)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(t.Context(), litestream.CheckpointModePassive); err != nil {
		t.Fatal(err)
	}

	posAfterFirstCheckpoint, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("TXID after first checkpoint: %d", posAfterFirstCheckpoint.TXID)

	if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (data) VALUES ('delayed checkpoint test')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	posAfterInsert, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("TXID after insert+sync: %d", posAfterInsert.TXID)
	if posAfterInsert.TXID <= posAfterFirstCheckpoint.TXID {
		t.Fatalf("expected insert sync to advance TXID: checkpoint=%d insert=%d",
			posAfterFirstCheckpoint.TXID, posAfterInsert.TXID)
	}

	db.CheckpointInterval = time.Nanosecond
	deadline := time.Now().Add(5 * time.Second)
	posAfterDelayedCheckpoint := posAfterInsert
	for {
		if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
		posAfterDelayedCheckpoint, err = db.Pos()
		if err != nil {
			t.Fatal(err)
		}
		if posAfterDelayedCheckpoint.TXID > posAfterInsert.TXID {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for delayed checkpoint: insert=%d current=%d",
				posAfterInsert.TXID, posAfterDelayedCheckpoint.TXID)
		}
		time.Sleep(time.Millisecond)
	}
	t.Logf("TXID after delayed checkpoint: %d", posAfterDelayedCheckpoint.TXID)
}

func TestDB_SyncStatus(t *testing.T) {
	t.Run("NoReplica", func(t *testing.T) {
		db := litestream.NewDB(filepath.Join(t.TempDir(), "db"))
		db.Replica = nil
		if _, err := db.SyncStatus(context.Background()); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("BeforeSync", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		status, err := db.SyncStatus(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if status.LocalTXID != 0 {
			t.Fatalf("expected LocalTXID=0, got %d", status.LocalTXID)
		}
		if status.RemoteTXID != 0 {
			t.Fatalf("expected RemoteTXID=0, got %d", status.RemoteTXID)
		}
		if status.InSync {
			t.Fatal("expected InSync=false before any sync")
		}
	})

	t.Run("AfterDBSyncOnly", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}

		status, err := db.SyncStatus(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if status.LocalTXID == 0 {
			t.Fatal("expected non-zero LocalTXID after db sync")
		}
		if status.RemoteTXID != 0 {
			t.Fatalf("expected RemoteTXID=0, got %d", status.RemoteTXID)
		}
		if status.InSync {
			t.Fatal("expected InSync=false when remote has not synced")
		}
	})

	t.Run("AfterFullSync", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := db.Replica.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}

		status, err := db.SyncStatus(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if status.LocalTXID == 0 {
			t.Fatal("expected non-zero LocalTXID")
		}
		if status.LocalTXID != status.RemoteTXID {
			t.Fatalf("expected LocalTXID=%d == RemoteTXID=%d", status.LocalTXID, status.RemoteTXID)
		}
		if !status.InSync {
			t.Fatal("expected InSync=true after full sync")
		}
	})

	t.Run("AfterNewWrites", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT)`); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := db.Replica.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}

		if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (1)`); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}

		status, err := db.SyncStatus(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if status.LocalTXID <= status.RemoteTXID {
			t.Fatalf("expected LocalTXID=%d > RemoteTXID=%d", status.LocalTXID, status.RemoteTXID)
		}
		if status.InSync {
			t.Fatal("expected InSync=false after new writes without replica sync")
		}
	})

	t.Run("CancelledContext", func(t *testing.T) {
		db := litestream.NewDB(filepath.Join(t.TempDir(), "db"))
		client := &mock.ReplicaClient{
			LTXFilesFunc: func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
				return nil, ctx.Err()
			},
		}
		db.Replica = litestream.NewReplicaWithClient(db, client)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := db.SyncStatus(ctx)
		if err == nil {
			t.Fatal("expected error with cancelled context")
		}
		if !strings.Contains(err.Error(), "remote position") {
			t.Fatalf("expected remote position error, got: %v", err)
		}
	})

	t.Run("InteriorL0GapReportsNotInSync", func(t *testing.T) {
		ctx := t.Context()
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
			t.Fatal(err)
		} else if err := db.SyncAndWait(ctx); err != nil { // TXID 1 -> L9
			t.Fatal(err)
		}
		for id := 1; id <= 3; id++ {
			if _, err := sqldb.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
				t.Fatal(err)
			} else if err := db.SyncAndWait(ctx); err != nil { // TXID 2, 3, 4 -> L0
				t.Fatal(err)
			}
		}

		if err := db.Replica.Client.DeleteLTXFiles(ctx, []*ltx.FileInfo{{Level: 0, MinTXID: 3, MaxTXID: 3}}); err != nil {
			t.Fatal(err)
		}

		status, err := db.SyncStatus(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if status.InSync || status.LocalTXID != 4 || status.RemoteTXID != 2 {
			t.Fatalf("SyncStatus with interior L0 gap = %+v, want {LocalTXID:4 RemoteTXID:2 InSync:false}", status)
		}

		db.Replica.InvalidatePos()
		if err := db.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}

		status, err = db.SyncStatus(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !status.InSync || status.LocalTXID != 4 || status.RemoteTXID != 4 {
			t.Fatalf("SyncStatus after repair = %+v, want {LocalTXID:4 RemoteTXID:4 InSync:true}", status)
		}
	})

	t.Run("L1AheadWithExpiredL0ReportsInSync", func(t *testing.T) {
		ctx := t.Context()
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
			t.Fatal(err)
		} else if err := db.SyncAndWait(ctx); err != nil { // TXID 1 -> L9
			t.Fatal(err)
		}
		for id := 1; id <= 2; id++ {
			if _, err := sqldb.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
				t.Fatal(err)
			} else if err := db.SyncAndWait(ctx); err != nil { // TXID 2, 3 -> L0
				t.Fatal(err)
			}
		}
		if _, err := db.Compact(ctx, 1); err != nil {
			t.Fatal(err)
		}
		// Simulate cloud lifecycle expiring all L0 files while L1 holds TXID 2-3.
		if err := db.Replica.Client.DeleteLTXFiles(ctx, []*ltx.FileInfo{
			{Level: 0, MinTXID: 2, MaxTXID: 2},
			{Level: 0, MinTXID: 3, MaxTXID: 3},
		}); err != nil {
			t.Fatal(err)
		}

		status, err := db.SyncStatus(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !status.InSync || status.LocalTXID != 3 || status.RemoteTXID != 3 {
			t.Fatalf("SyncStatus with L1 ahead and L0 empty = %+v, want {LocalTXID:3 RemoteTXID:3 InSync:true}", status)
		}
	})
}

func TestDB_SyncAndWait(t *testing.T) {
	t.Run("NoReplica", func(t *testing.T) {
		db := litestream.NewDB(filepath.Join(t.TempDir(), "db"))
		db.Replica = nil
		if err := db.SyncAndWait(context.Background()); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("OK", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT)`); err != nil {
			t.Fatal(err)
		}
		if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (1)`); err != nil {
			t.Fatal(err)
		}

		if err := db.SyncAndWait(context.Background()); err != nil {
			t.Fatal(err)
		}

		status, err := db.SyncStatus(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if !status.InSync {
			t.Fatalf("expected InSync=true after SyncAndWait, LocalTXID=%d RemoteTXID=%d", status.LocalTXID, status.RemoteTXID)
		}
	})
}

func TestDB_EnsureExists(t *testing.T) {
	t.Run("NoReplica", func(t *testing.T) {
		db := litestream.NewDB(filepath.Join(t.TempDir(), "db"))
		db.Replica = nil
		if err := db.EnsureExists(context.Background()); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("DBAlreadyExists", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "db")

		if err := os.WriteFile(dbPath, []byte("dummy"), 0644); err != nil {
			t.Fatal(err)
		}

		db := litestream.NewDB(dbPath)
		client := file.NewReplicaClient(filepath.Join(dir, "replica"))
		db.Replica = litestream.NewReplicaWithClient(db, client)

		if err := db.EnsureExists(context.Background()); err != nil {
			t.Fatal(err)
		}

		data, err := os.ReadFile(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		if string(data) != "dummy" {
			t.Fatal("expected file to remain unchanged")
		}
	})

	t.Run("NoBackup", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "db")

		db := testingutil.NewDB(t, dbPath)
		client := file.NewReplicaClient(filepath.Join(dir, "replica"))
		db.Replica = litestream.NewReplicaWithClient(db, client)

		if err := db.EnsureExists(context.Background()); err != nil {
			t.Fatalf("expected nil error for no backup, got %v", err)
		}

		if _, err := os.Stat(dbPath); !os.IsNotExist(err) {
			t.Fatal("expected database file to not exist when no backup available")
		}
	})

	t.Run("MissingParentDir", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "subdir", "nested", "db")

		db := testingutil.NewDB(t, dbPath)
		client := file.NewReplicaClient(filepath.Join(dir, "replica"))
		db.Replica = litestream.NewReplicaWithClient(db, client)

		if err := db.EnsureExists(context.Background()); err != nil {
			t.Fatalf("expected nil error, got %v", err)
		}

		info, err := os.Stat(filepath.Join(dir, "subdir", "nested"))
		if err != nil {
			t.Fatal("expected parent directories to be created")
		}
		if !info.IsDir() {
			t.Fatal("expected parent path to be a directory")
		}
	})

	t.Run("RestoreFromBackup", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "db")
		replicaPath := filepath.Join(dir, "replica")

		db := testingutil.NewDB(t, dbPath)
		db.MonitorInterval = 0
		db.ShutdownSyncTimeout = 0
		client := file.NewReplicaClient(replicaPath)
		replica := litestream.NewReplicaWithClient(db, client)
		replica.MonitorEnabled = false
		db.Replica = replica

		if err := db.Open(); err != nil {
			t.Fatal(err)
		}

		sqldb := testingutil.MustOpenSQLDB(t, dbPath)
		if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INT, value TEXT)`); err != nil {
			t.Fatal(err)
		}
		if _, err := sqldb.ExecContext(ctx, `INSERT INTO t (id, value) VALUES (1, 'hello')`); err != nil {
			t.Fatal(err)
		}

		if err := db.SyncAndWait(ctx); err != nil {
			t.Fatal(err)
		}

		if err := sqldb.Close(); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(ctx); err != nil {
			t.Fatal(err)
		}

		if err := os.Remove(dbPath); err != nil {
			t.Fatal(err)
		}
		walPath := dbPath + "-wal"
		os.Remove(walPath)

		db2 := testingutil.NewDB(t, dbPath)
		client2 := file.NewReplicaClient(replicaPath)
		db2.Replica = litestream.NewReplicaWithClient(db2, client2)

		if err := db2.EnsureExists(ctx); err != nil {
			t.Fatalf("EnsureExists: %v", err)
		}

		if _, err := os.Stat(dbPath); os.IsNotExist(err) {
			t.Fatal("expected database file to be restored")
		}

		sqldb2 := testingutil.MustOpenSQLDB(t, dbPath)
		defer sqldb2.Close()

		var value string
		if err := sqldb2.QueryRowContext(ctx, `SELECT value FROM t WHERE id = 1`).Scan(&value); err != nil {
			t.Fatalf("query restored db: %v", err)
		}
		if value != "hello" {
			t.Fatalf("expected 'hello', got %q", value)
		}
	})
}

// TestDB_ResetLocalState verifies that ResetLocalState clears the LTX directory.
func TestDB_ResetLocalState(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	// Create table and insert some data to create LTX files
	if _, err := sqldb.Exec(`CREATE TABLE t (x TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`INSERT INTO t (x) VALUES ('foo')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Verify LTX directory exists and has files
	ltxDir := db.LTXDir()
	if _, err := os.Stat(ltxDir); os.IsNotExist(err) {
		t.Fatal("LTX directory should exist after sync")
	}

	// Get position before reset
	posBefore, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	if posBefore.TXID == 0 {
		t.Fatal("expected non-zero TXID before reset")
	}

	// Reset local state
	if err := db.ResetLocalState(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Verify LTX directory is gone
	if _, err := os.Stat(ltxDir); !os.IsNotExist(err) {
		t.Fatal("LTX directory should not exist after reset")
	}

	// Get position after reset - should be zero since no LTX files
	posAfter, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	if posAfter.TXID != 0 {
		t.Fatalf("expected zero TXID after reset, got %d", posAfter.TXID)
	}
}

// lockedBuffer is a bytes.Buffer that is safe for concurrent log writes.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// Context errors returned by a replica client while the DB is still running
// are real failures (e.g. a token refresh bound to an expired context) and
// must be logged rather than mistaken for shutdown. See issue #1512.
func TestDB_Monitor_LogsContextErrorFromReplicaClient(t *testing.T) {
	db := testingutil.NewDB(t, filepath.Join(t.TempDir(), "db"))
	sqldb := testingutil.MustOpenSQLDB(t, db.Path())
	defer testingutil.MustCloseSQLDB(t, sqldb)

	var logs lockedBuffer
	db.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	db.MonitorInterval = 10 * time.Millisecond
	db.ShutdownSyncTimeout = 0
	db.Replica = litestream.NewReplicaWithClient(db, &mock.ReplicaClient{
		LTXFilesFunc: func(context.Context, int, ltx.TXID, bool) (ltx.FileIterator, error) {
			return nil, fmt.Errorf("refresh token: %w", context.Canceled)
		},
	})
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(context.Background()) }()

	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(logs.String(), "sync error") {
		if time.Now().After(deadline) {
			t.Fatalf("expected sync error to be logged; logs:\n%s", logs.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestDB_SnapshotBoundaryPreservesIncrementalCoverage(t *testing.T) {
	for _, checkpoint := range []bool{false, true} {
		for _, uploadFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("Checkpoint=%t/UploadBeforeSnapshot=%t", checkpoint, uploadFirst), func(t *testing.T) {
				db, sqlDB := testingutil.MustOpenDBs(t)
				defer testingutil.MustCloseDBs(t, db, sqlDB)
				ctx := t.Context()
				sync := func() {
					t.Helper()
					if err := db.Sync(ctx); err != nil {
						t.Fatal(err)
					}
					if err := db.Replica.Sync(ctx); err != nil {
						t.Fatal(err)
					}
				}
				compact := func() {
					t.Helper()
					if _, err := db.Compact(ctx, 1); err != nil && !errors.Is(err, litestream.ErrNoCompaction) {
						t.Fatal(err)
					}
				}
				if _, err := sqlDB.Exec("CREATE TABLE t (x INTEGER)"); err != nil {
					t.Fatal(err)
				}
				sync()
				if _, err := sqlDB.Exec("INSERT INTO t VALUES (1)"); err != nil {
					t.Fatal(err)
				}
				sync()
				compact()
				wantCount := 1
				if checkpoint {
					if err := db.Checkpoint(ctx, litestream.CheckpointModeTruncate); err != nil {
						t.Fatal(err)
					}
				} else {
					if _, err := sqlDB.Exec("INSERT INTO t VALUES (2)"); err != nil {
						t.Fatal(err)
					}
					if err := db.Sync(ctx); err != nil {
						t.Fatal(err)
					}
					wantCount = 2
				}
				boundary, err := db.Pos()
				if err != nil {
					t.Fatal(err)
				}
				if uploadFirst {
					if err := db.Replica.Sync(ctx); err != nil {
						t.Fatal(err)
					}
				}
				snapshot, err := db.Snapshot(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if snapshot.MaxTXID != boundary.TXID {
					t.Fatalf("snapshot=%s, boundary=%s", snapshot.MaxTXID, boundary.TXID)
				}
				if !uploadFirst {
					if err := db.Replica.Sync(ctx); err != nil {
						t.Fatal(err)
					}
				}
				info, err := db.Replica.MaxLTXFileInfo(ctx, 0)
				if err != nil {
					t.Fatal(err)
				}
				if info.MinTXID != boundary.TXID || info.MaxTXID != boundary.TXID {
					t.Errorf("boundary increment missing: L0=%s-%s, want %s", info.MinTXID, info.MaxTXID, boundary.TXID)
				}
				compact()
				if _, err := sqlDB.Exec("INSERT INTO t VALUES (2)"); err != nil {
					t.Fatal(err)
				}
				sync()
				compact()
				if _, err := db.Snapshot(ctx); err != nil {
					t.Fatal(err)
				}
				db.L0Retention = time.Nanosecond
				if err := db.EnforceL0RetentionByTime(ctx); err != nil {
					t.Fatal(err)
				}
				if err := db.Replica.Client.DeleteLTXFiles(ctx, []*ltx.FileInfo{snapshot}); err != nil {
					t.Fatal(err)
				}
				itr, err := db.Replica.Client.LTXFiles(ctx, 1, 0, false)
				if err != nil {
					t.Fatal(err)
				}
				next := ltx.TXID(2)
				for itr.Next() {
					info := itr.Item()
					if info.MinTXID != next {
						t.Errorf("L1 gap: next=%s, file=%s-%s", next, info.MinTXID, info.MaxTXID)
					}
					next = info.MaxTXID + 1
				}
				if err := itr.Close(); err != nil {
					t.Fatal(err)
				}
				if next <= boundary.TXID {
					t.Fatal("L1 did not advance past boundary")
				}
				output := filepath.Join(t.TempDir(), "restored.db")
				if err := db.Replica.Restore(ctx, litestream.RestoreOptions{OutputPath: output, TXID: boundary.TXID}); err != nil {
					t.Fatal(err)
				}
				restored := testingutil.MustOpenSQLDB(t, output)
				defer restored.Close()
				var count int
				if err := restored.QueryRow("SELECT COUNT(*) FROM t").Scan(&count); err != nil {
					t.Fatal(err)
				}
				if count != wantCount {
					t.Fatalf("restored rows=%d, want %d", count, wantCount)
				}
			})
		}
	}
}

// TestDB_LocalLTXStats verifies that LocalLTXStats returns correct file counts and sizes
// and updates/cleans up the local LTX Prometheus metrics.
func TestDB_LocalLTXStats(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	// Initially, no LTX files should exist.
	stats, err := db.LocalLTXStats()
	if err != nil {
		t.Fatal(err)
	}
	if stats.TotalFiles != 0 {
		t.Fatalf("expected 0 files initially, got %d", stats.TotalFiles)
	}
	if stats.TotalBytes != 0 {
		t.Fatalf("expected 0 bytes initially, got %d", stats.TotalBytes)
	}
	if len(stats.ByLevel) != 0 {
		t.Fatalf("expected 0 levels initially, got %d", len(stats.ByLevel))
	}

	// Create table and insert data to generate LTX files.
	if _, err := sqldb.Exec(`CREATE TABLE t (x TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`INSERT INTO t (x) VALUES ('test data for ltx stats')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Now we should have LTX files in both totals and ByLevel.
	stats, err = db.LocalLTXStats()
	if err != nil {
		t.Fatal(err)
	}
	if stats.TotalFiles == 0 {
		t.Fatal("expected at least 1 LTX file after sync")
	}
	if stats.TotalBytes == 0 {
		t.Fatal("expected non-zero bytes after sync")
	}
	level0Stats, ok := stats.ByLevel[0]
	if !ok {
		t.Fatal("expected level 0 stats to exist locally")
	}
	if level0Stats.Files != stats.TotalFiles || level0Stats.Bytes != stats.TotalBytes {
		t.Fatalf("level 0 stats %+v did not match totals (%d files, %d bytes)", level0Stats, stats.TotalFiles, stats.TotalBytes)
	}

	findGauge := func(metricName, dbPath string) (float64, bool) {
		families, err := prometheus.DefaultGatherer.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, fam := range families {
			if fam.GetName() != metricName {
				continue
			}
			for _, m := range fam.GetMetric() {
				for _, lp := range m.GetLabel() {
					if lp.GetName() == "db" && lp.GetValue() == dbPath {
						return m.GetGauge().GetValue(), true
					}
				}
			}
		}
		return 0, false
	}

	if got, ok := findGauge("litestream_ltx_files", db.Path()); !ok || got != float64(stats.TotalFiles) {
		t.Fatalf("litestream_ltx_files=(%v, %v), want (%v, true)", got, ok, float64(stats.TotalFiles))
	}
	if got, ok := findGauge("litestream_ltx_bytes", db.Path()); !ok || got != float64(stats.TotalBytes) {
		t.Fatalf("litestream_ltx_bytes=(%v, %v), want (%v, true)", got, ok, float64(stats.TotalBytes))
	}

	// Non-canonical level directories (e.g., "00") must be ignored so TotalFiles
	// and ByLevel stay consistent.
	nonCanonDir := filepath.Join(db.LTXDir(), "00")
	if err := os.MkdirAll(nonCanonDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(nonCanonDir, ltx.FormatFilename(1, 1)), []byte("dummy"), 0o644); err != nil {
		t.Fatal(err)
	}
	statsAfterNonCanon, err := db.LocalLTXStats()
	if err != nil {
		t.Fatal(err)
	}
	if statsAfterNonCanon.TotalFiles != stats.TotalFiles || statsAfterNonCanon.TotalBytes != stats.TotalBytes {
		t.Fatalf("non-canonical dir affected stats: got %+v, want %+v", statsAfterNonCanon, stats)
	}

	// Closing the DB must delete the per-DB local LTX metric series.
	if err := db.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, ok := findGauge("litestream_ltx_files", db.Path()); ok {
		t.Fatal("expected litestream_ltx_files series to be deleted on db.Close")
	}
	if _, ok := findGauge("litestream_ltx_bytes", db.Path()); ok {
		t.Fatal("expected litestream_ltx_bytes series to be deleted on db.Close")
	}
}
