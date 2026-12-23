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

func changeSQLitePageSize(t *testing.T, dbPath string, newPageSize int) {
	t.Helper()
	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	ctx := t.Context()
	// PRAGMA page_size only takes effect after VACUUM in non-WAL journal mode.
	if _, err := sqldb.ExecContext(ctx, fmt.Sprintf(`PRAGMA journal_mode = delete; PRAGMA page_size = %d; VACUUM; PRAGMA journal_mode = wal;`, newPageSize)); err != nil {
		t.Fatalf("change page size to %d: %v", newPageSize, err)
	}
	var got int
	if err := sqldb.QueryRowContext(ctx, `PRAGMA page_size;`).Scan(&got); err != nil {
		t.Fatalf("read page_size: %v", err)
	}
	if got != newPageSize {
		t.Fatalf("page_size=%d, want %d", got, newPageSize)
	}
}

func restoreAndVerifyPageSizeRows(t *testing.T, r *litestream.Replica, txID ltx.TXID, wantPageSize int, wantRows []string) {
	t.Helper()
	ctx := t.Context()
	outPath := filepath.Join(t.TempDir(), "restored.db")
	if err := r.Restore(ctx, litestream.RestoreOptions{
		OutputPath: outPath,
		TXID:       txID,
	}); err != nil {
		t.Fatalf("Restore(txID=%s) error = %v", txID, err)
	}

	sqldb := testingutil.MustOpenSQLDB(t, outPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	var pageSize int
	if err := sqldb.QueryRowContext(ctx, `PRAGMA page_size;`).Scan(&pageSize); err != nil {
		t.Fatalf("read restored page_size: %v", err)
	}
	if pageSize != wantPageSize {
		t.Fatalf("restored page_size=%d, want %d", pageSize, wantPageSize)
	}

	rows, err := sqldb.QueryContext(ctx, `SELECT v FROM t ORDER BY rowid;`)
	if err != nil {
		t.Fatalf("query restored rows: %v", err)
	}
	defer rows.Close()

	var got []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			t.Fatalf("scan row: %v", err)
		}
		got = append(got, v)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err(): %v", err)
	}
	if len(got) != len(wantRows) {
		t.Fatalf("restored rows=%v, want %v", got, wantRows)
	}
	for i := range wantRows {
		if got[i] != wantRows[i] {
			t.Fatalf("restored row[%d]=%q, want %q (all=%v)", i, got[i], wantRows[i], got)
		}
	}
}

func openPageSizeTestDB(t *testing.T, dbPath string, client litestream.ReplicaClient) *litestream.DB {
	t.Helper()
	db := testingutil.NewDB(t, dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = litestream.NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	return db
}

// TestDB_PageSizeChangeWhileStopped verifies issue #1767: changing a database's
// SQLite page size while Litestream is stopped must force a fresh MinTXID=1
// snapshot uploaded to L9 so restores and L1 compaction succeed immediately.
func TestDB_PageSizeChangeWhileStopped(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "app.db")
	replicaDir := filepath.Join(t.TempDir(), "backup")
	client := file.NewReplicaClient(replicaDir)

	// Step 1: Initialize a 4096-byte page database and replicate initial state.
	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	if _, err := sqldb.ExecContext(ctx, `PRAGMA page_size = 4096; PRAGMA journal_mode = wal; CREATE TABLE t (v TEXT); INSERT INTO t VALUES ('before');`); err != nil {
		t.Fatal(err)
	}
	testingutil.MustCloseSQLDB(t, sqldb)

	db0 := openPageSizeTestDB(t, dbPath, client)
	if err := db0.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db0.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db0.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// Step 2: Change page size from 4096 -> 8192 while Litestream is stopped.
	changeSQLitePageSize(t, dbPath, 8192)

	// Step 3: Restart Litestream with existing local L0 state and sync.
	db1 := openPageSizeTestDB(t, dbPath, client)
	defer testingutil.MustCloseDB(t, db1)

	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db1.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Verify a fresh MinTXID=1 snapshot was uploaded to L9 with page size 8192.
	snapInfo, err := db1.Replica.MaxLTXFileInfo(ctx, litestream.SnapshotLevel)
	if err != nil {
		t.Fatal(err)
	}
	if snapInfo.MinTXID != 1 || snapInfo.MaxTXID != 2 {
		t.Fatalf("L9 max snapshot = [%s, %s], want [0000000000000001, 0000000000000002]", snapInfo.MinTXID, snapInfo.MaxTXID)
	}
	snapInfo.Level = litestream.SnapshotLevel
	snapHdr, err := litestream.FetchLTXHeader(ctx, client, &snapInfo)
	if err != nil {
		t.Fatal(err)
	}
	if snapHdr.PageSize != 8192 {
		t.Fatalf("L9 snapshot page size = %d, want 8192", snapHdr.PageSize)
	}

	// Restore immediately after page-size change must work.
	restoreAndVerifyPageSizeRows(t, db1.Replica, 0, 8192, []string{"before"})

	// Step 4: Write a new row after the page-size change and sync again (incremental L0).
	sqldb = testingutil.MustOpenSQLDB(t, dbPath)
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES ('after');`); err != nil {
		t.Fatal(err)
	}
	testingutil.MustCloseSQLDB(t, sqldb)

	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db1.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Latest restore must include both rows with the new page size.
	restoreAndVerifyPageSizeRows(t, db1.Replica, 0, 8192, []string{"before", "after"})
	// Point-in-time restore to TXID 1 must still restore the 4096-byte snapshot.
	restoreAndVerifyPageSizeRows(t, db1.Replica, 1, 4096, []string{"before"})

	// Step 5: Run L1 compaction and verify restore still succeeds.
	if _, err := db1.Compact(ctx, 1); err != nil {
		t.Fatalf("Compact(1) error = %v", err)
	}
	restoreAndVerifyPageSizeRows(t, db1.Replica, 0, 8192, []string{"before", "after"})
}

// TestDB_PageSizeChangeAfterReset verifies that changing page size and resetting
// local state (or starting fresh against a remote replica whose L9 snapshot has
// an older page size, or whose durable head is at a compacted level L1-L8)
// forces a fresh MinTXID=1 L9 snapshot so restore works.
func TestDB_PageSizeChangeAfterReset(t *testing.T) {
	t.Run("RemoteOldPageSize", func(t *testing.T) {
		ctx := t.Context()
		dbPath := filepath.Join(t.TempDir(), "app.db")
		replicaDir := filepath.Join(t.TempDir(), "backup")
		client := file.NewReplicaClient(replicaDir)

		sqldb := testingutil.MustOpenSQLDB(t, dbPath)
		if _, err := sqldb.ExecContext(ctx, `PRAGMA page_size = 4096; PRAGMA journal_mode = wal; CREATE TABLE t (v TEXT); INSERT INTO t VALUES ('v1');`); err != nil {
			t.Fatal(err)
		}
		testingutil.MustCloseSQLDB(t, sqldb)

		// Sync initial L9 [1,1] (4096) and an incremental L0 [2,2] (4096).
		db0 := openPageSizeTestDB(t, dbPath, client)
		if err := db0.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db0.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		sqldb = testingutil.MustOpenSQLDB(t, dbPath)
		if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES ('v2');`); err != nil {
			t.Fatal(err)
		}
		testingutil.MustCloseSQLDB(t, sqldb)
		if err := db0.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db0.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db0.Close(ctx); err != nil {
			t.Fatal(err)
		}

		// Change page size while stopped and reset local state.
		changeSQLitePageSize(t, dbPath, 8192)
		if err := db0.ResetLocalState(ctx); err != nil {
			t.Fatal(err)
		}

		// Reopen with empty local L0; checkDatabaseBehindReplica stages remote L0 [2,2] (4096),
		// and sync must detect 4096 != 8192 and write a full L9 snapshot [1,3] (8192).
		db1 := openPageSizeTestDB(t, dbPath, client)
		defer testingutil.MustCloseDB(t, db1)

		if err := db1.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db1.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}

		snapInfo, err := db1.Replica.MaxLTXFileInfo(ctx, litestream.SnapshotLevel)
		if err != nil {
			t.Fatal(err)
		}
		if snapInfo.MinTXID != 1 || snapInfo.MaxTXID != 3 {
			t.Fatalf("L9 max snapshot = [%s, %s], want [0000000000000001, 0000000000000003]", snapInfo.MinTXID, snapInfo.MaxTXID)
		}

		// Write another row, replicate, compact L1 across the snapshot boundary, and restore.
		sqldb = testingutil.MustOpenSQLDB(t, dbPath)
		if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES ('v3');`); err != nil {
			t.Fatal(err)
		}
		testingutil.MustCloseSQLDB(t, sqldb)
		if err := db1.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db1.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}

		// Compact L0 -> L1 twice (first compacts pre-snapshot [2,2], second bridges [1,3] to compact [4,4]).
		if _, err := db1.Compact(ctx, 1); err != nil {
			t.Fatalf("first Compact(1) error = %v", err)
		}
		if _, err := db1.Compact(ctx, 1); err != nil {
			t.Fatalf("second Compact(1) error = %v", err)
		}

		restoreAndVerifyPageSizeRows(t, db1.Replica, 0, 8192, []string{"v1", "v2", "v3"})
		restoreAndVerifyPageSizeRows(t, db1.Replica, 2, 4096, []string{"v1", "v2"})
	})

	for _, tc := range []struct {
		name  string
		level int
	}{
		{name: "CompactedL1HeadNoL0", level: 1},
		{name: "CompactedL8HeadNoL0", level: 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			dbPath := filepath.Join(t.TempDir(), "app.db")
			replicaDir := filepath.Join(t.TempDir(), "backup")
			client := file.NewReplicaClient(replicaDir)

			sqldb := testingutil.MustOpenSQLDB(t, dbPath)
			if _, err := sqldb.ExecContext(ctx, `PRAGMA page_size = 4096; PRAGMA journal_mode = wal; CREATE TABLE t (v TEXT); INSERT INTO t VALUES ('v1');`); err != nil {
				t.Fatal(err)
			}
			testingutil.MustCloseSQLDB(t, sqldb)

			// Sync L9 [1,1] and increments [2,2]..[5,5] (4096 bytes).
			db0 := openPageSizeTestDB(t, dbPath, client)
			if err := db0.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := db0.Replica.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			for _, v := range []string{"v2", "v3", "v4", "v5"} {
				sqldb = testingutil.MustOpenSQLDB(t, dbPath)
				if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (?);`, v); err != nil {
					t.Fatal(err)
				}
				testingutil.MustCloseSQLDB(t, sqldb)
				if err := db0.Sync(ctx); err != nil {
					t.Fatal(err)
				}
				if err := db0.Replica.Sync(ctx); err != nil {
					t.Fatal(err)
				}
			}

			// Compact L0 [2,5] into L1 [2,5].
			l1Info, err := db0.Compact(ctx, 1)
			if err != nil {
				t.Fatalf("Compact(1) error = %v", err)
			}
			if l1Info.MinTXID != 2 || l1Info.MaxTXID != 5 {
				t.Fatalf("L1 compacted = [%s, %s], want [0000000000000002, 0000000000000005]", l1Info.MinTXID, l1Info.MaxTXID)
			}

			// For the L8 subtest, move [2,5] from L1 to L8 so only L9 [1,1] and L8 [2,5] exist.
			if tc.level != 1 {
				rc, err := client.OpenLTXFile(ctx, 1, 2, 5, 0, 0)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := client.WriteLTXFile(ctx, tc.level, 2, 5, rc); err != nil {
					_ = rc.Close()
					t.Fatal(err)
				}
				if err := rc.Close(); err != nil {
					t.Fatal(err)
				}
				if err := client.DeleteLTXFiles(ctx, []*ltx.FileInfo{{Level: 1, MinTXID: 2, MaxTXID: 5}}); err != nil {
					t.Fatal(err)
				}
			}

			// Expire all remote L0 files so only L9 [1,1] and L<level> [2,5] remain.
			var l0Delete []*ltx.FileInfo
			for txID := ltx.TXID(2); txID <= 5; txID++ {
				l0Delete = append(l0Delete, &ltx.FileInfo{Level: 0, MinTXID: txID, MaxTXID: txID})
			}
			if err := client.DeleteLTXFiles(ctx, l0Delete); err != nil {
				t.Fatal(err)
			}
			if err := db0.Close(ctx); err != nil {
				t.Fatal(err)
			}

			// Change page size to 8192 while stopped and reset local state.
			changeSQLitePageSize(t, dbPath, 8192)
			if err := db0.ResetLocalState(ctx); err != nil {
				t.Fatal(err)
			}

			// Reopen with empty local state; must advance past compacted head TXID 5
			// and upload L9 [1,6] (8192) instead of reusing TXID 2.
			db1 := openPageSizeTestDB(t, dbPath, client)
			defer testingutil.MustCloseDB(t, db1)

			if err := db1.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := db1.Replica.Sync(ctx); err != nil {
				t.Fatal(err)
			}

			snapInfo, err := db1.Replica.MaxLTXFileInfo(ctx, litestream.SnapshotLevel)
			if err != nil {
				t.Fatal(err)
			}
			if snapInfo.MinTXID != 1 || snapInfo.MaxTXID != 6 {
				t.Fatalf("L9 max snapshot = [%s, %s], want [0000000000000001, 0000000000000006]", snapInfo.MinTXID, snapInfo.MaxTXID)
			}

			// Verify latest restore (8192) and historical TXID 5 restore (4096).
			restoreAndVerifyPageSizeRows(t, db1.Replica, 0, 8192, []string{"v1", "v2", "v3", "v4", "v5"})
			restoreAndVerifyPageSizeRows(t, db1.Replica, 5, 4096, []string{"v1", "v2", "v3", "v4", "v5"})

			// Write next increment [7,7] and verify latest restore still succeeds.
			sqldb = testingutil.MustOpenSQLDB(t, dbPath)
			if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES ('v6');`); err != nil {
				t.Fatal(err)
			}
			testingutil.MustCloseSQLDB(t, sqldb)
			if err := db1.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := db1.Replica.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			l0Info, err := db1.Replica.MaxLTXFileInfo(ctx, 0)
			if err != nil {
				t.Fatal(err)
			}
			if l0Info.MinTXID != 7 || l0Info.MaxTXID != 7 {
				t.Fatalf("L0 max file = [%s, %s], want [0000000000000007, 0000000000000007]", l0Info.MinTXID, l0Info.MaxTXID)
			}
			restoreAndVerifyPageSizeRows(t, db1.Replica, 0, 8192, []string{"v1", "v2", "v3", "v4", "v5", "v6"})
		})
	}

	t.Run("TiedL0AndL9HeadPrefersL0", func(t *testing.T) {
		ctx := t.Context()
		dbPath := filepath.Join(t.TempDir(), "app.db")
		replicaDir := filepath.Join(t.TempDir(), "backup")
		baseClient := file.NewReplicaClient(replicaDir)

		sqldb := testingutil.MustOpenSQLDB(t, dbPath)
		if _, err := sqldb.ExecContext(ctx, `PRAGMA page_size = 4096; PRAGMA journal_mode = wal; CREATE TABLE t (v TEXT); INSERT INTO t VALUES ('v1');`); err != nil {
			t.Fatal(err)
		}
		testingutil.MustCloseSQLDB(t, sqldb)

		// Sync L9 [1,1], L0 [2,2], and a periodic L9 [1,2] so L0 and L9 tie at TXID 2.
		db0 := openPageSizeTestDB(t, dbPath, baseClient)
		if err := db0.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db0.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		sqldb = testingutil.MustOpenSQLDB(t, dbPath)
		if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES ('v2');`); err != nil {
			t.Fatal(err)
		}
		testingutil.MustCloseSQLDB(t, sqldb)
		if err := db0.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db0.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := db0.Snapshot(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db0.Close(ctx); err != nil {
			t.Fatal(err)
		}

		changeSQLitePageSize(t, dbPath, 8192)
		if err := db0.ResetLocalState(ctx); err != nil {
			t.Fatal(err)
		}

		type openCall struct {
			level          int
			minTXID        ltx.TXID
			maxTXID        ltx.TXID
			offset, length int64
		}
		var mu sync.Mutex
		var opens []openCall
		recordingClient := &mock.ReplicaClient{
			LTXFilesFunc: func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
				return baseClient.LTXFiles(ctx, level, seek, useMetadata)
			},
			OpenLTXFileFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
				mu.Lock()
				opens = append(opens, openCall{level: level, minTXID: minTXID, maxTXID: maxTXID, offset: offset, length: size})
				mu.Unlock()
				return baseClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
			},
			WriteLTXFileFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
				return baseClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
			},
			DeleteLTXFilesFunc: func(ctx context.Context, a []*ltx.FileInfo) error {
				return baseClient.DeleteLTXFiles(ctx, a)
			},
			DeleteAllFunc: func(ctx context.Context) error {
				return baseClient.DeleteAll(ctx)
			},
		}

		db1 := openPageSizeTestDB(t, dbPath, recordingClient)
		defer testingutil.MustCloseDB(t, db1)

		if err := db1.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db1.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}

		// Verify startup staged L0 [2,2] rather than downloading full L9 [1,2],
		// and skipped any L9 GET because L0 [2,2]'s header already proved 4096 != 8192.
		mu.Lock()
		gotOpens := append([]openCall(nil), opens...)
		mu.Unlock()
		if len(gotOpens) != 1 {
			t.Fatalf("OpenLTXFile calls = %+v, want exactly 1 call for L0 [2,2]", gotOpens)
		}
		if want := (openCall{level: 0, minTXID: 2, maxTXID: 2, offset: 0, length: 0}); gotOpens[0] != want {
			t.Fatalf("OpenLTXFile[0] = %+v, want %+v", gotOpens[0], want)
		}

		snapInfo, err := db1.Replica.MaxLTXFileInfo(ctx, litestream.SnapshotLevel)
		if err != nil {
			t.Fatal(err)
		}
		if snapInfo.MinTXID != 1 || snapInfo.MaxTXID != 3 {
			t.Fatalf("L9 max snapshot = [%s, %s], want [0000000000000001, 0000000000000003]", snapInfo.MinTXID, snapInfo.MaxTXID)
		}
		restoreAndVerifyPageSizeRows(t, db1.Replica, 0, 8192, []string{"v1", "v2"})
	})

	t.Run("HealsPreexistingMismatchedRemoteL0AfterHeaderFailureAndReopen", func(t *testing.T) {
		ctx := t.Context()
		dbPath := filepath.Join(t.TempDir(), "app.db")
		replicaDir := filepath.Join(t.TempDir(), "backup")
		baseClient := file.NewReplicaClient(replicaDir)

		sqldb := testingutil.MustOpenSQLDB(t, dbPath)
		if _, err := sqldb.ExecContext(ctx, `PRAGMA page_size = 4096; PRAGMA journal_mode = wal; CREATE TABLE t (v TEXT); INSERT INTO t VALUES ('before');`); err != nil {
			t.Fatal(err)
		}
		testingutil.MustCloseSQLDB(t, sqldb)

		// Sync initial L9 [1,1] (4096).
		db0 := openPageSizeTestDB(t, dbPath, baseClient)
		if err := db0.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db0.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db0.Close(ctx); err != nil {
			t.Fatal(err)
		}

		// Simulate a broken remote from an older Litestream release: L9 [1,1] has page size 4096,
		// while L0 [2,2] already has page size 8192.
		var buf bytes.Buffer
		enc, err := ltx.NewEncoder(&buf)
		if err != nil {
			t.Fatal(err)
		}
		if err := enc.EncodeHeader(ltx.Header{
			Version:   ltx.Version,
			Flags:     ltx.HeaderFlagNoChecksum,
			PageSize:  8192,
			Commit:    1,
			MinTXID:   2,
			MaxTXID:   2,
			Timestamp: time.Now().UnixMilli(),
		}); err != nil {
			t.Fatal(err)
		}
		if err := enc.EncodePage(ltx.PageHeader{Pgno: 1}, make([]byte, 8192)); err != nil {
			t.Fatal(err)
		}
		if err := enc.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := baseClient.WriteLTXFile(ctx, 0, 2, 2, &buf); err != nil {
			t.Fatal(err)
		}

		// Change DB to 8192 and reset local state.
		changeSQLitePageSize(t, dbPath, 8192)
		if err := db0.ResetLocalState(ctx); err != nil {
			t.Fatal(err)
		}

		// Inject a failure on the L9 snapshot header GET after L0 [2,2] is staged
		// so both the first Sync() and Close() fail before any snapshot is captured.
		var failSnapshotHeader atomic.Bool
		failSnapshotHeader.Store(true)
		flakyClient := &mock.ReplicaClient{
			LTXFilesFunc: func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
				return baseClient.LTXFiles(ctx, level, seek, useMetadata)
			},
			OpenLTXFileFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
				if level == litestream.SnapshotLevel && failSnapshotHeader.Load() {
					return nil, errors.New("injected transient snapshot header error")
				}
				return baseClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
			},
			WriteLTXFileFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
				return baseClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
			},
			DeleteLTXFilesFunc: func(ctx context.Context, a []*ltx.FileInfo) error {
				return baseClient.DeleteLTXFiles(ctx, a)
			},
			DeleteAllFunc: func(ctx context.Context) error {
				return baseClient.DeleteAll(ctx)
			},
		}

		// First attempt stages L0 [2,2] (8192) locally, then fails on the L9 header GET.
		db1 := openPageSizeTestDB(t, dbPath, flakyClient)
		if err := db1.Sync(ctx); err == nil || !strings.Contains(err.Error(), "injected transient snapshot header error") {
			t.Fatalf("first Sync() err = %v, want injected transient snapshot header error", err)
		}
		_ = db1.Close(ctx)

		// Verify no snapshot was captured yet and local head is now equal to remote L0 [2,2].
		failSnapshotHeader.Store(false)
		db2 := openPageSizeTestDB(t, dbPath, flakyClient)
		defer testingutil.MustCloseDB(t, db2)

		if pos, err := db2.Pos(); err != nil {
			t.Fatal(err)
		} else if pos.TXID != 2 {
			t.Fatalf("reopened Pos().TXID = %d, want 2 (staged L0 anchor before repair)", pos.TXID)
		}

		// Reopen with equal head (local [2,2] 8192 == remote [2,2] 8192, remote L9 [1,1] 4096):
		// startup must still detect the L9 page-size mismatch and force L9 [1,3] (8192).
		if err := db2.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db2.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}

		snapInfo, err := db2.Replica.MaxLTXFileInfo(ctx, litestream.SnapshotLevel)
		if err != nil {
			t.Fatal(err)
		}
		if snapInfo.MinTXID != 1 || snapInfo.MaxTXID != 3 {
			t.Fatalf("L9 max snapshot = [%s, %s], want [0000000000000001, 0000000000000003]", snapInfo.MinTXID, snapInfo.MaxTXID)
		}

		restoreAndVerifyPageSizeRows(t, db2.Replica, 0, 8192, []string{"before"})
	})
}

// TestDB_PageSizeEqualHeadRestartDeduplicatesL1Listing verifies that on an
// ordinary equal-head restart (including when L1 is empty), remoteHead caches
// its L1 listing in db.maxLTXFileInfos so the first Replica.Sync/calcPos does
// not issue a duplicate remote L1 LIST.
func TestDB_PageSizeEqualHeadRestartDeduplicatesL1Listing(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "app.db")
	replicaDir := filepath.Join(t.TempDir(), "backup")
	baseClient := file.NewReplicaClient(replicaDir)

	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	if _, err := sqldb.ExecContext(ctx, `PRAGMA page_size = 4096; PRAGMA journal_mode = wal; CREATE TABLE t (v TEXT); INSERT INTO t VALUES ('v1');`); err != nil {
		t.Fatal(err)
	}
	testingutil.MustCloseSQLDB(t, sqldb)

	// Seed L9 [1,1] and L0 [2,2] with L1 empty.
	db0 := openPageSizeTestDB(t, dbPath, baseClient)
	if err := db0.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db0.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	sqldb = testingutil.MustOpenSQLDB(t, dbPath)
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES ('v2');`); err != nil {
		t.Fatal(err)
	}
	testingutil.MustCloseSQLDB(t, sqldb)
	if err := db0.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db0.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db0.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// Restart at equal head (TXID 2) with a counting client and verify only one L1 LIST occurs
	// through the first db.Sync + Replica.Sync.
	var l1Lists atomic.Int32
	countingClient := &mock.ReplicaClient{
		LTXFilesFunc: func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			if level == 1 {
				l1Lists.Add(1)
			}
			return baseClient.LTXFiles(ctx, level, seek, useMetadata)
		},
		OpenLTXFileFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
			return baseClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
		},
		WriteLTXFileFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
			return baseClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
		},
		DeleteLTXFilesFunc: func(ctx context.Context, a []*ltx.FileInfo) error {
			return baseClient.DeleteLTXFiles(ctx, a)
		},
		DeleteAllFunc: func(ctx context.Context) error {
			return baseClient.DeleteAll(ctx)
		},
	}

	db1 := openPageSizeTestDB(t, dbPath, countingClient)
	defer testingutil.MustCloseDB(t, db1)

	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db1.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if got := l1Lists.Load(); got != 1 {
		t.Fatalf("L1 LTXFiles calls across equal-head restart + first Replica.Sync = %d, want 1", got)
	}
}
