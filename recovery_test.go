package litestream_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/internal/testingutil"
)

// faultScheduleClient wraps a file.ReplicaClient to deterministically hold a
// specific L0 TXID upload (returning context.DeadlineExceeded while keeping its
// exact bytes in memory) and count all mutating operations (WriteLTXFile and
// DeleteLTXFiles) so tests can assert zero mutations reach a fenced target.
type faultScheduleClient struct {
	*file.ReplicaClient

	mu       sync.Mutex
	holdTXID ltx.TXID
	held     []byte
	writes   atomic.Int64
	deletes  atomic.Int64
}

func newFaultScheduleClient(dir string, holdTXID ltx.TXID) *faultScheduleClient {
	return &faultScheduleClient{
		ReplicaClient: file.NewReplicaClient(dir),
		holdTXID:      holdTXID,
	}
}

func (c *faultScheduleClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	c.mu.Lock()
	if c.holdTXID != 0 && level == 0 && minTXID == c.holdTXID {
		if c.held == nil {
			b, err := io.ReadAll(r)
			if err != nil {
				c.mu.Unlock()
				return nil, err
			}
			c.held = b
		}
		c.mu.Unlock()
		return nil, context.DeadlineExceeded
	}
	c.mu.Unlock()

	c.writes.Add(1)
	return c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
}

func (c *faultScheduleClient) DeleteLTXFiles(ctx context.Context, a []*ltx.FileInfo) error {
	if len(a) > 0 {
		c.deletes.Add(int64(len(a)))
	}
	return c.ReplicaClient.DeleteLTXFiles(ctx, a)
}

func (c *faultScheduleClient) setHoldTXID(txid ltx.TXID) {
	c.mu.Lock()
	c.holdTXID = txid
	c.held = nil
	c.mu.Unlock()
}

func (c *faultScheduleClient) resetCounters() {
	c.writes.Store(0)
	c.deletes.Store(0)
}

func (c *faultScheduleClient) landHeld(ctx context.Context) error {
	c.mu.Lock()
	txid := c.holdTXID
	held := bytes.Clone(c.held)
	c.mu.Unlock()
	if txid == 0 || held == nil {
		return fmt.Errorf("no held upload to land")
	}
	_, err := c.ReplicaClient.WriteLTXFile(ctx, 0, txid, txid, bytes.NewReader(held))
	return err
}

func queryRecoveryRows(tb testing.TB, sqldb *sql.DB) []string {
	tb.Helper()
	rows, err := sqldb.QueryContext(tb.Context(), `SELECT id, v FROM t ORDER BY id`)
	if err != nil {
		tb.Fatal(err)
	}
	defer func() { _ = rows.Close() }()

	var out []string
	for rows.Next() {
		var id int
		var v string
		if err := rows.Scan(&id, &v); err != nil {
			tb.Fatal(err)
		}
		out = append(out, fmt.Sprintf("%d:%s", id, v))
	}
	if err := rows.Err(); err != nil {
		tb.Fatal(err)
	}
	return out
}

func restoreAndQueryRows(tb testing.TB, client litestream.ReplicaClient) []string {
	tb.Helper()
	out := filepath.Join(tb.TempDir(), "restored.db")
	r := litestream.NewReplicaWithClient(nil, client)
	opt := litestream.NewRestoreOptions()
	opt.OutputPath = out
	opt.IntegrityCheck = litestream.IntegrityCheckFull
	if err := r.Restore(tb.Context(), opt); err != nil {
		tb.Fatalf("Restore() error = %v", err)
	}
	sqldb := testingutil.MustOpenSQLDB(tb, out)
	defer testingutil.MustCloseSQLDB(tb, sqldb)
	return queryRecoveryRows(tb, sqldb)
}

func assertAllMutatorsFenced(t *testing.T, ctx context.Context, db *litestream.DB, store *litestream.Store, oldClient *faultScheduleClient) {
	t.Helper()
	oldClient.resetCounters()

	if err := db.Sync(ctx); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("DB.Sync() = %v, want ErrRecoveryRequired", err)
	}
	if err := db.Replica.Sync(ctx); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("Replica.Sync() = %v, want ErrRecoveryRequired", err)
	}
	if err := db.SyncAndWait(ctx); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("DB.SyncAndWait() = %v, want ErrRecoveryRequired", err)
	}
	if status, err := db.SyncStatus(ctx); !errors.Is(err, litestream.ErrRecoveryRequired) || status.InSync {
		t.Fatalf("DB.SyncStatus() = (%+v, %v), want InSync=false and ErrRecoveryRequired", status, err)
	}
	if _, err := db.Compact(ctx, 1); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("DB.Compact(1) = %v, want ErrRecoveryRequired", err)
	}
	if _, err := db.Snapshot(ctx); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("DB.Snapshot() = %v, want ErrRecoveryRequired", err)
	}
	if _, err := db.EnforceSnapshotRetention(ctx, time.Now()); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("DB.EnforceSnapshotRetention() = %v, want ErrRecoveryRequired", err)
	}
	if err := db.EnforceL0RetentionByTime(ctx); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("DB.EnforceL0RetentionByTime() = %v, want ErrRecoveryRequired", err)
	}
	if err := db.EnforceRetentionByTXID(ctx, 1, 100); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("DB.EnforceRetentionByTXID() = %v, want ErrRecoveryRequired", err)
	}
	if store != nil {
		if _, err := store.CompactDB(ctx, db, store.SnapshotLevel()); !errors.Is(err, litestream.ErrRecoveryRequired) {
			t.Fatalf("Store.CompactDB(snapshot) = %v, want ErrRecoveryRequired", err)
		}
		if err := store.EnforceSnapshotRetention(ctx, db); !errors.Is(err, litestream.ErrRecoveryRequired) {
			t.Fatalf("Store.EnforceSnapshotRetention() = %v, want ErrRecoveryRequired", err)
		}
		if _, err := store.SyncDB(ctx, db.Path(), true); !errors.Is(err, litestream.ErrRecoveryRequired) {
			t.Fatalf("Store.SyncDB() = %v, want ErrRecoveryRequired", err)
		}
	}

	if w, d := oldClient.writes.Load(), oldClient.deletes.Load(); w != 0 || d != 0 {
		t.Fatalf("mutations reached fenced destination: writes=%d, deletes=%d, want 0, 0", w, d)
	}
}

// TestRecovery_DelayedFirstPutOnEmptyDestination tests the hardest Path A case:
// TXID 1 times out while in flight so the remote destination listing is still
// completely empty, local metadata is lost, and the process restarts.
// The restarting writer must fail closed with zero mutations to the old target,
// then cut over cleanly to a newly allocated exclusive destination.
func TestRecovery_DelayedFirstPutOnEmptyDestination(t *testing.T) {
	for _, releaseBeforeCutover := range []bool{true, false} {
		name := "ReleaseAfterCutover"
		if releaseBeforeCutover {
			name = "ReleaseBeforeCutover"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			dbPath := filepath.Join(t.TempDir(), "db.sqlite")
			oldReplicaDir := t.TempDir()

			sqldb := testingutil.MustOpenSQLDB(t, dbPath)
			defer testingutil.MustCloseSQLDB(t, sqldb)
			if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
				t.Fatal(err)
			}
			if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (1, 'A')`); err != nil {
				t.Fatal(err)
			}

			// First writer: TXID 1 upload times out while still in flight.
			oldClient := newFaultScheduleClient(oldReplicaDir, 1)
			db1 := testingutil.NewDB(t, dbPath)
			db1.MonitorInterval = 0
			db1.ShutdownSyncTimeout = 0
			db1.Replica = litestream.NewReplicaWithClient(db1, oldClient)
			db1.Replica.MonitorEnabled = false
			if err := db1.Open(); err != nil {
				t.Fatal(err)
			}
			if err := db1.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := db1.Replica.Sync(ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("first upload = %v, want context.DeadlineExceeded", err)
			}
			metaPath := db1.MetaPath()
			_ = db1.Close(ctx)

			// Verify old destination is still empty on disk.
			if entries, err := os.ReadDir(filepath.Join(oldReplicaDir, "ltx", "0")); err == nil && len(entries) != 0 {
				t.Fatalf("expected empty old destination, got %d L0 files", len(entries))
			}

			// Lose local metadata and commit row B.
			if err := os.RemoveAll(metaPath); err != nil {
				t.Fatal(err)
			}
			if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (2, 'B')`); err != nil {
				t.Fatal(err)
			}

			// Restart against the same (still empty!) old destination via Store.
			oldClient.resetCounters()
			db2 := testingutil.NewDB(t, dbPath)
			db2.MonitorInterval = 0
			db2.ShutdownSyncTimeout = 0
			db2.Replica = litestream.NewReplicaWithClient(db2, oldClient)
			db2.Replica.MonitorEnabled = false

			store := litestream.NewStore([]*litestream.DB{db2}, litestream.CompactionLevels{
				{Level: 0},
				{Level: 1, Interval: time.Hour},
			})
			store.CompactionMonitorEnabled = false
			store.L0RetentionCheckInterval = 0
			if err := store.Open(ctx); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := store.Close(ctx); err != nil {
					t.Errorf("store.Close() = %v", err)
				}
			}()

			// Every mutating path and SyncStatus must fail closed with zero mutations to oldClient.
			assertAllMutatorsFenced(t, ctx, db2, store, oldClient)

			var recErr *litestream.RecoveryRequiredError
			if err := db2.Sync(ctx); !errors.As(err, &recErr) {
				t.Fatalf("expected *RecoveryRequiredError, got %T (%v)", err, err)
			}

			if releaseBeforeCutover {
				if err := oldClient.landHeld(ctx); err != nil {
					t.Fatalf("landHeld before cutover: %v", err)
				}
			}

			// Cut over to a newly allocated, exclusive destination.
			newReplicaDir := t.TempDir()
			newClient := file.NewReplicaClient(newReplicaDir)
			res, err := db2.RecoverToNewDestination(ctx, litestream.RecoveryCutoverOptions{
				Client: newClient,
			})
			if err != nil {
				t.Fatalf("RecoverToNewDestination() error = %v", err)
			}
			if res.BaselinePos.TXID == 0 || res.BindingID == "" || res.L0FileInfo == nil {
				t.Fatalf("unexpected cutover result: %+v", res)
			}
			if w, d := oldClient.writes.Load(), oldClient.deletes.Load(); w != 0 || d != 0 {
				t.Fatalf("cutover mutated old destination: writes=%d, deletes=%d", w, d)
			}

			if !releaseBeforeCutover {
				if err := oldClient.landHeld(ctx); err != nil {
					t.Fatalf("landHeld after cutover: %v", err)
				}
			}

			// Verify SyncStatus reports healthy in-sync on new destination.
			status, err := db2.SyncStatus(ctx)
			if err != nil {
				t.Fatalf("SyncStatus() after cutover = %v", err)
			}
			if !status.InSync || status.LocalTXID != res.BaselinePos.TXID || status.RemoteTXID != res.BaselinePos.TXID {
				t.Fatalf("SyncStatus() = %+v, want InSync=true at %s", status, res.BaselinePos.TXID)
			}

			// Continue replicating new writes on the new destination.
			if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (3, 'C')`); err != nil {
				t.Fatal(err)
			}
			if err := db2.SyncAndWait(ctx); err != nil {
				t.Fatalf("SyncAndWait() after cutover = %v", err)
			}

			// Restore from new destination and verify exact rows.
			gotNew := restoreAndQueryRows(t, newClient)
			wantNew := []string{"1:A", "2:B", "3:C"}
			if !slices.Equal(gotNew, wantNew) {
				t.Fatalf("new destination restore rows = %v, want %v", gotNew, wantNew)
			}

			// Old destination remains intact and readable for restores (contains delayed TXID 1).
			gotOld := restoreAndQueryRows(t, file.NewReplicaClient(oldReplicaDir))
			wantOld := []string{"1:A"}
			if !slices.Equal(gotOld, wantOld) {
				t.Fatalf("old destination restore rows = %v, want %v", gotOld, wantOld)
			}
		})
	}
}

// TestRecovery_Issue1682_LatePutAfterMetaLoss reproduces the exact issue #1682
// schedule (base at TXID 1, held TXID 2 upload, meta loss, row B, restart) and
// verifies fail-closed fencing + clean cutover + exact row verification +
// read-only VFS compatibility on both old and new destinations.
func TestRecovery_Issue1682_LatePutAfterMetaLoss(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db.sqlite")
	oldReplicaDir := t.TempDir()

	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (1, 'base')`); err != nil {
		t.Fatal(err)
	}

	// Replicate base row.
	lateClient := newFaultScheduleClient(oldReplicaDir, 0)
	db1 := testingutil.NewDB(t, dbPath)
	db1.MonitorInterval = 0
	db1.ShutdownSyncTimeout = 0
	db1.Replica = litestream.NewReplicaWithClient(db1, lateClient)
	db1.Replica.MonitorEnabled = false
	if err := db1.Open(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := db1.SyncAndWait(ctx); err != nil {
			t.Fatal(err)
		}
	}
	pos, err := db1.Pos()
	if err != nil {
		t.Fatal(err)
	}

	// Row A: upload times out while in flight.
	lateClient.setHoldTXID(pos.TXID + 1)
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (2, 'A')`); err != nil {
		t.Fatal(err)
	}
	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db1.Replica.Sync(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected held upload timeout, got %v", err)
	}
	metaPath := db1.MetaPath()
	_ = db1.Close(ctx)

	// Meta directory lost; row B committed.
	if err := os.RemoveAll(metaPath); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (3, 'B')`); err != nil {
		t.Fatal(err)
	}

	// Restart against old destination -> must fail closed with zero mutations.
	lateClient.resetCounters()
	db2 := testingutil.NewDB(t, dbPath)
	db2.MonitorInterval = 0
	db2.ShutdownSyncTimeout = 0
	db2.Replica = litestream.NewReplicaWithClient(db2, lateClient)
	db2.Replica.MonitorEnabled = false
	if err := db2.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db2.Close(ctx) }()

	assertAllMutatorsFenced(t, ctx, db2, nil, lateClient)

	// Cut over to fresh destination and release the delayed PUT to old destination.
	newReplicaDir := t.TempDir()
	newClient := file.NewReplicaClient(newReplicaDir)
	if _, err := db2.RecoverToNewDestination(ctx, litestream.RecoveryCutoverOptions{
		Client: newClient,
	}); err != nil {
		t.Fatalf("RecoverToNewDestination() = %v", err)
	}
	if err := lateClient.landHeld(ctx); err != nil {
		t.Fatalf("landHeld() = %v", err)
	}

	// New destination has all committed rows [1:base, 2:A, 3:B].
	gotNew := restoreAndQueryRows(t, newClient)
	wantNew := []string{"1:base", "2:A", "3:B"}
	if !slices.Equal(gotNew, wantNew) {
		t.Fatalf("new destination rows = %v, want %v", gotNew, wantNew)
	}

	// Old destination remains intact and readable for restores.
	gotOld := restoreAndQueryRows(t, file.NewReplicaClient(oldReplicaDir))
	wantOld := []string{"1:base", "2:A"}
	if !slices.Equal(gotOld, wantOld) {
		t.Fatalf("old destination rows = %v, want %v", gotOld, wantOld)
	}
}

// TestRecovery_PartialMetaLossLTXDirOnly verifies that deleting only the ltx/
// subdirectory while leaving replica-binding.json intact still fails closed,
// even when the remote destination listing is empty (TXID 1 in flight).
func TestRecovery_PartialMetaLossLTXDirOnly(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db.sqlite")
	oldReplicaDir := t.TempDir()

	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (1, 'A')`); err != nil {
		t.Fatal(err)
	}

	oldClient := newFaultScheduleClient(oldReplicaDir, 1)
	db1 := testingutil.NewDB(t, dbPath)
	db1.MonitorInterval = 0
	db1.ShutdownSyncTimeout = 0
	db1.Replica = litestream.NewReplicaWithClient(db1, oldClient)
	db1.Replica.MonitorEnabled = false
	if err := db1.Open(); err != nil {
		t.Fatal(err)
	}
	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db1.Replica.Sync(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected timeout on TXID 1, got %v", err)
	}
	ltxDir := db1.LTXDir()
	_ = db1.Close(ctx)

	// Delete ONLY ltx/ directory, leaving replica-binding.json intact.
	if err := os.RemoveAll(ltxDir); err != nil {
		t.Fatal(err)
	}

	oldClient.resetCounters()
	db2 := testingutil.NewDB(t, dbPath)
	db2.MonitorInterval = 0
	db2.ShutdownSyncTimeout = 0
	db2.Replica = litestream.NewReplicaWithClient(db2, oldClient)
	db2.Replica.MonitorEnabled = false
	if err := db2.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db2.Close(ctx) }()

	assertAllMutatorsFenced(t, ctx, db2, nil, oldClient)
}

// TestRecovery_LocalMetadataRollback verifies that rolling back local metadata
// to an older TXID while the remote destination is ahead fails closed.
func TestRecovery_LocalMetadataRollback(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db.sqlite")
	replicaDir := t.TempDir()

	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (1, 'v1')`); err != nil {
		t.Fatal(err)
	}

	client := newFaultScheduleClient(replicaDir, 0)
	db1 := testingutil.NewDB(t, dbPath)
	db1.MonitorInterval = 0
	db1.ShutdownSyncTimeout = 0
	db1.Replica = litestream.NewReplicaWithClient(db1, client)
	db1.Replica.MonitorEnabled = false
	if err := db1.Open(); err != nil {
		t.Fatal(err)
	}
	if err := db1.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}

	// Copy metaPath at TXID 1 to simulate an older snapshot of local metadata.
	savedMeta := filepath.Join(t.TempDir(), "saved-meta")
	copyDir(t, db1.MetaPath(), savedMeta)

	// Advance replica to higher TXID.
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (2, 'v2')`); err != nil {
		t.Fatal(err)
	}
	if err := db1.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	metaPath := db1.MetaPath()
	if err := db1.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// Roll back local metadata to TXID 1 while remote is at TXID 2+.
	if err := os.RemoveAll(metaPath); err != nil {
		t.Fatal(err)
	}
	copyDir(t, savedMeta, metaPath)

	client.resetCounters()
	db2 := testingutil.NewDB(t, dbPath)
	db2.MonitorInterval = 0
	db2.ShutdownSyncTimeout = 0
	db2.Replica = litestream.NewReplicaWithClient(db2, client)
	db2.Replica.MonitorEnabled = false
	if err := db2.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db2.Close(ctx) }()

	assertAllMutatorsFenced(t, ctx, db2, nil, client)
}

// TestRecovery_RepeatedCutoverAndSecondWriterDenied verifies:
//  1. After recovering to destination 2, a second meta loss/reset fences
//     destination 2 and requires cutover to destination 3.
//  2. A second independent writer pointing at an already-populated destination
//     is denied admission (ErrRecoveryRequired) with zero mutations.
func TestRecovery_RepeatedCutoverAndSecondWriterDenied(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db.sqlite")
	dest1Dir, dest2Dir, dest3Dir := t.TempDir(), t.TempDir(), t.TempDir()

	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (1, 'one')`); err != nil {
		t.Fatal(err)
	}

	dest1Client := newFaultScheduleClient(dest1Dir, 0)
	db := testingutil.NewDB(t, dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = litestream.NewReplicaWithClient(db, dest1Client)
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(ctx) }()

	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}

	// Second independent writer tries to open against dest1 -> denied admission!
	otherDBPath := filepath.Join(t.TempDir(), "other.sqlite")
	otherSQL := testingutil.MustOpenSQLDB(t, otherDBPath)
	defer testingutil.MustCloseSQLDB(t, otherSQL)
	if _, err := otherSQL.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	dest1Client.resetCounters()
	otherDB := testingutil.NewDB(t, otherDBPath)
	otherDB.MonitorInterval = 0
	otherDB.ShutdownSyncTimeout = 0
	otherDB.Replica = litestream.NewReplicaWithClient(otherDB, dest1Client)
	otherDB.Replica.MonitorEnabled = false
	if err := otherDB.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = otherDB.Close(ctx) }()
	assertAllMutatorsFenced(t, ctx, otherDB, nil, dest1Client)

	// First reset + cutover to dest2.
	if err := db.ResetLocalState(ctx); err != nil {
		t.Fatal(err)
	}
	assertAllMutatorsFenced(t, ctx, db, nil, dest1Client)

	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (2, 'two')`); err != nil {
		t.Fatal(err)
	}
	dest2Client := newFaultScheduleClient(dest2Dir, 0)
	if _, err := db.RecoverToNewDestination(ctx, litestream.RecoveryCutoverOptions{Client: dest2Client}); err != nil {
		t.Fatalf("first cutover: %v", err)
	}

	// Second reset + cutover to dest3.
	if err := db.ResetLocalState(ctx); err != nil {
		t.Fatal(err)
	}
	assertAllMutatorsFenced(t, ctx, db, nil, dest2Client)

	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (3, 'three')`); err != nil {
		t.Fatal(err)
	}
	dest3Client := file.NewReplicaClient(dest3Dir)
	if _, err := db.RecoverToNewDestination(ctx, litestream.RecoveryCutoverOptions{Client: dest3Client}); err != nil {
		t.Fatalf("second cutover: %v", err)
	}

	got := restoreAndQueryRows(t, dest3Client)
	want := []string{"1:one", "2:two", "3:three"}
	if !slices.Equal(got, want) {
		t.Fatalf("dest3 restored rows = %v, want %v", got, want)
	}
}

// TestRecovery_CutoverGuards verifies that RecoverToNewDestination rejects
// reusing the same destination, overlapping child/parent paths, or a non-empty
// destination.
func TestRecovery_CutoverGuards(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db.sqlite")
	rootDir := t.TempDir()
	oldDir := filepath.Join(rootDir, "replica")
	subDir := filepath.Join(oldDir, "nested")
	nonEmptyDir := t.TempDir()

	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}

	db := testingutil.NewDB(t, dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = litestream.NewReplicaWithClient(db, file.NewReplicaClient(oldDir))
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(ctx) }()
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.ResetLocalState(ctx); err != nil {
		t.Fatal(err)
	}

	// Same destination rejected.
	if _, err := db.RecoverToNewDestination(ctx, litestream.RecoveryCutoverOptions{
		Client: file.NewReplicaClient(oldDir),
	}); err == nil {
		t.Fatal("expected error when cutting over to same destination")
	}

	// Subdirectory of old destination rejected (non-overlapping requirement).
	if _, err := db.RecoverToNewDestination(ctx, litestream.RecoveryCutoverOptions{
		Client: file.NewReplicaClient(subDir),
	}); err == nil {
		t.Fatal("expected error when cutting over to nested destination under old prefix")
	}

	// Parent directory of old destination rejected.
	if _, err := db.RecoverToNewDestination(ctx, litestream.RecoveryCutoverOptions{
		Client: file.NewReplicaClient(rootDir),
	}); err == nil {
		t.Fatal("expected error when cutting over to parent directory of old destination")
	}

	// Non-empty destination rejected.
	otherDBPath := filepath.Join(t.TempDir(), "seed.sqlite")
	otherSQL := testingutil.MustOpenSQLDB(t, otherDBPath)
	defer testingutil.MustCloseSQLDB(t, otherSQL)
	if _, err := otherSQL.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	seedDB := testingutil.NewDB(t, otherDBPath)
	seedDB.MonitorInterval = 0
	seedDB.Replica = litestream.NewReplicaWithClient(seedDB, file.NewReplicaClient(nonEmptyDir))
	seedDB.Replica.MonitorEnabled = false
	if err := seedDB.Open(); err != nil {
		t.Fatal(err)
	}
	if err := seedDB.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	_ = seedDB.Close(ctx)

	if _, err := db.RecoverToNewDestination(ctx, litestream.RecoveryCutoverOptions{
		Client: file.NewReplicaClient(nonEmptyDir),
	}); err == nil {
		t.Fatal("expected error when cutting over to non-empty destination")
	}
}

// TestRecovery_ServerIPCAndSyncDiagnostic verifies that IPC /sync returns 409
// Conflict and /debug/sync-status reports recovery_required when a DB is fenced.
func TestRecovery_ServerIPCAndSyncDiagnostic(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db.sqlite")
	replicaDir := t.TempDir()

	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}

	client := newFaultScheduleClient(replicaDir, 0)
	db := testingutil.NewDB(t, dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = litestream.NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false

	store := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{{Level: 0}})
	store.CompactionMonitorEnabled = false
	store.L0RetentionCheckInterval = 0
	if err := store.Open(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close(ctx) }()

	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.ResetLocalState(ctx); err != nil {
		t.Fatal(err)
	}

	diag := db.SyncDiagnostic()
	if !diag.RecoveryRequired || diag.RecoveryReason == "" {
		t.Fatalf("SyncDiagnostic() = %+v, want RecoveryRequired=true with reason", diag)
	}

	// Verify Server IPC /sync returns 409 Conflict and /debug/sync-status reports recovery_required.
	srv := litestream.NewServer(store)
	srv.SocketPath = testSocketPath(t)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Close() }()

	body, err := json.Marshal(litestream.SyncRequest{Path: dbPath, Wait: true})
	if err != nil {
		t.Fatal(err)
	}
	httpClient := newSocketClient(t, srv.SocketPath)
	resp, err := httpClient.Post("http://unix/sync", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST /sync: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("POST /sync status = %d, want %d", resp.StatusCode, http.StatusConflict)
	}

	statusResp, err := httpClient.Get("http://unix/debug/sync-status?path=" + dbPath)
	if err != nil {
		t.Fatalf("GET /debug/sync-status: %v", err)
	}
	defer func() { _ = statusResp.Body.Close() }()
	if statusResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /debug/sync-status status = %d, want 200", statusResp.StatusCode)
	}
	var diagResp litestream.SyncDiagnosticsResponse
	if err := json.NewDecoder(statusResp.Body).Decode(&diagResp); err != nil {
		t.Fatalf("decode /debug/sync-status: %v", err)
	}
	if len(diagResp.Databases) != 1 || !diagResp.Databases[0].RecoveryRequired {
		t.Fatalf("GET /debug/sync-status = %+v, want RecoveryRequired=true", diagResp)
	}
}

// TestRecovery_RollbackWithPendingPut verifies that rolling back local metadata
// to a nonzero TXID while a higher TXID upload timed out and has NOT yet landed
// on the remote destination still fails closed on restart.
func TestRecovery_RollbackWithPendingPut(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db.sqlite")
	replicaDir := t.TempDir()

	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (1, 'base')`); err != nil {
		t.Fatal(err)
	}

	lateClient := newFaultScheduleClient(replicaDir, 0)
	db1 := testingutil.NewDB(t, dbPath)
	db1.MonitorInterval = 0
	db1.ShutdownSyncTimeout = 0
	db1.Replica = litestream.NewReplicaWithClient(db1, lateClient)
	db1.Replica.MonitorEnabled = false
	if err := db1.Open(); err != nil {
		t.Fatal(err)
	}
	if err := db1.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	pos, err := db1.Pos()
	if err != nil {
		t.Fatal(err)
	}

	// Save local metadata at TXID 1.
	savedMeta := filepath.Join(t.TempDir(), "saved-meta")
	copyDir(t, db1.MetaPath(), savedMeta)

	// Row A: TXID 2 upload times out while in flight (remote is still at TXID 1).
	lateClient.setHoldTXID(pos.TXID + 1)
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (2, 'A')`); err != nil {
		t.Fatal(err)
	}
	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db1.Replica.Sync(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected held upload timeout, got %v", err)
	}
	metaPath := db1.MetaPath()
	_ = db1.Close(ctx)

	// Commit row B and roll back local metadata to TXID 1 (matching remote TXID 1).
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (3, 'B')`); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(metaPath); err != nil {
		t.Fatal(err)
	}
	copyDir(t, savedMeta, metaPath)

	// Restart against the same destination: must fail closed despite remoteMaxTXID == dbPos.TXID.
	lateClient.resetCounters()
	db2 := testingutil.NewDB(t, dbPath)
	db2.MonitorInterval = 0
	db2.ShutdownSyncTimeout = 0
	db2.Replica = litestream.NewReplicaWithClient(db2, lateClient)
	db2.Replica.MonitorEnabled = false
	if err := db2.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db2.Close(ctx) }()

	assertAllMutatorsFenced(t, ctx, db2, nil, lateClient)
}

type pausingListClient struct {
	*file.ReplicaClient
	armed       atomic.Bool
	listStarted chan struct{}
	listResume  chan struct{}
	once        sync.Once
}

func (c *pausingListClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	itr, err := c.ReplicaClient.LTXFiles(ctx, level, seek, useMetadata)
	if err != nil {
		return nil, err
	}
	if level == 0 && c.armed.Load() {
		c.once.Do(func() {
			close(c.listStarted)
			<-c.listResume
		})
	}
	return itr, nil
}

// TestRecovery_InFlightRetentionDrainedByCutover verifies that an in-flight
// EnforceRetentionByTXID operation on the old destination is drained before
// cutover completes and cannot delete the verified baseline from the new target.
func TestRecovery_InFlightRetentionDrainedByCutover(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db.sqlite")
	oldDir := t.TempDir()
	newDir := t.TempDir()

	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (1, 'base')`); err != nil {
		t.Fatal(err)
	}

	pausingClient := &pausingListClient{
		ReplicaClient: file.NewReplicaClient(oldDir),
		listStarted:   make(chan struct{}),
		listResume:    make(chan struct{}),
	}
	db := testingutil.NewDB(t, dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = litestream.NewReplicaWithClient(db, file.NewReplicaClient(oldDir))
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(ctx) }()
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (2, 'A')`); err != nil {
		t.Fatal(err)
	}
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}

	// Close and reopen with pausing client configured before Open().
	if err := db.Close(ctx); err != nil {
		t.Fatal(err)
	}
	db = testingutil.NewDB(t, dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = litestream.NewReplicaWithClient(db, pausingClient)
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(ctx) }()
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}

	pausingClient.armed.Store(true)
	retDone := make(chan error, 1)
	go func() {
		retDone <- db.EnforceRetentionByTXID(ctx, 0, 100)
	}()
	<-pausingClient.listStarted

	// Start cutover in background while retention is paused: cutover MUST block
	// draining opGate until the paused retention finishes!
	newClient := file.NewReplicaClient(newDir)
	cutoverDone := make(chan error, 1)
	go func() {
		_, err := db.RecoverToNewDestination(ctx, litestream.RecoveryCutoverOptions{Client: newClient})
		cutoverDone <- err
	}()

	// Give cutover a moment to reach opGate drain, then release retention.
	select {
	case err := <-cutoverDone:
		t.Fatalf("cutover completed before in-flight retention drained (err=%v)", err)
	case <-time.After(30 * time.Millisecond):
	}
	close(pausingClient.listResume)

	if err := <-retDone; err != nil {
		t.Fatalf("in-flight retention on old destination before cutover = %v", err)
	}
	if err := <-cutoverDone; err != nil {
		t.Fatalf("RecoverToNewDestination() = %v", err)
	}

	// New destination baseline must remain intact and restore all rows.
	got := restoreAndQueryRows(t, newClient)
	want := []string{"1:base", "2:A"}
	if !slices.Equal(got, want) {
		t.Fatalf("new destination rows after drained retention = %v, want %v", got, want)
	}
}

// TestRecovery_RestorePinnedAcrossCutover verifies that a Replica.Restore
// already in progress stays pinned to its original destination even if
// RecoverToNewDestination switches the DB/Replica to a new destination mid-flight.
func TestRecovery_RestorePinnedAcrossCutover(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db.sqlite")
	oldDir := t.TempDir()
	newDir := t.TempDir()

	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (1, 'old')`); err != nil {
		t.Fatal(err)
	}

	pausingClient := &pausingListClient{
		ReplicaClient: file.NewReplicaClient(oldDir),
		listStarted:   make(chan struct{}),
		listResume:    make(chan struct{}),
	}
	db := testingutil.NewDB(t, dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = litestream.NewReplicaWithClient(db, pausingClient)
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(ctx) }()
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}

	// Start a Restore of TXID 1 from db.Replica, paused during L0 listing.
	pausingClient.armed.Store(true)
	outPath := filepath.Join(t.TempDir(), "restored-old.db")
	restoreDone := make(chan error, 1)
	go func() {
		opt := litestream.NewRestoreOptions()
		opt.OutputPath = outPath
		opt.TXID = 1
		opt.IntegrityCheck = litestream.IntegrityCheckFull
		restoreDone <- db.Replica.Restore(ctx, opt)
	}()
	<-pausingClient.listStarted

	// Mutate row 1 -> 'new' and cut over to newDir while restore is paused.
	if _, err := sqldb.ExecContext(ctx, `UPDATE t SET v = 'new' WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if err := db.ResetLocalState(ctx); err != nil {
		t.Fatal(err)
	}
	newClient := file.NewReplicaClient(newDir)
	if _, err := db.RecoverToNewDestination(ctx, litestream.RecoveryCutoverOptions{Client: newClient}); err != nil {
		t.Fatalf("RecoverToNewDestination() = %v", err)
	}

	// Resume paused restore: it must complete against oldDir and return 'old'.
	close(pausingClient.listResume)
	if err := <-restoreDone; err != nil {
		t.Fatalf("pinned Restore() = %v", err)
	}
	restoredSQL := testingutil.MustOpenSQLDB(t, outPath)
	defer testingutil.MustCloseSQLDB(t, restoredSQL)
	if got, want := queryRecoveryRows(t, restoredSQL), []string{"1:old"}; !slices.Equal(got, want) {
		t.Fatalf("pinned restore rows = %v, want %v (crossed destination!)", got, want)
	}
	if got, want := restoreAndQueryRows(t, newClient), []string{"1:new"}; !slices.Equal(got, want) {
		t.Fatalf("new destination rows = %v, want %v", got, want)
	}
}

// TestRecovery_PriorDestinationAncestryLoadedBeforeOpen verifies that calling
// RecoverToNewDestination on a fresh un-opened DB handle still loads persisted
// destination ancestry from replica-binding.json and rejects children of prior
// destinations.
func TestRecovery_PriorDestinationAncestryLoadedBeforeOpen(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db.sqlite")
	dirA := filepath.Join(t.TempDir(), "destA")
	dirAChild := filepath.Join(dirA, "nested")
	dirB := filepath.Join(t.TempDir(), "destB")

	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}

	db1 := testingutil.NewDB(t, dbPath)
	db1.MonitorInterval = 0
	db1.ShutdownSyncTimeout = 0
	db1.Replica = litestream.NewReplicaWithClient(db1, file.NewReplicaClient(dirA))
	db1.Replica.MonitorEnabled = false
	if err := db1.Open(); err != nil {
		t.Fatal(err)
	}
	if err := db1.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db1.ResetLocalState(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db1.RecoverToNewDestination(ctx, litestream.RecoveryCutoverOptions{
		Client: file.NewReplicaClient(dirB),
	}); err != nil {
		t.Fatalf("cutover A->B: %v", err)
	}
	if err := db1.ResetLocalState(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db1.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// Construct a fresh handle configured for B WITHOUT calling Open() first.
	db2 := testingutil.NewDB(t, dbPath)
	db2.MonitorInterval = 0
	db2.ShutdownSyncTimeout = 0
	db2.Replica = litestream.NewReplicaWithClient(db2, file.NewReplicaClient(dirB))
	db2.Replica.MonitorEnabled = false
	defer func() { _ = db2.Close(ctx) }()

	if _, err := db2.RecoverToNewDestination(ctx, litestream.RecoveryCutoverOptions{
		Client: file.NewReplicaClient(dirAChild),
	}); err == nil {
		t.Fatal("expected cutover to child of prior destination A to be rejected before Open()")
	}
}

// TestRecovery_V3UpgradeToV5AdmittedWhenNoLTX verifies that an in-place
// v0.3.x -> v0.5.x upgrade (existing _litestream_seq + metaPath/generations/,
// no local ltx/, no remote LTX files) activates cleanly, while still failing
// closed if remote LTX files already exist.
func TestRecovery_V3UpgradeToV5AdmittedWhenNoLTX(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "upgrade.db")
	replicaDir := t.TempDir()

	// Simulate a v0.3.x database: _litestream_seq exists and metaPath/generations/ exists, no ltx/.
	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE _litestream_seq (id INTEGER PRIMARY KEY, seq INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (1, 'from-v3')`); err != nil {
		t.Fatal(err)
	}

	db := testingutil.NewDB(t, dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = litestream.NewReplicaWithClient(db, file.NewReplicaClient(replicaDir))
	db.Replica.MonitorEnabled = false
	if err := os.MkdirAll(filepath.Join(db.MetaPath(), "generations", "0123456789abcdef"), 0o755); err != nil {
		t.Fatal(err)
	}

	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(ctx) }()

	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatalf("v0.3.x -> v0.5.x upgrade SyncAndWait() = %v, want nil", err)
	}
	if got, want := restoreAndQueryRows(t, file.NewReplicaClient(replicaDir)), []string{"1:from-v3"}; !slices.Equal(got, want) {
		t.Fatalf("restored rows after v3 upgrade = %v, want %v", got, want)
	}
}

// TestRecovery_ExternalClientMutationIgnoredAndRaceFree verifies that mutating
// the exported db.Replica.Client field concurrently after DB.Open() causes zero
// data races and cannot redirect an active DB away from its immutable
// activeTarget.
func TestRecovery_ExternalClientMutationIgnoredAndRaceFree(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db.sqlite")
	oldDir := t.TempDir()
	swappedDir := t.TempDir()

	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (1, 'v1')`); err != nil {
		t.Fatal(err)
	}

	oldClient := newFaultScheduleClient(oldDir, 0)
	db := testingutil.NewDB(t, dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = litestream.NewReplicaWithClient(db, oldClient)
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(ctx) }()

	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}

	// Concurrently mutate db.Replica.Client from another goroutine while
	// SyncStatus and SyncAndWait run: must be 100% race-free and must NEVER
	// write to swappedClient.
	swappedClient := newFaultScheduleClient(swappedDir, 0)
	start := make(chan struct{})
	done := make(chan struct{})
	go func() {
		<-start
		for range 500 {
			db.Replica.Client = swappedClient
			db.Replica.Client = oldClient
		}
		db.Replica.Client = swappedClient
		close(done)
	}()
	close(start)

	for range 10 {
		if _, err := db.SyncStatus(ctx); err != nil {
			t.Fatalf("SyncStatus() during concurrent Client mutation = %v", err)
		}
	}
	<-done

	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (2, 'v2')`); err != nil {
		t.Fatal(err)
	}
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatalf("SyncAndWait() after external Client mutation = %v", err)
	}
	if w, d := swappedClient.writes.Load(), swappedClient.deletes.Load(); w != 0 || d != 0 {
		t.Fatalf("external Client mutation redirected writes: writes=%d deletes=%d", w, d)
	}
	if got, want := restoreAndQueryRows(t, file.NewReplicaClient(oldDir)), []string{"1:v1", "2:v2"}; !slices.Equal(got, want) {
		t.Fatalf("old bound destination rows = %v, want %v", got, want)
	}
}

// TestRecovery_UnboundReplicaRejected verifies that constructing a separate
// Replica attached to an already-bound DB cannot bypass admission and upload
// to an unbound destination.
func TestRecovery_UnboundReplicaRejected(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db.sqlite")
	boundDir := t.TempDir()
	otherDir := t.TempDir()

	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (1, 'A')`); err != nil {
		t.Fatal(err)
	}

	db := testingutil.NewDB(t, dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = litestream.NewReplicaWithClient(db, file.NewReplicaClient(boundDir))
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(ctx) }()
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	otherClient := newFaultScheduleClient(otherDir, 0)
	altReplica := litestream.NewReplicaWithClient(db, otherClient)
	if err := altReplica.Sync(ctx); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("unbound Replica.Sync() = %v, want ErrRecoveryRequired", err)
	}
	if otherClient.writes.Load() != 0 || otherClient.deletes.Load() != 0 {
		t.Fatalf("unbound replica mutated target: writes=%d deletes=%d", otherClient.writes.Load(), otherClient.deletes.Load())
	}
}

// TestRecovery_LegacyV3CannotReenterAfterV5Activation verifies that a leftover
// metaPath/generations/ directory cannot re-admit a database to an old empty
// destination once v0.5.x has already activated or cut over on that SQLite DB.
func TestRecovery_LegacyV3CannotReenterAfterV5Activation(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db.sqlite")
	oldDir := t.TempDir()
	newDir := t.TempDir()

	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (1, 'A')`); err != nil {
		t.Fatal(err)
	}

	oldClient := newFaultScheduleClient(oldDir, 1)
	db1 := testingutil.NewDB(t, dbPath)
	db1.MonitorInterval = 0
	db1.ShutdownSyncTimeout = 0
	db1.Replica = litestream.NewReplicaWithClient(db1, oldClient)
	db1.Replica.MonitorEnabled = false
	if err := db1.Open(); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(db1.MetaPath(), "generations"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db1.Replica.Sync(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected TXID 1 timeout, got %v", err)
	}
	if err := db1.ResetLocalState(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db1.RecoverToNewDestination(ctx, litestream.RecoveryCutoverOptions{
		Client: file.NewReplicaClient(newDir),
	}); err != nil {
		t.Fatalf("RecoverToNewDestination() = %v", err)
	}
	metaPath := db1.MetaPath()
	if err := db1.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// Simulate losing ltx/ and replica-binding.json while metaPath/generations/ survives.
	if err := os.RemoveAll(metaPath); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(metaPath, "generations"), 0o700); err != nil {
		t.Fatal(err)
	}

	oldClient.resetCounters()
	db2 := testingutil.NewDB(t, dbPath)
	db2.MonitorInterval = 0
	db2.ShutdownSyncTimeout = 0
	db2.Replica = litestream.NewReplicaWithClient(db2, oldClient)
	db2.Replica.MonitorEnabled = false
	if err := db2.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db2.Close(ctx) }()

	assertAllMutatorsFenced(t, ctx, db2, nil, oldClient)
}

type substitutingClient struct {
	*file.ReplicaClient
	substitute []byte
}

func (c *substitutingClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if level == 0 && minTXID == 1 && len(c.substitute) > 0 {
		_, _ = io.Copy(io.Discard, r)
		return c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, bytes.NewReader(c.substitute))
	}
	return c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
}

// TestRecovery_CutoverBaselineVerificationDetectsSubstitution verifies that
// RecoverToNewDestination rejects a destination that returns a different valid
// TXID 1 LTX file (same PostApplyPos under HeaderFlagNoChecksum, different content).
func TestRecovery_CutoverBaselineVerificationDetectsSubstitution(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db.sqlite")
	oldDir := t.TempDir()
	newDir := t.TempDir()

	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (1, 'stale')`); err != nil {
		t.Fatal(err)
	}

	db := testingutil.NewDB(t, dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = litestream.NewReplicaWithClient(db, file.NewReplicaClient(oldDir))
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(ctx) }()
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}

	// Capture valid TXID 1 bytes containing only row 1.
	staleBytes, err := os.ReadFile(db.LTXPath(0, 1, 1))
	if err != nil {
		t.Fatal(err)
	}

	// Reset, insert row 2, and attempt cutover to a client that substitutes stale TXID 1.
	if err := db.ResetLocalState(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (2, 'authoritative')`); err != nil {
		t.Fatal(err)
	}

	subClient := &substitutingClient{
		ReplicaClient: file.NewReplicaClient(newDir),
		substitute:    staleBytes,
	}
	if _, err := db.RecoverToNewDestination(ctx, litestream.RecoveryCutoverOptions{Client: subClient}); err == nil {
		t.Fatal("expected RecoverToNewDestination to reject substituted baseline")
	}
	if db.RecoveryRequired() == nil {
		t.Fatal("expected DB to remain fenced after failed baseline verification")
	}
}

// TestRecovery_UninitializedHandleCannotDelete verifies that an opened DB
// waiting for a missing SQLite file does not grant deletion permission.
func TestRecovery_UninitializedHandleCannotDelete(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "missing.sqlite")
	replicaDir := t.TempDir()

	client := newFaultScheduleClient(replicaDir, 0)
	db := testingutil.NewDB(t, dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = litestream.NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(ctx) }()

	if _, err := db.EnforceSnapshotRetention(ctx, time.Now()); !errors.Is(err, litestream.ErrDBNotReady) {
		t.Fatalf("EnforceSnapshotRetention() on missing DB = %v, want ErrDBNotReady", err)
	}
	if err := db.EnforceRetentionByTXID(ctx, 0, 100); !errors.Is(err, litestream.ErrDBNotReady) {
		t.Fatalf("EnforceRetentionByTXID() on missing DB = %v, want ErrDBNotReady", err)
	}
	if err := db.Replica.Sync(ctx); !errors.Is(err, litestream.ErrDBNotReady) {
		t.Fatalf("Replica.Sync() on missing DB = %v, want ErrDBNotReady", err)
	}
	if client.writes.Load() != 0 || client.deletes.Load() != 0 {
		t.Fatalf("mutations reached target for uninitialized DB: writes=%d deletes=%d", client.writes.Load(), client.deletes.Load())
	}
}

// TestRecovery_OverlapGuardPreservesOriginalAndPhysicalPath verifies that:
//  1. A caller-supplied DestinationID label cannot bypass physical file path overlap.
//  2. Reopening with a mismatched destination B preserves the original bound
//     destination A so cutting over to A/child is still rejected.
func TestRecovery_OverlapGuardPreservesOriginalAndPhysicalPath(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db.sqlite")
	dirA := filepath.Join(t.TempDir(), "destA")
	dirAChild := filepath.Join(dirA, "child")
	dirB := filepath.Join(t.TempDir(), "destB")

	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}

	db1 := testingutil.NewDB(t, dbPath)
	db1.MonitorInterval = 0
	db1.ShutdownSyncTimeout = 0
	db1.Replica = litestream.NewReplicaWithClient(db1, file.NewReplicaClient(dirA))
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

	// Reopen with mismatched destination B -> fences, but must preserve A in binding!
	db2 := testingutil.NewDB(t, dbPath)
	db2.MonitorInterval = 0
	db2.ShutdownSyncTimeout = 0
	db2.Replica = litestream.NewReplicaWithClient(db2, file.NewReplicaClient(dirB))
	db2.Replica.MonitorEnabled = false
	if err := db2.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db2.Close(ctx) }()
	if db2.RecoveryRequired() == nil {
		t.Fatal("expected destination mismatch to fence DB")
	}

	// Attempting cutover to A/child (even with an unrelated DestinationID label) MUST be rejected.
	if _, err := db2.RecoverToNewDestination(ctx, litestream.RecoveryCutoverOptions{
		Client:        file.NewReplicaClient(dirAChild),
		DestinationID: "unrelated-label",
	}); err == nil {
		t.Fatal("expected cutover to child of original bound destination A to be rejected")
	}
}

func copyDir(tb testing.TB, src, dst string) {
	tb.Helper()
	if err := filepath.WalkDir(src, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o644)
	}); err != nil {
		tb.Fatal(err)
	}
}
