package litestream_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io"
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

// faultScheduleClient wraps a file.ReplicaClient and can intercept/hold a
// specific L0 TXID upload to simulate a timed-out PUT that lands late.
type faultScheduleClient struct {
	*file.ReplicaClient

	mu            sync.Mutex
	holdTXID      ltx.TXID
	heldBytes     []byte
	heldMinTXID   ltx.TXID
	heldMaxTXID   ltx.TXID
	heldTriggered bool
	writeCount    atomic.Int32
	deleteCount   atomic.Int32
}

func newFaultScheduleClient(dir string, holdTXID ltx.TXID) *faultScheduleClient {
	return &faultScheduleClient{
		ReplicaClient: file.NewReplicaClient(dir),
		holdTXID:      holdTXID,
	}
}

func (c *faultScheduleClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	c.writeCount.Add(1)

	c.mu.Lock()
	shouldHold := level == 0 && c.holdTXID != 0 && maxTXID == c.holdTXID
	firstHold := shouldHold && !c.heldTriggered
	if firstHold {
		c.heldTriggered = true
	}
	c.mu.Unlock()

	if shouldHold {
		data, err := io.ReadAll(r)
		if err != nil {
			return nil, err
		}
		if firstHold {
			c.mu.Lock()
			c.heldBytes = data
			c.heldMinTXID = minTXID
			c.heldMaxTXID = maxTXID
			c.mu.Unlock()
		}
		return nil, context.DeadlineExceeded
	}

	return c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
}

func (c *faultScheduleClient) DeleteLTXFiles(ctx context.Context, a []*ltx.FileInfo) error {
	if len(a) > 0 {
		c.deleteCount.Add(1)
	}
	return c.ReplicaClient.DeleteLTXFiles(ctx, a)
}

func (c *faultScheduleClient) landHeld(ctx context.Context) error {
	c.mu.Lock()
	data := c.heldBytes
	minTXID := c.heldMinTXID
	maxTXID := c.heldMaxTXID
	c.mu.Unlock()
	if len(data) == 0 {
		return errors.New("no held upload to land")
	}
	_, err := c.ReplicaClient.WriteLTXFile(ctx, 0, minTXID, maxTXID, bytes.NewReader(data))
	return err
}

func openBindingTestDB(t *testing.T, dbPath string, client litestream.ReplicaClient) *litestream.DB {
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

func restoreRowsFromClient(t *testing.T, client litestream.ReplicaClient) []string {
	t.Helper()
	outPath := filepath.Join(t.TempDir(), "restored.db")
	r := litestream.NewReplicaWithClient(nil, client)
	if err := r.Restore(t.Context(), litestream.RestoreOptions{OutputPath: outPath}); err != nil {
		t.Fatalf("restore failed: %v", err)
	}
	sqldb, err := sql.Open("sqlite", outPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sqldb.Close() }()

	var check string
	if err := sqldb.QueryRowContext(t.Context(), `PRAGMA integrity_check`).Scan(&check); err != nil {
		t.Fatal(err)
	}
	if check != "ok" {
		t.Fatalf("integrity_check=%q, want ok", check)
	}

	rows, err := sqldb.QueryContext(t.Context(), `SELECT v FROM t ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()

	var got []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		got = append(got, v)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return got
}

// TestBinding_DelayedTXID1PUT_MetaLossFailsClosedAndRecoversToNewDestination
// verifies that when TXID 1 times out on an apparently empty destination and
// local metadata is lost, restarting against the old destination fails closed
// with zero remote mutations, and offline RecoverToNewDestination publishes a
// verified baseline to a disjoint destination unaffected by the late PUT.
func TestBinding_DelayedTXID1PUT_MetaLossFailsClosedAndRecoversToNewDestination(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db")
	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'A');`); err != nil {
		t.Fatal(err)
	}

	oldDir := t.TempDir()
	oldClient := newFaultScheduleClient(oldDir, 1)
	db := openBindingTestDB(t, dbPath, oldClient)

	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Replica.Sync(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded on held TXID 1 PUT, got %v", err)
	}

	// Commit another row and simulate total local metadata loss.
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (2, 'B');`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(ctx); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if err := os.RemoveAll(db.MetaPath()); err != nil {
		t.Fatal(err)
	}

	// Restart against the same old destination (which still appears empty!).
	oldClient.writeCount.Store(0)
	oldClient.deleteCount.Store(0)
	db2 := openBindingTestDB(t, dbPath, oldClient)

	// Every mutating entry point and SyncStatus must fail closed.
	if err := db2.Sync(ctx); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("DB.Sync()=%v, want ErrRecoveryRequired", err)
	}
	if err := db2.Replica.Sync(ctx); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("Replica.Sync()=%v, want ErrRecoveryRequired", err)
	}
	if _, err := db2.SyncStatus(ctx); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("SyncStatus()=%v, want ErrRecoveryRequired", err)
	}
	if _, err := db2.Snapshot(ctx); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("Snapshot()=%v, want ErrRecoveryRequired", err)
	}
	if _, err := db2.Compact(ctx, 1); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("Compact()=%v, want ErrRecoveryRequired", err)
	}
	if err := db2.EnforceL0RetentionByTime(ctx); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("EnforceL0RetentionByTime()=%v, want ErrRecoveryRequired", err)
	}
	if _, err := db2.EnforceSnapshotRetention(ctx, time.Now()); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("EnforceSnapshotRetention()=%v, want ErrRecoveryRequired", err)
	}
	if err := db2.EnforceRetentionByTXID(ctx, 1, 10); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("EnforceRetentionByTXID()=%v, want ErrRecoveryRequired", err)
	}

	// Close must succeed cleanly without touching the old destination.
	if err := db2.Close(ctx); err != nil {
		t.Fatalf("Close() on fenced DB failed: %v", err)
	}
	if got := oldClient.writeCount.Load(); got != 0 {
		t.Fatalf("expected 0 writes to fenced old destination, got %d", got)
	}
	if got := oldClient.deleteCount.Load(); got != 0 {
		t.Fatalf("expected 0 deletes on fenced old destination, got %d", got)
	}

	// Recover offline to a brand-new exclusive destination B.
	newDir := t.TempDir()
	newClient := file.NewReplicaClient(newDir)
	info, err := litestream.RecoverToNewDestination(ctx, dbPath, litestream.RecoveryOptions{
		Client: newClient,
	})
	if err != nil {
		t.Fatalf("RecoverToNewDestination failed: %v", err)
	}
	if info == nil || info.MaxTXID == 0 {
		t.Fatalf("unexpected baseline info: %+v", info)
	}

	// Release the delayed old TXID 1 PUT against the old destination.
	if err := oldClient.landHeld(ctx); err != nil {
		t.Fatalf("landHeld failed: %v", err)
	}

	// Destination B must restore with both committed rows intact.
	if got, want := restoreRowsFromClient(t, newClient), []string{"A", "B"}; !slices.Equal(got, want) {
		t.Fatalf("new destination rows=%v, want %v", got, want)
	}
	// Destination A contains only the late TXID 1 upload ('A'), untouched by B.
	if got, want := restoreRowsFromClient(t, file.NewReplicaClient(oldDir)), []string{"A"}; !slices.Equal(got, want) {
		t.Fatalf("old destination rows=%v, want %v", got, want)
	}

	// Opening a fresh DB on destination B replicates subsequent writes normally.
	db3 := openBindingTestDB(t, dbPath, newClient)
	defer db3.Close(ctx)
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (3, 'C');`); err != nil {
		t.Fatal(err)
	}
	if err := db3.SyncAndWait(ctx); err != nil {
		t.Fatalf("SyncAndWait on new destination failed: %v", err)
	}
	st, err := db3.SyncStatus(ctx)
	if err != nil || !st.InSync {
		t.Fatalf("SyncStatus=(%+v, %v), want InSync=true", st, err)
	}
	if got, want := restoreRowsFromClient(t, newClient), []string{"A", "B", "C"}; !slices.Equal(got, want) {
		t.Fatalf("post-recovery rows=%v, want %v", got, want)
	}
}

// TestBinding_DelayedLaterPUT_NewestL0OnlyLossFailsClosed verifies Astra's
// edge case: even when replica-binding.json and _litestream_seq both survive,
// losing only the newest unacknowledged local L0 file must fail closed rather
// than regenerating that TXID with different bytes.
func TestBinding_DelayedLaterPUT_NewestL0OnlyLossFailsClosed(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db")
	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'A');`); err != nil {
		t.Fatal(err)
	}

	oldDir := t.TempDir()
	oldClient := newFaultScheduleClient(oldDir, 2)
	db := openBindingTestDB(t, dbPath, oldClient)

	// Sync TXID 1 cleanly.
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}

	// Commit row B (TXID 2) and simulate timed-out PUT of TXID 2.
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (2, 'B');`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Replica.Sync(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded on TXID 2, got %v", err)
	}
	l0TipPath := db.LTXPath(0, 2, 2)
	if err := db.Close(ctx); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}

	// Delete ONLY the unacknowledged tip L0 file (2), leaving binding and SQLite intact.
	if err := os.Remove(l0TipPath); err != nil {
		t.Fatal(err)
	}

	// Restart must fail closed instead of regenerating TXID 2.
	oldClient.writeCount.Store(0)
	db2 := openBindingTestDB(t, dbPath, oldClient)
	defer db2.Close(ctx)

	if err := db2.Sync(ctx); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("DB.Sync()=%v, want ErrRecoveryRequired when unacknowledged tip L0 is missing", err)
	}
	if err := db2.Replica.Sync(ctx); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("Replica.Sync()=%v, want ErrRecoveryRequired", err)
	}
	if got := oldClient.writeCount.Load(); got != 0 {
		t.Fatalf("expected 0 writes to old destination, got %d", got)
	}
}

// TestBinding_DelayedPUT_IntactTipRetriesIdenticalBytes verifies that when a
// PUT times out and the process restarts with the local tip L0 file intact,
// admission succeeds and retries the exact same bytes cleanly.
func TestBinding_DelayedPUT_IntactTipRetriesIdenticalBytes(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db")
	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'A');`); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	client := newFaultScheduleClient(dir, 2)
	db := openBindingTestDB(t, dbPath, client)

	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (2, 'B');`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Replica.Sync(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded on TXID 2, got %v", err)
	}
	if err := db.Close(ctx); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}

	// Restart with all local files intact: retry must succeed cleanly.
	db2 := openBindingTestDB(t, dbPath, file.NewReplicaClient(dir))
	defer db2.Close(ctx)
	if err := db2.SyncAndWait(ctx); err != nil {
		t.Fatalf("SyncAndWait after intact restart failed: %v", err)
	}
	if got, want := restoreRowsFromClient(t, file.NewReplicaClient(dir)), []string{"A", "B"}; !slices.Equal(got, want) {
		t.Fatalf("rows=%v, want %v", got, want)
	}
}

func TestBinding_ForeignReplicaRejected_UnboundRestoreAllowed(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db")
	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'A');`); err != nil {
		t.Fatal(err)
	}

	destA := file.NewReplicaClient(t.TempDir())
	db := openBindingTestDB(t, dbPath, destA)
	defer db.Close(ctx)
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}

	// Foreign replica attached to db must be rejected before writing.
	destB := newFaultScheduleClient(t.TempDir(), 0)
	foreign := litestream.NewReplicaWithClient(db, destB)
	if err := foreign.Sync(ctx); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("foreign.Sync()=%v, want ErrRecoveryRequired", err)
	}
	if got := destB.writeCount.Load(); got != 0 {
		t.Fatalf("expected 0 writes to foreign destination, got %d", got)
	}

	// Unbound replica (nil DB) must still be able to restore cleanly.
	if got, want := restoreRowsFromClient(t, destA), []string{"A"}; !slices.Equal(got, want) {
		t.Fatalf("unbound restore rows=%v, want %v", got, want)
	}
}

func TestBinding_V3UpgradeToV5AdmittedOnce_ReentryBlockedAfterMetaLoss(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db")
	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	// Simulate v0.3.x DB state: _litestream_seq(id=1) + metaPath/generations/, no ltx/.
	if _, err := sqldb.ExecContext(ctx, `
		CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);
		INSERT INTO t VALUES (1, 'v3-row');
		CREATE TABLE _litestream_seq (id INTEGER PRIMARY KEY, seq INTEGER);
		INSERT INTO _litestream_seq (id, seq) VALUES (1, 42);
	`); err != nil {
		t.Fatal(err)
	}

	destDir := t.TempDir()
	client := file.NewReplicaClient(destDir)
	db := testingutil.NewDB(t, dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = litestream.NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false
	if err := os.MkdirAll(filepath.Join(db.MetaPath(), "generations", "0123456789abcdef"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}

	// First v0.5.x sync on virgin LTX namespace must succeed.
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatalf("v0.3->v0.5 upgrade sync failed: %v", err)
	}
	if err := db.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// Wipe ltx/ and replica-binding.json while leaving generations/ intact.
	if err := os.RemoveAll(filepath.Join(db.MetaPath(), "ltx")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(db.MetaPath(), "replica-binding.json")); err != nil {
		t.Fatal(err)
	}

	// Re-opening against even an empty remote MUST NOT re-enter the v0.3 upgrade path.
	db2 := openBindingTestDB(t, dbPath, file.NewReplicaClient(t.TempDir()))
	defer db2.Close(ctx)
	if err := db2.Sync(ctx); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("re-entry after v0.5 activation returned %v, want ErrRecoveryRequired", err)
	}
}

func TestBinding_RecoverToNewDestination_Guards(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db")
	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'A');`); err != nil {
		t.Fatal(err)
	}

	oldDir := t.TempDir()
	db := openBindingTestDB(t, dbPath, file.NewReplicaClient(oldDir))
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// Nil client rejected.
	if _, err := litestream.RecoverToNewDestination(ctx, dbPath, litestream.RecoveryOptions{}); err == nil {
		t.Fatal("expected error for nil client")
	}
	// Same destination rejected.
	if _, err := litestream.RecoverToNewDestination(ctx, dbPath, litestream.RecoveryOptions{
		Client: file.NewReplicaClient(oldDir),
	}); err == nil {
		t.Fatal("expected error for same destination")
	}
	// Child path of old destination rejected.
	if _, err := litestream.RecoverToNewDestination(ctx, dbPath, litestream.RecoveryOptions{
		Client: file.NewReplicaClient(filepath.Join(oldDir, "nested")),
	}); err == nil {
		t.Fatal("expected error for overlapping child destination")
	}
	// Non-empty fresh destination rejected.
	nonEmptyDir := t.TempDir()
	nonEmptyClient := file.NewReplicaClient(nonEmptyDir)
	otherDBPath := filepath.Join(t.TempDir(), "other.db")
	otherSQL := testingutil.MustOpenSQLDB(t, otherDBPath)
	defer testingutil.MustCloseSQLDB(t, otherSQL)
	if _, err := otherSQL.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'other');`); err != nil {
		t.Fatal(err)
	}
	otherDB := openBindingTestDB(t, otherDBPath, nonEmptyClient)
	if err := otherDB.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	if err := otherDB.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := litestream.RecoverToNewDestination(ctx, dbPath, litestream.RecoveryOptions{
		Client: nonEmptyClient,
	}); err == nil {
		t.Fatal("expected error for non-empty recovery destination")
	}
}

func TestBinding_DestinationAndHistoryMismatchFailClosed(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db")
	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'A');`); err != nil {
		t.Fatal(err)
	}

	destA := file.NewReplicaClient(t.TempDir())
	db := openBindingTestDB(t, dbPath, destA)
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// Pointing the existing binding at a different destination without recovery fails closed.
	destB := file.NewReplicaClient(t.TempDir())
	dbMismatch := openBindingTestDB(t, dbPath, destB)
	if err := dbMismatch.Sync(ctx); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("destination mismatch Sync()=%v, want ErrRecoveryRequired", err)
	}
	_ = dbMismatch.Close(ctx)
}

func TestBinding_ReplacementReplicaAfterOpenRejected(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db")
	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'A');`); err != nil {
		t.Fatal(err)
	}

	destA := file.NewReplicaClient(t.TempDir())
	db := openBindingTestDB(t, dbPath, destA)
	defer db.Close(ctx)
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}

	// Replacing db.Replica after Open() must NOT allow the replacement replica
	// to publish under db's original binding.
	destB := newFaultScheduleClient(t.TempDir(), 0)
	replacement := litestream.NewReplicaWithClient(db, destB)
	db.Replica = replacement
	if err := replacement.Sync(ctx); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("replacement.Sync()=%v, want ErrRecoveryRequired", err)
	}
	if got := destB.writeCount.Load(); got != 0 {
		t.Fatalf("expected 0 writes to replacement destination, got %d", got)
	}
}

func TestBinding_AcknowledgedTipL0TamperedFailsClosed(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db")
	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'A');`); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	db := openBindingTestDB(t, dbPath, file.NewReplicaClient(dir))
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	tipPath := db.LTXPath(0, 1, 1)
	if err := db.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// Tamper with the acknowledged tip L0 file on disk.
	if err := os.WriteFile(tipPath, []byte("tampered-l0-content"), 0o600); err != nil {
		t.Fatal(err)
	}

	db2 := openBindingTestDB(t, dbPath, file.NewReplicaClient(dir))
	defer db2.Close(ctx)
	if err := db2.Sync(ctx); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("Sync() after acknowledged tip tampering=%v, want ErrRecoveryRequired", err)
	}
}

type corruptReadbackClient struct {
	*file.ReplicaClient
}

func (c *corruptReadbackClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader([]byte("corrupt-readback"))), nil
}

func TestBinding_RecoverToNewDestination_FailedVerificationLeavesBootstrapPending(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db")
	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'A');`); err != nil {
		t.Fatal(err)
	}

	oldDir := t.TempDir()
	db := openBindingTestDB(t, dbPath, file.NewReplicaClient(oldDir))
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(ctx); err != nil {
		t.Fatal(err)
	}

	newDir := t.TempDir()
	badClient := &corruptReadbackClient{ReplicaClient: file.NewReplicaClient(newDir)}
	if _, err := litestream.RecoverToNewDestination(ctx, dbPath, litestream.RecoveryOptions{
		Client: badClient,
	}); err == nil {
		t.Fatal("expected RecoverToNewDestination to fail on corrupt readback")
	}

	// Normal startup on newDir must fail closed because bootstrap_pending was
	// never activated.
	db2 := openBindingTestDB(t, dbPath, file.NewReplicaClient(newDir))
	defer db2.Close(ctx)
	if err := db2.Sync(ctx); !errors.Is(err, litestream.ErrRecoveryRequired) {
		t.Fatalf("Sync() after failed bootstrap=%v, want ErrRecoveryRequired", err)
	}
}

func TestBinding_OfflineMaintenanceRefusedWhileDBOpen(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db")
	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'A');`); err != nil {
		t.Fatal(err)
	}

	db := openBindingTestDB(t, dbPath, file.NewReplicaClient(t.TempDir()))
	defer db.Close(ctx)
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}

	// An unopened CLI-style DB handle must be refused by the maintenance lock.
	cliDB := litestream.NewDB(dbPath)
	if err := cliDB.ResetLocalState(ctx); err == nil {
		t.Fatal("expected offline ResetLocalState to fail while live DB is open")
	}
	if _, err := litestream.RecoverToNewDestination(ctx, dbPath, litestream.RecoveryOptions{
		Client: file.NewReplicaClient(t.TempDir()),
	}); err == nil {
		t.Fatal("expected RecoverToNewDestination to fail while live DB is open")
	}
}

func TestBinding_CanonicalDestinationURL_S3EndpointPreserved(t *testing.T) {
	a := litestream.CanonicalDestinationURL("s3://my-bucket/db?endpoint=https://s3-a.example.com")
	b := litestream.CanonicalDestinationURL("s3://my-bucket/db?endpoint=https://s3-b.example.com")
	if a == b {
		t.Fatalf("distinct S3 endpoints collapsed to identical destination ID %q", a)
	}
	withCreds := litestream.CanonicalDestinationURL("s3://user:secret@my-bucket/db?endpoint=https://s3-a.example.com&region=us-east-1")
	if withCreds != a {
		t.Fatalf("credentials/extra query changed canonical ID: got %q, want %q", withCreds, a)
	}
}
