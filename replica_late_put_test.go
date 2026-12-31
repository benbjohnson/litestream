package litestream_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/internal/testingutil"
)

// createOnlyReplicaClient wraps *file.ReplicaClient to enforce create-only
// writes for immutable levels (level != SnapshotLevel) even before backend
// implementations are updated, and counts os.ErrExist rejections.
type createOnlyReplicaClient struct {
	*file.ReplicaClient
	mu         sync.Mutex
	existsErrs atomic.Int64
}

func (c *createOnlyReplicaClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if level != litestream.SnapshotLevel {
		c.mu.Lock()
		defer c.mu.Unlock()

		if _, err := os.Stat(c.LTXFilePath(level, minTXID, maxTXID)); err == nil {
			c.existsErrs.Add(1)
			return nil, fmt.Errorf("ltx file already exists: %w", litestream.ErrLTXExists)
		} else if !os.IsNotExist(err) {
			return nil, err
		}
	}
	return c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
}

// lateWriteClient simulates a client-side upload timeout for a single L0 TXID:
// the caller receives context.DeadlineExceeded while the request's bytes are
// retained in flight and delivered later via land().
type lateWriteClient struct {
	litestream.ReplicaClient
	txid ltx.TXID
	held []byte
}

func (c *lateWriteClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if level == 0 && minTXID == c.txid {
		if c.held == nil {
			b, err := io.ReadAll(r)
			if err != nil {
				return nil, err
			}
			c.held = b
		}
		return nil, context.DeadlineExceeded
	}
	return c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
}

func (c *lateWriteClient) land(ctx context.Context) error {
	_, err := c.ReplicaClient.WriteLTXFile(ctx, 0, c.txid, c.txid, bytes.NewReader(c.held))
	return err
}

type interceptWriteClient struct {
	litestream.ReplicaClient
	onWrite func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID) error
}

func (c *interceptWriteClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if c.onWrite != nil {
		if err := c.onWrite(ctx, level, minTXID, maxTXID); err != nil {
			return nil, err
		}
	}
	return c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
}

func openLatePutDB(tb testing.TB, path string, client litestream.ReplicaClient) *litestream.DB {
	tb.Helper()
	db := testingutil.NewDB(tb, path)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = litestream.NewReplica(db)
	db.Replica.Client = client
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		tb.Fatal(err)
	}
	return db
}

func syncDBAndReplica(tb testing.TB, ctx context.Context, db *litestream.DB) error {
	tb.Helper()
	if err := db.Sync(ctx); err != nil {
		tb.Fatal(err)
	}
	return db.Replica.Sync(ctx)
}

func assertIntegrityOK(tb testing.TB, ctx context.Context, sqldb *sql.DB) {
	tb.Helper()
	var integrity string
	if err := sqldb.QueryRowContext(ctx, `PRAGMA integrity_check`).Scan(&integrity); err != nil {
		tb.Fatal(err)
	}
	if integrity != "ok" {
		tb.Fatalf("PRAGMA integrity_check = %q, want %q", integrity, "ok")
	}
}

// TestReplica_LatePutAfterTXIDReuse reproduces issue #1682 (Ordering A):
// an L0 upload times out client-side while still in flight, the process
// restarts without its meta directory and reuses the same TXID for a snapshot
// containing newer data, and the stale upload then lands. Create-only L0 writes
// must reject the late PUT and preserve the newer snapshot.
func TestReplica_LatePutAfterTXIDReuse(t *testing.T) {
	ctx := t.Context()
	dir, replicaDir := t.TempDir(), t.TempDir()
	path := filepath.Join(dir, "db")

	sqldb := testingutil.MustOpenSQLDB(t, path)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	exec := func(q string) {
		t.Helper()
		if _, err := sqldb.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}

	baseClient := &createOnlyReplicaClient{ReplicaClient: file.NewReplicaClient(replicaDir)}

	exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`)
	exec(`INSERT INTO t VALUES (1, 'base')`)

	db := openLatePutDB(t, path, baseClient)
	for range 3 {
		if err := syncDBAndReplica(t, ctx, db); err != nil {
			t.Fatal(err)
		}
	}
	pos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}

	// Row A: upload times out client-side while staying in flight.
	late := &lateWriteClient{ReplicaClient: baseClient, txid: pos.TXID + 1}
	db.Replica.Client = late
	exec(`INSERT INTO t VALUES (2, 'A')`)
	if err := syncDBAndReplica(t, ctx, db); err == nil {
		t.Fatal("expected the held upload to fail")
	}
	if len(late.held) == 0 {
		t.Fatal("expected held upload bytes to be captured")
	}
	metaPath := db.MetaPath()
	if err := db.Close(ctx); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}

	// Process restarts with its meta directory lost after Row B is committed.
	if err := os.RemoveAll(metaPath); err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO t VALUES (3, 'B')`)

	db = openLatePutDB(t, path, baseClient)
	defer func() {
		if err := db.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	if err := syncDBAndReplica(t, ctx, db); err != nil {
		t.Fatal(err)
	}

	remotePath := baseClient.LTXFilePath(0, late.txid, late.txid)
	wantRemoteBytes, err := os.ReadFile(remotePath)
	if err != nil {
		t.Fatal(err)
	}

	// Delayed in-flight upload from Writer 1 lands after Writer 2's snapshot.
	err = late.land(ctx)
	if !errors.Is(err, os.ErrExist) {
		t.Fatalf("late upload err = %v, want os.ErrExist", err)
	}
	if !errors.Is(err, litestream.ErrLTXExists) {
		t.Fatalf("late upload err = %v, want litestream.ErrLTXExists", err)
	}

	gotRemoteBytes, err := os.ReadFile(remotePath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotRemoteBytes, wantRemoteBytes) {
		t.Fatal("late upload overwrote existing remote L0 file")
	}

	out := filepath.Join(t.TempDir(), "restored")
	if err := db.Replica.Restore(ctx, litestream.RestoreOptions{OutputPath: out}); err != nil {
		t.Fatal(err)
	}
	restored := testingutil.MustOpenSQLDB(t, out)
	defer testingutil.MustCloseSQLDB(t, restored)

	assertIntegrityOK(t, ctx, restored)
	got := queryRows(t, restored, `SELECT id, v FROM t ORDER BY id`)
	want := queryRows(t, sqldb, `SELECT id, v FROM t ORDER BY id`)
	if !slices.Equal(got, want) {
		t.Fatalf("restored database differs from source\n got: %v\nwant: %v", got, want)
	}
}

// TestReplica_LatePutLandsBeforeRestartSync verifies Ordering B (the inverse
// race): Writer 1's delayed L0 TXID lands after Writer 2's startup check saw
// TXID 1 and before Writer 2 uploads its own TXID 2. Consecutive Sync attempts
// and DB.SyncStatus must consistently surface ErrLTXConflict without skipping
// TXID 2 or overwriting the remote file, and deleting the conflicting remote
// file must allow live recovery on the next Sync.
func TestReplica_LatePutLandsBeforeRestartSync(t *testing.T) {
	ctx := t.Context()
	dir, replicaDir := t.TempDir(), t.TempDir()
	path := filepath.Join(dir, "db")

	sqldb := testingutil.MustOpenSQLDB(t, path)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	exec := func(q string) {
		t.Helper()
		if _, err := sqldb.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}

	baseClient := &createOnlyReplicaClient{ReplicaClient: file.NewReplicaClient(replicaDir)}

	exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`)
	exec(`INSERT INTO t VALUES (1, 'base')`)

	db := openLatePutDB(t, path, baseClient)
	for range 3 {
		if err := syncDBAndReplica(t, ctx, db); err != nil {
			t.Fatal(err)
		}
	}
	pos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}

	// Row A: upload times out client-side while staying in flight.
	late := &lateWriteClient{ReplicaClient: baseClient, txid: pos.TXID + 1}
	db.Replica.Client = late
	exec(`INSERT INTO t VALUES (2, 'A')`)
	if err := syncDBAndReplica(t, ctx, db); err == nil {
		t.Fatal("expected the held upload to fail")
	}
	metaPath := db.MetaPath()
	if err := db.Close(ctx); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}

	// Process restarts with its meta directory lost after Row B is committed.
	if err := os.RemoveAll(metaPath); err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO t VALUES (3, 'B')`)

	db = openLatePutDB(t, path, baseClient)
	defer func() {
		if err := db.Close(ctx); err != nil {
			t.Error(err)
		}
	}()

	// Writer 2 generates local L0 TXID 2 after startup saw remote TXID 1.
	// Intercept Writer 2's first WriteLTXFile for late.txid so Writer 1's
	// delayed upload lands after Writer 2's calcPos observed TXID 1 and right
	// before Writer 2's WriteLTXFile executes (Ordering B).
	var landOnce sync.Once
	var landErr error
	var staleRemoteBytes []byte
	remotePath := baseClient.LTXFilePath(0, late.txid, late.txid)
	db.Replica.Client = &interceptWriteClient{
		ReplicaClient: baseClient,
		onWrite: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID) error {
			if level == 0 && minTXID == late.txid {
				landOnce.Do(func() {
					landErr = late.land(ctx)
					if landErr == nil {
						staleRemoteBytes, landErr = os.ReadFile(remotePath)
					}
				})
				if landErr != nil {
					return landErr
				}
			}
			return nil
		},
	}

	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Multiple consecutive Sync attempts must all fail with ErrLTXConflict.
	for attempt := 1; attempt <= 3; attempt++ {
		err := db.Replica.Sync(ctx)
		if !errors.Is(err, litestream.ErrLTXConflict) {
			t.Fatalf("attempt %d: Sync err = %v, want litestream.ErrLTXConflict", attempt, err)
		}

		status, statusErr := db.SyncStatus(ctx)
		if !errors.Is(statusErr, litestream.ErrLTXConflict) {
			t.Fatalf("attempt %d: SyncStatus err = %v, want litestream.ErrLTXConflict", attempt, statusErr)
		}
		if status.InSync {
			t.Fatalf("attempt %d: SyncStatus.InSync = true while conflict is active", attempt)
		}
	}

	if len(staleRemoteBytes) == 0 {
		t.Fatal("expected delayed TXID upload to land before Writer 2's WriteLTXFile")
	}

	gotRemoteBytes, err := os.ReadFile(remotePath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotRemoteBytes, staleRemoteBytes) {
		t.Fatal("conflicting Sync overwrote existing remote L0 file")
	}

	// Removing the conflicting remote L0 file allows live recovery on next Sync.
	if err := baseClient.DeleteLTXFiles(ctx, []*ltx.FileInfo{{Level: 0, MinTXID: late.txid, MaxTXID: late.txid}}); err != nil {
		t.Fatal(err)
	}
	if err := db.Replica.Sync(ctx); err != nil {
		t.Fatalf("recovery Sync failed: %v", err)
	}
	if err := db.Replica.ConflictErr(); err != nil {
		t.Fatalf("ConflictErr() = %v after recovery, want nil", err)
	}
	status, err := db.SyncStatus(ctx)
	if err != nil {
		t.Fatalf("SyncStatus after recovery failed: %v", err)
	}
	if !status.InSync || status.LocalTXID != late.txid || status.RemoteTXID != late.txid {
		t.Fatalf("unexpected SyncStatus after recovery: %+v (want TXID=%s InSync=true)", status, late.txid)
	}

	out := filepath.Join(t.TempDir(), "restored")
	if err := db.Replica.Restore(ctx, litestream.RestoreOptions{OutputPath: out}); err != nil {
		t.Fatal(err)
	}
	restored := testingutil.MustOpenSQLDB(t, out)
	defer testingutil.MustCloseSQLDB(t, restored)

	assertIntegrityOK(t, ctx, restored)
	got := queryRows(t, restored, `SELECT id, v FROM t ORDER BY id`)
	want := queryRows(t, sqldb, `SELECT id, v FROM t ORDER BY id`)
	if !slices.Equal(got, want) {
		t.Fatalf("restored database differs from source\n got: %v\nwant: %v", got, want)
	}
}

// TestReplica_IdempotentRetrySameContent verifies that when a remote L0 file
// already exists with byte-for-byte identical content, WriteLTXFile's
// os.ErrExist rejection is handled idempotently and advances replica position.
func TestReplica_IdempotentRetrySameContent(t *testing.T) {
	ctx := t.Context()
	dir, replicaDir := t.TempDir(), t.TempDir()
	path := filepath.Join(dir, "db")

	sqldb := testingutil.MustOpenSQLDB(t, path)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	exec := func(q string) {
		t.Helper()
		if _, err := sqldb.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}

	baseClient := &createOnlyReplicaClient{ReplicaClient: file.NewReplicaClient(replicaDir)}

	exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`)
	exec(`INSERT INTO t VALUES (1, 'base')`)

	db := openLatePutDB(t, path, baseClient)
	defer func() {
		if err := db.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	for range 3 {
		if err := syncDBAndReplica(t, ctx, db); err != nil {
			t.Fatal(err)
		}
	}
	pos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	targetTXID := pos.TXID + 1

	exec(`INSERT INTO t VALUES (2, 'A')`)
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Simulate an earlier timed-out upload of targetTXID having already landed
	// remotely with the exact same local bytes while replica pos is still pos.TXID.
	f, err := os.Open(db.LTXPath(0, targetTXID, targetTXID))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := baseClient.WriteLTXFile(ctx, 0, targetTXID, targetTXID, f); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	if err := db.Replica.Sync(ctx); err != nil {
		t.Fatalf("idempotent retry Sync failed: %v", err)
	}
	if got := baseClient.existsErrs.Load(); got != 1 {
		t.Fatalf("existsErrs = %d, want 1", got)
	}
	if got, want := db.Replica.Pos().TXID, targetTXID; got != want {
		t.Fatalf("replica Pos().TXID = %s, want %s", got, want)
	}
	if err := db.Replica.ConflictErr(); err != nil {
		t.Fatalf("ConflictErr() = %v, want nil", err)
	}

	out := filepath.Join(t.TempDir(), "restored")
	if err := db.Replica.Restore(ctx, litestream.RestoreOptions{OutputPath: out}); err != nil {
		t.Fatal(err)
	}
	restored := testingutil.MustOpenSQLDB(t, out)
	defer testingutil.MustCloseSQLDB(t, restored)

	assertIntegrityOK(t, ctx, restored)
	got := queryRows(t, restored, `SELECT id, v FROM t ORDER BY id`)
	want := queryRows(t, sqldb, `SELECT id, v FROM t ORDER BY id`)
	if !slices.Equal(got, want) {
		t.Fatalf("restored database differs from source\n got: %v\nwant: %v", got, want)
	}
}
