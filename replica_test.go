package litestream_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pierrec/lz4/v4"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/internal/testingutil"
	"github.com/benbjohnson/litestream/mock"
)

type l0WriteRecordingClient struct {
	litestream.ReplicaClient
	txIDs         []ltx.TXID
	snapshotTXIDs []ltx.TXID
}

func (c *l0WriteRecordingClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	switch level {
	case 0:
		c.txIDs = append(c.txIDs, minTXID)
	case litestream.SnapshotLevel:
		c.snapshotTXIDs = append(c.snapshotTXIDs, maxTXID)
	}
	return c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
}

// setupRemoteL0Gap writes four transactions, syncs them to the replica, and
// deletes an interior remote L0 file to simulate an upload that never became
// durable. It returns the deleted TXID and the current database TXID.
func setupRemoteL0Gap(t *testing.T, db *litestream.DB, sqldb *sql.DB) (gapTXID, maxTXID ltx.TXID) {
	t.Helper()

	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (?)`, i); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Replica.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	dpos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	if dpos.TXID < 4 {
		t.Fatalf("expected at least 4 transactions, got %s", dpos.TXID)
	}

	gapTXID = dpos.TXID - 1
	if err := db.Replica.Client.DeleteLTXFiles(t.Context(), []*ltx.FileInfo{
		{Level: 0, MinTXID: gapTXID, MaxTXID: gapTXID},
	}); err != nil {
		t.Fatal(err)
	}
	return gapTXID, dpos.TXID
}

func TestReplica_InvalidatePos_HealsL0Gap(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	gapTXID, maxTXID := setupRemoteL0Gap(t, db, sqldb)

	client := &l0WriteRecordingClient{ReplicaClient: db.Replica.Client}
	db.Replica.Client = client
	db.Replica.InvalidatePos()
	if err := db.Replica.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	rd, err := db.Replica.Client.OpenLTXFile(t.Context(), 0, gapTXID, gapTXID, 0, 0)
	if err != nil {
		t.Fatalf("missing L0 file was not re-uploaded: %v", err)
	}
	_ = rd.Close()

	if got, want := db.Replica.Pos().TXID, maxTXID; got != want {
		t.Fatalf("replica pos=%s, want %s", got, want)
	}
	if got, want := len(client.txIDs), 1; got != want {
		t.Fatalf("L0 write count=%d, want %d; txids=%v", got, want, client.txIDs)
	}
	if got, want := client.txIDs[0], gapTXID; got != want {
		t.Fatalf("L0 write TXID=%s, want %s", got, want)
	}
}

func TestReplica_SnapshotCoveredGapPrefersLocalHeal(t *testing.T) {
	for _, trigger := range []string{"compaction", "invalidation"} {
		t.Run(trigger, func(t *testing.T) {
			db, sqldb := testingutil.MustOpenDBs(t)
			defer testingutil.MustCloseDBs(t, db, sqldb)
			if err := db.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT)`); err != nil {
				t.Fatal(err)
			}
			if err := db.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := db.Replica.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			prefix, err := db.Compact(t.Context(), 1)
			if err != nil {
				t.Fatal(err)
			}
			for i := range 4 {
				if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t VALUES (?)`, i); err != nil {
					t.Fatal(err)
				}
				if err := db.Sync(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.Replica.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Snapshot(t.Context()); err != nil {
				t.Fatal(err)
			}
			gap := prefix.MaxTXID + 1
			if err := db.Replica.Client.DeleteLTXFiles(t.Context(), []*ltx.FileInfo{
				{Level: 0, MinTXID: gap, MaxTXID: gap},
				{Level: 0, MinTXID: gap + 1, MaxTXID: gap + 1},
			}); err != nil {
				t.Fatal(err)
			}
			client := &l0WriteRecordingClient{ReplicaClient: db.Replica.Client}
			db.Replica.Client = client
			if trigger == "compaction" {
				if _, err := db.Compact(t.Context(), 1); !errors.Is(err, litestream.ErrNoCompaction) {
					t.Fatalf("compaction bypassed heal: %v", err)
				}
			} else {
				db.Replica.InvalidatePos()
			}
			if err := db.Replica.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(client.txIDs, []ltx.TXID{gap, gap + 1}) || len(client.snapshotTXIDs) != 0 {
				t.Fatalf("uploads=%v snapshots=%v", client.txIDs, client.snapshotTXIDs)
			}
			info, err := db.Compact(t.Context(), 1)
			if err != nil {
				t.Fatal(err)
			}
			if info.MinTXID != gap || info.MaxTXID != gap+3 {
				t.Fatalf("non-contiguous L1: %#v", info)
			}
			opt := litestream.NewRestoreOptions()
			opt.OutputPath = filepath.Join(t.TempDir(), "historical.db")
			opt.TXID = gap
			if err := db.Replica.Restore(t.Context(), opt); err != nil {
				t.Fatal(err)
			}
			restored := testingutil.MustOpenSQLDB(t, opt.OutputPath)
			defer testingutil.MustCloseSQLDB(t, restored)
			var count, sum int
			if err := restored.QueryRowContext(t.Context(), `SELECT COUNT(*), SUM(id) FROM t`).Scan(&count, &sum); err != nil {
				t.Fatal(err)
			}
			if count != 1 || sum != 0 {
				t.Fatalf("historical count=%d sum=%d", count, sum)
			}
		})
	}
}

func TestDB_Close_MissingLocalL0SnapshotFallbackDoesNotDeadlock(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	db.ShutdownSyncTimeout = 0
	defer func() { _ = sqldb.Close() }()

	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (?)`, i); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Replica.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	dpos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}

	// Create an unhealable interior L0 gap discovered only during Close's final replica sync.
	gapTXID := dpos.TXID - 1
	if err := db.Replica.Client.DeleteLTXFiles(t.Context(), []*ltx.FileInfo{
		{Level: 0, MinTXID: gapTXID, MaxTXID: gapTXID},
	}); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(db.LTXPath(0, gapTXID, gapTXID)); err != nil {
		t.Fatal(err)
	}
	db.Replica.InvalidatePos()

	closeCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := db.Close(closeCtx); err != nil {
		t.Fatalf("Close with missing local L0 gap failed: %v", err)
	}
}

func TestReplica_Follow_SnapshotGapRecovery(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.Replica.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Restore initial follower DB at TXID 2 and record the -txid sidecar for follow resume.
	followPath := filepath.Join(t.TempDir(), "follower.db")
	opt := litestream.NewRestoreOptions()
	opt.OutputPath = followPath
	if err := db.Replica.Restore(t.Context(), opt); err != nil {
		t.Fatal(err)
	}
	initPos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(followPath+"-txid", []byte(initPos.TXID.String()+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Write several more transactions, create a covering snapshot, delete intermediate L0s, and add one more L0.
	for i := range 3 {
		if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (?)`, i); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Replica.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	snapInfo, err := db.Snapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	// Delete L0 files 3..snapInfo.MaxTXID so follow mode hits a gap only covered by L9 snapshot.
	var toDelete []*ltx.FileInfo
	for txid := ltx.TXID(3); txid <= snapInfo.MaxTXID; txid++ {
		toDelete = append(toDelete, &ltx.FileInfo{Level: 0, MinTXID: txid, MaxTXID: txid})
	}
	if err := db.Replica.Client.DeleteLTXFiles(t.Context(), toDelete); err != nil {
		t.Fatal(err)
	}
	// Write one more transaction after the snapshot.
	if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (99)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.Replica.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	finalPos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}

	// Run Follow until the follower catches up to finalPos.TXID.
	followCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	followOpt := litestream.NewRestoreOptions()
	followOpt.OutputPath = followPath
	followOpt.Follow = true
	followOpt.FollowInterval = 5 * time.Millisecond

	errCh := make(chan error, 1)
	go func() {
		errCh <- db.Replica.Restore(followCtx, followOpt)
	}()

	txidPath := followPath + "-txid"
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if b, err := os.ReadFile(txidPath); err == nil {
			if txid, err := ltx.ParseTXID(strings.TrimSpace(string(b))); err == nil && txid == finalPos.TXID {
				cancel()
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := <-errCh; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("follow failed: %v", err)
	}

	// Verify follower database contains all rows including row 99.
	rdb, err := sql.Open("sqlite", followPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rdb.Close() }()
	var count int
	if err := rdb.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM t`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 4 {
		t.Fatalf("follower row count=%d, want 4", count)
	}
}

func TestReplica_InvalidatePos_MissingLocalL0FallsBackToSnapshot(t *testing.T) {
	for _, scheduler := range []bool{false, true} {
		t.Run(fmt.Sprintf("store=%v", scheduler), func(t *testing.T) {
			db, sqldb := testingutil.MustOpenDBs(t)
			defer testingutil.MustCloseDBs(t, db, sqldb)
			levels := litestream.CompactionLevels{{Level: 0}, {Level: 1, Interval: time.Nanosecond}, {Level: 2, Interval: time.Nanosecond}}
			store := litestream.NewStore([]*litestream.DB{db}, levels)
			compact := func(ctx context.Context, level int) (*ltx.FileInfo, error) {
				if scheduler {
					return store.CompactDB(ctx, db, levels[level])
				}
				return db.Compact(ctx, level)
			}

			if err := db.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT)`); err != nil {
				t.Fatal(err)
			}
			if err := db.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			for i := range 3 {
				if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (?)`, i); err != nil {
					t.Fatal(err)
				}
				if err := db.Sync(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.Replica.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}

			dpos, err := db.Pos()
			if err != nil {
				t.Fatal(err)
			}
			if dpos.TXID < 5 {
				t.Fatalf("expected at least 5 transactions, got %s", dpos.TXID)
			}

			gapMinTXID, gapMaxTXID := dpos.TXID-2, dpos.TXID-1
			if err := db.Replica.Client.DeleteLTXFiles(t.Context(), []*ltx.FileInfo{
				{Level: 0, MinTXID: gapMinTXID, MaxTXID: gapMinTXID},
				{Level: 0, MinTXID: gapMaxTXID, MaxTXID: gapMaxTXID},
			}); err != nil {
				t.Fatal(err)
			}
			for txID := gapMinTXID; txID <= gapMaxTXID; txID++ {
				if err := os.Remove(db.LTXPath(0, txID, txID)); err != nil {
					t.Fatal(err)
				}
			}

			for level := 1; level <= 2; level++ {
				info, err := compact(t.Context(), level)
				if err != nil {
					t.Fatal(err)
				}
				if info.MaxTXID != gapMinTXID-1 {
					t.Fatalf("initial prefix: %#v", info)
				}
				if scheduler {
					if _, err := store.CompactDB(t.Context(), db, &litestream.CompactionLevel{Level: level, Interval: 24 * time.Hour}); !errors.Is(err, litestream.ErrCompactionTooEarly) {
						t.Fatalf("scheduler eligibility: %v", err)
					}
				}
			}

			client := &l0WriteRecordingClient{ReplicaClient: db.Replica.Client}
			db.Replica.Client = client
			var logBuf bytes.Buffer
			db.SetLogger(slog.New(slog.NewTextHandler(&logBuf, nil)))

			db.Replica.InvalidatePos()
			if err := db.Replica.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			if got, want := db.Replica.Pos().TXID, dpos.TXID; got != want {
				t.Fatalf("replica pos=%s, want %s", got, want)
			}
			if got, want := client.snapshotTXIDs, []ltx.TXID{dpos.TXID}; !slices.Equal(got, want) {
				t.Fatalf("snapshot TXIDs=%v, want %v", got, want)
			}
			for _, field := range []string{
				`level=WARN`,
				`msg="local L0 file missing during gap heal, forcing snapshot"`,
				`gap_min_txid=` + gapMinTXID.String(),
				`gap_max_txid=` + gapMaxTXID.String(),
			} {
				if !strings.Contains(logBuf.String(), field) {
					t.Fatalf("fallback log missing %q: %s", field, logBuf.String())
				}
			}

			db.Replica.InvalidatePos()
			if err := db.Replica.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			if got, want := client.snapshotTXIDs, []ltx.TXID{dpos.TXID}; !slices.Equal(got, want) {
				t.Fatalf("snapshot TXIDs after recalculation=%v, want %v", got, want)
			}

			plan, err := litestream.CalcRestorePlan(t.Context(), client, 0, time.Time{}, db.Logger)
			if err != nil {
				t.Fatal(err)
			}
			if got, want := len(plan), 1; got != want {
				t.Fatalf("restore plan length=%d, want %d: %#v", got, want, plan)
			}
			if got, want := plan[0].Level, litestream.SnapshotLevel; got != want {
				t.Fatalf("restore plan level=%d, want %d", got, want)
			}
			if got, want := plan[0].MinTXID, ltx.TXID(1); got != want {
				t.Fatalf("restore plan min TXID=%s, want %s", got, want)
			}
			if got, want := plan[0].MaxTXID, dpos.TXID; got != want {
				t.Fatalf("restore plan max TXID=%s, want %s", got, want)
			}

			restorePath := filepath.Join(t.TempDir(), "restore.db")
			opt := litestream.NewRestoreOptions()
			opt.OutputPath = restorePath
			if err := db.Replica.Restore(t.Context(), opt); err != nil {
				t.Fatal(err)
			}
			restoredDB := testingutil.MustOpenSQLDB(t, restorePath)
			defer testingutil.MustCloseSQLDB(t, restoredDB)
			var rowN, idSum int
			if err := restoredDB.QueryRowContext(t.Context(), `SELECT COUNT(*), SUM(id) FROM t`).Scan(&rowN, &idSum); err != nil {
				t.Fatal(err)
			}
			if got, want := rowN, 3; got != want {
				t.Fatalf("restored row count=%d, want %d", got, want)
			}
			if got, want := idSum, 3; got != want {
				t.Fatalf("restored id sum=%d, want %d", got, want)
			}

			if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (3)`); err != nil {
				t.Fatal(err)
			}
			if err := db.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := db.Replica.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			if got, want := db.Replica.Pos().TXID, dpos.TXID+1; got != want {
				t.Fatalf("replica pos after new write=%s, want %s", got, want)
			}

			if err := client.DeleteLTXFiles(t.Context(), []*ltx.FileInfo{
				{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: dpos.TXID},
			}); err != nil {
				t.Fatal(err)
			}
			db.Replica.InvalidatePos()
			if err := db.Replica.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			if got, want := client.snapshotTXIDs, []ltx.TXID{dpos.TXID, dpos.TXID + 1}; !slices.Equal(got, want) {
				t.Fatalf("snapshot TXIDs after remote snapshot deletion=%v, want %v", got, want)
			}
			plan, err = litestream.CalcRestorePlan(t.Context(), client, 0, time.Time{}, db.Logger)
			if err != nil {
				t.Fatal(err)
			}
			if len(plan) != 1 || plan[0].Level != litestream.SnapshotLevel || plan[0].MaxTXID != dpos.TXID+1 {
				t.Fatalf("restore plan after remote snapshot deletion=%#v", plan)
			}

			for i := 4; i < 7; i++ {
				if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (?)`, i); err != nil {
					t.Fatal(err)
				}
				if err := db.Sync(t.Context()); err != nil {
					t.Fatal(err)
				}
				if err := db.Replica.Sync(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			l1, err := compact(t.Context(), 1)
			if err != nil {
				t.Fatal(err)
			}
			if l1.MinTXID <= dpos.TXID+1 || l1.MaxTXID != dpos.TXID+4 {
				t.Fatalf("L1 did not restart after snapshot: %#v", l1)
			}
			db.L0Retention = time.Nanosecond
			if err := db.EnforceL0RetentionByTime(t.Context()); err != nil {
				t.Fatal(err)
			}
			for txid := ltx.TXID(1); txid <= dpos.TXID+1; txid++ {
				if _, err := os.Stat(db.LTXPath(0, txid, txid)); !os.IsNotExist(err) {
					t.Fatalf("local gapped prefix %s remains: %v", txid, err)
				}
			}
			itr, err := client.LTXFiles(t.Context(), 0, 0, false)
			if err != nil {
				t.Fatal(err)
			}
			for itr.Next() {
				if info := itr.Item(); info.MaxTXID <= dpos.TXID+1 {
					t.Errorf("gapped L0 prefix retained: %#v", info)
				}
			}
			if err := itr.Close(); err != nil {
				t.Fatal(err)
			}
			l2, err := compact(t.Context(), 2)
			if err != nil {
				t.Fatal(err)
			}
			if l2.MaxTXID != l1.MaxTXID {
				t.Fatalf("L2 did not advance: %#v", l2)
			}
			for level := 0; level < litestream.SnapshotLevel; level++ {
				errs, err := db.Replica.ValidateLevel(t.Context(), level)
				if err != nil || len(errs) != 0 {
					t.Fatalf("validate level %d: %v %v", level, errs, err)
				}
			}
			validation, err := store.Validate(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if !validation.Valid {
				t.Fatalf("store validation: %v", validation.Errors)
			}
			for i := 7; i < 10; i++ {
				if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (?)`, i); err != nil {
					t.Fatal(err)
				}
				if err := db.Sync(t.Context()); err != nil {
					t.Fatal(err)
				}
				if err := db.Replica.Sync(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			opt.OutputPath = filepath.Join(t.TempDir(), "later.db")
			if err := db.Replica.Restore(t.Context(), opt); err != nil {
				t.Fatal(err)
			}
			laterDB := testingutil.MustOpenSQLDB(t, opt.OutputPath)
			defer testingutil.MustCloseSQLDB(t, laterDB)
			if err := laterDB.QueryRowContext(t.Context(), `SELECT COUNT(*), SUM(id) FROM t`).Scan(&rowN, &idSum); err != nil {
				t.Fatal(err)
			}
			if rowN != 10 || idSum != 45 {
				t.Fatalf("later restore count=%d sum=%d", rowN, idSum)
			}
		})
	}
}

func TestReplica_Sync(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	t.Log("initial sync")

	// Issue initial database sync.
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Fetch current database position.
	dpos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}

	t.Logf("position after sync: %s", dpos.String())

	// Reuse db.Replica (swapping in a client this test can inspect directly)
	// rather than attaching a second, independent Replica to the same DB: only
	// one Replica is ever meant to walk a DB's local L0 directory forward (see
	// uploadTarget's local-file cleanup), and db.Replica already exists as a
	// required field from MustOpenDBs.
	c := file.NewReplicaClient(t.TempDir())
	db.Replica.Client = c
	r := db.Replica

	if err := r.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	t.Logf("second sync")

	// Verify we synced checkpoint page to WAL. The initial sync is a
	// snapshotting write (the base), tagged [1, dpos.TXID] and routed to the
	// remote snapshot level rather than remote L0.
	rd, err := c.OpenLTXFile(context.Background(), litestream.SnapshotLevel, 1, dpos.TXID, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rd.Close() }()

	dec := ltx.NewDecoder(rd)
	if err := dec.Verify(); err != nil {
		t.Fatal(err)
	} else if err := rd.Close(); err != nil {
		t.Fatal(err)
	} else if got, want := int(dec.Header().PageSize), db.PageSize(); got != want {
		t.Fatalf("page size: %d, want %d", got, want)
	}

	// Reset WAL so the next write will only write out the segment we are checking.
	if err := db.Checkpoint(context.Background(), litestream.CheckpointModeTruncate); err != nil {
		t.Fatal(err)
	}

	// Execute a query to write something into the truncated WAL.
	if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE foo (bar TEXT);`); err != nil {
		t.Fatal(err)
	}

	// Sync database to catch up the shadow WAL.
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Save position after sync, it should be after our write.
	_, err = db.Pos()
	if err != nil {
		t.Fatal(err)
	}

	// Sync WAL segment out to replica.
	if err := r.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	// TODO(ltx): Restore snapshot and verify
}

// TestReplica_RestoreAndReplicateAfterDataLoss tests the scenario described in issue #781
// where a database is restored to an earlier state (with lower TXID) but the replica has
// a higher TXID, causing new writes to not be replicated.
//
// The fix detects this condition in DB.init() by comparing database position vs replica
// position. When database is behind, it fetches the latest L0 file from the replica and
// triggers a snapshot on the next sync.
//
// This test follows the reproduction steps from issue #781:
// 1. Create DB and replicate data
// 2. Restore from backup (simulating hard recovery)
// 3. Insert new data and replicate
// 4. Restore again and verify new data exists
func TestReplica_RestoreAndReplicateAfterDataLoss(t *testing.T) {
	ctx := context.Background()

	// Create a temporary directory for replica storage
	replicaDir := t.TempDir()
	replicaClient := file.NewReplicaClient(replicaDir)

	// Create database with initial data
	dbDir := t.TempDir()
	dbPath := dbDir + "/db.sqlite"

	// Step 1: Create initial data and replicate
	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE test(col1 INTEGER);`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO test VALUES (1);`); err != nil {
		t.Fatal(err)
	}
	if err := sqldb.Close(); err != nil {
		t.Fatal(err)
	}

	// Start litestream replication
	db1 := testingutil.NewDB(t, dbPath)
	db1.MonitorInterval = 0
	db1.Replica = litestream.NewReplicaWithClient(db1, replicaClient)
	db1.Replica.MonitorEnabled = false

	if err := db1.Open(); err != nil {
		t.Fatal(err)
	}
	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db1.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db1.Close(ctx); err != nil {
		t.Fatal(err)
	}
	t.Log("Step 1 complete: Initial data replicated")

	// Step 2: Simulate hard recovery - remove database and .litestream directory, then restore
	if err := os.Remove(dbPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(dbPath + "-wal"); os.IsExist(err) {
		t.Fatal(err)
	}
	if err := os.Remove(dbPath + "-shm"); os.IsExist(err) {
		t.Fatal(err)
	}
	metaPath := db1.MetaPath()
	if err := os.RemoveAll(metaPath); err != nil {
		t.Fatal(err)
	}

	// Restore from backup
	restoreOpt := litestream.RestoreOptions{
		OutputPath: dbPath,
	}
	if err := db1.Replica.Restore(ctx, restoreOpt); err != nil {
		t.Fatal(err)
	}
	t.Log("Step 2 complete: Database restored from backup")

	// Step 3: Start replication and insert new data
	db2 := testingutil.NewDB(t, dbPath)
	db2.MonitorInterval = 0
	db2.Replica = litestream.NewReplicaWithClient(db2, replicaClient)
	db2.Replica.MonitorEnabled = false

	if err := db2.Open(); err != nil {
		t.Fatal(err)
	}

	sqldb2 := testingutil.MustOpenSQLDB(t, dbPath)
	if _, err := sqldb2.ExecContext(ctx, `INSERT INTO test VALUES (2);`); err != nil {
		t.Fatal(err)
	}
	if err := sqldb2.Close(); err != nil {
		t.Fatal(err)
	}
	t.Log("Step 3: Inserted new data (value=2) after restore")

	// Sync new data
	if err := db2.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db2.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db2.Close(ctx); err != nil {
		t.Fatal(err)
	}
	t.Log("Step 3 complete: New data synced")

	// Step 4: Simulate second hard recovery and restore again
	if err := os.Remove(dbPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(dbPath + "-wal"); os.IsExist(err) {
		t.Fatal(err)
	}
	if err := os.Remove(dbPath + "-shm"); os.IsExist(err) {
		t.Fatal(err)
	}
	if err := os.RemoveAll(db2.MetaPath()); err != nil {
		t.Fatal(err)
	}

	// Restore to a path with non-existent parent directory to verify it gets created
	restoredPath := dbDir + "/restored/db.sqlite"
	restoreOpt.OutputPath = restoredPath
	if err := db2.Replica.Restore(ctx, restoreOpt); err != nil {
		t.Fatal(err)
	}
	t.Log("Step 4 complete: Second restore from backup to path with non-existent parent")

	// Step 5: Verify the new data (value=2) exists in restored database
	sqldb3 := testingutil.MustOpenSQLDB(t, restoredPath)
	defer sqldb3.Close()

	var count int
	if err := sqldb3.QueryRowContext(ctx, `SELECT COUNT(*) FROM test;`).Scan(&count); err != nil {
		t.Fatal(err)
	}

	// Should have 2 rows (1 and 2)
	if count != 2 {
		t.Fatalf("expected 2 rows in restored database, got %d", count)
	}

	// Verify the new row (value=2) exists
	var exists bool
	if err := sqldb3.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM test WHERE col1 = 2);`).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	if !exists {
		t.Fatal("new data (value=2) was not replicated - this is the bug in issue #781")
	}

	t.Log("Test passed: New data after restore was successfully replicated")
}

func TestReplica_RestoreRetriesInitialLTXOpenError(t *testing.T) {
	ctx := context.Background()

	client := &transientOpenFailureClient{
		ReplicaClient:     file.NewReplicaClient(t.TempDir()),
		remainingFailures: 2,
	}
	createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 1)

	r := litestream.NewReplicaWithClient(nil, client)
	restorePath := filepath.Join(t.TempDir(), "restored.db")
	if err := r.Restore(ctx, litestream.RestoreOptions{OutputPath: restorePath}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(restorePath); err != nil {
		t.Fatal(err)
	}
	if got, want := client.openCount, 3; got < want {
		t.Fatalf("OpenLTXFile() count=%d, want at least %d", got, want)
	}
}

func TestReplica_Restore_ChecksumTracked(t *testing.T) {
	const pageSize = 512

	page1 := bytes.Repeat([]byte{0x11}, pageSize)
	page2 := bytes.Repeat([]byte{0x22}, pageSize)
	updatedPage2 := bytes.Repeat([]byte{0x33}, pageSize)

	snapshotChecksum := ltx.ChecksumFlag
	snapshotChecksum = ltx.ChecksumFlag | (snapshotChecksum ^ ltx.ChecksumPage(1, page1))
	snapshotChecksum = ltx.ChecksumFlag | (snapshotChecksum ^ ltx.ChecksumPage(2, page2))
	updatedChecksum := ltx.ChecksumFlag | (snapshotChecksum ^ ltx.ChecksumPage(2, page2) ^ ltx.ChecksumPage(2, updatedPage2))
	tests := []struct {
		name                  string
		snapshotNoChecksum    bool
		incrementalNoChecksum bool
	}{
		{name: "tracked chain"},
		{name: "tracked snapshot and legacy incremental", incrementalNoChecksum: true},
		{name: "legacy snapshot and tracked incremental", snapshotNoChecksum: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := file.NewReplicaClient(t.TempDir())
			snapshotHeader := ltx.Header{
				Version:   ltx.Version,
				PageSize:  pageSize,
				Commit:    2,
				MinTXID:   1,
				MaxTXID:   1,
				Timestamp: 1000,
			}
			snapshotPostChecksum := snapshotChecksum
			if tt.snapshotNoChecksum {
				snapshotHeader.Flags = ltx.HeaderFlagNoChecksum
				snapshotPostChecksum = 0
			}
			writeRestoreLTXFile(t, client, litestream.SnapshotLevel, snapshotHeader, []uint32{1, 2}, [][]byte{page1, page2}, snapshotPostChecksum)

			incrementalHeader := ltx.Header{
				Version:          ltx.Version,
				PageSize:         pageSize,
				Commit:           2,
				MinTXID:          2,
				MaxTXID:          2,
				Timestamp:        2000,
				PreApplyChecksum: snapshotChecksum,
			}
			incrementalPostChecksum := updatedChecksum
			if tt.incrementalNoChecksum {
				incrementalHeader.Flags = ltx.HeaderFlagNoChecksum
				incrementalHeader.PreApplyChecksum = 0
				incrementalPostChecksum = 0
			}
			writeRestoreLTXFile(t, client, 0, incrementalHeader, []uint32{2}, [][]byte{updatedPage2}, incrementalPostChecksum)

			r := litestream.NewReplicaWithClient(nil, client)
			restorePath := filepath.Join(t.TempDir(), "restored.db")
			if err := r.Restore(context.Background(), litestream.RestoreOptions{OutputPath: restorePath}); err != nil {
				t.Fatal(err)
			}

			got, err := os.ReadFile(restorePath)
			if err != nil {
				t.Fatal(err)
			}
			want := append(append([]byte(nil), page1...), updatedPage2...)
			if !bytes.Equal(got, want) {
				t.Fatalf("restored database mismatch: got %d bytes, want %d bytes", len(got), len(want))
			}
		})
	}
}

func writeRestoreLTXFile(t testing.TB, client litestream.ReplicaClient, level int, hdr ltx.Header, pgnos []uint32, pages [][]byte, postApplyChecksum ltx.Checksum) {
	t.Helper()

	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.EncodeHeader(hdr); err != nil {
		t.Fatal(err)
	}
	for i, pgno := range pgnos {
		if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, pages[i]); err != nil {
			t.Fatal(err)
		}
	}
	enc.SetPostApplyChecksum(postApplyChecksum)
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}

	data := append([]byte(nil), buf.Bytes()...)
	if err := ltx.NewDecoder(bytes.NewReader(data)).Verify(); err != nil {
		t.Fatal(err)
	}
	if _, err := client.WriteLTXFile(context.Background(), level, hdr.MinTXID, hdr.MaxTXID, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
}

func TestReplica_RestoreReplansDeletedFile(t *testing.T) {
	for _, tc := range []struct {
		name       string
		duringRead bool
		txid       ltx.TXID
		timestamp  time.Time
	}{
		{name: "initial_open"},
		{name: "mid_read", duringRead: true},
		{name: "txid", duringRead: true, txid: 2},
		{name: "timestamp", duringRead: true, timestamp: time.Now().Add(time.Hour)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			client := &deletingRestoreClient{ReplicaClient: file.NewReplicaClient(t.TempDir()), duringRead: tc.duringRead}
			snapshot := restoreReplanLTX(t, 1, 1, 1)
			delta := restoreReplanLTX(t, 2, 2, 2)
			later := restoreReplanLTX(t, 3, 3, 3)
			if _, err := client.WriteLTXFile(ctx, litestream.SnapshotLevel, 1, 1, bytes.NewReader(snapshot)); err != nil {
				t.Fatal(err)
			}
			if _, err := client.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(delta)); err != nil {
				t.Fatal(err)
			}
			client.promote = func() error {
				if _, err := client.WriteLTXFile(ctx, 1, 2, 2, bytes.NewReader(delta)); err != nil {
					return err
				}
				if _, err := client.WriteLTXFile(ctx, 0, 3, 3, bytes.NewReader(later)); err != nil {
					return err
				}
				return client.DeleteLTXFiles(ctx, []*ltx.FileInfo{{Level: 0, MinTXID: 2, MaxTXID: 2}})
			}
			r := litestream.NewReplicaWithClient(nil, client)
			output := filepath.Join(t.TempDir(), "restore.db")
			if err := r.Restore(ctx, litestream.RestoreOptions{OutputPath: output, TXID: tc.txid, Timestamp: tc.timestamp}); err != nil {
				t.Fatal(err)
			}
			if !client.deleted || !client.openedHigher {
				t.Fatalf("deletion=%t higher-level read=%t", client.deleted, client.openedHigher)
			}
			wantValue := byte(2)
			if tc.txid == 0 && tc.timestamp.IsZero() {
				wantValue = 3
			} else if client.openedLater {
				t.Fatal("restore advanced beyond the original target")
			}
			if tc.duringRead && client.reopenOffset <= ltx.HeaderSize {
				t.Fatalf("reopen offset=%d, expected a partial page read", client.reopenOffset)
			}
			data, err := os.ReadFile(output)
			if err != nil || !bytes.Equal(data, bytes.Repeat([]byte{wantValue}, 4096)) {
				t.Fatalf("restored data mismatch: size=%d err=%v", len(data), err)
			}
		})
	}
}

func restoreReplanLTX(t *testing.T, minTXID, maxTXID ltx.TXID, value byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.EncodeHeader(ltx.Header{Version: ltx.Version, Flags: ltx.HeaderFlagNoChecksum, PageSize: 4096, Commit: 1, MinTXID: minTXID, MaxTXID: maxTXID, Timestamp: time.Now().UnixMilli()}); err != nil {
		t.Fatal(err)
	}
	if err := enc.EncodePage(ltx.PageHeader{Pgno: 1}, bytes.Repeat([]byte{value}, 4096)); err != nil {
		t.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestReplica_RestoreReplanPastTarget(t *testing.T) {
	for _, layout := range []string{"compacted_delta", "replacement_snapshot"} {
		for _, duringRead := range []bool{false, true} {
			for _, mode := range []string{"latest", "txid", "timestamp"} {
				t.Run(fmt.Sprintf("%s/read=%t/%s", layout, duringRead, mode), func(t *testing.T) {
					ctx := context.Background()
					client := &deletingRestoreClient{ReplicaClient: file.NewReplicaClient(t.TempDir()), duringRead: duringRead}
					createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 1)
					createTestLTXFile(t, client, 0, 2, 2)
					level, minTXID := 1, ltx.TXID(2)
					before := "0000000000000001"
					if layout == "replacement_snapshot" {
						level, minTXID = litestream.SnapshotLevel, 1
						before = "none"
					}
					compacted := restoreReplanLTX(t, minTXID, 3, 3)
					client.promote = func() error {
						if _, err := client.WriteLTXFile(ctx, level, minTXID, 3, bytes.NewReader(compacted)); err != nil {
							return err
						}
						deleted := []*ltx.FileInfo{{Level: 0, MinTXID: 2, MaxTXID: 2}}
						if layout == "replacement_snapshot" {
							deleted = append(deleted, &ltx.FileInfo{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 1})
						}
						return client.DeleteLTXFiles(ctx, deleted)
					}
					output := filepath.Join(t.TempDir(), "restore.db")
					opt := litestream.RestoreOptions{OutputPath: output}
					switch mode {
					case "txid":
						opt.TXID = 2
					case "timestamp":
						opt.Timestamp = time.Now().Add(time.Hour)
					}
					restoredTXID, err := litestream.NewReplicaWithClient(nil, client).RestoreWithTXID(ctx, opt)
					if mode == "latest" {
						if restoredTXID != 3 {
							t.Fatalf("restored TXID=%s, want 3", restoredTXID)
						}
						if err != nil {
							t.Fatal(err)
						}
						data, err := os.ReadFile(output)
						if err != nil || !bytes.Equal(data, bytes.Repeat([]byte{3}, 4096)) {
							t.Fatalf("restored data mismatch: size=%d err=%v", len(data), err)
						}
					} else {
						if restoredTXID != 0 {
							t.Fatalf("failed restore reported TXID %s", restoredTXID)
						}
						if !errors.Is(err, litestream.ErrTxNotAvailable) {
							t.Fatalf("error=%v, want unavailable target", err)
						}
						for _, text := range []string{"txid 0000000000000002 is no longer available", "before=" + before, "after=0000000000000003"} {
							if !strings.Contains(err.Error(), text) {
								t.Errorf("error=%v, want %q", err, text)
							}
						}
						if _, err := os.Stat(output); !os.IsNotExist(err) {
							t.Fatalf("partial output remains: %v", err)
						}
					}
					if _, err := os.Stat(output + ".tmp"); !os.IsNotExist(err) {
						t.Fatalf("temporary output remains: %v", err)
					}
				})
			}
		}
	}
}

func TestReplica_RestoreReplanBounded(t *testing.T) {
	for _, failure := range []error{os.ErrNotExist, context.Canceled, errors.New("invalid input")} {
		t.Run(failure.Error(), func(t *testing.T) {
			client := file.NewReplicaClient(t.TempDir())
			createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 1)
			var c mock.ReplicaClient
			c.LTXFilesFunc = client.LTXFiles
			opens := 0
			c.OpenLTXFileFunc = func(context.Context, int, ltx.TXID, ltx.TXID, int64, int64) (io.ReadCloser, error) {
				opens++
				if errors.Is(failure, os.ErrNotExist) || errors.Is(failure, context.Canceled) {
					return nil, failure
				}
				return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte{0xff}, ltx.HeaderSize))), nil
			}
			output := filepath.Join(t.TempDir(), "restore.db")
			err := litestream.NewReplicaWithClient(nil, &c).Restore(context.Background(), litestream.RestoreOptions{OutputPath: output})
			if err == nil {
				t.Fatal("expected failure")
			}
			want := 1
			if errors.Is(failure, os.ErrNotExist) {
				want = 8
			} else if errors.Is(failure, context.Canceled) {
				want = 2
			}
			if opens != want {
				t.Fatalf("opens=%d, want %d", opens, want)
			}
			if errors.Is(failure, os.ErrNotExist) && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("missing not-exist cause: %v", err)
			}
			for _, path := range []string{output, output + ".tmp"} {
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					t.Fatalf("partial output remains: %s: %v", path, err)
				}
			}
		})
	}
}

type deletingRestoreClient struct {
	litestream.ReplicaClient
	duringRead   bool
	deleted      bool
	openedHigher bool
	openedLater  bool
	reopenOffset int64
	promote      func() error
}

func (c *deletingRestoreClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	if level == 1 {
		c.openedHigher = true
	}
	if maxTXID > 2 {
		c.openedLater = true
	}
	if level != 0 || minTXID != 2 {
		return c.ReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
	}
	if offset > 0 {
		c.reopenOffset = offset
	}
	if c.deleted {
		return c.ReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
	}
	if !c.duringRead {
		c.deleted = true
		if err := c.promote(); err != nil {
			return nil, err
		}
		return nil, os.ErrNotExist
	}
	rc, err := c.ReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
	if err != nil {
		return nil, err
	}
	return &deletingRestoreReader{ReadCloser: rc, remaining: ltx.HeaderSize + 16, client: c}, nil
}

type deletingRestoreReader struct {
	io.ReadCloser
	remaining int
	client    *deletingRestoreClient
}

func (r *deletingRestoreReader) Read(p []byte) (int, error) {
	if r.remaining == 0 {
		r.client.deleted = true
		if err := r.client.promote(); err != nil {
			return 0, err
		}
		return 0, io.ErrUnexpectedEOF
	}
	if len(p) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.ReadCloser.Read(p)
	r.remaining -= n
	return n, err
}

type transientOpenFailureClient struct {
	litestream.ReplicaClient
	remainingFailures int
	openCount         int
}

func (c *transientOpenFailureClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	c.openCount++
	if offset == 0 && c.remainingFailures > 0 {
		c.remainingFailures--
		return nil, fmt.Errorf("net/http: TLS handshake timeout")
	}
	return c.ReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
}

func TestReplica_CalcRestorePlan(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	t.Run("SnapshotOnly", func(t *testing.T) {
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			if level == litestream.SnapshotLevel {
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{{
					Level:     litestream.SnapshotLevel,
					MinTXID:   1,
					MaxTXID:   10,
					Size:      1024,
					CreatedAt: time.Now(),
				}}), nil
			}
			return ltx.NewFileInfoSliceIterator(nil), nil
		}

		plan, err := litestream.CalcRestorePlan(context.Background(), r.Client, 10, time.Time{}, r.Logger())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got, want := len(plan), 1; got != want {
			t.Fatalf("n=%d, want %d", got, want)
		}
		if plan[0].MaxTXID != 10 {
			t.Fatalf("expected MaxTXID 10, got %d", plan[0].MaxTXID)
		}
	})

	t.Run("SnapshotAndIncremental", func(t *testing.T) {
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			switch level {
			case litestream.SnapshotLevel:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 5},
					{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 15},
				}), nil
			case 1:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 1, MinTXID: 6, MaxTXID: 7},
					{Level: 1, MinTXID: 8, MaxTXID: 9},
					{Level: 1, MinTXID: 10, MaxTXID: 12},
				}), nil
			case 0:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 0, MinTXID: 7, MaxTXID: 7},
					{Level: 0, MinTXID: 8, MaxTXID: 8},
					{Level: 0, MinTXID: 9, MaxTXID: 9},
					{Level: 0, MinTXID: 10, MaxTXID: 10},
					{Level: 0, MinTXID: 11, MaxTXID: 11},
				}), nil
			default:
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
		}

		plan, err := litestream.CalcRestorePlan(context.Background(), r.Client, 10, time.Time{}, r.Logger())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got, want := len(plan), 4; got != want {
			t.Fatalf("n=%v, want %v", got, want)
		}
		if got, want := *plan[0], (ltx.FileInfo{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 5}); got != want {
			t.Fatalf("plan[0]=%#v, want %#v", got, want)
		}
		if got, want := *plan[1], (ltx.FileInfo{Level: 1, MinTXID: 6, MaxTXID: 7}); got != want {
			t.Fatalf("plan[1]=%#v, want %#v", got, want)
		}
		if got, want := *plan[2], (ltx.FileInfo{Level: 1, MinTXID: 8, MaxTXID: 9}); got != want {
			t.Fatalf("plan[2]=%#v, want %#v", got, want)
		}
		if got, want := *plan[3], (ltx.FileInfo{Level: 0, MinTXID: 10, MaxTXID: 10}); got != want {
			t.Fatalf("plan[2]=%#v, want %#v", got, want)
		}
	})

	t.Run("SelectLongestAcrossLevels", func(t *testing.T) {
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			switch level {
			case litestream.SnapshotLevel:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 5},
				}), nil
			case 2:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 2, MinTXID: 6, MaxTXID: 12},
				}), nil
			case 0:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 0, MinTXID: 6, MaxTXID: 20},
				}), nil
			default:
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
		}

		plan, err := litestream.CalcRestorePlan(context.Background(), r.Client, 20, time.Time{}, r.Logger())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got, want := len(plan), 2; got != want {
			t.Fatalf("n=%v, want %v", got, want)
		}
		if got, want := *plan[0], (ltx.FileInfo{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 5}); got != want {
			t.Fatalf("plan[0]=%#v, want %#v", got, want)
		}
		if got, want := *plan[1], (ltx.FileInfo{Level: 0, MinTXID: 6, MaxTXID: 20}); got != want {
			t.Fatalf("plan[1]=%#v, want %#v", got, want)
		}
	})

	t.Run("GapInLevelResolvedByLowerLevel", func(t *testing.T) {
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			switch level {
			case litestream.SnapshotLevel:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 5},
				}), nil
			case 1:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 1, MinTXID: 6, MaxTXID: 7},
					{Level: 1, MinTXID: 9, MaxTXID: 10},
				}), nil
			case 0:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 0, MinTXID: 8, MaxTXID: 8},
					{Level: 0, MinTXID: 9, MaxTXID: 9},
					{Level: 0, MinTXID: 10, MaxTXID: 10},
				}), nil
			default:
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
		}

		plan, err := litestream.CalcRestorePlan(context.Background(), r.Client, 10, time.Time{}, r.Logger())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got, want := len(plan), 4; got != want {
			t.Fatalf("n=%v, want %v", got, want)
		}
		if got, want := *plan[0], (ltx.FileInfo{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 5}); got != want {
			t.Fatalf("plan[0]=%#v, want %#v", got, want)
		}
		if got, want := *plan[1], (ltx.FileInfo{Level: 1, MinTXID: 6, MaxTXID: 7}); got != want {
			t.Fatalf("plan[1]=%#v, want %#v", got, want)
		}
		if got, want := *plan[2], (ltx.FileInfo{Level: 0, MinTXID: 8, MaxTXID: 8}); got != want {
			t.Fatalf("plan[2]=%#v, want %#v", got, want)
		}
		if got, want := *plan[3], (ltx.FileInfo{Level: 1, MinTXID: 9, MaxTXID: 10}); got != want {
			t.Fatalf("plan[3]=%#v, want %#v", got, want)
		}
	})

	t.Run("SkipsDuplicateRangesAcrossLevels", func(t *testing.T) {
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			switch level {
			case litestream.SnapshotLevel:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 1},
				}), nil
			case 1:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 1, MinTXID: 1, MaxTXID: 1},
				}), nil
			case 0:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 0, MinTXID: 1, MaxTXID: 1},
				}), nil
			default:
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
		}

		plan, err := litestream.CalcRestorePlan(context.Background(), r.Client, 1, time.Time{}, r.Logger())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got, want := len(plan), 1; got != want {
			t.Fatalf("n=%v, want %v", got, want)
		}
		if got, want := *plan[0], (ltx.FileInfo{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 1}); got != want {
			t.Fatalf("plan[0]=%#v, want %#v", got, want)
		}
	})

	// Issue #847: When a level has overlapping files where a larger compacted file
	// covers a smaller file's entire range, the smaller file should be skipped
	// rather than causing a non-contiguous error.
	t.Run("OverlappingFilesWithinLevel", func(t *testing.T) {
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			switch level {
			case litestream.SnapshotLevel:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 5},
				}), nil
			case 2:
				// Simulates issue #847: Files are sorted by MinTXID (filename order).
				// File 1 is a large compacted file covering 1-100.
				// File 2 is a smaller file covering 50-60, which is fully within file 1's range.
				// Before the fix, file 2 would pass the filter (MaxTXID 60 > infos.MaxTXID() 5)
				// but then fail the contiguity check after file 1 is added.
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 2, MinTXID: 1, MaxTXID: 100},
					{Level: 2, MinTXID: 50, MaxTXID: 60},
				}), nil
			default:
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
		}

		plan, err := litestream.CalcRestorePlan(context.Background(), r.Client, 100, time.Time{}, r.Logger())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		// Plan should contain only snapshot and the large file, not the smaller overlapping file
		if got, want := len(plan), 2; got != want {
			t.Fatalf("n=%d, want %d", got, want)
		}
		if got, want := *plan[0], (ltx.FileInfo{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 5}); got != want {
			t.Fatalf("plan[0]=%#v, want %#v", got, want)
		}
		if got, want := *plan[1], (ltx.FileInfo{Level: 2, MinTXID: 1, MaxTXID: 100}); got != want {
			t.Fatalf("plan[1]=%#v, want %#v", got, want)
		}
	})

	t.Run("ErrTxNotAvailable", func(t *testing.T) {
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			switch level {
			case litestream.SnapshotLevel:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 10},
				}), nil
			default:
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
		}

		_, err := litestream.CalcRestorePlan(context.Background(), r.Client, 5, time.Time{}, r.Logger())
		if !errors.Is(err, litestream.ErrTxNotAvailable) {
			t.Fatalf("expected ErrTxNotAvailable, got %v", err)
		}
	})

	t.Run("ErrNoFiles", func(t *testing.T) {
		var c mock.ReplicaClient
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			return ltx.NewFileInfoSliceIterator(nil), nil
		}
		r := litestream.NewReplicaWithClient(db, &c)

		_, err := litestream.CalcRestorePlan(context.Background(), r.Client, 5, time.Time{}, r.Logger())
		if !errors.Is(err, litestream.ErrTxNotAvailable) {
			t.Fatalf("expected ErrTxNotAvailable, got %v", err)
		}
	})

	t.Run("TimestampGapFails", func(t *testing.T) {
		base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			switch level {
			case litestream.SnapshotLevel:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 1, CreatedAt: base},
				}), nil
			case 0:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 0, MinTXID: 1, MaxTXID: 1, CreatedAt: base},
					{Level: 0, MinTXID: 2, MaxTXID: 2, CreatedAt: base.Add(1 * time.Minute)},
					{Level: 0, MinTXID: 3, MaxTXID: 3, CreatedAt: base.Add(2 * time.Minute)},
					{Level: 0, MinTXID: 4, MaxTXID: 4, CreatedAt: base.Add(3 * time.Minute)},
					// TXID 5 missing
					{Level: 0, MinTXID: 6, MaxTXID: 6, CreatedAt: base.Add(5 * time.Minute)},
					{Level: 0, MinTXID: 7, MaxTXID: 7, CreatedAt: base.Add(6 * time.Minute)},
					{Level: 0, MinTXID: 8, MaxTXID: 8, CreatedAt: base.Add(7 * time.Minute)},
				}), nil
			default:
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
		}

		for _, target := range []time.Time{base.Add(7 * time.Minute), base.Add(10 * time.Minute)} {
			_, err := litestream.CalcRestorePlan(t.Context(), r.Client, 0, target, r.Logger())
			if err == nil {
				t.Fatalf("expected non-contiguous error for timestamp %v, got nil", target)
			}
			want := "non-contiguous ltx files: have up to 0000000000000004 but next file starts at 0000000000000006"
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("err=%q, want substring %q", err.Error(), want)
			}
		}
	})

	t.Run("TimestampGapSingleFileAtExactTimestampFails", func(t *testing.T) {
		base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			switch level {
			case litestream.SnapshotLevel:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 1, CreatedAt: base},
				}), nil
			case 0:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 0, MinTXID: 2, MaxTXID: 2, CreatedAt: base.Add(1 * time.Minute)},
					{Level: 0, MinTXID: 3, MaxTXID: 3, CreatedAt: base.Add(2 * time.Minute)},
					{Level: 0, MinTXID: 4, MaxTXID: 4, CreatedAt: base.Add(3 * time.Minute)},
					// TXID 5 missing; TXID 6 exists at exact target timestamp.
					{Level: 0, MinTXID: 6, MaxTXID: 6, CreatedAt: base.Add(5 * time.Minute)},
				}), nil
			default:
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
		}

		_, err := litestream.CalcRestorePlan(t.Context(), r.Client, 0, base.Add(5*time.Minute), r.Logger())
		if err == nil {
			t.Fatal("expected non-contiguous error, got nil")
		}
		want := "non-contiguous ltx files: have up to 0000000000000004 but next file starts at 0000000000000006"
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("err=%q, want substring %q", err.Error(), want)
		}
	})

	t.Run("TimestampHealthyStopBeforeFutureFiles", func(t *testing.T) {
		base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			switch level {
			case litestream.SnapshotLevel:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 1, CreatedAt: base},
				}), nil
			case 0:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 0, MinTXID: 2, MaxTXID: 2, CreatedAt: base.Add(1 * time.Minute)},
					{Level: 0, MinTXID: 3, MaxTXID: 3, CreatedAt: base.Add(2 * time.Minute)},
					{Level: 0, MinTXID: 4, MaxTXID: 4, CreatedAt: base.Add(3 * time.Minute)},
					{Level: 0, MinTXID: 5, MaxTXID: 5, CreatedAt: base.Add(4 * time.Minute)},
					{Level: 0, MinTXID: 6, MaxTXID: 6, CreatedAt: base.Add(5 * time.Minute)},
				}), nil
			default:
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
		}

		plan, err := litestream.CalcRestorePlan(t.Context(), r.Client, 0, base.Add(2*time.Minute+30*time.Second), r.Logger())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got, want := len(plan), 3; got != want {
			t.Fatalf("len(plan)=%d, want %d", got, want)
		}
		if got, want := plan[len(plan)-1].MaxTXID, ltx.TXID(3); got != want {
			t.Fatalf("maxTXID=%s, want %s", got, want)
		}
	})

	t.Run("TimestampGapAfterTargetSucceeds", func(t *testing.T) {
		base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			switch level {
			case litestream.SnapshotLevel:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 1, CreatedAt: base},
				}), nil
			case 0:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 0, MinTXID: 2, MaxTXID: 2, CreatedAt: base.Add(1 * time.Minute)},
					{Level: 0, MinTXID: 3, MaxTXID: 3, CreatedAt: base.Add(2 * time.Minute)},
					{Level: 0, MinTXID: 4, MaxTXID: 4, CreatedAt: base.Add(3 * time.Minute)},
					// TXID 5 missing
					{Level: 0, MinTXID: 6, MaxTXID: 6, CreatedAt: base.Add(5 * time.Minute)},
				}), nil
			default:
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
		}

		// Target before TXID 4 (gap is strictly after target).
		plan, err := litestream.CalcRestorePlan(t.Context(), r.Client, 0, base.Add(2*time.Minute+30*time.Second), r.Logger())
		if err != nil {
			t.Fatalf("unexpected error before gap: %v", err)
		}
		if got, want := plan[len(plan)-1].MaxTXID, ltx.TXID(3); got != want {
			t.Fatalf("maxTXID=%s, want %s", got, want)
		}

		// Target after TXID 4 but strictly before TXID 6.
		plan, err = litestream.CalcRestorePlan(t.Context(), r.Client, 0, base.Add(4*time.Minute), r.Logger())
		if err != nil {
			t.Fatalf("unexpected error between TXID 4 and TXID 6: %v", err)
		}
		if got, want := plan[len(plan)-1].MaxTXID, ltx.TXID(4); got != want {
			t.Fatalf("maxTXID=%s, want %s", got, want)
		}
	})

	t.Run("TimestampBridgedByCompactedLevelAfterL0Retention", func(t *testing.T) {
		base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			switch level {
			case litestream.SnapshotLevel:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 1, CreatedAt: base},
				}), nil
			case 1:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 1, MinTXID: 2, MaxTXID: 4, CreatedAt: base.Add(3 * time.Minute)},
					// L1 covers 5..8, created after target timestamp.
					{Level: 1, MinTXID: 5, MaxTXID: 8, CreatedAt: base.Add(8 * time.Minute)},
				}), nil
			case 0:
				// L0(5) expired via EnforceL0Retention while L0(6..7) are still retained.
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 0, MinTXID: 6, MaxTXID: 6, CreatedAt: base.Add(5 * time.Minute)},
					{Level: 0, MinTXID: 7, MaxTXID: 7, CreatedAt: base.Add(6 * time.Minute)},
				}), nil
			default:
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
		}

		plan, err := litestream.CalcRestorePlan(t.Context(), r.Client, 0, base.Add(7*time.Minute), r.Logger())
		if err != nil {
			t.Fatalf("unexpected error on healthy compacted replica: %v", err)
		}
		if got, want := len(plan), 2; got != want {
			t.Fatalf("len(plan)=%d, want %d", got, want)
		}
		if got, want := plan[len(plan)-1].MaxTXID, ltx.TXID(4); got != want {
			t.Fatalf("maxTXID=%s, want %s", got, want)
		}
	})

	t.Run("TimestampBridgedByConsecutiveAndOverlappingCompactedLevels", func(t *testing.T) {
		base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		for _, tc := range []struct {
			name string
			l2   []*ltx.FileInfo
			l1   []*ltx.FileInfo
			l0   []*ltx.FileInfo
		}{
			{
				name: "ConsecutiveHigherLevelFiles",
				l1: []*ltx.FileInfo{
					{Level: 1, MinTXID: 5, MaxTXID: 8, CreatedAt: base.Add(7 * time.Minute)},
					{Level: 1, MinTXID: 9, MaxTXID: 12, CreatedAt: base.Add(8 * time.Minute)},
				},
				l0: []*ltx.FileInfo{
					// L0(5..9) purged by retention; L0(10) retained at exact target timestamp.
					{Level: 0, MinTXID: 10, MaxTXID: 10, CreatedAt: base.Add(7 * time.Minute)},
				},
			},
			{
				name: "OverlappingHigherLevelFiles",
				l2: []*ltx.FileInfo{
					{Level: 2, MinTXID: 5, MaxTXID: 8, CreatedAt: base.Add(8 * time.Minute)},
				},
				l1: []*ltx.FileInfo{
					{Level: 1, MinTXID: 6, MaxTXID: 12, CreatedAt: base.Add(8 * time.Minute)},
				},
				l0: []*ltx.FileInfo{
					{Level: 0, MinTXID: 10, MaxTXID: 10, CreatedAt: base.Add(7 * time.Minute)},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var c mock.ReplicaClient
				r := litestream.NewReplicaWithClient(db, &c)
				c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
					switch level {
					case litestream.SnapshotLevel:
						return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
							{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 4, CreatedAt: base},
						}), nil
					case 2:
						return ltx.NewFileInfoSliceIterator(tc.l2), nil
					case 1:
						return ltx.NewFileInfoSliceIterator(tc.l1), nil
					case 0:
						return ltx.NewFileInfoSliceIterator(tc.l0), nil
					default:
						return ltx.NewFileInfoSliceIterator(nil), nil
					}
				}

				plan, err := litestream.CalcRestorePlan(t.Context(), r.Client, 0, base.Add(7*time.Minute), r.Logger())
				if err != nil {
					t.Fatalf("unexpected error on healthy bridged replica: %v", err)
				}
				if got, want := len(plan), 1; got != want {
					t.Fatalf("len(plan)=%d, want %d", got, want)
				}
				if got, want := plan[0].MaxTXID, ltx.TXID(4); got != want {
					t.Fatalf("maxTXID=%s, want %s", got, want)
				}
			})
		}
	})

	t.Run("TimestampGapBeyondCompactedRangeFails", func(t *testing.T) {
		base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		for _, tc := range []struct {
			name     string
			l1       []*ltx.FileInfo
			l0       []*ltx.FileInfo
			targetTS time.Time
			wantErr  string
		}{
			{
				name: "SkewedTimestampsAfterMissingTXID",
				l0: []*ltx.FileInfo{
					{Level: 0, MinTXID: 6, MaxTXID: 6, CreatedAt: base.Add(10 * time.Minute)},
					{Level: 0, MinTXID: 7, MaxTXID: 7, CreatedAt: base.Add(6 * time.Minute)},
					{Level: 0, MinTXID: 8, MaxTXID: 8, CreatedAt: base.Add(7 * time.Minute)},
				},
				targetTS: base.Add(7 * time.Minute),
				wantErr:  "non-contiguous ltx files: have up to 0000000000000004 but next file starts at 0000000000000007",
			},
			{
				name: "SkewedTimestampsAfterFutureCompactedBridge",
				l1: []*ltx.FileInfo{
					{Level: 1, MinTXID: 5, MaxTXID: 6, CreatedAt: base.Add(8 * time.Minute)},
					{Level: 1, MinTXID: 7, MaxTXID: 8, CreatedAt: base.Add(9 * time.Minute)},
				},
				l0: []*ltx.FileInfo{
					{Level: 0, MinTXID: 9, MaxTXID: 9, CreatedAt: base.Add(10 * time.Minute)},
					{Level: 0, MinTXID: 11, MaxTXID: 11, CreatedAt: base.Add(7 * time.Minute)},
				},
				targetTS: base.Add(7 * time.Minute),
				wantErr:  "non-contiguous ltx files: have up to 0000000000000009 but next file starts at 000000000000000b",
			},
			{
				name: "FileAtExactTargetTimestamp",
				l1: []*ltx.FileInfo{
					{Level: 1, MinTXID: 5, MaxTXID: 8, CreatedAt: base.Add(8 * time.Minute)},
				},
				l0: []*ltx.FileInfo{
					{Level: 0, MinTXID: 6, MaxTXID: 6, CreatedAt: base.Add(5 * time.Minute)},
					{Level: 0, MinTXID: 10, MaxTXID: 10, CreatedAt: base.Add(8 * time.Minute)},
				},
				targetTS: base.Add(8 * time.Minute),
				wantErr:  "non-contiguous ltx files: have up to 0000000000000008 but next file starts at 000000000000000a",
			},
			{
				name: "MetadataFallbackOrClockSkewFileBeforeTargetTimestamp",
				l1: []*ltx.FileInfo{
					{Level: 1, MinTXID: 5, MaxTXID: 8, CreatedAt: base.Add(8 * time.Minute)},
				},
				l0: []*ltx.FileInfo{
					{Level: 0, MinTXID: 6, MaxTXID: 6, CreatedAt: base.Add(5 * time.Minute)},
					{Level: 0, MinTXID: 10, MaxTXID: 10, CreatedAt: base.Add(6 * time.Minute)},
				},
				targetTS: base.Add(7 * time.Minute),
				wantErr:  "non-contiguous ltx files: have up to 0000000000000008 but next file starts at 000000000000000a",
			},
			{
				name: "ContiguousFileAtBoundaryFollowedByGapAtTargetTimestamp",
				l1: []*ltx.FileInfo{
					{Level: 1, MinTXID: 5, MaxTXID: 8, CreatedAt: base.Add(7 * time.Minute)},
				},
				l0: []*ltx.FileInfo{
					{Level: 0, MinTXID: 9, MaxTXID: 9, CreatedAt: base.Add(7 * time.Minute)},
					// TXID 10 missing across all levels; TXID 11 at target timestamp.
					{Level: 0, MinTXID: 11, MaxTXID: 11, CreatedAt: base.Add(7 * time.Minute)},
				},
				targetTS: base.Add(7 * time.Minute),
				wantErr:  "non-contiguous ltx files: have up to 0000000000000009 but next file starts at 000000000000000b",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var c mock.ReplicaClient
				r := litestream.NewReplicaWithClient(db, &c)
				c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
					switch level {
					case litestream.SnapshotLevel:
						return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
							{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 4, CreatedAt: base},
						}), nil
					case 1:
						return ltx.NewFileInfoSliceIterator(tc.l1), nil
					case 0:
						return ltx.NewFileInfoSliceIterator(tc.l0), nil
					default:
						return ltx.NewFileInfoSliceIterator(nil), nil
					}
				}

				_, err := litestream.CalcRestorePlan(t.Context(), r.Client, 0, tc.targetTS, r.Logger())
				if err == nil {
					t.Fatalf("expected non-contiguous error, got nil")
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err=%q, want substring %q", err.Error(), tc.wantErr)
				}
			})
		}
	})

	t.Run("TimestampGapAcrossLevelsReportsLowestNextTXID", func(t *testing.T) {
		base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			switch level {
			case litestream.SnapshotLevel:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 1, CreatedAt: base},
				}), nil
			case 1:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 1, MinTXID: 10, MaxTXID: 12, CreatedAt: base.Add(8 * time.Minute)},
				}), nil
			case 0:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 0, MinTXID: 2, MaxTXID: 4, CreatedAt: base.Add(3 * time.Minute)},
					// TXID 5 missing across all levels.
					{Level: 0, MinTXID: 6, MaxTXID: 6, CreatedAt: base.Add(5 * time.Minute)},
				}), nil
			default:
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
		}

		_, err := litestream.CalcRestorePlan(t.Context(), r.Client, 0, base.Add(9*time.Minute), r.Logger())
		if err == nil {
			t.Fatal("expected non-contiguous error, got nil")
		}
		want := "non-contiguous ltx files: have up to 0000000000000004 but next file starts at 0000000000000006"
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("err=%q, want substring %q", err.Error(), want)
		}
	})

	t.Run("TimestampDoesNotDrainFuturePages", func(t *testing.T) {
		base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		var l0NextCalls int
		l0Files := make([]*ltx.FileInfo, 0, 100)
		for i := range 100 {
			txid := ltx.TXID(6 + i)
			l0Files = append(l0Files, &ltx.FileInfo{
				Level:     0,
				MinTXID:   txid,
				MaxTXID:   txid,
				CreatedAt: base.Add(time.Duration(8+i) * time.Minute),
			})
		}

		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			switch level {
			case litestream.SnapshotLevel:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 4, CreatedAt: base},
				}), nil
			case 1:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 1, MinTXID: 5, MaxTXID: 105, CreatedAt: base.Add(110 * time.Minute)},
				}), nil
			case 0:
				return &countingFileIterator{
					FileIterator: ltx.NewFileInfoSliceIterator(l0Files),
					nextCalls:    &l0NextCalls,
				}, nil
			default:
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
		}

		plan, err := litestream.CalcRestorePlan(t.Context(), r.Client, 0, base.Add(7*time.Minute), r.Logger())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got, want := len(plan), 1; got != want {
			t.Fatalf("len(plan)=%d, want %d", got, want)
		}
		if l0NextCalls > 1 {
			t.Fatalf("l0 iterator drained %d items after target timestamp, want <= 1", l0NextCalls)
		}
	})
}

type countingFileIterator struct {
	ltx.FileIterator
	nextCalls *int
}

func (c *countingFileIterator) Next() bool {
	*c.nextCalls++
	return c.FileIterator.Next()
}

func TestReplica_Restore_MissingLTXFile(t *testing.T) {
	ctx := t.Context()
	c := file.NewReplicaClient(t.TempDir())

	dbPath := filepath.Join(t.TempDir(), "db")
	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	db := testingutil.NewDB(t, dbPath)
	db.MonitorInterval = 0
	db.Replica = litestream.NewReplicaWithClient(db, c)
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(ctx) }()

	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER)`); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 8; i++ {
		if _, err := sqldb.Exec(`INSERT INTO t VALUES (?)`, i); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		} else if err := db.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if i == 1 {
			if _, err := db.Snapshot(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}

	// Remove TXID 5 (only L0 holds it).
	if err := c.DeleteLTXFiles(ctx, []*ltx.FileInfo{{Level: 0, MinTXID: 5, MaxTXID: 5}}); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name    string
		opt     litestream.RestoreOptions
		wantErr string
	}{
		{
			name:    "latest",
			opt:     litestream.RestoreOptions{},
			wantErr: "non-contiguous ltx files: have up to 0000000000000004 but next file starts at 0000000000000006",
		},
		{
			name:    "txid",
			opt:     litestream.RestoreOptions{TXID: 8},
			wantErr: "txid 0000000000000008 unavailable",
		},
		{
			name:    "timestamp",
			opt:     litestream.RestoreOptions{Timestamp: time.Now().Add(time.Hour)},
			wantErr: "non-contiguous ltx files: have up to 0000000000000004 but next file starts at 0000000000000006",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := tc.opt
			opt.OutputPath = filepath.Join(t.TempDir(), "restored.db")
			err := litestream.NewReplicaWithClient(nil, c).Restore(ctx, opt)
			if err == nil {
				t.Fatalf("restore (%s) succeeded across missing LTX file, want error", tc.name)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("restore (%s) err=%q, want substring %q", tc.name, err.Error(), tc.wantErr)
			}
		})
	}
}

func TestReplica_TimeBounds(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	t.Run("Level0Only", func(t *testing.T) {
		now := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			if level == 0 {
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 0, MinTXID: 1, MaxTXID: 1, CreatedAt: now},
					{Level: 0, MinTXID: 2, MaxTXID: 2, CreatedAt: now.Add(time.Hour)},
					{Level: 0, MinTXID: 3, MaxTXID: 3, CreatedAt: now.Add(2 * time.Hour)},
				}), nil
			}
			return ltx.NewFileInfoSliceIterator(nil), nil
		}

		createdAt, updatedAt, err := r.TimeBounds(context.Background())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !createdAt.Equal(now) {
			t.Fatalf("createdAt=%v, want %v", createdAt, now)
		}
		if want := now.Add(2 * time.Hour); !updatedAt.Equal(want) {
			t.Fatalf("updatedAt=%v, want %v", updatedAt, want)
		}
	})

	t.Run("SnapshotOnly", func(t *testing.T) {
		now := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			if level == litestream.SnapshotLevel {
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 10, CreatedAt: now},
				}), nil
			}
			return ltx.NewFileInfoSliceIterator(nil), nil
		}

		createdAt, updatedAt, err := r.TimeBounds(context.Background())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !createdAt.Equal(now) {
			t.Fatalf("createdAt=%v, want %v", createdAt, now)
		}
		if !updatedAt.Equal(now) {
			t.Fatalf("updatedAt=%v, want %v", updatedAt, now)
		}
	})

	t.Run("SnapshotAndLevel0", func(t *testing.T) {
		snapshotTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
		l0Time := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			switch level {
			case litestream.SnapshotLevel:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 10, CreatedAt: snapshotTime},
				}), nil
			case 0:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 0, MinTXID: 11, MaxTXID: 11, CreatedAt: l0Time},
				}), nil
			default:
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
		}

		createdAt, updatedAt, err := r.TimeBounds(context.Background())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !createdAt.Equal(snapshotTime) {
			t.Fatalf("createdAt=%v, want %v", createdAt, snapshotTime)
		}
		if !updatedAt.Equal(l0Time) {
			t.Fatalf("updatedAt=%v, want %v", updatedAt, l0Time)
		}
	})

	t.Run("MultipleCompactionLevels", func(t *testing.T) {
		snapshotTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
		l2Time := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
		l0Time := time.Date(2024, 1, 3, 0, 0, 0, 0, time.UTC)
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			switch level {
			case litestream.SnapshotLevel:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 5, CreatedAt: snapshotTime},
				}), nil
			case 2:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 2, MinTXID: 6, MaxTXID: 8, CreatedAt: l2Time},
				}), nil
			case 0:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 0, MinTXID: 9, MaxTXID: 9, CreatedAt: l0Time},
				}), nil
			default:
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
		}

		createdAt, updatedAt, err := r.TimeBounds(context.Background())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !createdAt.Equal(snapshotTime) {
			t.Fatalf("createdAt=%v, want %v", createdAt, snapshotTime)
		}
		if !updatedAt.Equal(l0Time) {
			t.Fatalf("updatedAt=%v, want %v", updatedAt, l0Time)
		}
	})

	t.Run("NoFiles", func(t *testing.T) {
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			return ltx.NewFileInfoSliceIterator(nil), nil
		}

		createdAt, updatedAt, err := r.TimeBounds(context.Background())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !createdAt.IsZero() {
			t.Fatalf("createdAt=%v, want zero", createdAt)
		}
		if !updatedAt.IsZero() {
			t.Fatalf("updatedAt=%v, want zero", updatedAt)
		}
	})

	t.Run("ErrorOnLevel", func(t *testing.T) {
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		errTest := errors.New("test error")
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			if level == 3 {
				return nil, errTest
			}
			return ltx.NewFileInfoSliceIterator(nil), nil
		}

		_, _, err := r.TimeBounds(context.Background())
		if !errors.Is(err, errTest) {
			t.Fatalf("expected test error, got %v", err)
		}
	})
}

func TestReplica_CalcRestoreTarget(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	t.Run("TimestampInSnapshotRange", func(t *testing.T) {
		snapshotTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
		l0Time := time.Date(2024, 1, 10, 0, 0, 0, 0, time.UTC)
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			switch level {
			case litestream.SnapshotLevel:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 10, CreatedAt: snapshotTime},
				}), nil
			case 0:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 0, MinTXID: 11, MaxTXID: 11, CreatedAt: l0Time},
				}), nil
			default:
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
		}

		ts := time.Date(2024, 1, 5, 0, 0, 0, 0, time.UTC)
		updatedAt, err := r.CalcRestoreTarget(context.Background(), litestream.RestoreOptions{Timestamp: ts})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !updatedAt.Equal(l0Time) {
			t.Fatalf("updatedAt=%v, want %v", updatedAt, l0Time)
		}
	})

	t.Run("TimestampBeforeAllFiles", func(t *testing.T) {
		snapshotTime := time.Date(2024, 1, 5, 0, 0, 0, 0, time.UTC)
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			switch level {
			case litestream.SnapshotLevel:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 10, CreatedAt: snapshotTime},
				}), nil
			default:
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
		}

		ts := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
		_, err := r.CalcRestoreTarget(context.Background(), litestream.RestoreOptions{Timestamp: ts})
		if err == nil || err.Error() != "timestamp does not exist" {
			t.Fatalf("expected 'timestamp does not exist', got %v", err)
		}
	})

	t.Run("TimestampAfterAllFiles", func(t *testing.T) {
		snapshotTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			switch level {
			case litestream.SnapshotLevel:
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 10, CreatedAt: snapshotTime},
				}), nil
			default:
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
		}

		ts := time.Date(2024, 12, 31, 0, 0, 0, 0, time.UTC)
		_, err := r.CalcRestoreTarget(context.Background(), litestream.RestoreOptions{Timestamp: ts})
		if err == nil || err.Error() != "timestamp does not exist" {
			t.Fatalf("expected 'timestamp does not exist', got %v", err)
		}
	})

	t.Run("NoTimestamp", func(t *testing.T) {
		now := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(db, &c)
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			if level == 0 {
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{
					{Level: 0, MinTXID: 1, MaxTXID: 1, CreatedAt: now},
					{Level: 0, MinTXID: 2, MaxTXID: 2, CreatedAt: now.Add(time.Hour)},
				}), nil
			}
			return ltx.NewFileInfoSliceIterator(nil), nil
		}

		updatedAt, err := r.CalcRestoreTarget(context.Background(), litestream.RestoreOptions{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if want := now.Add(time.Hour); !updatedAt.Equal(want) {
			t.Fatalf("updatedAt=%v, want %v", updatedAt, want)
		}
	})
}

func TestReplica_Restore_InvalidFileSize(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	t.Run("EmptyFile", func(t *testing.T) {
		var c mock.ReplicaClient
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			if level == litestream.SnapshotLevel {
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{{
					Level:     litestream.SnapshotLevel,
					MinTXID:   1,
					MaxTXID:   10,
					Size:      0, // Empty file - this should cause an error
					CreatedAt: time.Now(),
				}}), nil
			}
			return ltx.NewFileInfoSliceIterator(nil), nil
		}

		r := litestream.NewReplicaWithClient(db, &c)
		outputPath := t.TempDir() + "/restored.db"

		err := r.Restore(context.Background(), litestream.RestoreOptions{
			OutputPath: outputPath,
		})
		if err == nil {
			t.Fatal("expected error for empty file, got nil")
		}
		if !strings.Contains(err.Error(), "invalid ltx file") {
			t.Fatalf("expected 'invalid ltx file' error, got: %v", err)
		}
	})

	t.Run("TruncatedFile", func(t *testing.T) {
		var c mock.ReplicaClient
		c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			if level == litestream.SnapshotLevel {
				return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{{
					Level:     litestream.SnapshotLevel,
					MinTXID:   1,
					MaxTXID:   10,
					Size:      50, // Less than ltx.HeaderSize (100) - should cause an error
					CreatedAt: time.Now(),
				}}), nil
			}
			return ltx.NewFileInfoSliceIterator(nil), nil
		}

		r := litestream.NewReplicaWithClient(db, &c)
		outputPath := t.TempDir() + "/restored.db"

		err := r.Restore(context.Background(), litestream.RestoreOptions{
			OutputPath: outputPath,
		})
		if err == nil {
			t.Fatal("expected error for truncated file, got nil")
		}
		if !strings.Contains(err.Error(), "invalid ltx file") {
			t.Fatalf("expected 'invalid ltx file' error, got: %v", err)
		}
	})
}

func TestReplica_Restore_RemovesTempFileOnFailure(t *testing.T) {
	invalidLTX := bytes.Repeat([]byte{0xff}, ltx.HeaderSize)

	var c mock.ReplicaClient
	c.LTXFilesFunc = func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
		if level == litestream.SnapshotLevel {
			return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{{
				Level:     litestream.SnapshotLevel,
				MinTXID:   1,
				MaxTXID:   1,
				Size:      int64(len(invalidLTX)),
				CreatedAt: time.Now(),
			}}), nil
		}
		return ltx.NewFileInfoSliceIterator(nil), nil
	}
	c.OpenLTXFileFunc = func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(invalidLTX)), nil
	}

	r := litestream.NewReplicaWithClient(nil, &c)
	outputPath := filepath.Join(t.TempDir(), "restored.db")

	err := r.Restore(context.Background(), litestream.RestoreOptions{OutputPath: outputPath})
	if err == nil {
		t.Fatal("expected restore error")
	}

	if _, err := os.Stat(outputPath + ".tmp"); !os.IsNotExist(err) {
		t.Fatalf("expected temp restore file to be removed, err=%v", err)
	}
}

func TestReplica_ContextCancellationNoLogs(t *testing.T) {
	// This test verifies that context cancellation errors are not logged during shutdown.
	// The fix for issue #235 ensures that context.Canceled and context.DeadlineExceeded
	// errors are filtered out in monitor functions to avoid spurious log messages.

	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	// Create a buffer to capture log output
	var logBuffer bytes.Buffer

	// Create a custom logger that writes to our buffer
	db.Logger = slog.New(slog.NewTextHandler(&logBuffer, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))

	// First, let's trigger a normal sync to ensure the DB is initialized
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Create a replica with a mock client that simulates context cancellation during Sync
	syncCount := 0
	mockClient := &mock.ReplicaClient{
		LTXFilesFunc: func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			syncCount++
			// First calcPos calls (L1, L0, L9) succeed, then block until canceled.
			if syncCount <= 3 {
				// Return an empty iterator
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
			// After initial syncs, act like a request in flight at shutdown:
			// block until the replica's context is cancelled, then return its
			// error (context.Canceled).
			<-ctx.Done()
			return nil, ctx.Err()
		},
		WriteLTXFileFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
			// Always succeed for writes to allow normal operation
			return &ltx.FileInfo{
				Level:     level,
				MinTXID:   minTXID,
				MaxTXID:   maxTXID,
				CreatedAt: time.Now(),
			}, nil
		},
	}

	r := litestream.NewReplicaWithClient(db, mockClient)
	r.SyncInterval = 50 * time.Millisecond // Short interval for testing

	// Start the replica monitoring in a goroutine
	ctx, cancel := context.WithCancel(context.Background())

	if err := r.Start(ctx); err != nil {
		t.Fatalf("failed to start replica: %v", err)
	}

	// Give the monitor time to run several sync cycles
	// This ensures we get both successful syncs and context cancellation errors
	time.Sleep(200 * time.Millisecond)

	// Cancel the context to trigger shutdown
	cancel()

	// Stop the replica and wait for it to finish
	if err := r.Stop(true); err != nil {
		t.Fatalf("failed to stop replica: %v", err)
	}

	// Check the logs
	logs := logBuffer.String()

	// We should have some debug logs from successful operations
	if !strings.Contains(logs, "replica sync") {
		t.Errorf("expected 'replica sync' in logs but didn't find it; logs:\n%s", logs)
	}

	// But we should NOT have "monitor error" with "context canceled"
	if strings.Contains(logs, "monitor error") && strings.Contains(logs, "context canceled") {
		t.Errorf("found 'monitor error' with 'context canceled' in logs when it should be filtered:\n%s", logs)
	}

	// The test passes if context.Canceled errors were properly filtered
}

func TestReplica_ValidateLevel(t *testing.T) {
	t.Run("ValidContiguousFiles", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		replica := litestream.NewReplicaWithClient(nil, client)

		// Create contiguous files: 1-2, 3-5, 6-10
		createTestLTXFile(t, client, 1, 1, 2)
		createTestLTXFile(t, client, 1, 3, 5)
		createTestLTXFile(t, client, 1, 6, 10)

		errs, err := replica.ValidateLevel(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(errs) != 0 {
			t.Errorf("expected no errors for contiguous files, got %d: %v", len(errs), errs)
		}
	})

	t.Run("EmptyLevel", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		replica := litestream.NewReplicaWithClient(nil, client)

		errs, err := replica.ValidateLevel(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(errs) != 0 {
			t.Errorf("expected no errors for empty level, got %d", len(errs))
		}
	})

	t.Run("SingleFile", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		replica := litestream.NewReplicaWithClient(nil, client)

		createTestLTXFile(t, client, 1, 1, 5)

		errs, err := replica.ValidateLevel(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(errs) != 0 {
			t.Errorf("expected no errors for single file, got %d", len(errs))
		}
	})

	t.Run("GapDetected", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		replica := litestream.NewReplicaWithClient(nil, client)

		// Create files with a gap (missing TXID 3-4)
		createTestLTXFile(t, client, 1, 1, 2)
		createTestLTXFile(t, client, 1, 5, 7)

		errs, err := replica.ValidateLevel(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(errs) != 1 {
			t.Fatalf("expected 1 error, got %d", len(errs))
		}
		if errs[0].Type != "gap" {
			t.Errorf("expected gap error, got %q", errs[0].Type)
		}
		if errs[0].Level != 1 {
			t.Errorf("expected level 1, got %d", errs[0].Level)
		}
	})

	t.Run("OverlapDetected", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		replica := litestream.NewReplicaWithClient(nil, client)

		// Create overlapping files
		createTestLTXFile(t, client, 1, 1, 5)
		createTestLTXFile(t, client, 1, 3, 7)

		errs, err := replica.ValidateLevel(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(errs) != 1 {
			t.Fatalf("expected 1 error, got %d", len(errs))
		}
		if errs[0].Type != "overlap" {
			t.Errorf("expected overlap error, got %q", errs[0].Type)
		}
	})

	t.Run("MultipleErrors", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		replica := litestream.NewReplicaWithClient(nil, client)

		// Create files with multiple issues: gap then overlap
		createTestLTXFile(t, client, 1, 1, 2)
		createTestLTXFile(t, client, 1, 5, 10) // gap at 3-4
		createTestLTXFile(t, client, 1, 8, 12) // overlap at 8-10

		errs, err := replica.ValidateLevel(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(errs) != 2 {
			t.Fatalf("expected 2 errors, got %d", len(errs))
		}
		if errs[0].Type != "gap" {
			t.Errorf("expected first error to be gap, got %q", errs[0].Type)
		}
		if errs[1].Type != "overlap" {
			t.Errorf("expected second error to be overlap, got %q", errs[1].Type)
		}
	})
}
func TestReplica_RestoreV3(t *testing.T) {
	t.Run("SnapshotOnly", func(t *testing.T) {
		ctx := context.Background()
		tmpDir := t.TempDir()
		replicaDir := t.TempDir()

		// Create a v0.3.x backup structure with a snapshot
		gen := "0123456789abcdef"
		createV3Backup(t, replicaDir, gen, []v3SnapshotData{
			{index: 0, data: createTestSQLiteDB(t)},
		}, nil)

		// Create replica client and replica
		c := file.NewReplicaClient(replicaDir)
		r := litestream.NewReplicaWithClient(nil, c)

		// Restore
		outputPath := tmpDir + "/restored.db"
		err := r.RestoreV3(ctx, litestream.RestoreOptions{
			OutputPath: outputPath,
		})
		if err != nil {
			t.Fatalf("RestoreV3 failed: %v", err)
		}

		// Verify restored database
		verifyRestoredDB(t, outputPath)
	})

	t.Run("SnapshotWithWAL", func(t *testing.T) {
		ctx := context.Background()
		tmpDir := t.TempDir()
		replicaDir := t.TempDir()

		// Create a v0.3.x backup with snapshot and WAL segments
		gen := "0123456789abcdef"
		dbData := createTestSQLiteDB(t)
		walData := createTestWALData(t, dbData)

		createV3Backup(t, replicaDir, gen, []v3SnapshotData{
			{index: 0, data: dbData},
		}, []v3WALSegmentData{
			{index: 0, offset: 0, data: walData},
		})

		// Create replica and restore
		c := file.NewReplicaClient(replicaDir)
		r := litestream.NewReplicaWithClient(nil, c)

		outputPath := tmpDir + "/restored.db"
		err := r.RestoreV3(ctx, litestream.RestoreOptions{
			OutputPath: outputPath,
		})
		if err != nil {
			t.Fatalf("RestoreV3 failed: %v", err)
		}

		// Verify restored database
		verifyRestoredDB(t, outputPath)
	})

	t.Run("MultipleWALIndices", func(t *testing.T) {
		ctx := context.Background()
		tmpDir := t.TempDir()
		replicaDir := t.TempDir()

		gen := "0123456789abcdef"
		dbData := createTestSQLiteDB(t)
		walData := createTestWALSequence(t, dbData, []string{"wal0"}, []string{"wal1"})

		createV3Backup(t, replicaDir, gen, []v3SnapshotData{
			{index: 0, data: dbData},
		}, []v3WALSegmentData{
			{index: 0, offset: 0, data: walData[0]},
			{index: 1, offset: 0, data: walData[1]},
		})

		c := file.NewReplicaClient(replicaDir)
		r := litestream.NewReplicaWithClient(nil, c)

		filename := "restored#%23.db"
		if runtime.GOOS != "windows" {
			filename = "restored?#%23.db"
		}
		outputPath := filepath.Join(tmpDir, filename)
		err := r.RestoreV3(ctx, litestream.RestoreOptions{
			OutputPath:     outputPath,
			IntegrityCheck: litestream.IntegrityCheckFull,
		})
		if err != nil {
			t.Fatalf("RestoreV3 failed: %v", err)
		}

		readPath := filepath.Join(tmpDir, "verify.db")
		if err := os.Rename(outputPath, readPath); err != nil {
			t.Fatal(err)
		}
		restored := testingutil.MustOpenSQLDB(t, readPath)
		defer testingutil.MustCloseSQLDB(t, restored)
		var count int
		if err := restored.QueryRowContext(ctx, `SELECT count(DISTINCT value) FROM test WHERE value IN ('wal0','wal1')`).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 2 {
			t.Fatalf("restored %d distinct WAL rows, want 2", count)
		}
	})

	t.Run("MissingWALIndex", func(t *testing.T) {
		ctx := context.Background()
		tmpDir := t.TempDir()
		replicaDir := t.TempDir()

		gen := "0123456789abcdef"
		dbData := createTestSQLiteDB(t)
		walData := createTestWALSequence(t, dbData, []string{"wal0"}, []string{"wal2"})

		createV3Backup(t, replicaDir, gen, []v3SnapshotData{
			{index: 0, data: dbData},
		}, []v3WALSegmentData{
			{index: 0, offset: 0, data: walData[0]},
			{index: 2, offset: 0, data: walData[1]},
		})

		c := file.NewReplicaClient(replicaDir)
		r := litestream.NewReplicaWithClient(nil, c)

		outputPath := tmpDir + "/restored.db"
		err := r.RestoreV3(ctx, litestream.RestoreOptions{
			OutputPath: outputPath,
		})
		if err == nil || !strings.Contains(err.Error(), "missing WAL index") {
			t.Fatalf("expected missing WAL index error, got %v", err)
		}
	})

	t.Run("MissingWALOffset", func(t *testing.T) {
		ctx := context.Background()
		tmpDir := t.TempDir()
		replicaDir := t.TempDir()

		gen := "0123456789abcdef"
		dbData := createTestSQLiteDB(t)
		walData := createTestWALData(t, dbData)

		createV3Backup(t, replicaDir, gen, []v3SnapshotData{
			{index: 0, data: dbData},
		}, []v3WALSegmentData{
			{index: 0, offset: 0, data: walData},
			{index: 0, offset: 999999, data: []byte("wal gap")},
		})

		c := file.NewReplicaClient(replicaDir)
		r := litestream.NewReplicaWithClient(nil, c)

		outputPath := tmpDir + "/restored.db"
		err := r.RestoreV3(ctx, litestream.RestoreOptions{
			OutputPath: outputPath,
		})
		if err == nil || !strings.Contains(err.Error(), "missing WAL segment") {
			t.Fatalf("expected missing WAL segment error, got %v", err)
		}
	})

	t.Run("SnapshotIndexNonZero", func(t *testing.T) {
		ctx := context.Background()
		tmpDir := t.TempDir()
		replicaDir := t.TempDir()

		gen := "0123456789abcdef"
		dbData := createTestSQLiteDB(t)
		walData := createTestWALSequence(t, dbData, []string{"wal5"}, []string{"wal6"})

		createV3Backup(t, replicaDir, gen, []v3SnapshotData{
			{index: 5, data: dbData},
		}, []v3WALSegmentData{
			{index: 5, offset: 0, data: walData[0]},
			{index: 6, offset: 0, data: walData[1]},
		})

		c := file.NewReplicaClient(replicaDir)
		r := litestream.NewReplicaWithClient(nil, c)

		outputPath := tmpDir + "/restored.db"
		err := r.RestoreV3(ctx, litestream.RestoreOptions{
			OutputPath: outputPath,
		})
		if err != nil {
			t.Fatalf("RestoreV3 failed: %v", err)
		}

		verifyRestoredDB(t, outputPath)
	})

	t.Run("WALTruncationBetweenIndices", func(t *testing.T) {
		ctx := context.Background()
		tmpDir := t.TempDir()
		replicaDir := t.TempDir()

		gen := "0123456789abcdef"
		dbData := createTestSQLiteDB(t)
		walData := createTestWALSequence(t, dbData, []string{strings.Repeat("x", 128*1024)}, []string{"small"})
		if len(walData[0]) <= len(walData[1]) {
			t.Fatalf("expected first WAL to be larger than second WAL: %d <= %d", len(walData[0]), len(walData[1]))
		}

		createV3Backup(t, replicaDir, gen, []v3SnapshotData{
			{index: 0, data: dbData},
		}, []v3WALSegmentData{
			{index: 0, offset: 0, data: walData[0]},
			{index: 1, offset: 0, data: walData[1]},
		})

		c := file.NewReplicaClient(replicaDir)
		r := litestream.NewReplicaWithClient(nil, c)

		outputPath := tmpDir + "/restored.db"
		err := r.RestoreV3(ctx, litestream.RestoreOptions{
			OutputPath: outputPath,
		})
		if err != nil {
			t.Fatalf("RestoreV3 failed: %v", err)
		}

		verifyRestoredDB(t, outputPath)
	})

	t.Run("TimestampRestore", func(t *testing.T) {
		ctx := context.Background()
		tmpDir := t.TempDir()
		replicaDir := t.TempDir()

		// Create a v0.3.x backup with multiple snapshots at different times
		gen := "0123456789abcdef"
		snapshotsDir := filepath.Join(replicaDir, "generations", gen, "snapshots")
		if err := os.MkdirAll(snapshotsDir, 0755); err != nil {
			t.Fatal(err)
		}

		// Create first snapshot (older)
		dbData1 := createTestSQLiteDB(t)
		writeV3Snapshot(t, snapshotsDir, 0, dbData1)
		// Set older mod time
		oldTime := time.Now().Add(-2 * time.Hour)
		if err := os.Chtimes(filepath.Join(snapshotsDir, "00000000.snapshot.lz4"), oldTime, oldTime); err != nil {
			t.Fatal(err)
		}

		// Create second snapshot (newer) - sleep briefly to ensure different times
		time.Sleep(10 * time.Millisecond)
		dbData2 := createTestSQLiteDB(t)
		writeV3Snapshot(t, snapshotsDir, 1, dbData2)
		// Set newer mod time
		newTime := time.Now().Add(-1 * time.Hour)
		if err := os.Chtimes(filepath.Join(snapshotsDir, "00000001.snapshot.lz4"), newTime, newTime); err != nil {
			t.Fatal(err)
		}

		// Create replica and restore to a timestamp between the two snapshots
		c := file.NewReplicaClient(replicaDir)
		r := litestream.NewReplicaWithClient(nil, c)

		outputPath := tmpDir + "/restored.db"
		restoreTime := time.Now().Add(-90 * time.Minute) // Between old and new
		err := r.RestoreV3(ctx, litestream.RestoreOptions{
			OutputPath: outputPath,
			Timestamp:  restoreTime,
		})
		if err != nil {
			t.Fatalf("RestoreV3 failed: %v", err)
		}

		// Verify restored database (should be the older one)
		verifyRestoredDB(t, outputPath)
	})

	t.Run("NoSnapshots", func(t *testing.T) {
		ctx := context.Background()
		tmpDir := t.TempDir()
		replicaDir := t.TempDir()

		// Create empty generations directory
		gen := "0123456789abcdef"
		if err := os.MkdirAll(filepath.Join(replicaDir, "generations", gen), 0755); err != nil {
			t.Fatal(err)
		}

		c := file.NewReplicaClient(replicaDir)
		r := litestream.NewReplicaWithClient(nil, c)

		outputPath := tmpDir + "/restored.db"
		err := r.RestoreV3(ctx, litestream.RestoreOptions{
			OutputPath: outputPath,
		})
		if !errors.Is(err, litestream.ErrNoSnapshots) {
			t.Fatalf("expected ErrNoSnapshots, got %v", err)
		}
	})

	t.Run("NoGenerations", func(t *testing.T) {
		ctx := context.Background()
		tmpDir := t.TempDir()
		replicaDir := t.TempDir()

		// Empty replica directory
		c := file.NewReplicaClient(replicaDir)
		r := litestream.NewReplicaWithClient(nil, c)

		outputPath := tmpDir + "/restored.db"
		err := r.RestoreV3(ctx, litestream.RestoreOptions{
			OutputPath: outputPath,
		})
		if !errors.Is(err, litestream.ErrNoSnapshots) {
			t.Fatalf("expected ErrNoSnapshots, got %v", err)
		}
	})

	t.Run("OutputPathExists", func(t *testing.T) {
		ctx := context.Background()
		replicaDir := t.TempDir()

		// Create a v0.3.x backup
		gen := "0123456789abcdef"
		createV3Backup(t, replicaDir, gen, []v3SnapshotData{
			{index: 0, data: createTestSQLiteDB(t)},
		}, nil)

		c := file.NewReplicaClient(replicaDir)
		r := litestream.NewReplicaWithClient(nil, c)

		// Create output file that already exists
		outputPath := t.TempDir() + "/existing.db"
		if err := os.WriteFile(outputPath, []byte("existing"), 0644); err != nil {
			t.Fatal(err)
		}

		err := r.RestoreV3(ctx, litestream.RestoreOptions{
			OutputPath: outputPath,
		})
		if err == nil || !strings.Contains(err.Error(), "already exists") {
			t.Fatalf("expected 'already exists' error, got %v", err)
		}
	})

	t.Run("ClientDoesNotSupportV3", func(t *testing.T) {
		ctx := context.Background()

		// Use mock client that doesn't implement ReplicaClientV3
		var c mock.ReplicaClient
		r := litestream.NewReplicaWithClient(nil, &c)

		err := r.RestoreV3(ctx, litestream.RestoreOptions{
			OutputPath: t.TempDir() + "/restored.db",
		})
		if err == nil || !strings.Contains(err.Error(), "does not support v0.3.x") {
			t.Fatalf("expected 'does not support v0.3.x' error, got %v", err)
		}
	})

	t.Run("MultipleGenerations", func(t *testing.T) {
		ctx := context.Background()
		tmpDir := t.TempDir()
		replicaDir := t.TempDir()

		// Create snapshots in two different generations
		gen1 := "0000000000000001"
		gen2 := "0000000000000002"

		// Older snapshot in gen1
		snapshotsDir1 := filepath.Join(replicaDir, "generations", gen1, "snapshots")
		if err := os.MkdirAll(snapshotsDir1, 0755); err != nil {
			t.Fatal(err)
		}
		dbData1 := createTestSQLiteDB(t)
		writeV3Snapshot(t, snapshotsDir1, 0, dbData1)
		oldTime := time.Now().Add(-2 * time.Hour)
		if err := os.Chtimes(filepath.Join(snapshotsDir1, "00000000.snapshot.lz4"), oldTime, oldTime); err != nil {
			t.Fatal(err)
		}

		// Newer snapshot in gen2
		snapshotsDir2 := filepath.Join(replicaDir, "generations", gen2, "snapshots")
		if err := os.MkdirAll(snapshotsDir2, 0755); err != nil {
			t.Fatal(err)
		}
		dbData2 := createTestSQLiteDB(t)
		writeV3Snapshot(t, snapshotsDir2, 0, dbData2)
		newTime := time.Now().Add(-1 * time.Hour)
		if err := os.Chtimes(filepath.Join(snapshotsDir2, "00000000.snapshot.lz4"), newTime, newTime); err != nil {
			t.Fatal(err)
		}

		// Restore without timestamp should pick the newest
		c := file.NewReplicaClient(replicaDir)
		r := litestream.NewReplicaWithClient(nil, c)

		outputPath := tmpDir + "/restored.db"
		err := r.RestoreV3(ctx, litestream.RestoreOptions{
			OutputPath: outputPath,
		})
		if err != nil {
			t.Fatalf("RestoreV3 failed: %v", err)
		}

		verifyRestoredDB(t, outputPath)
	})
}

func TestReplica_Restore_BothFormats(t *testing.T) {
	t.Run("V3OnlyWithTimestamp", func(t *testing.T) {
		ctx := context.Background()
		tmpDir := t.TempDir()
		replicaDir := t.TempDir()

		// Create a v0.3.x backup only
		gen := "0123456789abcdef"
		snapshotsDir := filepath.Join(replicaDir, "generations", gen, "snapshots")
		if err := os.MkdirAll(snapshotsDir, 0755); err != nil {
			t.Fatal(err)
		}
		dbData := createTestSQLiteDB(t)
		writeV3Snapshot(t, snapshotsDir, 0, dbData)
		// Set snapshot time to 1 hour ago
		snapshotTime := time.Now().Add(-1 * time.Hour)
		if err := os.Chtimes(filepath.Join(snapshotsDir, "00000000.snapshot.lz4"), snapshotTime, snapshotTime); err != nil {
			t.Fatal(err)
		}

		// Create replica and restore with timestamp
		c := file.NewReplicaClient(replicaDir)
		r := litestream.NewReplicaWithClient(nil, c)

		outputPath := tmpDir + "/restored.db"
		err := r.Restore(ctx, litestream.RestoreOptions{
			OutputPath: outputPath,
			Timestamp:  time.Now(), // Any time after snapshot
		})
		if err != nil {
			t.Fatalf("Restore failed: %v", err)
		}

		// Verify restored database
		verifyRestoredDB(t, outputPath)
	})

	t.Run("V3OnlyWithoutTimestamp", func(t *testing.T) {
		ctx := context.Background()
		tmpDir := t.TempDir()
		replicaDir := t.TempDir()

		// Create a v0.3.x backup only (no LTX files)
		gen := "0123456789abcdef"
		snapshotsDir := filepath.Join(replicaDir, "generations", gen, "snapshots")
		if err := os.MkdirAll(snapshotsDir, 0755); err != nil {
			t.Fatal(err)
		}
		dbData := createTestSQLiteDB(t)
		writeV3Snapshot(t, snapshotsDir, 0, dbData)

		// Create replica and restore WITHOUT timestamp - should still use v0.3.x
		c := file.NewReplicaClient(replicaDir)
		r := litestream.NewReplicaWithClient(nil, c)

		outputPath := tmpDir + "/restored.db"
		err := r.Restore(ctx, litestream.RestoreOptions{
			OutputPath: outputPath,
			// No timestamp specified
		})
		if err != nil {
			t.Fatalf("Restore failed: %v", err)
		}

		// Verify restored database
		verifyRestoredDB(t, outputPath)
	})

	t.Run("LTXOnlyWithTimestamp", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		replicaDir := t.TempDir()
		c := file.NewReplicaClient(replicaDir)
		r := litestream.NewReplicaWithClient(db, c)

		// Sync to create LTX files
		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := r.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}

		// Create a snapshot
		if _, err := db.Snapshot(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := r.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}

		// Wait a bit to ensure distinct timestamps
		time.Sleep(10 * time.Millisecond)

		// Restore with timestamp
		outputPath := t.TempDir() + "/restored.db"
		err := r.Restore(context.Background(), litestream.RestoreOptions{
			OutputPath: outputPath,
			Timestamp:  time.Now(),
		})
		if err != nil {
			t.Fatalf("Restore failed: %v", err)
		}

		verifyRestoredDB(t, outputPath)
	})

	t.Run("BothFormats_V3Better", func(t *testing.T) {
		ctx := context.Background()
		tmpDir := t.TempDir()
		replicaDir := t.TempDir()

		// Create v0.3.x snapshot at time T-30min (closer to restore time)
		gen := "0123456789abcdef"
		snapshotsDir := filepath.Join(replicaDir, "generations", gen, "snapshots")
		if err := os.MkdirAll(snapshotsDir, 0755); err != nil {
			t.Fatal(err)
		}
		dbData := createTestSQLiteDB(t)
		writeV3Snapshot(t, snapshotsDir, 0, dbData)
		v3Time := time.Now().Add(-30 * time.Minute)
		if err := os.Chtimes(filepath.Join(snapshotsDir, "00000000.snapshot.lz4"), v3Time, v3Time); err != nil {
			t.Fatal(err)
		}

		// Create LTX snapshot at time T-2h (older)
		ltxDir := filepath.Join(replicaDir, "ltx", "9") // Snapshot level
		if err := os.MkdirAll(ltxDir, 0755); err != nil {
			t.Fatal(err)
		}
		ltxData := createTestLTXSnapshot(t)
		ltxPath := filepath.Join(ltxDir, "0000000000000001-0000000000000001.ltx")
		if err := os.WriteFile(ltxPath, ltxData, 0644); err != nil {
			t.Fatal(err)
		}
		ltxTime := time.Now().Add(-2 * time.Hour)
		if err := os.Chtimes(ltxPath, ltxTime, ltxTime); err != nil {
			t.Fatal(err)
		}

		// Restore with timestamp - should use V3 (more recent)
		c := file.NewReplicaClient(replicaDir)
		r := litestream.NewReplicaWithClient(nil, c)

		outputPath := tmpDir + "/restored.db"
		err := r.Restore(ctx, litestream.RestoreOptions{
			OutputPath: outputPath,
			Timestamp:  time.Now(),
		})
		if err != nil {
			t.Fatalf("Restore failed: %v", err)
		}

		verifyRestoredDB(t, outputPath)
	})

	t.Run("BothFormats_LTXBetter", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		replicaDir := t.TempDir()

		// Create v0.3.x snapshot at time T-2h (older)
		gen := "0123456789abcdef"
		snapshotsDir := filepath.Join(replicaDir, "generations", gen, "snapshots")
		if err := os.MkdirAll(snapshotsDir, 0755); err != nil {
			t.Fatal(err)
		}
		v3Data := createTestSQLiteDB(t)
		writeV3Snapshot(t, snapshotsDir, 0, v3Data)
		v3Time := time.Now().Add(-2 * time.Hour)
		if err := os.Chtimes(filepath.Join(snapshotsDir, "00000000.snapshot.lz4"), v3Time, v3Time); err != nil {
			t.Fatal(err)
		}

		// Create LTX backup (more recent)
		c := file.NewReplicaClient(replicaDir)
		r := litestream.NewReplicaWithClient(db, c)

		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := r.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}

		// Create a snapshot
		if _, err := db.Snapshot(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := r.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}

		// Wait a bit
		time.Sleep(10 * time.Millisecond)

		// Restore with timestamp - should use LTX (more recent)
		outputPath := t.TempDir() + "/restored.db"
		err := r.Restore(context.Background(), litestream.RestoreOptions{
			OutputPath: outputPath,
			Timestamp:  time.Now(),
		})
		if err != nil {
			t.Fatalf("Restore failed: %v", err)
		}

		verifyRestoredDB(t, outputPath)
	})

	t.Run("NoTimestamp_UsesLTX", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		replicaDir := t.TempDir()

		// Create v0.3.x snapshot
		gen := "0123456789abcdef"
		snapshotsDir := filepath.Join(replicaDir, "generations", gen, "snapshots")
		if err := os.MkdirAll(snapshotsDir, 0755); err != nil {
			t.Fatal(err)
		}
		v3Data := createTestSQLiteDB(t)
		writeV3Snapshot(t, snapshotsDir, 0, v3Data)

		// Create LTX backup
		c := file.NewReplicaClient(replicaDir)
		r := litestream.NewReplicaWithClient(db, c)

		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := r.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}

		// Restore without timestamp - should use LTX (default behavior)
		outputPath := t.TempDir() + "/restored.db"
		err := r.Restore(context.Background(), litestream.RestoreOptions{
			OutputPath: outputPath,
		})
		if err != nil {
			t.Fatalf("Restore failed: %v", err)
		}

		verifyRestoredDB(t, outputPath)
	})
}

// createTestLTXSnapshot creates a minimal LTX snapshot for testing.
func createTestLTXSnapshot(t *testing.T) []byte {
	t.Helper()

	// Create a temporary database and generate a real LTX snapshot
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	replicaDir := filepath.Join(tmpDir, "replica")

	db := testingutil.NewDB(t, dbPath)

	// Set up a replica client so we can create snapshots
	c := file.NewReplicaClient(replicaDir)
	db.Replica = litestream.NewReplicaWithClient(db, c)
	db.Replica.MonitorEnabled = false

	if err := db.Open(); err != nil {
		t.Fatal(err)
	}

	// Create some data
	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	if _, err := sqldb.Exec(`CREATE TABLE test (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	testingutil.MustCloseSQLDB(t, sqldb)

	// Sync to create LTX file
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := db.Replica.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Create snapshot
	if _, err := db.Snapshot(context.Background()); err != nil {
		t.Fatal(err)
	}

	if err := db.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Read the snapshot file from replica directory
	ltxPath := filepath.Join(replicaDir, "ltx", fmt.Sprintf("%d", litestream.SnapshotLevel), "0000000000000001-0000000000000001.ltx")
	data, err := os.ReadFile(ltxPath)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// v3SnapshotData holds test data for creating v0.3.x snapshots.
type v3SnapshotData struct {
	index int
	data  []byte
}

// v3WALSegmentData holds test data for creating v0.3.x WAL segments.
type v3WALSegmentData struct {
	index  int
	offset int64
	data   []byte
}

// createV3Backup creates a v0.3.x backup structure for testing.
func createV3Backup(t *testing.T, replicaDir, generation string, snapshots []v3SnapshotData, walSegments []v3WALSegmentData) {
	t.Helper()

	// Create snapshots directory and files
	if len(snapshots) > 0 {
		snapshotsDir := filepath.Join(replicaDir, "generations", generation, "snapshots")
		if err := os.MkdirAll(snapshotsDir, 0755); err != nil {
			t.Fatal(err)
		}
		for _, s := range snapshots {
			writeV3Snapshot(t, snapshotsDir, s.index, s.data)
		}
	}

	// Create WAL directory and files
	if len(walSegments) > 0 {
		walDir := filepath.Join(replicaDir, "generations", generation, "wal")
		if err := os.MkdirAll(walDir, 0755); err != nil {
			t.Fatal(err)
		}
		for _, w := range walSegments {
			writeV3WALSegment(t, walDir, w.index, w.offset, w.data)
		}
	}
}

// writeV3Snapshot writes an LZ4-compressed snapshot file.
func writeV3Snapshot(t *testing.T, dir string, index int, data []byte) {
	t.Helper()

	var buf bytes.Buffer
	w := lz4.NewWriter(&buf)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	filename := fmt.Sprintf("%08x.snapshot.lz4", index)
	if err := os.WriteFile(filepath.Join(dir, filename), buf.Bytes(), 0644); err != nil {
		t.Fatal(err)
	}
}

// writeV3WALSegment writes an LZ4-compressed WAL segment file.
func writeV3WALSegment(t *testing.T, dir string, index int, offset int64, data []byte) {
	t.Helper()

	var buf bytes.Buffer
	w := lz4.NewWriter(&buf)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	filename := litestream.FormatWALSegmentFilenameV3(index, offset)
	if err := os.WriteFile(filepath.Join(dir, filename), buf.Bytes(), 0644); err != nil {
		t.Fatal(err)
	}
}

// createTestSQLiteDB creates a minimal valid SQLite database for testing.
func createTestSQLiteDB(t *testing.T) []byte {
	t.Helper()

	tmpPath := t.TempDir() + "/test.db"
	sqldb := testingutil.MustOpenSQLDB(t, tmpPath)
	if _, err := sqldb.Exec(`CREATE TABLE test (id INTEGER PRIMARY KEY, value TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`INSERT INTO test (value) VALUES ('hello')`); err != nil {
		t.Fatal(err)
	}
	testingutil.MustCloseSQLDB(t, sqldb)

	data, err := os.ReadFile(tmpPath)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func createTestWALData(t *testing.T, dbData []byte) []byte {
	t.Helper()
	return createTestWALSequence(t, dbData, []string{"wal"})[0]
}

func createTestWALSequence(t *testing.T, dbData []byte, valuesByIndex ...[]string) [][]byte {
	t.Helper()

	tmpPath := t.TempDir() + "/test.db"
	if err := os.WriteFile(tmpPath, dbData, 0644); err != nil {
		t.Fatal(err)
	}

	sqldb := testingutil.MustOpenSQLDB(t, tmpPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	walData := make([][]byte, 0, len(valuesByIndex))
	for _, values := range valuesByIndex {
		for _, value := range values {
			if _, err := sqldb.Exec(`INSERT INTO test (value) VALUES (?)`, value); err != nil {
				t.Fatal(err)
			}
		}
		data, err := os.ReadFile(tmpPath + "-wal")
		if err != nil {
			t.Fatal(err)
		}
		if len(data) == 0 {
			t.Fatal("expected WAL data")
		}
		walData = append(walData, append([]byte(nil), data...))
		if _, err := sqldb.Exec(`PRAGMA wal_checkpoint(TRUNCATE)`); err != nil {
			t.Fatal(err)
		}
	}

	return walData
}

func TestWriteTXIDFile(t *testing.T) {
	t.Run("WritesCorrectFormat", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "test.db")
		if err := os.WriteFile(dbPath, []byte("db"), 0644); err != nil {
			t.Fatal(err)
		}

		if err := litestream.WriteTXIDFile(dbPath, 42); err != nil {
			t.Fatal(err)
		}

		data, err := os.ReadFile(dbPath + "-txid")
		if err != nil {
			t.Fatal(err)
		}
		if got, want := strings.TrimSpace(string(data)), "000000000000002a"; got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	})

	t.Run("AtomicOverwrite", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "test.db")

		if err := litestream.WriteTXIDFile(dbPath, 10); err != nil {
			t.Fatal(err)
		}
		if err := litestream.WriteTXIDFile(dbPath, 20); err != nil {
			t.Fatal(err)
		}

		txid, err := litestream.ReadTXIDFile(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		if txid != 20 {
			t.Fatalf("got %d, want 20", txid)
		}
	})
}

func TestReadTXIDFile(t *testing.T) {
	t.Run("MissingFile", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "nonexistent.db")

		txid, err := litestream.ReadTXIDFile(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		if txid != 0 {
			t.Fatalf("got %d, want 0", txid)
		}
	})

	t.Run("ValidFile", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "test.db")

		if err := os.WriteFile(dbPath+"-txid", []byte("00000000000000ff\n"), 0644); err != nil {
			t.Fatal(err)
		}

		txid, err := litestream.ReadTXIDFile(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		if txid != 255 {
			t.Fatalf("got %d, want 255", txid)
		}
	})

	t.Run("MalformedFile", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "test.db")

		if err := os.WriteFile(dbPath+"-txid", []byte("not-a-hex-value\n"), 0644); err != nil {
			t.Fatal(err)
		}

		_, err := litestream.ReadTXIDFile(dbPath)
		if err == nil {
			t.Fatal("expected error for malformed file")
		}
	})

	t.Run("EmptyFile", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "test.db")

		if err := os.WriteFile(dbPath+"-txid", []byte(""), 0644); err != nil {
			t.Fatal(err)
		}

		_, err := litestream.ReadTXIDFile(dbPath)
		if err == nil {
			t.Fatal("expected error for empty file")
		}
	})
}

func TestReplica_Restore_Follow_IncompatibleFlags(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	c := file.NewReplicaClient(t.TempDir())
	r := litestream.NewReplicaWithClient(db, c)

	t.Run("FollowWithTXID", func(t *testing.T) {
		err := r.Restore(context.Background(), litestream.RestoreOptions{
			OutputPath: t.TempDir() + "/db",
			Follow:     true,
			TXID:       1,
		})
		if err == nil || err.Error() != "cannot use follow mode with -txid" {
			t.Fatalf("expected 'cannot use follow mode with -txid' error, got: %v", err)
		}
	})

	t.Run("FollowWithTimestamp", func(t *testing.T) {
		err := r.Restore(context.Background(), litestream.RestoreOptions{
			OutputPath: t.TempDir() + "/db",
			Follow:     true,
			Timestamp:  time.Now(),
		})
		if err == nil || err.Error() != "cannot use follow mode with -timestamp" {
			t.Fatalf("expected 'cannot use follow mode with -timestamp' error, got: %v", err)
		}
	})
}

func TestReplica_Restore_Follow(t *testing.T) {
	ctx := context.Background()

	// Create source database with initial data.
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE test(id INTEGER PRIMARY KEY, value TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO test VALUES (1, 'initial')`); err != nil {
		t.Fatal(err)
	}

	// Sync and replicate to file replica.
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Reuse db.Replica (swapping in a client this test can inspect directly)
	// rather than attaching a second, independent Replica to the same DB: only
	// one Replica is ever meant to walk a DB's local L0 directory forward (see
	// uploadTarget's local-file cleanup), and db.Replica already exists as a
	// required field from MustOpenDBs.
	replicaDir := t.TempDir()
	c := file.NewReplicaClient(replicaDir)
	db.Replica.Client = c
	r := db.Replica

	if err := r.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Create a snapshot so restore has something to work with.
	if _, err := db.Snapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Start follow mode in a goroutine.
	outputPath := t.TempDir() + "/follower.db"
	followCtx, followCancel := context.WithCancel(ctx)
	defer followCancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- r.Restore(followCtx, litestream.RestoreOptions{
			OutputPath:     outputPath,
			Follow:         true,
			FollowInterval: 50 * time.Millisecond,
		})
	}()

	// Wait for initial restore to complete (file should appear).
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(outputPath); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(outputPath); err != nil {
		t.Fatalf("restored file not found after waiting: %v", err)
	}

	// Verify the initial restored database was switched to DELETE journal mode
	// before publication so read-only consumers do not open it in WAL mode.
	hdr := make([]byte, 28)
	restoredFile, err := os.Open(outputPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(restoredFile, hdr); err != nil {
		_ = restoredFile.Close()
		t.Fatal(err)
	}
	if err := restoredFile.Close(); err != nil {
		t.Fatal(err)
	}
	if hdr[18] != 0x01 || hdr[19] != 0x01 {
		t.Fatalf("initial follow restore journal mode bytes=%#x,%#x, want 0x01,0x01 (DELETE)", hdr[18], hdr[19])
	}

	// Insert more data into source and replicate.
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO test VALUES (2, 'follow-update')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Wait for follow mode to apply the new data.
	deadline = time.Now().Add(5 * time.Second)
	var found bool
	for time.Now().Before(deadline) {
		// Open the follower database read-only and check for new data.
		followerDB := testingutil.MustOpenSQLDB(t, outputPath)
		var count int
		if err := followerDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM test WHERE value = 'follow-update'`).Scan(&count); err == nil && count > 0 {
			found = true
			followerDB.Close()
			break
		}
		followerDB.Close()
		time.Sleep(100 * time.Millisecond)
	}
	if !found {
		t.Fatal("follow mode did not apply new data within timeout")
	}

	// Cancel follow and verify clean shutdown.
	followCancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("follow returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("follow did not shut down within timeout")
	}
}

func TestReplica_Restore_Follow_ContextCancellation(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	// Create initial data and replicate.
	if _, err := sqldb.ExecContext(context.Background(), `CREATE TABLE test(id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	replicaDir := t.TempDir()
	c := file.NewReplicaClient(replicaDir)
	r := litestream.NewReplicaWithClient(db, c)
	if err := r.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Snapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	outputPath := t.TempDir() + "/follower.db"
	followCtx, followCancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() {
		errCh <- r.Restore(followCtx, litestream.RestoreOptions{
			OutputPath:     outputPath,
			Follow:         true,
			FollowInterval: 50 * time.Millisecond,
		})
	}()

	// Wait for restore to complete.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(outputPath); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Cancel immediately and verify clean return (nil error).
	followCancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("expected nil error on context cancellation, got: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("follow did not shut down within timeout")
	}
}

func TestReplica_Restore_Follow_WriteTXIDFile(t *testing.T) {
	ctx := context.Background()

	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE test(id INTEGER PRIMARY KEY, value TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO test VALUES (1, 'initial')`); err != nil {
		t.Fatal(err)
	}

	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Reuse db.Replica (swapping in a client this test can inspect directly)
	// rather than attaching a second, independent Replica to the same DB: only
	// one Replica is ever meant to walk a DB's local L0 directory forward (see
	// uploadTarget's local-file cleanup), and db.Replica already exists as a
	// required field from MustOpenDBs.
	replicaDir := t.TempDir()
	c := file.NewReplicaClient(replicaDir)
	db.Replica.Client = c
	r := db.Replica
	if err := r.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Snapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	outputPath := t.TempDir() + "/follower.db"
	followCtx, followCancel := context.WithCancel(ctx)
	defer followCancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- r.Restore(followCtx, litestream.RestoreOptions{
			OutputPath:     outputPath,
			Follow:         true,
			FollowInterval: 50 * time.Millisecond,
		})
	}()

	// Wait for initial restore.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(outputPath); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Verify -txid file was created after initial restore.
	txidPath := outputPath + "-txid"
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(txidPath); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(txidPath); err != nil {
		t.Fatalf("txid file not created after initial restore: %v", err)
	}

	initialTXID, err := litestream.ReadTXIDFile(outputPath)
	if err != nil {
		t.Fatalf("failed to read initial txid: %v", err)
	}
	if initialTXID == 0 {
		t.Fatal("initial txid should be non-zero")
	}

	// Insert more data and sync.
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO test VALUES (2, 'update')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Wait for follow to apply and update the TXID file.
	deadline = time.Now().Add(5 * time.Second)
	var updatedTXID ltx.TXID
	for time.Now().Before(deadline) {
		txid, err := litestream.ReadTXIDFile(outputPath)
		if err == nil && txid > initialTXID {
			updatedTXID = txid
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if updatedTXID <= initialTXID {
		t.Fatalf("txid file not updated after follow apply: initial=%d, current=%d", initialTXID, updatedTXID)
	}

	followCancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("follow returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("follow did not shut down within timeout")
	}
}

func TestReplica_Restore_Follow_CrashRecovery(t *testing.T) {
	ctx := context.Background()

	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE test(id INTEGER PRIMARY KEY, value TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO test VALUES (1, 'initial')`); err != nil {
		t.Fatal(err)
	}

	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Reuse db.Replica (swapping in a client this test can inspect directly)
	// rather than attaching a second, independent Replica to the same DB: only
	// one Replica is ever meant to walk a DB's local L0 directory forward (see
	// uploadTarget's local-file cleanup), and db.Replica already exists as a
	// required field from MustOpenDBs.
	replicaDir := t.TempDir()
	c := file.NewReplicaClient(replicaDir)
	db.Replica.Client = c
	r := db.Replica
	if err := r.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Snapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	outputPath := t.TempDir() + "/follower.db"
	followCtx, followCancel := context.WithCancel(ctx)

	errCh := make(chan error, 1)
	go func() {
		errCh <- r.Restore(followCtx, litestream.RestoreOptions{
			OutputPath:     outputPath,
			Follow:         true,
			FollowInterval: 50 * time.Millisecond,
		})
	}()

	// Wait for initial restore and -txid file.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(outputPath + "-txid"); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	savedTXID, err := litestream.ReadTXIDFile(outputPath)
	if err != nil {
		t.Fatalf("failed to read txid file: %v", err)
	}
	if savedTXID == 0 {
		t.Fatal("saved txid should be non-zero")
	}

	// Simulate crash by cancelling follow mode.
	followCancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("follow returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("follow did not shut down within timeout")
	}

	// Verify DB and -txid file still exist.
	if _, err := os.Stat(outputPath); err != nil {
		t.Fatalf("database file missing after crash: %v", err)
	}
	if _, err := os.Stat(outputPath + "-txid"); err != nil {
		t.Fatalf("txid file missing after crash: %v", err)
	}

	// Add more data to source while follow was down.
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO test VALUES (2, 'post-crash')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Restart follow mode — should resume from saved TXID (crash recovery).
	followCtx2, followCancel2 := context.WithCancel(ctx)
	defer followCancel2()

	errCh2 := make(chan error, 1)
	go func() {
		errCh2 <- r.Restore(followCtx2, litestream.RestoreOptions{
			OutputPath:     outputPath,
			Follow:         true,
			FollowInterval: 50 * time.Millisecond,
		})
	}()

	// Wait for follow mode to pick up new data.
	deadline = time.Now().Add(5 * time.Second)
	var found bool
	for time.Now().Before(deadline) {
		followerDB := testingutil.MustOpenSQLDB(t, outputPath)
		var count int
		if err := followerDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM test WHERE value = 'post-crash'`).Scan(&count); err == nil && count > 0 {
			found = true
			followerDB.Close()
			break
		}
		followerDB.Close()
		time.Sleep(100 * time.Millisecond)
	}
	if !found {
		t.Fatal("crash recovery did not apply new data within timeout")
	}

	followCancel2()
	select {
	case err := <-errCh2:
		if err != nil {
			t.Fatalf("follow returned error after recovery: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("follow did not shut down within timeout after recovery")
	}
}

// TestReplica_Restore_Follow_ResumeAheadOfSnapshot resumes a follow file whose saved
// TXID is ahead of the latest snapshot, which must succeed since the deltas still exist.
func TestReplica_Restore_Follow_ResumeAheadOfSnapshot(t *testing.T) {
	ctx := context.Background()

	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	c := file.NewReplicaClient(t.TempDir())
	r := litestream.NewReplicaWithClient(db, c)

	// Replicate several transactions as level-0 deltas (no snapshot).
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE test(id INTEGER PRIMARY KEY, value TEXT)`); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 5; i++ {
		if _, err := sqldb.ExecContext(ctx, `INSERT INTO test VALUES (?, ?)`, i, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Build the follow file, let it catch up, then crash it.
	outputPath := filepath.Join(t.TempDir(), "follower.db")
	followCtx, followCancel := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go func() {
		errCh <- r.Restore(followCtx, litestream.RestoreOptions{
			OutputPath:     outputPath,
			Follow:         true,
			FollowInterval: 50 * time.Millisecond,
		})
	}()

	var savedTXID ltx.TXID
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cur, err := litestream.ReadTXIDFile(outputPath); err == nil && cur > 1 {
			savedTXID = cur
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if savedTXID <= 1 {
		t.Fatalf("follow file did not advance past TXID 1 (saved=%s)", savedTXID)
	}

	followCancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("initial follow returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("initial follow did not shut down within timeout")
	}

	// Add a transaction while the follower is down.
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO test VALUES (100, 'post-crash')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Put a snapshot marker behind the follow position. Validation reads only its TXID
	// range, and follow applies from levels 0..8, so the marker's content is never read.
	snapshotDir := c.LTXLevelDir(litestream.SnapshotLevel)
	if err := os.MkdirAll(snapshotDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(snapshotDir, ltx.FormatFilename(1, 1)), []byte("snapshot-marker"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Precondition: the saved TXID is ahead of the latest snapshot.
	snap, err := r.MaxLTXFileInfo(ctx, litestream.SnapshotLevel)
	if err != nil {
		t.Fatal(err)
	}
	if savedTXID <= snap.MaxTXID {
		t.Fatalf("precondition: saved TXID %s must be ahead of latest snapshot %s", savedTXID, snap.MaxTXID)
	}

	// Restart follow mode: must resume and apply the new transaction.
	followCtx2, followCancel2 := context.WithCancel(ctx)
	defer followCancel2()
	errCh2 := make(chan error, 1)
	go func() {
		errCh2 <- r.Restore(followCtx2, litestream.RestoreOptions{
			OutputPath:     outputPath,
			Follow:         true,
			FollowInterval: 50 * time.Millisecond,
		})
	}()

	var found bool
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		// A rejected resume returns immediately.
		select {
		case err := <-errCh2:
			t.Fatalf("resume ahead of snapshot was rejected: %v", err)
		default:
		}

		followerDB := testingutil.MustOpenSQLDB(t, outputPath)
		var count int
		err := followerDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM test WHERE value = 'post-crash'`).Scan(&count)
		followerDB.Close()
		if err == nil && count > 0 {
			found = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !found {
		t.Fatal("resume ahead of snapshot did not apply new data within timeout")
	}

	followCancel2()
	select {
	case err := <-errCh2:
		if err != nil {
			t.Fatalf("follow returned error after resume: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("follow did not shut down within timeout after resume")
	}
}

func TestReplica_Restore_Follow_NoTXIDFile(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	c := file.NewReplicaClient(t.TempDir())
	r := litestream.NewReplicaWithClient(db, c)

	// Create a database file but no -txid sidecar.
	outputPath := t.TempDir() + "/existing.db"
	if err := os.WriteFile(outputPath, []byte("fake-db"), 0644); err != nil {
		t.Fatal(err)
	}

	err := r.Restore(context.Background(), litestream.RestoreOptions{
		OutputPath:     outputPath,
		Follow:         true,
		FollowInterval: 50 * time.Millisecond,
	})
	if err == nil {
		t.Fatal("expected error when DB exists but no -txid file")
	}
	if !strings.Contains(err.Error(), "no -txid file found") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestReplica_Restore_Follow_StaleTXID(t *testing.T) {
	ctx := context.Background()

	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE test(id INTEGER PRIMARY KEY, value TEXT)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	replicaDir := t.TempDir()
	c := file.NewReplicaClient(replicaDir)
	r := litestream.NewReplicaWithClient(db, c)
	if err := r.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Snapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	outputPath := filepath.Join(t.TempDir(), "follower.db")

	// Create a fake database and a TXID file with a low TXID (1).
	if err := os.WriteFile(outputPath, []byte("fake-db-content"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := litestream.WriteTXIDFile(outputPath, 1); err != nil {
		t.Fatal(err)
	}

	// Simulate retention pruning: remove all level 0 files and replace the
	// snapshot with one whose MinTXID is far ahead of our saved TXID.
	level0Dir := c.LTXLevelDir(0)
	if entries, err := os.ReadDir(level0Dir); err == nil {
		for _, e := range entries {
			os.Remove(filepath.Join(level0Dir, e.Name()))
		}
	}
	snapshotDir := c.LTXLevelDir(9)
	if entries, err := os.ReadDir(snapshotDir); err == nil {
		for _, e := range entries {
			os.Remove(filepath.Join(snapshotDir, e.Name()))
		}
	}
	// Create a dummy snapshot file with MinTXID=10000 (far ahead of saved TXID=1).
	if err := os.MkdirAll(snapshotDir, 0755); err != nil {
		t.Fatal(err)
	}
	dummySnapshotPath := filepath.Join(snapshotDir, "0000000000002710-0000000000002710.ltx")
	if err := os.WriteFile(dummySnapshotPath, []byte("dummy"), 0644); err != nil {
		t.Fatal(err)
	}

	err := r.Restore(ctx, litestream.RestoreOptions{
		OutputPath:     outputPath,
		Follow:         true,
		FollowInterval: 50 * time.Millisecond,
	})
	if err == nil {
		t.Fatal("expected error for stale TXID")
	}
	if !strings.Contains(err.Error(), "replica history has been pruned") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// verifyRestoredDB verifies that the restored database is valid.
func verifyRestoredDB(t *testing.T, path string) {
	t.Helper()

	// Check file exists
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("restored file not found: %v", err)
	}
	if info.Size() == 0 {
		t.Fatal("restored file is empty")
	}

	// Try to open with SQLite to verify it's valid
	sqldb := testingutil.MustOpenSQLDB(t, path)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	// Run integrity check
	var result string
	if err := sqldb.QueryRow("PRAGMA integrity_check").Scan(&result); err != nil {
		t.Fatalf("integrity check failed: %v", err)
	}
	if result != "ok" {
		t.Fatalf("integrity check returned: %s", result)
	}
}

// TestReplica_LTXStats verifies that LTXStats returns correct file counts, sizes,
// and errors from a replica, and that UpdateLTXMetrics resets emptied levels and
// cleans up series on db.Close.
func TestReplica_LTXStats(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	// Nil client must return an error rather than panic.
	if _, err := litestream.NewReplica(db).LTXStats(t.Context()); err == nil {
		t.Fatal("expected error for nil replica client")
	}

	// Client errors must be propagated.
	wantErr := errors.New("backend list error")
	errReplica := litestream.NewReplicaWithClient(db, &mock.ReplicaClient{
		LTXFilesFunc: func(context.Context, int, ltx.TXID, bool) (ltx.FileIterator, error) {
			return nil, wantErr
		},
	})
	if _, err := errReplica.LTXStats(t.Context()); !errors.Is(err, wantErr) {
		t.Fatalf("LTXStats err=%v, want %v", err, wantErr)
	}

	// Create table and insert data.
	if _, err := sqldb.Exec(`CREATE TABLE t (x TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`INSERT INTO t (x) VALUES ('test data for replica ltx stats')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Create replica with file client.
	c := file.NewReplicaClient(t.TempDir())
	r := litestream.NewReplicaWithClient(db, c)

	// Initially, replica should have no files.
	stats, err := r.LTXStats(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if stats.TotalFiles != 0 || stats.TotalBytes != 0 || len(stats.ByLevel) != 0 {
		t.Fatalf("expected empty replica stats initially, got %+v", stats)
	}

	// Sync to replica.
	if err := r.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Now replica should have files in both totals and ByLevel[0].
	stats, err = r.LTXStats(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	level0Stats, ok := stats.ByLevel[0]
	if !ok {
		t.Fatal("expected level 0 stats to exist in replica")
	}
	if level0Stats.Files == 0 || level0Stats.Bytes == 0 {
		t.Fatalf("expected non-zero level 0 stats, got %+v", level0Stats)
	}
	if stats.TotalFiles != level0Stats.Files || stats.TotalBytes != level0Stats.Bytes {
		t.Fatalf("totals (%d files, %d bytes) did not match level 0 %+v", stats.TotalFiles, stats.TotalBytes, level0Stats)
	}

	findReplicaGauge := func(metricName, dbPath, replicaType, level string) (float64, bool) {
		families, err := prometheus.DefaultGatherer.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, fam := range families {
			if fam.GetName() != metricName {
				continue
			}
			for _, m := range fam.GetMetric() {
				matched := 0
				for _, lp := range m.GetLabel() {
					switch lp.GetName() {
					case "db":
						if lp.GetValue() == dbPath {
							matched++
						}
					case "replica_type":
						if lp.GetValue() == replicaType {
							matched++
						}
					case "level":
						if lp.GetValue() == level {
							matched++
						}
					}
				}
				if matched == 3 {
					return m.GetGauge().GetValue(), true
				}
			}
		}
		return 0, false
	}

	// UpdateLTXMetrics should publish level 0 gauges and not emit unused levels.
	r.UpdateLTXMetrics(t.Context())
	if got, ok := findReplicaGauge("litestream_replica_ltx_files", db.Path(), "file", "0"); !ok || got != float64(level0Stats.Files) {
		t.Fatalf("litestream_replica_ltx_files=(%v, %v), want (%v, true)", got, ok, float64(level0Stats.Files))
	}
	if got, ok := findReplicaGauge("litestream_replica_ltx_bytes", db.Path(), "file", "0"); !ok || got != float64(level0Stats.Bytes) {
		t.Fatalf("litestream_replica_ltx_bytes=(%v, %v), want (%v, true)", got, ok, float64(level0Stats.Bytes))
	}
	if _, ok := findReplicaGauge("litestream_replica_ltx_files", db.Path(), "file", "5"); ok {
		t.Fatal("expected unused level 5 not to emit a metric series")
	}

	// Deleting all files in the replica and refreshing metrics must reset level 0 to 0.
	if err := c.DeleteAll(t.Context()); err != nil {
		t.Fatal(err)
	}
	r.UpdateLTXMetrics(t.Context())
	if got, ok := findReplicaGauge("litestream_replica_ltx_files", db.Path(), "file", "0"); !ok || got != 0 {
		t.Fatalf("after DeleteAll litestream_replica_ltx_files=(%v, %v), want (0, true)", got, ok)
	}
	if got, ok := findReplicaGauge("litestream_replica_ltx_bytes", db.Path(), "file", "0"); !ok || got != 0 {
		t.Fatalf("after DeleteAll litestream_replica_ltx_bytes=(%v, %v), want (0, true)", got, ok)
	}

	// Closing the DB must delete replica LTX metric series for this DB.
	if err := db.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, ok := findReplicaGauge("litestream_replica_ltx_files", db.Path(), "file", "0"); ok {
		t.Fatal("expected litestream_replica_ltx_files series to be deleted on db.Close")
	}
	if _, ok := findReplicaGauge("litestream_replica_ltx_bytes", db.Path(), "file", "0"); ok {
		t.Fatal("expected litestream_replica_ltx_bytes series to be deleted on db.Close")
	}
}

type metricsInterceptClient struct {
	litestream.ReplicaClient
	onLTXFiles func(ctx context.Context, level int) error
}

func (c *metricsInterceptClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	if c.onLTXFiles != nil {
		if err := c.onLTXFiles(ctx, level); err != nil {
			return nil, err
		}
	}
	return c.ReplicaClient.LTXFiles(ctx, level, seek, useMetadata)
}

// TestReplica_Monitor_BlockedMetricsLISTDoesNotStallSync verifies that a slow or
// blocked remote LIST during metrics collection never stalls WAL uploads or
// heartbeat sync health updates, and cancels cleanly on Stop.
func TestReplica_Monitor_BlockedMetricsLISTDoesNotStallSync(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	if _, err := sqldb.Exec(`CREATE TABLE t (x TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`INSERT INTO t (x) VALUES ('tx1')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	level4Entered := make(chan struct{}, 1)
	releaseLevel4 := make(chan struct{})
	level4Canceled := make(chan struct{}, 1)

	client := &metricsInterceptClient{
		ReplicaClient: file.NewReplicaClient(t.TempDir()),
		onLTXFiles: func(ctx context.Context, level int) error {
			if level != 4 {
				return nil
			}
			select {
			case level4Entered <- struct{}{}:
			default:
			}
			select {
			case <-releaseLevel4:
				return nil
			case <-ctx.Done():
				select {
				case level4Canceled <- struct{}{}:
				default:
				}
				return ctx.Err()
			}
		},
	}

	r := litestream.NewReplicaWithClient(db, client)
	r.MonitorEnabled = true
	r.SyncInterval = 20 * time.Millisecond
	r.LTXMetricsInterval = 20 * time.Millisecond
	r.LTXMetricsTimeout = 30 * time.Second

	if err := r.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	stopped := false
	defer func() {
		if !stopped {
			close(releaseLevel4)
			_ = r.Stop(false)
		}
	}()

	// Wait for TXID 1 to upload and for the background metrics worker to block on level 4 LIST.
	deadline := time.Now().Add(5 * time.Second)
	for r.Pos().TXID < 1 {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for TXID 1 upload; pos=%s", r.Pos())
		}
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case <-level4Entered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for background metrics worker to start level 4 LIST")
	}

	prevSyncAt := db.LastSuccessfulSyncAt()

	// Write TXID 2 and sync locally while level 4 LIST remains blocked.
	if _, err := sqldb.Exec(`INSERT INTO t (x) VALUES ('tx2')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Verify TXID 2 still uploads and sync health timestamp still advances while LIST is blocked.
	deadline = time.Now().Add(5 * time.Second)
	for r.Pos().TXID < 2 || !db.LastSuccessfulSyncAt().After(prevSyncAt) {
		if time.Now().After(deadline) {
			t.Fatalf("replication stalled while metrics LIST was blocked: pos=%s, prevSyncAt=%v, lastSyncAt=%v",
				r.Pos(), prevSyncAt, db.LastSuccessfulSyncAt())
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Stop must cancel the blocked metrics worker and return promptly without unblocking releaseLevel4.
	stopDone := make(chan error, 1)
	go func() {
		stopDone <- r.Stop(false)
	}()
	select {
	case err := <-stopDone:
		stopped = true
		if err != nil {
			t.Fatalf("Stop returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Stop hung waiting for blocked metrics worker")
	}
	select {
	case <-level4Canceled:
	case <-time.After(time.Second):
		t.Fatal("expected blocked level 4 LIST context to be canceled on Stop")
	}
}

// TestReplica_Monitor_LTXMetricsIntervalAndThrottling verifies that LTXMetricsInterval=0
// disables background collection and a large interval throttles refreshes to one run.
func TestReplica_Monitor_LTXMetricsIntervalAndThrottling(t *testing.T) {
	t.Run("IntervalZeroDisablesCollection", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		if _, err := sqldb.Exec(`CREATE TABLE t (x TEXT)`); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		var higherLevelLists atomic.Int64
		client := &metricsInterceptClient{
			ReplicaClient: file.NewReplicaClient(t.TempDir()),
			onLTXFiles: func(_ context.Context, level int) error {
				if level >= 2 {
					higherLevelLists.Add(1)
				}
				return nil
			},
		}

		r := litestream.NewReplicaWithClient(db, client)
		r.MonitorEnabled = true
		r.SyncInterval = 15 * time.Millisecond
		r.LTXMetricsInterval = 0

		if err := r.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = r.Stop(false) }()

		deadline := time.Now().Add(5 * time.Second)
		for r.Pos().TXID < 1 {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for TXID 1 upload; pos=%s", r.Pos())
			}
			time.Sleep(10 * time.Millisecond)
		}
		time.Sleep(60 * time.Millisecond)

		if got := higherLevelLists.Load(); got != 0 {
			t.Fatalf("expected 0 higher-level LIST calls when LTXMetricsInterval=0, got %d", got)
		}
	})

	t.Run("ThrottlingLimitsRefreshes", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		if _, err := sqldb.Exec(`CREATE TABLE t (x TEXT)`); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		var level4Lists atomic.Int64
		client := &metricsInterceptClient{
			ReplicaClient: file.NewReplicaClient(t.TempDir()),
			onLTXFiles: func(_ context.Context, level int) error {
				if level == 4 {
					level4Lists.Add(1)
				}
				return nil
			},
		}

		r := litestream.NewReplicaWithClient(db, client)
		r.MonitorEnabled = true
		r.SyncInterval = 15 * time.Millisecond
		r.LTXMetricsInterval = time.Hour

		if err := r.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = r.Stop(false) }()

		deadline := time.Now().Add(5 * time.Second)
		for level4Lists.Load() < 1 {
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for initial metrics refresh")
			}
			time.Sleep(10 * time.Millisecond)
		}

		if _, err := sqldb.Exec(`INSERT INTO t (x) VALUES ('tx2')`); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		deadline = time.Now().Add(5 * time.Second)
		for r.Pos().TXID < 2 {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for TXID 2 upload; pos=%s", r.Pos())
			}
			time.Sleep(10 * time.Millisecond)
		}
		time.Sleep(60 * time.Millisecond)

		if got := level4Lists.Load(); got != 1 {
			t.Fatalf("expected exactly 1 throttled metrics refresh, got %d", got)
		}
	})
}

// TestReplica_UpdateLTXMetrics_LateRefreshAfterCloseDoesNotRecreateSeries verifies
// that an in-flight UpdateLTXMetrics finishing after db.Close cannot recreate
// Prometheus series deleted during shutdown.
func TestReplica_UpdateLTXMetrics_LateRefreshAfterCloseDoesNotRecreateSeries(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	if _, err := sqldb.Exec(`CREATE TABLE t (x TEXT)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	snapEntered := make(chan struct{}, 1)
	releaseSnap := make(chan struct{})
	client := &metricsInterceptClient{
		ReplicaClient: file.NewReplicaClient(t.TempDir()),
		onLTXFiles: func(_ context.Context, level int) error {
			if level == litestream.SnapshotLevel {
				select {
				case snapEntered <- struct{}{}:
				default:
				}
				<-releaseSnap
			}
			return nil
		},
	}

	r := litestream.NewReplicaWithClient(db, client)
	if err := r.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	refreshDone := make(chan struct{})
	go func() {
		defer close(refreshDone)
		r.UpdateLTXMetrics(context.Background())
	}()

	select {
	case <-snapEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for UpdateLTXMetrics to reach snapshot level")
	}

	// Close the DB and delete its Prometheus series before letting UpdateLTXMetrics finish.
	if err := db.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	close(releaseSnap)
	<-refreshDone

	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, fam := range families {
		if fam.GetName() != "litestream_replica_ltx_files" && fam.GetName() != "litestream_replica_ltx_bytes" {
			continue
		}
		for _, m := range fam.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "db" && lp.GetValue() == db.Path() {
					t.Fatalf("late UpdateLTXMetrics recreated deleted series %s for %s", fam.GetName(), db.Path())
				}
			}
		}
	}
}

func TestReplica_Restore_CancelledOpenClosesBodies(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	infos := make([]*ltx.FileInfo, 64)
	for i := range infos {
		infos[i] = &ltx.FileInfo{
			Level:   0,
			MinTXID: ltx.TXID(i + 1),
			MaxTXID: ltx.TXID(i + 1),
			Size:    ltx.HeaderSize,
		}
	}

	var opened, closed atomic.Int32
	client := &mock.ReplicaClient{
		LTXFilesFunc: func(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
			if level == 0 {
				return ltx.NewFileInfoSliceIterator(infos), nil
			}
			return ltx.NewFileInfoSliceIterator(nil), nil
		},
		OpenLTXFileFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
			if opened.Add(1) == 32 {
				cancel()
			}
			<-ctx.Done()
			return &cancelledRestoreBody{Reader: bytes.NewReader(nil), closed: &closed}, nil
		},
	}

	err := litestream.NewReplicaWithClient(nil, client).Restore(ctx, litestream.RestoreOptions{
		OutputPath: filepath.Join(t.TempDir(), "restored.db"),
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Restore() error = %v, want context.Canceled", err)
	}
	if got := opened.Load(); got != 32 {
		t.Fatalf("opened %d bodies, want 32", got)
	}
	if got, want := closed.Load(), opened.Load(); got != want {
		t.Fatalf("closed %d bodies, want %d", got, want)
	}
}

type cancelledRestoreBody struct {
	io.Reader
	closed *atomic.Int32
}

func (r *cancelledRestoreBody) Close() error {
	r.closed.Add(1)
	return nil
}

func TestReplica_Restore_OpensPlanConcurrently(t *testing.T) {
	ctx := context.Background()
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (x)`); err != nil {
		t.Fatal(err)
	}
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (?)`, i); err != nil {
			t.Fatal(err)
		}
		if err := db.SyncAndWait(ctx); err != nil {
			t.Fatal(err)
		}
	}

	client := &rendezvousOpenClient{ReplicaClient: db.Replica.Client}
	restored := filepath.Join(t.TempDir(), "restored.db")
	if err := litestream.NewReplicaWithClient(nil, client).Restore(ctx, litestream.RestoreOptions{OutputPath: restored}); err != nil {
		t.Fatal(err)
	}
	if peak := client.peak.Load(); peak < 2 {
		t.Fatalf("restore opened its plan one file at a time (peak %d in flight)", peak)
	}

	var count int
	if err := testingutil.MustOpenSQLDB(t, restored).QueryRowContext(ctx, `SELECT COUNT(*) FROM t`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 3 {
		t.Fatalf("restored %d rows, want 3", count)
	}
}

// rendezvousOpenClient holds each OpenLTXFile until a second open is in
// flight, so a restore that opens its plan serially never reaches a peak of 2.
type rendezvousOpenClient struct {
	litestream.ReplicaClient
	inflight atomic.Int64
	peak     atomic.Int64
}

func (c *rendezvousOpenClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	n := c.inflight.Add(1)
	defer c.inflight.Add(-1)
	for {
		peak := c.peak.Load()
		if n <= peak || c.peak.CompareAndSwap(peak, n) {
			break
		}
	}
	for deadline := time.Now().Add(time.Second); c.peak.Load() < 2 && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	return c.ReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
}

type countingLTXFilesClient struct {
	litestream.ReplicaClient
	l1Calls atomic.Int64
}

func (c *countingLTXFilesClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	if level == 1 {
		c.l1Calls.Add(1)
	}
	return c.ReplicaClient.LTXFiles(ctx, level, seek, useMetadata)
}

func TestReplica_ColdStart_DeduplicatesL1Listing(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db")
	replicaDir := filepath.Join(t.TempDir(), "replica")

	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseSQLDB(t, sqldb)

	// Phase 1: seed initial data, sync to replica, and compact to L1.
	{
		db := litestream.NewDB(dbPath)
		db.MonitorInterval = 0
		db.Replica = litestream.NewReplicaWithClient(db, file.NewReplicaClient(replicaDir))
		db.Replica.MonitorEnabled = false
		if err := db.Open(); err != nil {
			t.Fatal(err)
		}

		if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INT)`); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := sqldb.ExecContext(ctx, `INSERT INTO t VALUES (1)`); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Compact(ctx, 1); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}

	// Phase 2: cold start with a fresh DB + Store + counting replica client.
	client := &countingLTXFilesClient{ReplicaClient: file.NewReplicaClient(replicaDir)}
	db := litestream.NewDB(dbPath)
	db.MonitorInterval = 0
	db.L0Retention = time.Hour
	db.Replica = litestream.NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false

	levels := litestream.CompactionLevels{
		{Level: 0},
		{Level: 1, Interval: time.Hour},
	}
	store := litestream.NewStore([]*litestream.DB{db}, levels)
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

	// Sync locally so DB page size is initialized.
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// 1. Cold-start Replica.Sync -> calcPos should populate db.maxLTXFileInfos[1].
	if err := db.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if got := client.l1Calls.Load(); got != 1 {
		t.Fatalf("L1 LTXFiles calls after Replica.Sync = %d, want 1", got)
	}

	// 2. Store.CompactDB on L1 should reuse the cached L1 max file info.
	if _, err := store.CompactDB(ctx, db, levels[1]); err != nil && !errors.Is(err, litestream.ErrCompactionTooEarly) && !errors.Is(err, litestream.ErrNoCompaction) {
		t.Fatalf("CompactDB() unexpected error = %v", err)
	}
	if got := client.l1Calls.Load(); got != 1 {
		t.Fatalf("L1 LTXFiles calls after CompactDB = %d, want 1", got)
	}

	// 3. DB.EnforceL0RetentionByTime should also reuse the cached L1 max file info.
	if err := db.EnforceL0RetentionByTime(ctx); err != nil {
		t.Fatalf("EnforceL0RetentionByTime() error = %v", err)
	}
	if got := client.l1Calls.Load(); got != 1 {
		t.Fatalf("L1 LTXFiles calls after EnforceL0RetentionByTime = %d, want 1", got)
	}

	// 4. ResetLocalState clears the cache; subsequent calcPos must re-list L1.
	if err := db.ResetLocalState(ctx); err != nil {
		t.Fatalf("ResetLocalState() error = %v", err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	db.Replica.InvalidatePos()
	if err := db.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if got := client.l1Calls.Load(); got != 2 {
		t.Fatalf("L1 LTXFiles calls after ResetLocalState + Sync = %d, want 2", got)
	}
}

func newSnapshotCompactionReplica(t *testing.T) (*file.ReplicaClient, time.Time) {
	t.Helper()
	ctx := t.Context()
	client := file.NewReplicaClient(t.TempDir())
	origin := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	path := filepath.Join(t.TempDir(), "source.db")
	states := make(map[ltx.TXID][]byte)
	for txid := ltx.TXID(1); txid <= 6; txid++ {
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		if txid == 1 {
			if _, err := db.Exec("CREATE TABLE state(value INTEGER); INSERT INTO state VALUES(1)"); err != nil {
				t.Fatal(err)
			}
		} else if _, err := db.Exec("UPDATE state SET value=?", int(txid)); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		states[txid], err = os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
	}
	write := func(level int, min, max ltx.TXID) {
		var buf bytes.Buffer
		enc, err := ltx.NewEncoder(&buf)
		if err != nil {
			t.Fatal(err)
		}
		data := states[max]
		if err := enc.EncodeHeader(ltx.Header{Version: ltx.Version, Flags: ltx.HeaderFlagNoChecksum, PageSize: 4096, Commit: uint32(len(data) / 4096), MinTXID: min, MaxTXID: max, Timestamp: origin.Add(time.Duration(max) * time.Minute).UnixMilli()}); err != nil {
			t.Fatal(err)
		}
		for offset := 0; offset < len(data); offset += 4096 {
			if err := enc.EncodePage(ltx.PageHeader{Pgno: uint32(offset/4096 + 1)}, data[offset:offset+4096]); err != nil {
				t.Fatal(err)
			}
		}
		if err := enc.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := client.WriteLTXFile(ctx, level, min, max, &buf); err != nil {
			t.Fatal(err)
		}
	}
	c := litestream.NewCompactor(client, slog.Default())
	compact := func() {
		for level := 1; level <= 3; level++ {
			info, err := c.Compact(ctx, level)
			if err != nil && !errors.Is(err, litestream.ErrNoCompaction) {
				t.Fatal(err)
			}
			if info != nil {
				t.Logf("L%d output %d-%d", level, info.MinTXID, info.MaxTXID)
			} else {
				t.Logf("L%d: %v", level, err)
			}
		}
	}
	write(litestream.SnapshotLevel, 1, 1)
	write(0, 2, 2)
	write(0, 3, 3)
	compact()
	write(0, 4, 4)
	write(litestream.SnapshotLevel, 1, 5)
	compact()
	write(0, 5, 5)
	write(0, 6, 6)
	compact()
	for level := 1; level <= 3; level++ {
		if err := c.VerifyLevelConsistency(ctx, level); err != nil {
			t.Fatal(err)
		}
	}
	return client, origin
}

func assertSnapshotCompactionRestore(t *testing.T, client litestream.ReplicaClient, txid ltx.TXID, timestamp time.Time, want int) {
	t.Helper()
	infos, err := litestream.CalcRestorePlan(t.Context(), client, txid, timestamp, slog.Default())
	if err != nil {
		t.Errorf("plan target=%d timestamp=%v: %v", txid, timestamp, err)
		return
	}
	var end ltx.TXID
	for _, info := range infos {
		t.Logf("plan L%d %d-%d", info.Level, info.MinTXID, info.MaxTXID)
		end = info.MaxTXID
	}
	if end != ltx.TXID(want) {
		t.Errorf("plan ends at %d, want %d", end, want)
	}
	output := filepath.Join(t.TempDir(), "restored.db")
	r := litestream.NewReplicaWithClient(nil, client)
	if err := r.Restore(t.Context(), litestream.RestoreOptions{OutputPath: output, TXID: txid, Timestamp: timestamp}); err != nil {
		t.Errorf("restore: %v", err)
		return
	}
	db, err := sql.Open("sqlite", output)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var value int
	if err := db.QueryRow("SELECT value FROM state").Scan(&value); err != nil {
		t.Fatal(err)
	}
	if value != want {
		t.Errorf("restored value=%d, want %d", value, want)
	}
}

func TestReplica_Restore_SnapshotCompactionRetention(t *testing.T) {
	for _, retention := range []string{"DB", "Compactor"} {
		t.Run(retention, func(t *testing.T) {
			client, origin := newSnapshotCompactionReplica(t)
			timestamp := origin.Add(4*time.Minute + 30*time.Second)
			t.Run("PinnedBefore", func(t *testing.T) { assertSnapshotCompactionRestore(t, client, 4, time.Time{}, 4) })
			t.Run("TimestampBefore", func(t *testing.T) { assertSnapshotCompactionRestore(t, client, 0, timestamp, 4) })
			if retention == "DB" {
				db := litestream.NewDB(filepath.Join(t.TempDir(), "unused.db"))
				db.Replica = litestream.NewReplicaWithClient(db, client)
				db.L0Retention = 5 * time.Minute
				if err := db.EnforceL0RetentionByTime(t.Context()); err != nil {
					t.Fatal(err)
				}
			} else if err := litestream.NewCompactor(client, slog.Default()).EnforceL0Retention(t.Context(), 5*time.Minute); err != nil {
				t.Fatal(err)
			}
			itr, err := client.LTXFiles(t.Context(), 0, 0, false)
			if err != nil {
				t.Fatal(err)
			}
			for itr.Next() {
				i := itr.Item()
				t.Logf("retained L0 %d-%d", i.MinTXID, i.MaxTXID)
				if i.MaxTXID == 4 {
					t.Fatal("target L0 was not aged out")
				}
			}
			if err := itr.Close(); err != nil {
				t.Fatal(err)
			}
			t.Run("PinnedAfter", func(t *testing.T) { assertSnapshotCompactionRestore(t, client, 4, time.Time{}, 4) })
			t.Run("TimestampAfter", func(t *testing.T) { assertSnapshotCompactionRestore(t, client, 0, timestamp, 4) })
			t.Run("LatestAfter", func(t *testing.T) { assertSnapshotCompactionRestore(t, client, 0, time.Time{}, 6) })
		})
	}
}

type lostAckReplicaClient struct {
	litestream.ReplicaClient
	fail bool
}

func (c *lostAckReplicaClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	info, err := c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
	if err == nil && c.fail {
		c.fail = false
		return nil, errors.New("upload committed but response lost")
	}
	return info, err
}

func TestReplica_Sync_SnapshotCleanupAfterLostAck(t *testing.T) {
	db, sqlDB := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqlDB)
	c := &lostAckReplicaClient{ReplicaClient: db.Replica.Client}
	db.Replica.Client = c
	if _, err := sqlDB.Exec("CREATE TABLE t (x INTEGER)"); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.Replica.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	c.fail = true
	if _, err := sqlDB.Exec("INSERT INTO t VALUES (2)"); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.Replica.Sync(t.Context()); err == nil {
		t.Fatal("expected upload error")
	}
	if err := db.Replica.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlDB.Exec("INSERT INTO t VALUES (3)"); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.Replica.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Compact(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	db.L0Retention = time.Nanosecond
	if err := db.EnforceL0RetentionByTime(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(db.LTXPath(0, 1, 1)); !os.IsNotExist(err) {
		t.Fatalf("superseded snapshot still on disk after retry and retention: %v", err)
	}
}

func TestReplica_Sync_DetachedReplicaPreservesStagingSnapshot(t *testing.T) {
	db, sqlDB := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqlDB)
	replica := litestream.NewReplicaWithClient(db, file.NewReplicaClient(t.TempDir()))
	if _, err := sqlDB.Exec("CREATE TABLE t (x INTEGER)"); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlDB.Exec("INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := replica.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(db.LTXPath(0, 1, 1)); err != nil {
		t.Fatalf("configured replica still needs staging snapshot: %v", err)
	}
	if err := db.Replica.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(db.LTXPath(0, 1, 1)); !os.IsNotExist(err) {
		t.Fatalf("configured replica did not clean up snapshot: %v", err)
	}
}

type countingWriteReplicaClient struct {
	litestream.ReplicaClient
	l9Writes  atomic.Int64
	failTXID  ltx.TXID
	failLevel int
}

func (c *countingWriteReplicaClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if c.failTXID != 0 && level == c.failLevel && minTXID == c.failTXID && maxTXID == c.failTXID {
		c.failTXID = 0
		return nil, errors.New("injected transient upload error")
	}
	info, err := c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
	if err == nil && level == litestream.SnapshotLevel {
		c.l9Writes.Add(1)
	}
	return info, err
}

func TestReplica_Sync_HealsMissingFirstIncrementAfterL9Base(t *testing.T) {
	ctx := t.Context()
	db, sqlDB := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqlDB)

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
		t.Fatal(err)
	} else if err := db.SyncAndWait(ctx); err != nil { // TXID 1 -> L9
		t.Fatal(err)
	}

	for id := 1; id <= 3; id++ {
		if _, err := sqlDB.ExecContext(ctx, `INSERT INTO t (id) VALUES (?);`, id); err != nil {
			t.Fatal(err)
		} else if err := db.SyncAndWait(ctx); err != nil { // TXID 2, 3, 4 -> L0
			t.Fatal(err)
		}
	}

	// Remove remote TXID 2 while local TXID 2 is still present and L1 is empty.
	if err := db.Replica.Client.DeleteLTXFiles(ctx, []*ltx.FileInfo{{Level: 0, MinTXID: 2, MaxTXID: 2}}); err != nil {
		t.Fatal(err)
	}

	// SyncStatus must report out of sync at the L9 base before repair.
	st, err := db.SyncStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.InSync || st.LocalTXID != 4 || st.RemoteTXID != 1 {
		t.Fatalf("SyncStatus before repair = %+v, want {LocalTXID:4 RemoteTXID:1 InSync:false}", st)
	}

	// InvalidatePos + Sync must detect and re-upload missing TXID 2.
	db.Replica.InvalidatePos()
	if err := db.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	st, err = db.SyncStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !st.InSync || st.LocalTXID != 4 || st.RemoteTXID != 4 {
		t.Fatalf("SyncStatus after repair = %+v, want {LocalTXID:4 RemoteTXID:4 InSync:true}", st)
	}

	// Latest restore must succeed and include all rows.
	restoredPath := filepath.Join(t.TempDir(), "restored.db")
	if err := db.Replica.Restore(ctx, litestream.RestoreOptions{
		OutputPath:     restoredPath,
		IntegrityCheck: litestream.IntegrityCheckQuick,
	}); err != nil {
		t.Fatalf("Restore() after TX2 gap repair failed: %v", err)
	}
	restoredSQL := testingutil.MustOpenSQLDB(t, restoredPath)
	defer testingutil.MustCloseSQLDB(t, restoredSQL)
	var count int
	if err := restoredSQL.QueryRowContext(ctx, `SELECT COUNT(*) FROM t;`).Scan(&count); err != nil {
		t.Fatal(err)
	} else if count != 3 {
		t.Fatalf("restored row count = %d, want 3", count)
	}
}

func TestReplica_Sync_NoDuplicateBaseUploadOnRestartOrRetry(t *testing.T) {
	ctx := t.Context()
	db, sqlDB := testingutil.MustOpenDBs(t)
	c := &countingWriteReplicaClient{ReplicaClient: db.Replica.Client}
	db.Replica.Client = c

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
		testingutil.MustCloseDBs(t, db, sqlDB)
		t.Fatal(err)
	}
	if err := db.SyncAndWait(ctx); err != nil {
		testingutil.MustCloseDBs(t, db, sqlDB)
		t.Fatal(err)
	}
	if got := c.l9Writes.Load(); got != 1 {
		testingutil.MustCloseDBs(t, db, sqlDB)
		t.Fatalf("initial L9 writes = %d, want 1", got)
	}

	// Position invalidation while idle at TXID 1 must not re-upload [1,1].
	db.Replica.InvalidatePos()
	if err := db.Replica.Sync(ctx); err != nil {
		testingutil.MustCloseDBs(t, db, sqlDB)
		t.Fatal(err)
	}
	if got := c.l9Writes.Load(); got != 1 {
		testingutil.MustCloseDBs(t, db, sqlDB)
		t.Fatalf("L9 writes after InvalidatePos = %d, want 1", got)
	}

	// Closing and reopening while idle at TXID 1 must not re-upload [1,1].
	dbPath := db.Path()
	if err := db.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := sqlDB.Close(); err != nil {
		t.Fatal(err)
	}

	db2 := testingutil.NewDB(t, dbPath)
	db2.MonitorInterval = 0
	db2.Replica = litestream.NewReplica(db2)
	db2.Replica.Client = c
	db2.Replica.MonitorEnabled = false
	if err := db2.Open(); err != nil {
		t.Fatal(err)
	}
	sqlDB2 := testingutil.MustOpenSQLDB(t, dbPath)
	defer testingutil.MustCloseDBs(t, db2, sqlDB2)

	if err := db2.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if got := c.l9Writes.Load(); got != 1 {
		t.Fatalf("L9 writes after restart at TXID 1 = %d, want 1", got)
	}

	// Transient failure uploading TXID 2 resets r.pos; retry must upload only TXID 2, not re-upload [1,1].
	if _, err := sqlDB2.ExecContext(ctx, `INSERT INTO t (id) VALUES (1);`); err != nil {
		t.Fatal(err)
	}
	if err := db2.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	c.failLevel = 0
	c.failTXID = 2
	if err := db2.Replica.Sync(ctx); err == nil {
		t.Fatal("expected injected TXID 2 upload error")
	}
	if err := db2.Replica.Sync(ctx); err != nil {
		t.Fatalf("retry Replica.Sync() failed: %v", err)
	}
	if got := c.l9Writes.Load(); got != 1 {
		t.Fatalf("L9 writes after TXID 2 retry = %d, want 1", got)
	}
}

func TestReplica_Sync_SnapshotBeforeBasePreservesPinnedRestore(t *testing.T) {
	ctx := t.Context()
	db, sqlDB := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqlDB)

	// Stage TXIDs 1, 2, 3 locally without running Replica.Sync yet.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE t (id INT);`); err != nil {
		t.Fatal(err)
	} else if err := db.Sync(ctx); err != nil { // TXID 1
		t.Fatal(err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO t (id) VALUES (2);`); err != nil {
		t.Fatal(err)
	} else if err := db.Sync(ctx); err != nil { // TXID 2
		t.Fatal(err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO t (id) VALUES (3);`); err != nil {
		t.Fatal(err)
	} else if err := db.Sync(ctx); err != nil { // TXID 3
		t.Fatal(err)
	}

	// Upload a periodic snapshot [1,3] to L9 before the initial [1,1] base is uploaded.
	snapInfo, err := db.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if snapInfo.MinTXID != 1 || snapInfo.MaxTXID != 3 {
		t.Fatalf("snapshot range = [%d,%d], want [1,3]", snapInfo.MinTXID, snapInfo.MaxTXID)
	}

	// First Replica.Sync must still upload [1,1] to L9 and [2,2],[3,3] to L0.
	if err := db.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Pinned restore to TXID 2 must succeed and contain only the TXID 2 row.
	restored2 := filepath.Join(t.TempDir(), "restored-tx2.db")
	if err := db.Replica.Restore(ctx, litestream.RestoreOptions{
		OutputPath:     restored2,
		TXID:           2,
		IntegrityCheck: litestream.IntegrityCheckQuick,
	}); err != nil {
		t.Fatalf("Restore(TXID=2) failed: %v", err)
	}
	sql2 := testingutil.MustOpenSQLDB(t, restored2)
	defer testingutil.MustCloseSQLDB(t, sql2)
	var count, sum int
	if err := sql2.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(SUM(id), 0) FROM t;`).Scan(&count, &sum); err != nil {
		t.Fatal(err)
	} else if count != 1 || sum != 2 {
		t.Fatalf("TXID 2 restored rows: count=%d sum=%d, want count=1 sum=2", count, sum)
	}

	// Pinned restore to TXID 1 must also succeed with the empty table.
	restored1 := filepath.Join(t.TempDir(), "restored-tx1.db")
	if err := db.Replica.Restore(ctx, litestream.RestoreOptions{
		OutputPath:     restored1,
		TXID:           1,
		IntegrityCheck: litestream.IntegrityCheckQuick,
	}); err != nil {
		t.Fatalf("Restore(TXID=1) failed: %v", err)
	}
	sql1 := testingutil.MustOpenSQLDB(t, restored1)
	defer testingutil.MustCloseSQLDB(t, sql1)
	if err := sql1.QueryRowContext(ctx, `SELECT COUNT(*) FROM t;`).Scan(&count); err != nil {
		t.Fatal(err)
	} else if count != 0 {
		t.Fatalf("TXID 1 restored row count = %d, want 0", count)
	}
}
