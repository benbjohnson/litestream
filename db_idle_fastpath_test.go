package litestream

import (
	"context"
	"database/sql"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

type idleSkipLogHook struct {
	slog.Handler
	hook func()
}

func (h idleSkipLogHook) Enabled(context.Context, slog.Level) bool { return true }

func (h idleSkipLogHook) Handle(_ context.Context, r slog.Record) error {
	if r.Message == "sync: skip" {
		var reason string
		r.Attrs(func(a slog.Attr) bool {
			if a.Key == "reason" {
				reason = a.Value.String()
				return false
			}
			return true
		})
		if reason == "wal unchanged" {
			h.hook()
		}
	}
	return nil
}

func TestDB_IdleMonitorFastPath_SameSizeWALRestartCapturesAllRows(t *testing.T) {
	runCase := func(t *testing.T, triggerViaMonitor bool) {
		db, s := newWALResetTestDB(t)
		ctx := t.Context()

		if _, err := s.Exec("CREATE TABLE _litestream_seq (id INTEGER PRIMARY KEY, seq INTEGER); CREATE TABLE _litestream_lock (id INTEGER)"); err != nil {
			t.Fatal(err)
		}
		var busy, walFrames, checkpointed int
		if err := s.QueryRow("PRAGMA wal_checkpoint(RESTART)").Scan(&busy, &walFrames, &checkpointed); err != nil || busy != 0 {
			t.Fatalf("restart checkpoint: busy=%d err=%v", busy, err)
		}
		if walFrames == 0 {
			t.Fatal("expected non-empty backfilled WAL before first sync")
		}

		// Initial sync publishes TXID 1 and populates the idle cache from the published LTX.
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}

		oldHdr, err := readWALHeader(db.WALPath())
		if err != nil {
			t.Fatal(err)
		}
		oldInfo, err := os.Stat(db.WALPath())
		if err != nil {
			t.Fatal(err)
		}
		posBefore, err := db.Pos()
		if err != nil {
			t.Fatal(err)
		}

		// During the idle monitor skip, write walFrames autocommits on another connection
		// so SQLite restarts the WAL with new salts while keeping the exact same file size.
		var fired atomic.Bool
		origLogger := db.Logger
		db.Logger = slog.New(idleSkipLogHook{
			Handler: origLogger.Handler(),
			hook: func() {
				if !fired.CompareAndSwap(false, true) {
					return
				}
				for i := range walFrames {
					if _, err := s.Exec("INSERT INTO data VALUES(?, zeroblob(20))", i); err != nil {
						t.Errorf("insert row %d during idle skip: %v", i, err)
					}
				}
			},
		})
		if err := db.syncMonitor(ctx); err != nil {
			t.Fatal(err)
		}
		db.Logger = origLogger

		if !fired.Load() {
			t.Fatal("expected idle monitor skip log hook to fire")
		}

		newHdr, err := readWALHeader(db.WALPath())
		if err != nil {
			t.Fatal(err)
		}
		newInfo, err := os.Stat(db.WALPath())
		if err != nil {
			t.Fatal(err)
		}
		if string(newHdr[16:24]) == string(oldHdr[16:24]) {
			t.Fatal("expected WAL salts to change after restart")
		}
		if newInfo.Size() != oldInfo.Size() {
			t.Fatalf("expected same physical WAL size after restart: before=%d after=%d", oldInfo.Size(), newInfo.Size())
		}

		if triggerViaMonitor {
			// A subsequent monitor tick must miss the cache due to changed salts and capture all rows.
			if err := db.syncMonitor(ctx); err != nil {
				t.Fatal(err)
			}
		} else {
			// Explicit Sync / SyncAndWait / Close must never skip and must capture all rows.
			for range 3 {
				if err := db.Sync(ctx); err != nil {
					t.Fatal(err)
				}
			}
		}

		posAfter, err := db.Pos()
		if err != nil {
			t.Fatal(err)
		}
		if posAfter.TXID <= posBefore.TXID {
			t.Fatalf("expected TXID to advance after same-size WAL restart: before=%s after=%s", posBefore.TXID, posAfter.TXID)
		}

		if err := db.SyncAndWait(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(ctx); err != nil {
			t.Fatal(err)
		}

		restorePath := filepath.Join(t.TempDir(), "restored.db")
		r := NewDB(restorePath)
		r.Replica = NewReplica(r)
		r.Replica.Client = db.Replica.Client
		if err := r.Replica.Restore(ctx, RestoreOptions{OutputPath: restorePath}); err != nil {
			t.Fatal(err)
		}

		restored, err := sql.Open("sqlite", restorePath)
		if err != nil {
			t.Fatal(err)
		}
		defer restored.Close()

		for name, conn := range map[string]*sql.DB{"source": s, "restored": restored} {
			var count int
			if err := conn.QueryRow("SELECT count(*) FROM data").Scan(&count); err != nil {
				t.Fatalf("%s count: %v", name, err)
			}
			var check string
			if err := conn.QueryRow("PRAGMA integrity_check").Scan(&check); err != nil {
				t.Fatalf("%s integrity_check: %v", name, err)
			}
			if count != walFrames || check != "ok" {
				t.Fatalf("%s: got count=%d integrity=%q, want count=%d integrity=ok", name, count, check, walFrames)
			}
		}
	}

	t.Run("MonitorTickAfterRestart", func(t *testing.T) {
		runCase(t, true)
	})
	t.Run("ExplicitSyncAndCloseAfterRestart", func(t *testing.T) {
		runCase(t, false)
	})
}

func TestDB_IdleMonitorFastPath_ExplicitSyncDetectsMissingL0Anchor(t *testing.T) {
	db, s := newWALResetTestDB(t)
	ctx := t.Context()

	if _, err := s.Exec("INSERT INTO data(value) VALUES (zeroblob(100))"); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Monitor tick should take the idle fast-path.
	if err := db.syncMonitor(ctx); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(syncSkippedCounterVec.WithLabelValues(db.Path())); got != 1 {
		t.Fatalf("litestream_sync_skipped_total=%v, want 1", got)
	}
	if got := testutil.ToFloat64(dbIdleGaugeVec.WithLabelValues(db.Path())); got != 1 {
		t.Fatalf("litestream_db_idle=%v, want 1", got)
	}

	// Remove the latest L0 anchor file.
	pos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	anchorPath := db.LTXPath(0, pos.TXID, pos.TXID)
	if err := os.Rename(anchorPath, anchorPath+".missing"); err != nil {
		t.Fatal(err)
	}

	// Explicit Sync must NOT skip and must immediately return an error.
	if err := db.Sync(ctx); err == nil {
		t.Fatal("expected explicit Sync to fail when latest L0 anchor is missing")
	}
	if got := testutil.ToFloat64(dbIdleGaugeVec.WithLabelValues(db.Path())); got != 0 {
		t.Fatalf("litestream_db_idle=%v after explicit Sync error, want 0", got)
	}

	// SyncAndWait must also fail immediately.
	if err := db.SyncAndWait(ctx); err == nil {
		t.Fatal("expected SyncAndWait to fail when latest L0 anchor is missing")
	}

	// Restore anchor so t.Cleanup Close succeeds cleanly.
	if err := os.Rename(anchorPath+".missing", anchorPath); err != nil {
		t.Fatal(err)
	}
}

func TestDB_IdleMonitorFastPath_SkipsNOOPCheckpointAndRespectsFullVerifyInterval(t *testing.T) {
	db, s := newWALResetTestDB(t)
	ctx := t.Context()

	var noopCount atomic.Int64
	db.onWALIndexMaxFrame = func() {
		noopCount.Add(1)
	}

	if _, err := s.Exec("INSERT INTO data(value) VALUES (zeroblob(100))"); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if got := noopCount.Load(); got == 0 {
		t.Fatal("expected initial Sync to run walIndexMaxFrame")
	}

	// 1. Periodic monitor tick on unchanged WAL skips NOOP checkpoint.
	noopCount.Store(0)
	if err := db.syncMonitor(ctx); err != nil {
		t.Fatal(err)
	}
	if got := noopCount.Load(); got != 0 {
		t.Fatalf("expected idle monitor tick to skip NOOP checkpoint, got %d calls", got)
	}
	if got := testutil.ToFloat64(syncSkippedCounterVec.WithLabelValues(db.Path())); got != 1 {
		t.Fatalf("litestream_sync_skipped_total=%v, want 1", got)
	}
	if got := testutil.ToFloat64(dbIdleGaugeVec.WithLabelValues(db.Path())); got != 1 {
		t.Fatalf("litestream_db_idle=%v, want 1", got)
	}

	// 2. Explicit Sync never skips, even when WAL is unchanged, and clears idle gauge.
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if got := noopCount.Load(); got != 1 {
		t.Fatalf("expected explicit Sync to run NOOP checkpoint, got %d calls", got)
	}
	if got := testutil.ToFloat64(syncSkippedCounterVec.WithLabelValues(db.Path())); got != 1 {
		t.Fatalf("litestream_sync_skipped_total=%v after explicit Sync, want 1", got)
	}
	if got := testutil.ToFloat64(dbIdleGaugeVec.WithLabelValues(db.Path())); got != 0 {
		t.Fatalf("litestream_db_idle=%v after explicit Sync with no LTX, want 0", got)
	}

	// 3. Another monitor tick skips again.
	if err := db.syncMonitor(ctx); err != nil {
		t.Fatal(err)
	}
	if got := noopCount.Load(); got != 1 {
		t.Fatalf("expected second idle monitor tick to skip NOOP checkpoint, got %d calls", got)
	}
	if got := testutil.ToFloat64(syncSkippedCounterVec.WithLabelValues(db.Path())); got != 2 {
		t.Fatalf("litestream_sync_skipped_total=%v, want 2", got)
	}
	if got := testutil.ToFloat64(dbIdleGaugeVec.WithLabelValues(db.Path())); got != 1 {
		t.Fatalf("litestream_db_idle=%v, want 1", got)
	}

	// 4. When FullVerifyInterval has elapsed, monitor tick runs full verify.
	db.mu.Lock()
	db.idle.lastFullVerifyAt = time.Now().Add(-2 * db.FullVerifyInterval)
	db.mu.Unlock()

	if err := db.syncMonitor(ctx); err != nil {
		t.Fatal(err)
	}
	if got := noopCount.Load(); got != 2 {
		t.Fatalf("expected monitor tick after FullVerifyInterval to run NOOP checkpoint, got %d calls", got)
	}
	if got := testutil.ToFloat64(dbIdleGaugeVec.WithLabelValues(db.Path())); got != 0 {
		t.Fatalf("litestream_db_idle=%v after FullVerifyInterval full verify, want 0", got)
	}

	// 5. After a new write, monitor tick detects change and syncs.
	posBefore, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec("INSERT INTO data(value) VALUES (zeroblob(100))"); err != nil {
		t.Fatal(err)
	}
	if err := db.syncMonitor(ctx); err != nil {
		t.Fatal(err)
	}
	if got := noopCount.Load(); got != 3 {
		t.Fatalf("expected monitor tick after write to run NOOP checkpoint, got %d calls", got)
	}
	posAfter, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	if posAfter.TXID <= posBefore.TXID {
		t.Fatalf("expected TXID to advance after write: before=%s after=%s", posBefore.TXID, posAfter.TXID)
	}
}

func TestDB_IdleMonitorFastPath_CloseDeletesIdleMetrics(t *testing.T) {
	path := filepath.Join(t.TempDir(), "close-idle-metrics")
	db := mustOpenMetricsDB(t, path)
	mustWriteAndSyncMetricsDB(t, db)

	if err := db.syncMonitor(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(syncSkippedCounterVec.WithLabelValues(path)); got != 1 {
		t.Fatalf("litestream_sync_skipped_total=%v, want 1", got)
	}
	if got := testutil.ToFloat64(dbIdleGaugeVec.WithLabelValues(path)); got != 1 {
		t.Fatalf("litestream_db_idle=%v, want 1", got)
	}

	if err := db.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := gatherDBSeries(t, path, filepath.Base(path)); len(got) != 0 {
		t.Fatalf("series remain after close: %v", got)
	}
}

func TestDB_IdleMonitorFastPath_InvalidatesOnResetAndError(t *testing.T) {
	db, s := newWALResetTestDB(t)
	ctx := t.Context()

	var noopCount atomic.Int64
	db.onWALIndexMaxFrame = func() {
		noopCount.Add(1)
	}

	if _, err := s.Exec("INSERT INTO data(value) VALUES (zeroblob(100))"); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Confirm idle skip works before reset.
	noopCount.Store(0)
	if err := db.syncMonitor(ctx); err != nil {
		t.Fatal(err)
	}
	if got := noopCount.Load(); got != 0 {
		t.Fatalf("expected idle skip before reset, got %d NOOP calls", got)
	}

	// ResetLocalState must invalidate the idle cache so the next monitor tick
	// runs full verification and recreates TXID 1.
	if err := db.ResetLocalState(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.syncMonitor(ctx); err != nil {
		t.Fatal(err)
	}
	if got := noopCount.Load(); got != 1 {
		t.Fatalf("expected monitor tick after ResetLocalState to run full sync, got %d NOOP calls", got)
	}
	pos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	if pos.TXID != 1 {
		t.Fatalf("expected TXID=1 after ResetLocalState + syncMonitor, got %s", pos.TXID)
	}
}

func TestDB_IdleMonitorFastPath_BlockedCheckpointDoesNotReviveInvalidatedIdleState(t *testing.T) {
	t.Run("RecoveryAfterAnchorRemovalAndBlockedCheckpoint", func(t *testing.T) {
		db, s := newWALResetTestDB(t)
		ctx := t.Context()

		// Publish TXID 1 and TXID 2 and upload both to the replica.
		if _, err := s.Exec("INSERT INTO data(value) VALUES (zeroblob(100))"); err != nil {
			t.Fatal(err)
		}
		if err := db.SyncAndWait(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Exec("INSERT INTO data(value) VALUES (zeroblob(100))"); err != nil {
			t.Fatal(err)
		}
		if err := db.SyncAndWait(ctx); err != nil {
			t.Fatal(err)
		}

		// Publish TXID 3 locally without uploading it to the replica yet.
		if _, err := s.Exec("INSERT INTO data(value) VALUES (zeroblob(100))"); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		pos3, err := db.Pos()
		if err != nil {
			t.Fatal(err)
		}
		if pos3.TXID != 3 {
			t.Fatalf("expected local TXID=3, got %s", pos3.TXID)
		}

		// Hold chkMu via a real SnapshotReader so Checkpoint(PASSIVE) returns early.
		_, sr, err := db.SnapshotReader(ctx)
		if err != nil {
			t.Fatal(err)
		}

		// Move the unuploaded TXID 3 anchor aside and invalidate cached position/idle state
		// via deleteLocalLTXFile on TXID 1.
		anchor3 := db.LTXPath(0, 3, 3)
		if err := os.Rename(anchor3, anchor3+".aside"); err != nil {
			_ = sr.Close()
			t.Fatal(err)
		}
		if err := db.deleteLocalLTXFile(0, 1, 1); err != nil {
			_ = sr.Close()
			t.Fatal(err)
		}

		// Blocked checkpoint must NOT revive the invalidated idle state.
		if err := db.Checkpoint(ctx, CheckpointModePassive); err != nil {
			_ = sr.Close()
			t.Fatal(err)
		}
		if err := sr.Close(); err != nil {
			t.Fatal(err)
		}

		// The very next monitor tick must verify and rebuild TXID 3 instead of skipping.
		skippedBefore := testutil.ToFloat64(syncSkippedCounterVec.WithLabelValues(db.Path()))
		if err := db.syncMonitor(ctx); err != nil {
			t.Fatal(err)
		}
		if got := testutil.ToFloat64(syncSkippedCounterVec.WithLabelValues(db.Path())); got != skippedBefore {
			t.Fatalf("expected monitor tick after blocked checkpoint not to skip: before=%v after=%v", skippedBefore, got)
		}

		// Upload using Replica.Sync alone and restore; all 3 rows must be present.
		if err := db.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}

		restorePath := filepath.Join(t.TempDir(), "restored.db")
		r := NewDB(restorePath)
		r.Replica = NewReplica(r)
		r.Replica.Client = db.Replica.Client
		if err := r.Replica.Restore(ctx, RestoreOptions{OutputPath: restorePath}); err != nil {
			t.Fatal(err)
		}
		restored, err := sql.Open("sqlite", restorePath)
		if err != nil {
			t.Fatal(err)
		}
		defer restored.Close()

		var count int
		if err := restored.QueryRow("SELECT count(*) FROM data").Scan(&count); err != nil {
			t.Fatal(err)
		}
		var check string
		if err := restored.QueryRow("PRAGMA integrity_check").Scan(&check); err != nil {
			t.Fatal(err)
		}
		if count != 3 || check != "ok" {
			t.Fatalf("restored count=%d integrity=%q, want 3 and ok", count, check)
		}
	})

	t.Run("BlockedCheckpointAfterSyncErrorStillForcesVerify", func(t *testing.T) {
		db, s := newWALResetTestDB(t)
		ctx := t.Context()

		if _, err := s.Exec("INSERT INTO data(value) VALUES (zeroblob(100))"); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}

		// Force a Pos/anchor error so idle state is invalidated.
		pos, err := db.Pos()
		if err != nil {
			t.Fatal(err)
		}
		anchor := db.LTXPath(0, pos.TXID, pos.TXID)
		if err := os.Rename(anchor, anchor+".aside"); err != nil {
			t.Fatal(err)
		}
		db.invalidatePosCache()
		if err := db.Sync(ctx); err != nil {
			// Expected error or resync; restore anchor to test blocked-checkpoint revival.
		}
		// Restore original anchor and force an explicit error via missing anchor + cached pos.
		if err := os.Rename(anchor+".aside", anchor); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		// Arm idle state, then invalidate via explicit error on missing anchor, then restore anchor.
		if err := db.syncMonitor(ctx); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(anchor, anchor+".aside"); err != nil {
			t.Fatal(err)
		}
		if err := db.Checkpoint(ctx, CheckpointModePassive); err == nil {
			t.Fatal("expected explicit Checkpoint to fail when latest L0 anchor is missing")
		}
		if got := testutil.ToFloat64(dbIdleGaugeVec.WithLabelValues(db.Path())); got != 0 {
			t.Fatalf("litestream_db_idle=%v after explicit Checkpoint error, want 0", got)
		}
		if err := os.Rename(anchor+".aside", anchor); err != nil {
			t.Fatal(err)
		}

		// Hold chkMu so blocked Checkpoint returns early without verifying WAL frames.
		_, sr, err := db.SnapshotReader(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Checkpoint(ctx, CheckpointModePassive); err != nil {
			_ = sr.Close()
			t.Fatal(err)
		}
		if err := sr.Close(); err != nil {
			t.Fatal(err)
		}

		// Next monitor tick must verify (not skip).
		skippedBefore := testutil.ToFloat64(syncSkippedCounterVec.WithLabelValues(db.Path()))
		if err := db.syncMonitor(ctx); err != nil {
			t.Fatal(err)
		}
		if got := testutil.ToFloat64(syncSkippedCounterVec.WithLabelValues(db.Path())); got != skippedBefore {
			t.Fatalf("expected monitor tick after error + blocked checkpoint not to skip: before=%v after=%v", skippedBefore, got)
		}
	})
}

func TestDB_IdleMonitorFastPath_PartialResetInvalidatesIdleState(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("chmod read-only test skipped when running as root")
	}

	runCase := func(t *testing.T, initialUploads int) {
		db, s := newWALResetTestDB(t)
		db.ShutdownSyncTimeout = 200 * time.Millisecond
		ctx := t.Context()

		for range initialUploads {
			if _, err := s.Exec("INSERT INTO data(value) VALUES (zeroblob(100))"); err != nil {
				t.Fatal(err)
			}
			if err := db.SyncAndWait(ctx); err != nil {
				t.Fatal(err)
			}
		}

		// Confirm idle skip works before partial reset.
		skippedBefore := testutil.ToFloat64(syncSkippedCounterVec.WithLabelValues(db.Path()))
		if err := db.syncMonitor(ctx); err != nil {
			t.Fatal(err)
		}
		if got := testutil.ToFloat64(syncSkippedCounterVec.WithLabelValues(db.Path())); got != skippedBefore+1 {
			t.Fatalf("expected idle skip before partial reset: before=%v after=%v", skippedBefore, got)
		}

		// Create a non-empty sibling level directory and make it read-only so
		// os.RemoveAll removes L0 but fails on the sibling directory.
		siblingDir := db.LTXLevelDir(1)
		if err := os.MkdirAll(siblingDir, 0o755); err != nil {
			t.Fatal(err)
		}
		siblingFile := filepath.Join(siblingDir, "keep")
		if err := os.WriteFile(siblingFile, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(siblingDir, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = os.Chmod(siblingDir, 0o755)
		})

		if err := db.ResetLocalState(ctx); err == nil {
			t.Fatal("expected ResetLocalState to return permission error on read-only sibling dir")
		}

		// Restore permissions while L0 remains deleted.
		if err := os.Chmod(siblingDir, 0o755); err != nil {
			t.Fatal(err)
		}

		// Next monitor tick MUST verify (not skip) and report the missing L0 anchor
		// rather than silently reusing TXID 1.
		skippedAfterReset := testutil.ToFloat64(syncSkippedCounterVec.WithLabelValues(db.Path()))
		if err := db.syncMonitor(ctx); err == nil {
			t.Fatal("expected monitor tick after partial ResetLocalState to return missing-anchor error")
		}
		if got := testutil.ToFloat64(syncSkippedCounterVec.WithLabelValues(db.Path())); got != skippedAfterReset {
			t.Fatalf("expected monitor tick after partial ResetLocalState not to skip: before=%v after=%v", skippedAfterReset, got)
		}

		// Commit a new row and verify SyncAndWait also returns the missing-anchor error
		// instead of silently acknowledging a stale replica.
		if _, err := s.Exec("INSERT INTO data(value) VALUES (zeroblob(100))"); err != nil {
			t.Fatal(err)
		}
		if err := db.SyncAndWait(ctx); err == nil {
			t.Fatal("expected SyncAndWait after partial ResetLocalState to return missing-anchor error")
		}

		// Complete reset cleanly so t.Cleanup Close exits without error.
		if err := db.ResetLocalState(ctx); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("AfterTXID1Upload", func(t *testing.T) {
		runCase(t, 1)
	})
	t.Run("AfterTXID2Upload", func(t *testing.T) {
		runCase(t, 2)
	})
}
