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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/internal/testingutil"
	"github.com/benbjohnson/litestream/mock"
)

func TestStore_EnforceSnapshotRetention_PreservesCompactionInputs(t *testing.T) {
	for _, level := range []int{4, 5} {
		t.Run(fmt.Sprintf("L%d", level), func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			db := testingutil.NewDB(t, filepath.Join(dir, "db"))
			db.MonitorInterval = 0
			db.ShutdownSyncTimeout = 0
			client := file.NewReplicaClient(filepath.Join(dir, "replica"))
			db.Replica = litestream.NewReplicaWithClient(db, client)
			db.Replica.MonitorEnabled = false
			require.NoError(t, db.Open())
			defer testingutil.MustCloseDB(t, db)

			var levels litestream.CompactionLevels
			for i := 0; i <= level; i++ {
				levels = append(levels, &litestream.CompactionLevel{Level: i, Interval: time.Duration(i) * time.Minute})
			}
			store := litestream.NewStore([]*litestream.DB{db}, levels)
			store.SnapshotRetention = time.Minute

			compactor := litestream.NewCompactor(client, db.Logger)
			createTestLTXFile(t, client, level-2, 1, 10)
			_, err := compactor.Compact(ctx, level-1)
			require.NoError(t, err)
			createTestLTXFile(t, client, level-2, 11, 20)
			createTestLTXFile(t, client, level-2, 21, 30)
			createTestLTXFileWithTimestamp(t, client, litestream.SnapshotLevel, 1, 100, time.Now().Add(-time.Hour))
			createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 200)

			require.NoError(t, store.EnforceSnapshotRetention(ctx, db))
			_, err = compactor.Compact(ctx, level-1)
			require.NoError(t, err)
			info, err := compactor.Compact(ctx, level)
			require.NoError(t, err)
			require.Equal(t, ltx.TXID(1), info.MinTXID)
			require.Equal(t, ltx.TXID(30), info.MaxTXID)
		})
	}
}

func TestStore_EnforceSnapshotRetention_ExistingGap(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	db := testingutil.NewDB(t, filepath.Join(dir, "db"))
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	client := file.NewReplicaClient(filepath.Join(dir, "replica"))
	db.Replica = litestream.NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false
	require.NoError(t, db.Open())
	defer testingutil.MustCloseDB(t, db)
	store := litestream.NewStore([]*litestream.DB{db}, litestream.DefaultCompactionLevels)
	store.SnapshotRetention = time.Minute

	// L3 has consumed TXIDs 1-10, and L2 is missing TXIDs 21-30.
	old := time.Now().Add(-time.Hour)
	createTestLTXFile(t, client, 3, 1, 10)
	createTestLTXFile(t, client, 2, 11, 20)
	createTestLTXFile(t, client, 2, 31, 40)
	createTestLTXFileWithTimestamp(t, client, litestream.SnapshotLevel, 1, 40, old)

	compactor := litestream.NewCompactor(client, db.Logger)
	// Each round adds an L2 file and expires the previous snapshot before L3 compacts.
	for i, wantMaxTXID := range []ltx.TXID{20, 60, 70} {
		maxTXID := ltx.TXID(50 + 10*i)
		createTestLTXFile(t, client, 2, maxTXID-9, maxTXID)
		createTestLTXFileWithTimestamp(t, client, litestream.SnapshotLevel, 1, maxTXID, old)
		require.NoError(t, store.EnforceSnapshotRetention(ctx, db))
		info, err := compactor.Compact(ctx, 3)
		require.NoError(t, err)
		require.Equal(t, wantMaxTXID, info.MaxTXID)
	}
}

func TestStore_EnforceSnapshotRetention_ConsumedBoundary(t *testing.T) {
	for _, tt := range []struct {
		name      string
		consumed  ltx.TXID
		floor     ltx.TXID
		wantClamp bool
		topLevel  bool
		want      []ltx.TXID
	}{
		{name: "EmptyNextLevel", wantClamp: true, want: []ltx.TXID{10, 20, 30}},
		{name: "ConsumedFile", consumed: 10, wantClamp: true, want: []ltx.TXID{20, 30}},
		{name: "PartiallyConsumedFile", consumed: 15, wantClamp: true, want: []ltx.TXID{20, 30}},
		{name: "ConsumedAllFiles", consumed: 30, wantClamp: true, want: []ltx.TXID{30}},
		{name: "ExactConsumedBoundary", consumed: 29, floor: 30, want: []ltx.TXID{30}},
		{name: "CaughtUp", consumed: 30, floor: 30, want: []ltx.TXID{30}},
		{name: "SnapshotBoundary", consumed: 30, floor: 15, want: []ltx.TXID{20, 30}},
		{name: "HighestLevel", topLevel: true, want: []ltx.TXID{30}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			db := testingutil.NewDB(t, filepath.Join(dir, "db"))
			db.MonitorInterval = 0
			db.ShutdownSyncTimeout = 0
			client := file.NewReplicaClient(filepath.Join(dir, "replica"))
			db.Replica = litestream.NewReplicaWithClient(db, client)
			db.Replica.MonitorEnabled = false
			require.NoError(t, db.Open())
			defer testingutil.MustCloseDB(t, db)
			levels := litestream.CompactionLevels{{Level: 0}, {Level: 1, Interval: time.Minute}}
			if !tt.topLevel {
				levels = append(levels, &litestream.CompactionLevel{Level: 2, Interval: time.Hour})
			}
			store := litestream.NewStore([]*litestream.DB{db}, levels)
			store.SnapshotRetention = time.Minute
			for minTXID := ltx.TXID(1); minTXID < 30; minTXID += 10 {
				createTestLTXFile(t, client, 1, minTXID, minTXID+9)
			}
			if tt.consumed > 0 {
				createTestLTXFile(t, client, 2, 1, tt.consumed)
			}
			floor := tt.floor
			if floor == 0 {
				floor = 100
			}
			createTestLTXFileWithTimestamp(t, client, litestream.SnapshotLevel, 1, floor, time.Now().Add(-time.Hour))
			createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 200)
			var logs bytes.Buffer
			db.SetLogger(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
			require.NoError(t, store.EnforceSnapshotRetention(ctx, db))
			const message = "intermediate retention cutoff clamped"
			if tt.wantClamp {
				wantLog := fmt.Sprintf("level=DEBUG msg=%q ltx_level=1 next_level=2 min_snapshot_txid=%s next_level_max_txid=%s min_txid=%s", message, floor, tt.consumed, tt.consumed+1)
				require.Contains(t, logs.String(), wantLog)
			} else {
				require.NotContains(t, logs.String(), message)
			}
			itr, err := client.LTXFiles(ctx, 1, 0, false)
			require.NoError(t, err)
			var got []ltx.TXID
			for itr.Next() {
				got = append(got, itr.Item().MaxTXID)
			}
			require.NoError(t, itr.Close())
			require.Equal(t, tt.want, got)
		})
	}
}

func TestStore_EnforceSnapshotRetention_ProgressError(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	db := testingutil.NewDB(t, filepath.Join(dir, "db"))
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	client := file.NewReplicaClient(filepath.Join(dir, "replica"))
	want := errors.New("progress unavailable")
	var fail bool
	db.Replica = litestream.NewReplicaWithClient(db, &mock.ReplicaClient{
		LTXFilesFunc: func(ctx context.Context, level int, seek ltx.TXID, metadata bool) (ltx.FileIterator, error) {
			if fail && level == 2 {
				return nil, want
			}
			return client.LTXFiles(ctx, level, seek, metadata)
		},
		DeleteLTXFilesFunc: client.DeleteLTXFiles,
	})
	db.Replica.MonitorEnabled = false
	require.NoError(t, db.Open())
	defer testingutil.MustCloseDB(t, db)
	store := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{{Level: 0}, {Level: 1, Interval: time.Minute}, {Level: 2, Interval: time.Hour}})
	createTestLTXFile(t, client, 1, 1, 10)
	createTestLTXFile(t, client, 1, 11, 20)
	fail = true
	require.ErrorIs(t, store.EnforceSnapshotRetention(ctx, db), want)
	r, err := client.OpenLTXFile(ctx, 1, 1, 10, 0, 0)
	require.NoError(t, err)
	require.NoError(t, r.Close())
}

func TestStore_Open_InitError(t *testing.T) {
	want := errors.New("init error")
	db := litestream.NewDB(filepath.Join(t.TempDir(), "db"))
	db.Replica = litestream.NewReplicaWithClient(db, &mock.ReplicaClient{
		InitFunc: func(context.Context) error { return want },
	})

	store := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{{Level: 0}})
	store.CompactionMonitorEnabled = false
	if err := store.Open(t.Context()); !errors.Is(err, want) {
		t.Fatalf("Open() error = %v, want %v", err, want)
	}
}

func TestStore_Open_InitErrorDoesNotOpenDBs(t *testing.T) {
	want := errors.New("init error")
	initStarted := make(chan struct{})
	allowFailure := make(chan struct{})

	db0 := litestream.NewDB(filepath.Join(t.TempDir(), "db0"))
	db0.MonitorInterval = 0
	db0.Replica = litestream.NewReplicaWithClient(db0, &mock.ReplicaClient{
		InitFunc: func(context.Context) error {
			close(initStarted)
			<-allowFailure
			return nil
		},
	})
	t.Cleanup(func() {
		if db0.IsOpen() {
			if err := db0.Close(context.Background()); err != nil {
				t.Errorf("close db0: %v", err)
			}
		}
	})

	db1 := litestream.NewDB(filepath.Join(t.TempDir(), "db1"))
	db1.MonitorInterval = 0
	db1.Replica = litestream.NewReplicaWithClient(db1, &mock.ReplicaClient{
		InitFunc: func(context.Context) error {
			<-initStarted
			close(allowFailure)
			return want
		},
	})

	store := litestream.NewStore([]*litestream.DB{db0, db1}, litestream.CompactionLevels{{Level: 0}})
	store.CompactionMonitorEnabled = false
	if err := store.Open(t.Context()); !errors.Is(err, want) {
		t.Fatalf("Open() error = %v, want %v", err, want)
	}
	if db0.IsOpen() {
		t.Fatal("db0 opened before all replica clients initialized")
	}
	if db1.IsOpen() {
		t.Fatal("db1 opened before all replica clients initialized")
	}
}

func TestStore_OpenDefersReplicaRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	sqldb := testingutil.MustOpenSQLDB(t, path)
	defer testingutil.MustCloseSQLDB(t, sqldb)
	_, err := sqldb.Exec(`CREATE TABLE t (v TEXT)`)
	require.NoError(t, err)

	client := file.NewReplicaClient(t.TempDir())
	db := litestream.NewDB(path)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = litestream.NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false
	s := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{{Level: 0}})
	s.CompactionMonitorEnabled = false
	s.L0RetentionCheckInterval = 0
	defer func() {
		db.Replica.Client = client
		require.NoError(t, s.Close(context.Background()))
	}()

	listCalls := 0
	syncCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	db.Replica.Client = &mock.ReplicaClient{
		LTXFilesFunc: func(ctx context.Context, _ int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
			listCalls++
			cancel()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			default:
				return nil, errors.New("recovery did not receive the sync context")
			}
		},
	}
	require.NoError(t, s.Open(t.Context()))
	require.Zero(t, listCalls, "Open must not list remote LTX files")
	require.Positive(t, db.PageSize(), "Open must attach to the local WAL")

	require.ErrorIs(t, db.Sync(syncCtx), context.Canceled)
	require.Equal(t, 1, listCalls)
	_, err = s.CompactDB(t.Context(), db, s.SnapshotLevel())
	require.ErrorIs(t, err, litestream.ErrDBNotReady)

	db.Replica.Client = client
	require.NoError(t, db.Sync(t.Context()))
	_, err = sqldb.ExecContext(t.Context(), `INSERT INTO t VALUES ('ready')`)
	require.NoError(t, err)
	require.NoError(t, db.Sync(t.Context()))
	_, err = s.CompactDB(t.Context(), db, s.SnapshotLevel())
	require.NoError(t, err)
}

func TestStore_CompactDBWaitsForStartupSync(t *testing.T) {
	for _, reuse := range []bool{false, true} {
		t.Run(fmt.Sprintf("ReuseDB=%v", reuse), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db")
			sqldb := testingutil.MustOpenSQLDB(t, path)
			_, err := sqldb.Exec(`CREATE TABLE t (v TEXT); INSERT INTO t VALUES ('original')`)
			require.NoError(t, err)
			client := file.NewReplicaClient(t.TempDir())
			newDB := func() *litestream.DB {
				db := litestream.NewDB(path)
				db.MonitorInterval = 0
				db.CheckpointInterval = 0
				db.ShutdownSyncTimeout = 0
				db.Replica = litestream.NewReplicaWithClient(db, client)
				db.Replica.MonitorEnabled = false
				return db
			}
			db := newDB()
			require.NoError(t, db.Open())
			require.NoError(t, db.Sync(t.Context()))
			testingutil.MustCloseSQLDB(t, sqldb)
			require.NoError(t, db.Close(t.Context()))

			sqldb = testingutil.MustOpenSQLDB(t, path)
			_, err = sqldb.Exec(`UPDATE t SET v = 'changed while stopped'`)
			require.NoError(t, err)
			testingutil.MustCloseSQLDB(t, sqldb)
			if !reuse {
				db = newDB()
			}
			s := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{
				{Level: 0}, {Level: 1, Interval: time.Second},
			})
			s.SnapshotInterval = time.Nanosecond
			s.CompactionMonitorEnabled = false
			s.L0RetentionCheckInterval = 0
			require.NoError(t, s.Open(t.Context()))
			defer func() { require.NoError(t, s.Close(context.Background())) }()
			pos, err := db.Pos()
			require.NoError(t, err)
			require.NotZero(t, pos.TXID)

			for _, level := range []*litestream.CompactionLevel{s.SnapshotLevel(), {Level: 1, Interval: time.Second}} {
				_, err := s.CompactDB(t.Context(), db, level)
				require.ErrorIs(t, err, litestream.ErrDBNotReady, "level %d", level.Level)
			}
			_, reader, err := db.SnapshotReader(t.Context())
			if reader != nil {
				require.NoError(t, reader.Close())
			}
			require.ErrorIs(t, err, litestream.ErrDBNotReady)
			_, err = db.Compact(t.Context(), 1)
			require.ErrorIs(t, err, litestream.ErrDBNotReady)

			require.NoError(t, db.Sync(t.Context()))
			verifiedPos, err := db.Pos()
			require.NoError(t, err)
			require.Greater(t, verifiedPos.TXID, pos.TXID)
			require.NoError(t, db.Replica.Sync(t.Context()))
			for _, level := range []*litestream.CompactionLevel{s.SnapshotLevel(), {Level: 1, Interval: time.Second}} {
				_, err := s.CompactDB(t.Context(), db, level)
				require.NoError(t, err, "level %d", level.Level)
			}
		})
	}
}

func TestStore_CompactDB(t *testing.T) {
	t.Run("L1", func(t *testing.T) {
		db0, sqldb0 := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db0, sqldb0)

		db1, sqldb1 := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db1, sqldb1)

		levels := litestream.CompactionLevels{
			{Level: 0},
			{Level: 1, Interval: 1 * time.Second},
			{Level: 2, Interval: 500 * time.Millisecond},
		}
		s := litestream.NewStore([]*litestream.DB{db0, db1}, levels)
		s.CompactionMonitorEnabled = false
		if err := s.Open(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer s.Close(t.Context())

		if _, err := sqldb0.ExecContext(t.Context(), `CREATE TABLE t (id INT);`); err != nil {
			t.Fatal(err)
		}
		if _, err := sqldb0.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (100)`); err != nil {
			t.Fatal(err)
		} else if err := db0.Sync(t.Context()); err != nil {
			t.Fatal(err)
		} else if err := db0.Replica.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		// The base (TXID 1, above) is the sync path's own responsibility: the
		// first sync is a snapshotting write, tagged [1,1] locally, and the
		// replica upload routes it to the remote snapshot level automatically.
		// A further increment is needed for L1 to compact.
		if _, err := sqldb0.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (200)`); err != nil {
			t.Fatal(err)
		} else if err := db0.Sync(t.Context()); err != nil {
			t.Fatal(err)
		} else if err := db0.Replica.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		_, err := s.CompactDB(t.Context(), db0, levels[1])
		require.NoError(t, err)

		// Re-compacting immediately should return an error indicating compaction
		// cannot proceed. This may be ErrCompactionTooEarly (detected timing conflict)
		// or ErrNoCompaction (no new files to compact). Both are valid outcomes
		// depending on whether we crossed a second boundary during the first compaction
		// (PrevCompactionAt truncates to seconds, causing edge cases at boundaries).
		_, err = s.CompactDB(t.Context(), db0, levels[1])
		require.True(t,
			errors.Is(err, litestream.ErrCompactionTooEarly) || errors.Is(err, litestream.ErrNoCompaction),
			"expected ErrCompactionTooEarly or ErrNoCompaction, got: %v", err)

		// Re-compacting after the interval should show that there is nothing to compact.
		time.Sleep(levels[1].Interval)
		_, err = s.CompactDB(t.Context(), db0, levels[1])
		require.ErrorIs(t, err, litestream.ErrNoCompaction)
	})

	t.Run("Snapshot", func(t *testing.T) {
		db0, sqldb0 := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db0, sqldb0)

		levels := litestream.CompactionLevels{
			{Level: 0},
			{Level: 1, Interval: 100 * time.Millisecond},
			{Level: 2, Interval: 500 * time.Millisecond},
		}
		s := litestream.NewStore([]*litestream.DB{db0}, levels)
		s.CompactionMonitorEnabled = false
		// The base write below lands at the snapshot level immediately (via the
		// replica upload), so it counts against the SnapshotInterval throttle for
		// the manual compaction below. Use a short-but-nonzero interval: long
		// enough that the two manual calls below (executed back-to-back, no
		// sleep) reliably land within the same interval window, short enough
		// that sleeping past it (below) reliably clears the base's recency.
		s.SnapshotInterval = 200 * time.Millisecond
		if err := s.Open(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer s.Close(t.Context())

		if _, err := sqldb0.ExecContext(t.Context(), `CREATE TABLE t (id INT);`); err != nil {
			t.Fatal(err)
		}
		if _, err := sqldb0.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (100)`); err != nil {
			t.Fatal(err)
		} else if err := db0.Sync(t.Context()); err != nil {
			t.Fatal(err)
		} else if err := db0.Replica.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		// The base (TXID 1, above) is the sync path's own responsibility and is
		// already at the snapshot level; the monitor stands down at pos <= 1.
		// Advance past the base so the monitor has a periodic snapshot to make.
		if _, err := sqldb0.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (200)`); err != nil {
			t.Fatal(err)
		} else if err := db0.Sync(t.Context()); err != nil {
			t.Fatal(err)
		} else if err := db0.Replica.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		// Clear the base's recency against the interval throttle above.
		time.Sleep(2 * s.SnapshotInterval)

		if _, err := s.CompactDB(t.Context(), db0, s.SnapshotLevel()); err != nil {
			t.Fatal(err)
		}

		// Re-compacting immediately should indicate there is nothing new to
		// snapshot. This is ErrCompactionTooEarly (the just-written snapshot is
		// newer than the interval boundary) or ErrNoCompaction (we crossed an
		// interval boundary between the two calls, so PrevCompactionAt truncated
		// past the snapshot's timestamp). Both mean "no new snapshot"; which one
		// surfaces is a boundary-truncation race, same as the L1 subtest above.
		_, err := s.CompactDB(t.Context(), db0, s.SnapshotLevel())
		require.True(t,
			errors.Is(err, litestream.ErrCompactionTooEarly) || errors.Is(err, litestream.ErrNoCompaction),
			"expected ErrCompactionTooEarly or ErrNoCompaction, got: %v", err)
	})

	t.Run("SnapshotNoProgress", func(t *testing.T) {
		db0, sqldb0 := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db0, sqldb0)

		client := &snapshotCountingClient{ReplicaClient: db0.Replica.Client}
		db0.Replica.Client = client

		s := litestream.NewStore([]*litestream.DB{db0}, litestream.CompactionLevels{{Level: 0}})
		s.SnapshotInterval = time.Nanosecond
		s.CompactionMonitorEnabled = false
		if err := s.Open(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer s.Close(t.Context())

		if _, err := sqldb0.ExecContext(t.Context(), `CREATE TABLE t (id INT);`); err != nil {
			t.Fatal(err)
		}
		if _, err := sqldb0.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (100)`); err != nil {
			t.Fatal(err)
		} else if err := db0.Sync(t.Context()); err != nil {
			t.Fatal(err)
		} else if err := db0.Replica.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		// The base (TXID 1, above) is itself a snapshotting write and the replica
		// upload routes it to the snapshot level automatically -- that's the
		// first SnapshotLevel write. The monitor stands down at pos <= 1, so
		// advance past the base before exercising its periodic-snapshot path.
		if _, err := sqldb0.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (200)`); err != nil {
			t.Fatal(err)
		} else if err := db0.Sync(t.Context()); err != nil {
			t.Fatal(err)
		} else if err := db0.Replica.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		if _, err := s.CompactDB(t.Context(), db0, s.SnapshotLevel()); err != nil {
			t.Fatal(err)
		}
		if _, err := s.CompactDB(t.Context(), db0, s.SnapshotLevel()); !errors.Is(err, litestream.ErrNoCompaction) {
			t.Fatalf("unexpected error: %s", err)
		}
		// One SnapshotLevel write for the base (via the replica upload) and one
		// for the periodic snapshot above; the no-progress retry adds no more.
		if got, want := client.writeCount(), 2; got != want {
			t.Fatalf("WriteLTXFile count=%d, want %d", got, want)
		}
	})

	// An idle database whose newest L1 file spans more than one transaction
	// must not list the replica on every L1 tick.
	t.Run("L1NoProgress", func(t *testing.T) {
		// The compactor binds its client in Open(), so the wrapper must be
		// installed before Open rather than swapped in afterwards.
		client := &listCountingClient{ReplicaClient: testingutil.NewFileReplicaClient(t)}
		db0 := testingutil.NewDB(t, filepath.Join(t.TempDir(), "db"))
		db0.MonitorInterval = 0
		db0.ShutdownSyncTimeout = 0
		db0.Replica = litestream.NewReplica(db0)
		db0.Replica.Client = client
		db0.Replica.MonitorEnabled = false
		if err := db0.Open(); err != nil {
			t.Fatal(err)
		}
		sqldb0 := testingutil.MustOpenSQLDB(t, db0.Path())
		defer testingutil.MustCloseDBs(t, db0, sqldb0)

		levels := litestream.CompactionLevels{
			{Level: 0},
			{Level: 1, Interval: 1 * time.Second},
		}
		s := litestream.NewStore([]*litestream.DB{db0}, levels)
		s.CompactionMonitorEnabled = false
		if err := s.Open(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer s.Close(t.Context())

		for _, query := range []string{`CREATE TABLE t (id INT);`, `INSERT INTO t (id) VALUES (100)`, `INSERT INTO t (id) VALUES (150)`} {
			if _, err := sqldb0.ExecContext(t.Context(), query); err != nil {
				t.Fatal(err)
			} else if err := db0.Sync(t.Context()); err != nil {
				t.Fatal(err)
			} else if err := db0.Replica.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
		}

		info, err := s.CompactDB(t.Context(), db0, levels[1])
		require.NoError(t, err)
		require.Less(t, info.MinTXID, info.MaxTXID, "L1 file must span more than one transaction")

		time.Sleep(levels[1].Interval)
		client.reset()
		_, err = s.CompactDB(t.Context(), db0, levels[1])
		require.ErrorIs(t, err, litestream.ErrNoCompaction)
		require.Equal(t, 0, client.listCount(), "LTXFiles calls on idle L1 compaction")

		if _, err := sqldb0.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (200)`); err != nil {
			t.Fatal(err)
		} else if err := db0.Sync(t.Context()); err != nil {
			t.Fatal(err)
		} else if err := db0.Replica.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		time.Sleep(levels[1].Interval)
		info, err = s.CompactDB(t.Context(), db0, levels[1])
		require.NoError(t, err)
		require.Equal(t, ltx.TXID(4), info.MaxTXID)
	})

	// Regression test for GitHub issue #877: level 9 compaction fails with
	// "page size not initialized yet" error when attempted before DB initialization.
	t.Run("DBNotReady", func(t *testing.T) {
		db0 := testingutil.MustOpenDB(t)
		defer testingutil.MustCloseDB(t, db0)

		levels := litestream.CompactionLevels{
			{Level: 0},
			{Level: 1, Interval: 100 * time.Millisecond},
		}
		s := litestream.NewStore([]*litestream.DB{db0}, levels)
		s.CompactionMonitorEnabled = false
		if err := s.Open(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer s.Close(t.Context())

		// Attempt snapshot before DB is initialized (page size not set).
		// This reproduces the timing issue where level 9 compaction fires
		// immediately at startup before db.Sync() has been called.
		if _, err := s.CompactDB(t.Context(), db0, s.SnapshotLevel()); !errors.Is(err, litestream.ErrDBNotReady) {
			t.Fatalf("expected ErrDBNotReady, got: %v", err)
		}
	})

	t.Run("L0GapHealsViaReplica", func(t *testing.T) {
		db0, sqldb0 := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db0, sqldb0)

		levels := litestream.CompactionLevels{
			{Level: 0},
			{Level: 1, Interval: time.Nanosecond},
		}
		s := litestream.NewStore([]*litestream.DB{db0}, levels)
		s.CompactionMonitorEnabled = false
		require.NoError(t, s.Open(t.Context()))
		defer s.Close(context.Background())

		gapTXID, maxTXID := setupRemoteL0Gap(t, db0, sqldb0)

		// First Store.CompactDB must not be skipped by idle checks; it compacts
		// the contiguous prefix before the gap and invalidates replica pos.
		info, err := s.CompactDB(t.Context(), db0, levels[1])
		require.NoError(t, err)
		require.Equal(t, ltx.TXID(2), info.MinTXID)
		require.Equal(t, gapTXID-1, info.MaxTXID)

		// Next replica sync heals the gap from local disk.
		require.NoError(t, db0.Replica.Sync(t.Context()))

		// Second Store.CompactDB compacts the healed file and remainder.
		time.Sleep(time.Millisecond)
		info, err = s.CompactDB(t.Context(), db0, levels[1])
		require.NoError(t, err)
		require.Equal(t, gapTXID, info.MinTXID)
		require.Equal(t, maxTXID, info.MaxTXID)
	})

	t.Run("DBNotReadyBeforeFirstSync", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "db")
		sqldb := testingutil.MustOpenSQLDB(t, path)
		defer testingutil.MustCloseSQLDB(t, sqldb)
		if _, err := sqldb.Exec(`CREATE TABLE t (x)`); err != nil {
			t.Fatal(err)
		}

		db0 := testingutil.MustOpenDBAt(t, path)
		defer testingutil.MustCloseDB(t, db0)
		if db0.PageSize() == 0 {
			t.Fatal("expected Open to initialize an existing database")
		}

		s := litestream.NewStore([]*litestream.DB{db0}, litestream.CompactionLevels{{Level: 0}})
		s.CompactionMonitorEnabled = false
		if err := s.Open(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer s.Close(t.Context())

		if _, err := s.CompactDB(t.Context(), db0, s.SnapshotLevel()); !errors.Is(err, litestream.ErrDBNotReady) {
			t.Fatalf("expected ErrDBNotReady, got: %v", err)
		}

		if err := db0.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, err := s.CompactDB(t.Context(), db0, s.SnapshotLevel()); !errors.Is(err, litestream.ErrNoCompaction) {
			t.Fatalf("snapshot after first sync: %v", err)
		}
	})

	// Regression: an empty snapshot level observed by a compaction-monitor tick
	// (which happens on every fresh generation: the snapshot monitor fires at
	// startup, before the sync path has finished uploading the base to L9) must
	// not permanently starve leveled compaction. Previously db.MaxLTXFileInfo
	// cached the empty (MaxTXID==0) snapshot-level result; leveled compaction
	// reads snapInfo from that cache and returns ErrNoCompaction whenever
	// snapInfo.MaxTXID==0, so with the snapshot monitor on a 30-day interval and
	// the sync path never refreshing the cache, the ladder wedged forever. On a
	// large DB the base upload reliably lags the startup tick, so it never
	// recovered (observed in prod: L0 grew unbounded, L1/L2/L3 stayed empty).
	t.Run("EmptySnapshotLevelDoesNotStarveCompaction", func(t *testing.T) {
		db0, sqldb0 := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db0, sqldb0)

		levels := litestream.CompactionLevels{
			{Level: 0},
			{Level: 1, Interval: time.Nanosecond},
		}
		s := litestream.NewStore([]*litestream.DB{db0}, levels)
		s.CompactionMonitorEnabled = false
		if err := s.Open(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer s.Close(t.Context())

		// Write the base locally but do NOT upload yet (remote L9 is still empty,
		// exactly as it is while a large base is mid-upload).
		if _, err := sqldb0.ExecContext(t.Context(), `CREATE TABLE t (id INT);`); err != nil {
			t.Fatal(err)
		}
		if _, err := sqldb0.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (100)`); err != nil {
			t.Fatal(err)
		} else if err := db0.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		// Snapshot-monitor tick against the still-empty remote snapshot level. It
		// stands down at pos<=1, but it must not poison the snapshot-level cache.
		if _, err := s.CompactDB(t.Context(), db0, s.SnapshotLevel()); !errors.Is(err, litestream.ErrNoCompaction) {
			t.Fatalf("expected ErrNoCompaction from base-only snapshot tick, got: %v", err)
		}

		// Advance past the base and upload: base -> L9, increment -> L0.
		if _, err := sqldb0.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (200)`); err != nil {
			t.Fatal(err)
		} else if err := db0.Sync(t.Context()); err != nil {
			t.Fatal(err)
		} else if err := db0.Replica.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		// L0->L1 compaction must now proceed: the base exists at L9, so
		// snapInfo.MaxTXID>0 and there is an L0 increment to roll up.
		if _, err := s.CompactDB(t.Context(), db0, levels[1]); err != nil {
			t.Fatalf("L1 compaction starved after empty-snapshot-level tick: %v", err)
		}
	})
}

func TestStore_Integration(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	const factor = 1

	db := testingutil.NewDB(t, filepath.Join(t.TempDir(), "db"))
	db.MonitorInterval = factor * 100 * time.Millisecond
	db.Replica = litestream.NewReplica(db)
	db.Replica.Client = file.NewReplicaClient(t.TempDir())

	store := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{
		{Level: 0},
		{Level: 1, Interval: factor * 200 * time.Millisecond},
		{Level: 2, Interval: factor * 500 * time.Millisecond},
	})
	store.SnapshotInterval = factor * 1 * time.Second
	if err := store.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer store.Close(t.Context())

	sqldb := testingutil.MustOpenSQLDB(t, db.Path())
	defer testingutil.MustCloseSQLDB(t, sqldb)

	// Create initial table
	if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT);`); err != nil {
		t.Fatal(err)
	}

	if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (val) VALUES ('initial')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	initialPos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for db.Replica.Pos().TXID < initialPos.TXID {
		if time.Now().After(deadline) {
			t.Fatalf("initial row not replicated: local=%s remote=%s", initialPos.TXID, db.Replica.Pos().TXID)
		}
		time.Sleep(time.Millisecond)
	}

	// Run test for a fixed duration.
	done := make(chan struct{})
	time.AfterFunc(10*time.Second, func() { close(done) })

	// Channel for insert errors
	insertErr := make(chan error, 1)

	// WaitGroup to ensure insert goroutine completes before cleanup
	var wg sync.WaitGroup

	// Wait for insert goroutine to finish before cleanup & surface any errors.
	defer func() {
		wg.Wait()

		select {
		case err := <-insertErr:
			t.Fatalf("insert error during test: %v", err)
		default:
			// No insert errors
		}
	}()

	// Start goroutine to continuously insert records
	wg.Go(func() {
		ticker := time.NewTicker(factor * 10 * time.Millisecond)
		defer ticker.Stop()

		for {
			select {
			case <-t.Context().Done():
				return
			case <-done:
				return
			case <-ticker.C:
				if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (val) VALUES (?);`, time.Now().String()); err != nil {
					// Check if we're shutting down
					select {
					case <-done:
						// Expected during shutdown, just exit
						return
					default:
						// Real error, send it
						select {
						case insertErr <- err:
						default:
						}
						return
					}
				}
			}
		}
	})

	// Periodically snapshot, restore and validate
	ticker := time.NewTicker(factor * 500 * time.Millisecond)
	defer ticker.Stop()

	for i := 0; ; i++ {
		select {
		case <-t.Context().Done():
			return
		case <-done:
			return
		case <-ticker.C:
			// Restore database to a temporary location.
			outputPath := filepath.Join(t.TempDir(), fmt.Sprintf("restore-%d.db", i))
			if err := db.Replica.Restore(t.Context(), litestream.RestoreOptions{
				OutputPath: outputPath,
			}); err != nil {
				t.Fatal(err)
			}

			func() {
				restoreDB := testingutil.MustOpenSQLDB(t, outputPath)
				defer testingutil.MustCloseSQLDB(t, restoreDB)

				var result string
				if err := restoreDB.QueryRowContext(t.Context(), `PRAGMA integrity_check;`).Scan(&result); err != nil {
					t.Fatal(err)
				} else if result != "ok" {
					t.Fatalf("integrity check failed: %s", result)
				}

				var count int
				if err := restoreDB.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM t`).Scan(&count); err != nil {
					t.Fatal(err)
				} else if count == 0 {
					t.Fatal("no records found in restored database")
				}
				t.Logf("restored database: %d records", count)
			}()
		}
	}
}

// TestStore_SnapshotInterval_Default ensures that the default snapshot interval
// is preserved when not explicitly set (regression test for issue #689).
func TestStore_SnapshotInterval_Default(t *testing.T) {
	// Create a store with no databases and no levels
	store := litestream.NewStore(nil, nil)

	// Verify default snapshot interval is set
	if store.SnapshotInterval != litestream.DefaultSnapshotInterval {
		t.Errorf("expected default snapshot interval of %v, got %v",
			litestream.DefaultSnapshotInterval, store.SnapshotInterval)
	}

	// Verify default is 24 hours
	if store.SnapshotInterval != 24*time.Hour {
		t.Errorf("expected default snapshot interval of 24h, got %v",
			store.SnapshotInterval)
	}
}

func TestStore_Validate(t *testing.T) {
	startedAt := float64(time.Now().UnixNano()) / 1e9
	assertMetrics := func(t *testing.T, db *litestream.DB, level, result string) {
		t.Helper()
		families, err := prometheus.DefaultGatherer.Gather()
		require.NoError(t, err)
		got := make(map[string]float64)
		for _, family := range families {
			name := family.GetName()
			switch name {
			case "litestream_validation_checks_total", "litestream_last_validation_success", "litestream_last_validation_success_timestamp_seconds":
			default:
				continue
			}
			for _, metric := range family.Metric {
				labels := make(map[string]string)
				for _, label := range metric.Label {
					labels[label.GetName()] = label.GetValue()
				}
				if labels["db"] != db.Path() || labels["level"] != level {
					continue
				}
				if name == "litestream_validation_checks_total" {
					require.Len(t, labels, 3)
					require.NotNil(t, metric.Counter)
					got[name+":"+labels["result"]] = metric.GetCounter().GetValue()
				} else {
					require.Len(t, labels, 2)
					require.NotNil(t, metric.Gauge)
					got[name] = metric.GetGauge().GetValue()
				}
			}
		}
		if result == "" {
			require.Empty(t, got)
			return
		}
		want := map[string]float64{
			"litestream_validation_checks_total:" + result:         1,
			"litestream_last_validation_success":                   0,
			"litestream_last_validation_success_timestamp_seconds": 0,
		}
		if result == "success" {
			lastSuccess := got["litestream_last_validation_success_timestamp_seconds"]
			require.GreaterOrEqual(t, lastSuccess, startedAt)
			require.LessOrEqual(t, lastSuccess, float64(time.Now().UnixNano())/1e9)
			want["litestream_last_validation_success"] = 1
			want["litestream_last_validation_success_timestamp_seconds"] = lastSuccess
		}
		require.Equal(t, want, got)
	}

	t.Run("AllLevelsValid", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())

		db := litestream.NewDB(filepath.Join(t.TempDir(), "db"))
		db.Replica = litestream.NewReplicaWithClient(db, client)

		levels := litestream.CompactionLevels{
			{Level: 0},
			{Level: 1},
		}
		store := litestream.NewStore([]*litestream.DB{db}, levels)

		// Create contiguous files at L0
		createTestLTXFile(t, client, 0, 1, 1)
		createTestLTXFile(t, client, 0, 2, 2)
		// Create contiguous files at L1
		createTestLTXFile(t, client, 1, 1, 2)

		result, err := store.Validate(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if !result.Valid {
			t.Errorf("expected valid result, got errors: %v", result.Errors)
		}
		assertMetrics(t, db, "0", "success")
		assertMetrics(t, db, "1", "success")
	})

	t.Run("ErrorAtMultipleLevels", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())

		db := litestream.NewDB(filepath.Join(t.TempDir(), "db"))
		db.Replica = litestream.NewReplicaWithClient(db, client)

		levels := litestream.CompactionLevels{
			{Level: 0},
			{Level: 1},
		}
		store := litestream.NewStore([]*litestream.DB{db}, levels)

		// Create files with gap at L0
		createTestLTXFile(t, client, 0, 1, 1)
		createTestLTXFile(t, client, 0, 5, 5) // gap at 2-4

		// Create files with overlap at L1
		createTestLTXFile(t, client, 1, 1, 5)
		createTestLTXFile(t, client, 1, 3, 7) // overlap

		result, err := store.Validate(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if result.Valid {
			t.Error("expected invalid result")
		}
		if len(result.Errors) != 2 {
			t.Errorf("expected 2 errors, got %d", len(result.Errors))
		}
		assertMetrics(t, db, "0", "invalid")
		assertMetrics(t, db, "1", "invalid")
	})

	t.Run("NilReplica", func(t *testing.T) {
		// DB with nil replica should be skipped
		db := litestream.NewDB(filepath.Join(t.TempDir(), "db"))
		// db.Replica is nil

		levels := litestream.CompactionLevels{
			{Level: 0},
		}
		store := litestream.NewStore([]*litestream.DB{db}, levels)

		result, err := store.Validate(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if !result.Valid {
			t.Errorf("expected valid result for nil replica, got errors: %v", result.Errors)
		}
		assertMetrics(t, db, "0", "")
	})

	t.Run("MultipleDBs", func(t *testing.T) {
		client1 := file.NewReplicaClient(t.TempDir())
		client2 := file.NewReplicaClient(t.TempDir())

		db1 := litestream.NewDB(filepath.Join(t.TempDir(), "db"))
		db1.Replica = litestream.NewReplicaWithClient(db1, client1)

		db2 := litestream.NewDB(filepath.Join(t.TempDir(), "db"))
		db2.Replica = litestream.NewReplicaWithClient(db2, client2)

		levels := litestream.CompactionLevels{
			{Level: 0},
		}
		store := litestream.NewStore([]*litestream.DB{db1, db2}, levels)

		// db1: valid
		createTestLTXFile(t, client1, 0, 1, 1)
		createTestLTXFile(t, client1, 0, 2, 2)

		// db2: gap error
		createTestLTXFile(t, client2, 0, 1, 1)
		createTestLTXFile(t, client2, 0, 5, 5)

		result, err := store.Validate(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if result.Valid {
			t.Error("expected invalid result")
		}
		if len(result.Errors) != 1 {
			t.Errorf("expected 1 error from db2, got %d", len(result.Errors))
		}
		assertMetrics(t, db1, "0", "success")
		assertMetrics(t, db2, "0", "invalid")
	})
}

func TestStore_ValidationMonitor(t *testing.T) {
	t.Run("RunsPeriodically", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		levels := litestream.CompactionLevels{
			{Level: 0},
			{Level: 1, Interval: time.Hour},
		}
		store := litestream.NewStore([]*litestream.DB{db}, levels)
		store.CompactionMonitorEnabled = false
		store.ValidationInterval = 50 * time.Millisecond

		if err := store.Open(t.Context()); err != nil {
			t.Fatal(err)
		}

		// Wait for at least one validation cycle
		time.Sleep(100 * time.Millisecond)

		if err := store.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("DisabledByDefault", func(t *testing.T) {
		levels := litestream.CompactionLevels{
			{Level: 0},
		}
		store := litestream.NewStore(nil, levels)
		store.CompactionMonitorEnabled = false

		// ValidationInterval should be zero by default
		if store.ValidationInterval != 0 {
			t.Errorf("expected ValidationInterval=0, got %v", store.ValidationInterval)
		}

		// Open should succeed without starting validation monitor
		if err := store.Open(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := store.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestStore_SetRetentionEnabled(t *testing.T) {
	db0, sqldb0 := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db0, sqldb0)

	db1, sqldb1 := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db1, sqldb1)

	levels := litestream.CompactionLevels{
		{Level: 0},
		{Level: 1, Interval: time.Hour},
	}
	store := litestream.NewStore([]*litestream.DB{db0, db1}, levels)
	store.CompactionMonitorEnabled = false

	// Initially should be true (retention enabled by default).
	if !store.RetentionEnabled {
		t.Fatal("expected RetentionEnabled=true initially")
	}

	// Set to false and verify propagation to all DBs.
	store.SetRetentionEnabled(false)

	if store.RetentionEnabled {
		t.Fatal("expected store.RetentionEnabled=false")
	}
	for _, db := range store.DBs() {
		if db.RetentionEnabled {
			t.Fatalf("expected db.RetentionEnabled=false for %s", db.Path())
		}
	}

	// Set back to true.
	store.SetRetentionEnabled(true)

	if !store.RetentionEnabled {
		t.Fatal("expected store.RetentionEnabled=true after reset")
	}
	for _, db := range store.DBs() {
		if !db.RetentionEnabled {
			t.Fatalf("expected db.RetentionEnabled=true for %s after reset", db.Path())
		}
	}
}

// slowSnapshotClient drains every snapshot upload a page at a time, so the
// snapshot's page reader is still running when the store closes.
type slowSnapshotClient struct {
	litestream.ReplicaClient
	started chan struct{}
	drained chan error
}

func (c *slowSnapshotClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	_, staged := r.(*os.File)
	if level != litestream.SnapshotLevel || staged {
		return c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
	}
	c.started <- struct{}{}
	buf := make([]byte, 4096)
	var err error
	for err == nil {
		_, err = io.ReadFull(r, buf)
		time.Sleep(200 * time.Microsecond)
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		err = nil
	}
	c.drained <- err
	if err != nil {
		return nil, err
	}
	return &ltx.FileInfo{Level: level, MinTXID: minTXID, MaxTXID: maxTXID}, nil
}

func TestStore_Close_StopsMonitorsBeforeClosingDBs(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)
	client := &slowSnapshotClient{
		ReplicaClient: db.Replica.Client,
		started:       make(chan struct{}),
		drained:       make(chan error, 1),
	}
	db.Replica.Client = client

	if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB);`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(t.Context(), `WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 2000) INSERT INTO t (v) SELECT randomblob(4000) FROM n;`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(t.Context(), litestream.CheckpointModeTruncate); err != nil {
		t.Fatal(err)
	}

	s := litestream.NewStore([]*litestream.DB{db}, litestream.DefaultCompactionLevels)
	if err := s.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	<-client.started
	require.NoError(t, s.Close(context.Background()))
	if err := <-client.drained; err != nil {
		require.ErrorIs(t, err, context.Canceled)
	}
}

func TestStore_CompactDB_SerializesPerDBMaintenance(t *testing.T) {
	for _, tt := range []struct {
		name   string
		err    error
		cancel bool
	}{
		{name: "success"},
		{name: "cancellation", err: context.Canceled, cancel: true},
		{name: "upload failure", err: errors.New("injected snapshot upload failure")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// Teardown is registered with t.Cleanup (LIFO) so that on failure the
			// held snapshot is released and joined before the store and databases
			// close underneath it.
			db0, sqldb0 := testingutil.MustOpenDBs(t)
			t.Cleanup(func() { testingutil.MustCloseDBs(t, db0, sqldb0) })

			db1, sqldb1 := testingutil.MustOpenDBs(t)
			t.Cleanup(func() { testingutil.MustCloseDBs(t, db1, sqldb1) })

			levels := litestream.CompactionLevels{
				{Level: 0},
				{Level: 1, Interval: 1 * time.Second},
			}
			s := litestream.NewStore([]*litestream.DB{db0, db1}, levels)
			s.SnapshotInterval = time.Nanosecond
			s.CompactionMonitorEnabled = false
			if err := s.Open(t.Context()); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := s.Close(context.Background()); err != nil {
					t.Error(err)
				}
			})

			for _, tt := range []struct {
				sqldb *sql.DB
				db    *litestream.DB
			}{{sqldb0, db0}, {sqldb1, db1}} {
				if _, err := tt.sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT);`); err != nil {
					t.Fatal(err)
				}
				require.NoError(t, tt.db.Sync(t.Context()))
				if _, err := tt.sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (100)`); err != nil {
					t.Fatal(err)
				} else if err := tt.db.Sync(t.Context()); err != nil {
					t.Fatal(err)
				} else if err := tt.db.Replica.Sync(t.Context()); err != nil {
					t.Fatal(err)
				}
			}

			// Wrap db0's replica client so its snapshot write blocks until released,
			// holding db0's maintenance slot the way a long-running snapshot upload does.
			started := make(chan struct{})
			release := make(chan struct{})
			var releaseOnce sync.Once
			releaseSnapshot := func() { releaseOnce.Do(func() { close(release) }) }
			db0.Replica.Client = &blockingSnapshotClient{
				ReplicaClient: db0.Replica.Client,
				started:       started,
				release:       release,
				err:           tt.err,
			}

			snapshotCtx, cancelSnapshot := context.WithCancel(t.Context())
			snapshotDone := make(chan struct{})
			var snapshotErr error
			go func() {
				defer close(snapshotDone)
				_, snapshotErr = s.CompactDB(snapshotCtx, db0, s.SnapshotLevel())
			}()
			t.Cleanup(func() {
				cancelSnapshot()
				releaseSnapshot()
				select {
				case <-snapshotDone:
				case <-time.After(10 * time.Second):
					t.Error("snapshot goroutine did not exit after release")
				}
			})

			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for snapshot to start")
			}

			// A concurrent compaction for the same database must be refused while the
			// snapshot is in flight — refused, not queued, so run it with a deadline.
			compactDone := make(chan error, 1)
			go func() {
				_, err := s.CompactDB(t.Context(), db0, levels[1])
				compactDone <- err
			}()
			select {
			case err := <-compactDone:
				require.ErrorIs(t, err, litestream.ErrMaintenanceBusy)
			case <-time.After(5 * time.Second):
				t.Fatal("same-database compaction blocked behind the snapshot instead of returning ErrMaintenanceBusy")
			}

			// A different database must not be blocked by db0's snapshot.
			_, err := s.CompactDB(t.Context(), db1, levels[1])
			require.NoError(t, err)

			if tt.cancel {
				cancelSnapshot()
			} else {
				releaseSnapshot()
			}
			select {
			case <-snapshotDone:
				if tt.err == nil {
					require.NoError(t, snapshotErr)
				} else {
					require.ErrorIs(t, snapshotErr, tt.err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for snapshot to finish")
			}

			// Once the snapshot finishes, db0 maintenance is available again.
			_, err = s.CompactDB(t.Context(), db0, levels[1])
			require.NoError(t, err)
		})
	}
}

type blockingSnapshotClient struct {
	litestream.ReplicaClient
	started chan struct{}
	release chan struct{}
	once    sync.Once
	err     error
}

func (c *blockingSnapshotClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if level == litestream.SnapshotLevel {
		c.once.Do(func() { close(c.started) })
		select {
		case <-c.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if c.err != nil {
			return nil, c.err
		}
	}
	return c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
}

func TestStore_CompactDB_CheckpointBoundary(t *testing.T) {
	db, sqlDB := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqlDB)
	sync := func() {
		t.Helper()
		require.NoError(t, db.Sync(t.Context()))
		require.NoError(t, db.Replica.Sync(t.Context()))
	}
	_, err := sqlDB.Exec("CREATE TABLE t (x INTEGER)")
	require.NoError(t, err)
	sync()
	_, err = sqlDB.Exec("INSERT INTO t VALUES (1)")
	require.NoError(t, err)
	sync()
	store := litestream.NewStore([]*litestream.DB{db}, litestream.DefaultCompactionLevels)
	level := &litestream.CompactionLevel{Level: 1, Interval: time.Nanosecond}
	before, err := store.CompactDB(t.Context(), db, level)
	require.NoError(t, err)
	require.NoError(t, db.Checkpoint(t.Context(), litestream.CheckpointModeTruncate))
	require.NoError(t, db.Replica.Sync(t.Context()))
	remote, err := db.Replica.MaxLTXFileInfo(t.Context(), 0)
	require.NoError(t, err)
	require.Greater(t, remote.MaxTXID, before.MaxTXID)
	cached, err := db.MaxLTXFileInfo(t.Context(), 0)
	require.NoError(t, err)
	if remote.MaxTXID != cached.MaxTXID {
		t.Errorf("cached L0=%s, remote L0=%s", cached.MaxTXID, remote.MaxTXID)
	}
	after, err := store.CompactDB(t.Context(), db, level)
	require.NoError(t, err)
	require.Equal(t, remote.MaxTXID, after.MaxTXID)
	require.Equal(t, before.MaxTXID+1, after.MinTXID)
}

func TestStore_MetaPathCollision(t *testing.T) {
	newDB := func(dbPath, metaPath, replicaDir string) *litestream.DB {
		db := litestream.NewDB(dbPath)
		db.SetMetaPath(metaPath)
		db.MonitorInterval = 0
		db.Replica = litestream.NewReplicaWithClient(db, file.NewReplicaClient(replicaDir))
		db.Replica.MonitorEnabled = false
		return db
	}
	newDBs := func(t *testing.T) (*litestream.DB, *litestream.DB) {
		t.Helper()
		dir := t.TempDir()
		metaPath := filepath.Join(dir, "meta", "app.db"+litestream.MetaDirSuffix)
		db0 := newDB(filepath.Join(dir, "shop", "app.db"), metaPath, filepath.Join(dir, "replica", "shop"))
		db1 := newDB(filepath.Join(dir, "billing", "app.db"), metaPath, filepath.Join(dir, "replica", "billing"))
		return db0, db1
	}
	levels := litestream.CompactionLevels{{Level: 0}}

	t.Run("Open", func(t *testing.T) {
		db0, db1 := newDBs(t)
		store := litestream.NewStore([]*litestream.DB{db0, db1}, levels)
		store.CompactionMonitorEnabled = false
		defer func() { _ = store.Close(context.Background()) }()

		require.ErrorContains(t, store.Open(t.Context()), "meta-path collision")
	})

	t.Run("OpenDuplicatePath", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "shop", "app.db")
		metaPath := filepath.Join(dir, "meta", "app.db"+litestream.MetaDirSuffix)
		db0 := newDB(dbPath, metaPath, filepath.Join(dir, "replica", "a"))
		db1 := newDB(dbPath, metaPath, filepath.Join(dir, "replica", "b"))

		store := litestream.NewStore([]*litestream.DB{db0, db1}, levels)
		store.CompactionMonitorEnabled = false
		defer func() { _ = store.Close(context.Background()) }()

		require.ErrorContains(t, store.Open(t.Context()), "meta-path collision")
	})

	t.Run("RelativeAndAbsoluteMetaPath", func(t *testing.T) {
		dir := t.TempDir()
		t.Chdir(dir)
		relMeta := filepath.Join("meta", "app.db"+litestream.MetaDirSuffix)
		absMeta := filepath.Join(dir, "meta", "..", "meta", "app.db"+litestream.MetaDirSuffix)

		db0 := newDB(filepath.Join(dir, "shop", "app.db"), relMeta, filepath.Join(dir, "replica", "shop"))
		db1 := newDB(filepath.Join(dir, "billing", "app.db"), absMeta, filepath.Join(dir, "replica", "billing"))

		store := litestream.NewStore([]*litestream.DB{db0, db1}, levels)
		store.CompactionMonitorEnabled = false
		defer func() { _ = store.Close(context.Background()) }()

		require.ErrorContains(t, store.Open(t.Context()), "meta-path collision")
	})

	t.Run("RegisterDB", func(t *testing.T) {
		db0, db1 := newDBs(t)
		store := litestream.NewStore(nil, levels)
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer func() { _ = store.Close(context.Background()) }()

		require.NoError(t, store.RegisterDB(db0))
		// Idempotent re-register of the same DB path succeeds.
		require.NoError(t, store.RegisterDB(db0))
		// Different DB sharing meta-path is rejected.
		require.ErrorContains(t, store.RegisterDB(db1), "meta-path collision")
		require.Len(t, store.DBs(), 1)

		// After unregistering db0, db1 can claim the freed meta-path.
		require.NoError(t, store.UnregisterDB(t.Context(), db0.Path()))
		require.NoError(t, store.RegisterDB(db1))
		require.Len(t, store.DBs(), 1)
	})

	t.Run("RegisterDBConcurrent", func(t *testing.T) {
		db0, db1 := newDBs(t)
		store := litestream.NewStore(nil, levels)
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer func() { _ = store.Close(context.Background()) }()

		errs := make(chan error, 2)
		var wg sync.WaitGroup
		for _, db := range []*litestream.DB{db0, db1} {
			wg.Add(1)
			go func(d *litestream.DB) {
				defer wg.Done()
				errs <- store.RegisterDB(d)
			}(db)
		}
		wg.Wait()
		close(errs)

		var succeeded, collided int
		for err := range errs {
			if err == nil {
				succeeded++
			} else if strings.Contains(err.Error(), "meta-path collision") {
				collided++
			} else {
				t.Fatalf("unexpected error: %v", err)
			}
		}
		require.Equal(t, 1, succeeded)
		require.Equal(t, 1, collided)
		require.Len(t, store.DBs(), 1)
	})
}
