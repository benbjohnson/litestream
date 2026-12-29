package litestream

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/superfly/ltx"
	_ "modernc.org/sqlite"
)

type probeTestReplicaClient struct {
	mu           sync.Mutex
	files        map[int]map[string][]byte
	writeErr     error
	probeErr     error
	probeFn      func(ctx context.Context) error
	probeKey     string
	lazyNextErr  error
	lazyCloseErr error

	listCalls  atomic.Int64
	probeCalls atomic.Int64
}

func newProbeTestReplicaClient() *probeTestReplicaClient {
	return &probeTestReplicaClient{
		files: make(map[int]map[string][]byte),
	}
}

func (c *probeTestReplicaClient) Type() string               { return "test" }
func (c *probeTestReplicaClient) Init(context.Context) error { return nil }
func (c *probeTestReplicaClient) SetLogger(*slog.Logger)     {}

func (c *probeTestReplicaClient) LTXFiles(_ context.Context, level int, seek ltx.TXID, _ bool) (ltx.FileIterator, error) {
	c.listCalls.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.lazyNextErr != nil || c.lazyCloseErr != nil {
		return &lazyErrFileIterator{
			nextErr:  c.lazyNextErr,
			closeErr: c.lazyCloseErr,
		}, nil
	}

	var infos []*ltx.FileInfo
	for name, data := range c.files[level] {
		minTXID, maxTXID, err := ltx.ParseFilename(name)
		if err != nil || minTXID < seek {
			continue
		}
		infos = append(infos, &ltx.FileInfo{
			Level:     level,
			MinTXID:   minTXID,
			MaxTXID:   maxTXID,
			Size:      int64(len(data)),
			CreatedAt: time.Now().UTC(),
		})
	}
	slices.SortFunc(infos, func(a, b *ltx.FileInfo) int {
		return cmp.Or(cmp.Compare(a.MinTXID, b.MinTXID), cmp.Compare(a.MaxTXID, b.MaxTXID))
	})
	return ltx.NewFileInfoSliceIterator(infos), nil
}

func (c *probeTestReplicaClient) OpenLTXFile(_ context.Context, _ int, _, _ ltx.TXID, _, _ int64) (io.ReadCloser, error) {
	return nil, errors.New("not implemented")
}

func (c *probeTestReplicaClient) WriteLTXFile(_ context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.writeErr != nil {
		return nil, c.writeErr
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	if c.files[level] == nil {
		c.files[level] = make(map[string][]byte)
	}
	c.files[level][ltx.FormatFilename(minTXID, maxTXID)] = data
	return &ltx.FileInfo{
		Level:     level,
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Size:      int64(len(data)),
		CreatedAt: time.Now().UTC(),
	}, nil
}

func (c *probeTestReplicaClient) DeleteLTXFiles(_ context.Context, a []*ltx.FileInfo) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, info := range a {
		delete(c.files[info.Level], ltx.FormatFilename(info.MinTXID, info.MaxTXID))
	}
	return nil
}

func (c *probeTestReplicaClient) DeleteAll(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.files)
	return nil
}

type proberReplicaClient struct {
	*probeTestReplicaClient
}

func (c *proberReplicaClient) HeartbeatGroup() string { return c.probeKey }

func (c *proberReplicaClient) Probe(ctx context.Context) error {
	c.probeCalls.Add(1)
	c.mu.Lock()
	fn := c.probeFn
	err := c.probeErr
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return err
}

type lazyErrFileIterator struct {
	called   bool
	nextErr  error
	closeErr error
}

func (itr *lazyErrFileIterator) Close() error { return itr.closeErr }
func (itr *lazyErrFileIterator) Next() bool {
	itr.called = true
	return false
}
func (itr *lazyErrFileIterator) Err() error {
	if !itr.called {
		return nil
	}
	return itr.nextErr
}
func (itr *lazyErrFileIterator) Item() *ltx.FileInfo { return nil }

func openTestHeartbeatDB(t *testing.T, client ReplicaClient) (*DB, *sql.DB) {
	t.Helper()

	dbPath := filepath.Join(t.TempDir(), "db.sqlite")
	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(t.Context(), `PRAGMA journal_mode = wal; CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);`); err != nil {
		sqldb.Close()
		t.Fatal(err)
	}

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.Replica = NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false
	db.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))

	t.Cleanup(func() {
		_ = db.Close(context.Background())
		_ = sqldb.Close()
	})

	return db, sqldb
}

func newTestHeartbeatStore(t *testing.T, dbs []*DB, probeInterval time.Duration) (*Store, *atomic.Int64) {
	t.Helper()

	var pings atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		pings.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	store := NewStore(dbs, CompactionLevels{{Level: 0}})
	store.CompactionMonitorEnabled = false
	store.L0RetentionCheckInterval = 0
	store.HeartbeatCheckInterval = 0
	store.SetShutdownSyncTimeout(10 * time.Millisecond)
	store.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	store.Heartbeat = NewHeartbeatClient(srv.URL, time.Minute)
	store.Heartbeat.ProbeInterval = probeInterval

	if err := store.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close(context.Background()) })

	return store, &pings
}

func syncInsert(t *testing.T, db *DB, sqldb *sql.DB, v string) {
	t.Helper()
	if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (v) VALUES (?)`, v); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.Replica.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func setRemoteContact(r *Replica, ts time.Time) {
	r.mu.Lock()
	r.lastSyncContactAt = ts
	r.lastReadContactAt = time.Time{}
	r.mu.Unlock()
}

func ageRemoteContact(r *Replica, age time.Duration) {
	setRemoteContact(r, time.Now().Add(-age))
}

func ageProbeAttempt(r *Replica, age time.Duration) {
	r.mu.Lock()
	r.lastProbeAttemptAt = time.Now().Add(-age)
	r.mu.Unlock()
}

func ageLastPing(hb *HeartbeatClient, age time.Duration) {
	hb.mu.Lock()
	hb.lastPingAt = time.Now().Add(-age)
	hb.mu.Unlock()
}

func waitChan(t *testing.T, ch <-chan struct{}, label string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", label)
	}
}

func TestStore_Heartbeat_ProbeDisabledByDefault(t *testing.T) {
	base := newProbeTestReplicaClient()
	base.probeErr = errors.New("unreachable")
	db, sqldb := openTestHeartbeatDB(t, &proberReplicaClient{base})

	var pings atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		pings.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	store := NewStore([]*DB{db}, CompactionLevels{{Level: 0}})
	store.CompactionMonitorEnabled = false
	store.L0RetentionCheckInterval = 0
	store.HeartbeatCheckInterval = 0
	store.SetShutdownSyncTimeout(10 * time.Millisecond)
	store.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	store.Heartbeat = NewHeartbeatClient(srv.URL, time.Minute)
	if store.Heartbeat.ProbeInterval != 0 {
		t.Fatalf("NewHeartbeatClient default ProbeInterval = %v, want 0", store.Heartbeat.ProbeInterval)
	}
	if err := store.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer store.Close(t.Context())

	syncInsert(t, db, sqldb, "a")
	ageRemoteContact(db.Replica, 2*time.Minute)

	store.sendHeartbeatIfNeeded(t.Context())
	if got := base.probeCalls.Load(); got != 0 {
		t.Fatalf("probeCalls = %d, want 0 when ProbeInterval is 0", got)
	}
	if got := pings.Load(); got != 1 {
		t.Fatalf("pings = %d, want 1 when ProbeInterval is 0", got)
	}
}

func TestStore_Heartbeat_IdleOutageAndRecovery(t *testing.T) {
	base := newProbeTestReplicaClient()
	db, sqldb := openTestHeartbeatDB(t, &proberReplicaClient{base})
	store, pings := newTestHeartbeatStore(t, []*DB{db}, time.Minute)

	syncInsert(t, db, sqldb, "a")
	initialPos := db.Replica.Pos()

	// Backdate LastSuccessfulSyncAt and lastRemoteContact: no-op idle sync updates
	// only LastSuccessfulSyncAt, never lastRemoteContact.
	past := time.Now().Add(-10 * time.Second)
	db.lastSuccessfulSyncMu.Lock()
	db.lastSuccessfulSyncAt = past
	db.lastSuccessfulSyncMu.Unlock()
	setRemoteContact(db.Replica, past)

	if err := db.Replica.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got, _ := db.Replica.remoteContactTimes(); !got.Equal(past) {
		t.Fatalf("no-op idle sync updated lastSyncContactAt: got %v, want %v", got, past)
	}
	if !db.LastSuccessfulSyncAt().After(past) {
		t.Fatal("no-op idle sync should still update LastSuccessfulSyncAt")
	}

	// Fresh remote contact: ping succeeds with zero probes.
	store.sendHeartbeatIfNeeded(t.Context())
	if got := pings.Load(); got != 1 {
		t.Fatalf("pings = %d, want 1", got)
	}
	if got := base.probeCalls.Load(); got != 0 {
		t.Fatalf("probeCalls = %d, want 0", got)
	}

	// Outage while idle -> probe fails, ping suppressed, pos preserved.
	base.mu.Lock()
	base.probeErr = errors.New("connection refused")
	base.mu.Unlock()
	ageLastPing(store.Heartbeat, 2*time.Minute)
	ageRemoteContact(db.Replica, 2*time.Minute)

	store.sendHeartbeatIfNeeded(t.Context())
	if got := pings.Load(); got != 1 {
		t.Fatalf("pings = %d, want 1 (suppressed during outage)", got)
	}
	if got := base.probeCalls.Load(); got != 1 {
		t.Fatalf("probeCalls = %d, want 1", got)
	}
	if got := db.Replica.Pos(); got != initialPos {
		t.Fatalf("replica pos changed on probe failure: got %v, want %v", got, initialPos)
	}

	// Repeated ticks within retry window do not re-probe.
	for range 5 {
		store.sendHeartbeatIfNeeded(t.Context())
	}
	if got := base.probeCalls.Load(); got != 1 {
		t.Fatalf("probeCalls = %d, want 1 (cached failure)", got)
	}

	// Recovery -> next interval probe succeeds and ping resumes.
	base.mu.Lock()
	base.probeErr = nil
	base.mu.Unlock()
	ageProbeAttempt(db.Replica, 2*time.Minute)

	store.sendHeartbeatIfNeeded(t.Context())
	if got := base.probeCalls.Load(); got != 2 {
		t.Fatalf("probeCalls = %d, want 2", got)
	}
	if got := pings.Load(); got != 2 {
		t.Fatalf("pings = %d, want 2", got)
	}
}

func TestStore_Heartbeat_DestinationDeduplication(t *testing.T) {
	t.Run("SharedDestinationProbedOnceAcrossManyIdleDBs", func(t *testing.T) {
		const numDBs = 25
		var dbs []*DB
		var bases []*probeTestReplicaClient
		for range numDBs {
			base := newProbeTestReplicaClient()
			base.probeKey = "s3\x00https://s3.example\x00us-east-1\x00shared-bucket\x00abcd"
			db, sqldb := openTestHeartbeatDB(t, &proberReplicaClient{base})
			dbs = append(dbs, db)
			bases = append(bases, base)
			if err := db.Open(); err != nil {
				t.Fatal(err)
			}
			syncInsert(t, db, sqldb, "a")
			ageRemoteContact(db.Replica, 2*time.Minute)
		}

		store, pings := newTestHeartbeatStore(t, dbs, time.Minute)
		store.sendHeartbeatIfNeeded(t.Context())

		var totalProbes int64
		for _, b := range bases {
			totalProbes += b.probeCalls.Load()
		}
		if totalProbes != 1 {
			t.Fatalf("totalProbes = %d, want 1 across %d DBs sharing destination", totalProbes, numDBs)
		}
		if got := pings.Load(); got != 1 {
			t.Fatalf("pings = %d, want 1", got)
		}
	})

	t.Run("SiblingUploadAvoidsProbingIdleDBsOnSameDestination", func(t *testing.T) {
		const sharedKey = "s3\x00https://s3.example\x00us-east-1\x00shared-bucket\x00abcd"
		baseActive := newProbeTestReplicaClient()
		baseActive.probeKey = sharedKey
		dbActive, sqldbActive := openTestHeartbeatDB(t, &proberReplicaClient{baseActive})

		baseIdle := newProbeTestReplicaClient()
		baseIdle.probeKey = sharedKey
		dbIdle, sqldbIdle := openTestHeartbeatDB(t, &proberReplicaClient{baseIdle})

		store, pings := newTestHeartbeatStore(t, []*DB{dbActive, dbIdle}, time.Minute)
		syncInsert(t, dbActive, sqldbActive, "a")
		syncInsert(t, dbIdle, sqldbIdle, "b")

		// Idle DB's contact is stale, but sibling on the same destination just uploaded.
		ageRemoteContact(dbIdle.Replica, 2*time.Minute)

		store.sendHeartbeatIfNeeded(t.Context())
		if got := baseActive.probeCalls.Load() + baseIdle.probeCalls.Load(); got != 0 {
			t.Fatalf("total probes = %d, want 0 when sibling uploaded to same destination", got)
		}
		if got := pings.Load(); got != 1 {
			t.Fatalf("pings = %d, want 1", got)
		}

		// If the idle DB has a failed PUT, sibling upload must NOT mask it.
		ageLastPing(store.Heartbeat, 2*time.Minute)
		baseIdle.mu.Lock()
		baseIdle.writeErr = errors.New("403 AccessDenied")
		baseIdle.mu.Unlock()
		if _, err := sqldbIdle.ExecContext(t.Context(), `INSERT INTO t (v) VALUES ('b2')`); err != nil {
			t.Fatal(err)
		}
		if err := dbIdle.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := dbIdle.Replica.Sync(t.Context()); err == nil {
			t.Fatal("expected dbIdle Replica.Sync to fail on PUT")
		}

		store.sendHeartbeatIfNeeded(t.Context())
		if got := pings.Load(); got != 1 {
			t.Fatalf("pings = %d, want 1 (sibling upload must not mask failed PUT on another DB)", got)
		}
	})

	t.Run("DistinctDestinationsProbedIndependently", func(t *testing.T) {
		base0 := newProbeTestReplicaClient()
		base0.probeKey = "s3\x00bucket-a"
		base1 := newProbeTestReplicaClient()
		base1.probeKey = "s3\x00bucket-b"
		base1.probeErr = errors.New("bucket-b unreachable")

		db0, sqldb0 := openTestHeartbeatDB(t, &proberReplicaClient{base0})
		db1, sqldb1 := openTestHeartbeatDB(t, &proberReplicaClient{base1})
		store, pings := newTestHeartbeatStore(t, []*DB{db0, db1}, time.Minute)

		syncInsert(t, db0, sqldb0, "a")
		syncInsert(t, db1, sqldb1, "b")
		ageRemoteContact(db0.Replica, 2*time.Minute)
		ageRemoteContact(db1.Replica, 2*time.Minute)

		store.sendHeartbeatIfNeeded(t.Context())
		if got := base0.probeCalls.Load(); got != 1 {
			t.Fatalf("base0 probeCalls = %d, want 1", got)
		}
		if got := base1.probeCalls.Load(); got != 1 {
			t.Fatalf("base1 probeCalls = %d, want 1", got)
		}
		if got := pings.Load(); got != 0 {
			t.Fatalf("pings = %d, want 0 when one destination fails", got)
		}
	})
}

func TestStore_Heartbeat_ReusesL0RetentionListing(t *testing.T) {
	base := newProbeTestReplicaClient()
	db, sqldb := openTestHeartbeatDB(t, &proberReplicaClient{base})
	store, pings := newTestHeartbeatStore(t, []*DB{db}, time.Minute)

	syncInsert(t, db, sqldb, "a") // TXID 1 -> L9 base snapshot
	syncInsert(t, db, sqldb, "b") // TXID 2 -> L0 file
	// Mark L1 coverage cached so EnforceL0RetentionByTime lists remote L0.
	db.recordMaxLTXFile(1, &ltx.FileInfo{Level: 1, MinTXID: 1, MaxTXID: 2, CreatedAt: time.Now()})
	ageRemoteContact(db.Replica, 2*time.Minute)

	if err := db.EnforceL0RetentionByTime(t.Context()); err != nil {
		t.Fatalf("EnforceL0RetentionByTime() error = %v", err)
	}

	// L0 retention completed a real remote L0 listing -> 0 extra probes needed!
	store.sendHeartbeatIfNeeded(t.Context())
	if got := base.probeCalls.Load(); got != 0 {
		t.Fatalf("probeCalls = %d, want 0 after L0 retention listed remote L0", got)
	}
	if got := pings.Load(); got != 1 {
		t.Fatalf("pings = %d, want 1", got)
	}
}

func TestStore_Heartbeat_ConcurrentProbeAndFailedPUT(t *testing.T) {
	base := newProbeTestReplicaClient()
	db, sqldb := openTestHeartbeatDB(t, &proberReplicaClient{base})
	store, pings := newTestHeartbeatStore(t, []*DB{db}, time.Minute)

	syncInsert(t, db, sqldb, "a")
	ageRemoteContact(db.Replica, 2*time.Minute)

	probeStarted := make(chan struct{})
	releaseProbe := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(releaseProbe) })
	t.Cleanup(releaseOnce)

	base.mu.Lock()
	base.probeFn = func(context.Context) error {
		close(probeStarted)
		<-releaseProbe
		return nil
	}
	base.mu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		store.sendHeartbeatIfNeeded(t.Context())
	}()

	waitChan(t, probeStarted, "probe start")

	base.mu.Lock()
	base.writeErr = errors.New("403 AccessDenied on PutObject")
	base.mu.Unlock()

	if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (v) VALUES ('b')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.Replica.Sync(t.Context()); err == nil {
		t.Fatal("expected Replica.Sync with failing PUT to return error")
	}

	releaseOnce()
	waitChan(t, done, "heartbeat check completion")

	if got := pings.Load(); got != 0 {
		t.Fatalf("pings = %d, want 0", got)
	}
	if syncAt, readAt := db.Replica.remoteContactTimes(); !syncAt.IsZero() || !readAt.IsZero() {
		t.Fatalf("failed PUT + concurrent LIST must leave zero contact times, got syncAt=%v readAt=%v", syncAt, readAt)
	}
}

func TestStore_Heartbeat_EmptyL0AndLazyIteratorErrors(t *testing.T) {
	t.Run("EmptyL0Valid", func(t *testing.T) {
		client := newProbeTestReplicaClient() // no Probe method -> generic LTXFiles fallback
		db, sqldb := openTestHeartbeatDB(t, client)
		store, pings := newTestHeartbeatStore(t, []*DB{db}, time.Minute)

		syncInsert(t, db, sqldb, "a")
		client.mu.Lock()
		delete(client.files, 0)
		client.mu.Unlock()
		beforeLists := client.listCalls.Load()
		ageRemoteContact(db.Replica, 2*time.Minute)

		store.sendHeartbeatIfNeeded(t.Context())
		if got := client.listCalls.Load() - beforeLists; got != 1 {
			t.Fatalf("listCalls = %d, want 1", got)
		}
		if got := pings.Load(); got != 1 {
			t.Fatalf("pings = %d, want 1", got)
		}
	})

	for _, tc := range []struct {
		name     string
		nextErr  error
		closeErr error
	}{
		{name: "LazyNextErr", nextErr: errors.New("lazy list failed")},
		{name: "LazyCloseErr", closeErr: errors.New("iterator close failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newProbeTestReplicaClient()
			db, sqldb := openTestHeartbeatDB(t, client)
			store, pings := newTestHeartbeatStore(t, []*DB{db}, time.Minute)

			syncInsert(t, db, sqldb, "a")
			client.mu.Lock()
			client.lazyNextErr = tc.nextErr
			client.lazyCloseErr = tc.closeErr
			client.mu.Unlock()
			ageRemoteContact(db.Replica, 2*time.Minute)

			store.sendHeartbeatIfNeeded(t.Context())
			if got := pings.Load(); got != 0 {
				t.Fatalf("pings = %d, want 0", got)
			}
		})
	}
}

func TestStore_Heartbeat_ResetLocalStateNotEligibleForProbe(t *testing.T) {
	base := newProbeTestReplicaClient()
	db, sqldb := openTestHeartbeatDB(t, &proberReplicaClient{base})
	store, pings := newTestHeartbeatStore(t, []*DB{db}, 15*time.Minute)

	syncInsert(t, db, sqldb, "a")
	// Do NOT age remote contact: even with fresh prior sync credit, ResetLocalState
	// leaves dpos.TXID == 0 and must suppress the ping without probing.
	if err := db.ResetLocalState(t.Context()); err != nil {
		t.Fatal(err)
	}

	store.sendHeartbeatIfNeeded(t.Context())
	if got := base.probeCalls.Load(); got != 0 {
		t.Fatalf("probeCalls = %d, want 0 after ResetLocalState", got)
	}
	if got := pings.Load(); got != 0 {
		t.Fatalf("pings = %d, want 0 after ResetLocalState", got)
	}
}

func TestStore_Heartbeat_CappedBatchSkipsProbe(t *testing.T) {
	base := newProbeTestReplicaClient()
	db, sqldb := openTestHeartbeatDB(t, &proberReplicaClient{base})
	db.Replica.MaxSyncLTXFiles = 1
	store, pings := newTestHeartbeatStore(t, []*DB{db}, time.Minute)

	// Populate L0 and leave a backlog after a capped batch.
	syncInsert(t, db, sqldb, "init") // TXID 1 -> L9
	syncInsert(t, db, sqldb, "l0")   // TXID 2 -> L0
	db.recordMaxLTXFile(1, &ltx.FileInfo{Level: 1, MinTXID: 1, MaxTXID: 2, CreatedAt: time.Now()})

	for _, v := range []string{"a", "b"} {
		if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (v) VALUES (?)`, v); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
	}

	res, err := db.Replica.syncOnce(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if !res.limited {
		t.Fatal("expected capped batch to return limited=true")
	}

	// A concurrent L0 retention scan must NOT erase the upload contact credit.
	if err := db.EnforceL0RetentionByTime(t.Context()); err != nil {
		t.Fatalf("EnforceL0RetentionByTime() error = %v", err)
	}

	store.sendHeartbeatIfNeeded(t.Context())
	if got := base.probeCalls.Load(); got != 0 {
		t.Fatalf("probeCalls = %d, want 0 during active capped uploads", got)
	}
	if got := pings.Load(); got != 1 {
		t.Fatalf("pings = %d, want 1 (L0 retention read must not erase capped-batch upload credit)", got)
	}
}

func TestStore_Heartbeat_CappedUploadDuringProbeStillPings(t *testing.T) {
	base := newProbeTestReplicaClient()
	db, sqldb := openTestHeartbeatDB(t, &proberReplicaClient{base})
	db.Replica.MaxSyncLTXFiles = 1
	store, pings := newTestHeartbeatStore(t, []*DB{db}, time.Minute)

	syncInsert(t, db, sqldb, "init")
	ageRemoteContact(db.Replica, 2*time.Minute)

	probeStarted := make(chan struct{})
	releaseProbe := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(releaseProbe) })
	t.Cleanup(releaseOnce)

	base.mu.Lock()
	base.probeFn = func(context.Context) error {
		close(probeStarted)
		<-releaseProbe
		return nil
	}
	base.mu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		store.sendHeartbeatIfNeeded(t.Context())
	}()

	waitChan(t, probeStarted, "probe start")

	// Queue two local LTX files and upload one with a 1-file cap while probe is in flight.
	for _, v := range []string{"a", "b"} {
		if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t (v) VALUES (?)`, v); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	res, err := db.Replica.syncOnce(t.Context(), 1)
	if err != nil || !res.limited {
		t.Fatalf("syncOnce(1) = (%+v, %v), want limited=true, err=nil", res, err)
	}

	releaseOnce()
	waitChan(t, done, "heartbeat check completion")

	if got := pings.Load(); got != 1 {
		t.Fatalf("pings = %d, want 1 (active capped upload during probe should still ping)", got)
	}
}

func TestStore_UnregisterDB_AfterSyncCanRegisterOtherDBWithoutDeadlock(t *testing.T) {
	base0 := newProbeTestReplicaClient()
	db0, sqldb0 := openTestHeartbeatDB(t, &proberReplicaClient{base0})
	base1 := newProbeTestReplicaClient()
	db1, _ := openTestHeartbeatDB(t, &proberReplicaClient{base1})

	store, _ := newTestHeartbeatStore(t, []*DB{db0}, 0)
	syncInsert(t, db0, sqldb0, "a")

	// Write a pending transaction so UnregisterDB's db0.Close triggers a final upload + AfterSync.
	if _, err := sqldb0.ExecContext(t.Context(), `INSERT INTO t (v) VALUES ('b')`); err != nil {
		t.Fatal(err)
	}
	if err := db0.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	var callbackErr error
	var callbackCalled atomic.Bool
	db0.Replica.AfterSync = func(ltx.Pos) {
		if callbackCalled.CompareAndSwap(false, true) {
			callbackErr = store.RegisterDB(db1)
		}
	}

	unregDone := make(chan error, 1)
	go func() {
		unregDone <- store.UnregisterDB(t.Context(), db0.Path())
	}()

	select {
	case err := <-unregDone:
		if err != nil {
			t.Fatalf("UnregisterDB() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("UnregisterDB() deadlocked when AfterSync registered another DB")
	}
	if !callbackCalled.Load() {
		t.Fatal("expected AfterSync callback to run during UnregisterDB final upload")
	}
	if callbackErr != nil {
		t.Fatalf("RegisterDB(db1) from AfterSync error = %v", callbackErr)
	}
	if got := store.FindDB(db1.Path()); got != db1 {
		t.Fatalf("FindDB(db1) = %p, want %p", got, db1)
	}
}

func TestStore_RegisterDB_WaitingOnClosingPathDoesNotDeadlockAfterSync(t *testing.T) {
	base0 := newProbeTestReplicaClient()
	db0, sqldb0 := openTestHeartbeatDB(t, &proberReplicaClient{base0})
	base1 := newProbeTestReplicaClient()
	db1, _ := openTestHeartbeatDB(t, &proberReplicaClient{base1})

	store, _ := newTestHeartbeatStore(t, []*DB{db0}, 0)
	syncInsert(t, db0, sqldb0, "a")

	if _, err := sqldb0.ExecContext(t.Context(), `INSERT INTO t (v) VALUES ('b')`); err != nil {
		t.Fatal(err)
	}
	if err := db0.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	afterSyncEntered := make(chan struct{})
	releaseAfterSync := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(releaseAfterSync) })
	t.Cleanup(releaseOnce)

	var callbackErr error
	var callbackCalled atomic.Bool
	db0.Replica.AfterSync = func(ltx.Pos) {
		if callbackCalled.CompareAndSwap(false, true) {
			close(afterSyncEntered)
			<-releaseAfterSync
			callbackErr = store.RegisterDB(db1)
		}
	}

	unregDone := make(chan error, 1)
	go func() {
		unregDone <- store.UnregisterDB(t.Context(), db0.Path())
	}()

	waitChan(t, afterSyncEntered, "AfterSync entry during UnregisterDB")

	// Start RegisterDB(db0) while db0 is closing; it must wait without holding
	// regMu so db0's AfterSync callback can register db1 without deadlocking.
	reg0Done := make(chan error, 1)
	go func() {
		reg0Done <- store.RegisterDB(db0)
	}()

	// Give RegisterDB(db0) a moment to enter its wait on closingCh, then release AfterSync.
	time.Sleep(15 * time.Millisecond)
	releaseOnce()

	for _, wait := range []struct {
		name string
		ch   <-chan error
	}{
		{"UnregisterDB(db0)", unregDone},
		{"RegisterDB(db0)", reg0Done},
	} {
		select {
		case err := <-wait.ch:
			if err != nil {
				t.Fatalf("%s error = %v", wait.name, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%s deadlocked", wait.name)
		}
	}
	if callbackErr != nil {
		t.Fatalf("RegisterDB(db1) from AfterSync error = %v", callbackErr)
	}
	if !db0.IsOpen() || !db1.IsOpen() {
		t.Fatalf("expected both DBs open, got db0=%v db1=%v", db0.IsOpen(), db1.IsOpen())
	}
}

func TestStore_Heartbeat_UnregisterDrainSerializedWithRegisterDB(t *testing.T) {
	base := newProbeTestReplicaClient()
	db, sqldb := openTestHeartbeatDB(t, &proberReplicaClient{base})
	store, pings := newTestHeartbeatStore(t, []*DB{db}, time.Minute)

	syncInsert(t, db, sqldb, "a")
	ageRemoteContact(db.Replica, 2*time.Minute)

	probeStarted := make(chan struct{})
	cancelObserved := make(chan struct{})
	releaseWorker := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(releaseWorker) })
	t.Cleanup(releaseOnce)

	base.mu.Lock()
	base.probeFn = func(ctx context.Context) error {
		close(probeStarted)
		<-ctx.Done()
		close(cancelObserved)
		<-releaseWorker
		return ctx.Err()
	}
	base.mu.Unlock()

	probeDone := make(chan struct{})
	go func() {
		defer close(probeDone)
		store.sendHeartbeatIfNeeded(t.Context())
	}()

	waitChan(t, probeStarted, "probe start")

	unregDone := make(chan error, 1)
	go func() {
		unregDone <- store.UnregisterDB(t.Context(), db.Path())
	}()

	waitChan(t, cancelObserved, "probe cancellation")

	regDone := make(chan error, 1)
	go func() {
		regDone <- store.RegisterDB(db)
	}()

	select {
	case err := <-regDone:
		t.Fatalf("RegisterDB completed before UnregisterDB finished draining (err=%v)", err)
	case <-time.After(25 * time.Millisecond):
	}

	releaseOnce()

	select {
	case err := <-unregDone:
		if err != nil {
			t.Fatalf("UnregisterDB() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for UnregisterDB")
	}
	select {
	case err := <-regDone:
		if err != nil {
			t.Fatalf("RegisterDB() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for RegisterDB")
	}
	waitChan(t, probeDone, "probe completion")

	if !db.IsOpen() {
		t.Fatal("expected re-registered DB to be open")
	}
	if got := pings.Load(); got != 0 {
		t.Fatalf("pings = %d, want 0", got)
	}
}

func TestStore_Heartbeat_ConcurrentStoreCloseCancelsBlockedProbes(t *testing.T) {
	const numDBs = heartbeatProbeConcurrency + 3
	var dbs []*DB
	entered := make(chan struct{}, numDBs)
	for range numDBs {
		base := newProbeTestReplicaClient()
		base.probeFn = func(ctx context.Context) error {
			entered <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}
		db, sqldb := openTestHeartbeatDB(t, &proberReplicaClient{base})
		dbs = append(dbs, db)
		if err := db.Open(); err != nil {
			t.Fatal(err)
		}
		syncInsert(t, db, sqldb, "a")
		ageRemoteContact(db.Replica, 2*time.Minute)
	}

	store, _ := newTestHeartbeatStore(t, dbs, time.Minute)
	store.Heartbeat.Timeout = 5 * time.Second

	probeDone := make(chan struct{})
	store.wg.Go(func() {
		defer close(probeDone)
		store.sendHeartbeatIfNeeded(store.ctx)
	})

	for range heartbeatProbeConcurrency {
		waitChan(t, entered, "blocked probe entry")
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- store.Close(context.Background())
	}()

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Store.Close() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Store.Close() hung waiting on blocked heartbeat probes")
	}
	waitChan(t, probeDone, "blocked probe completion")
}
