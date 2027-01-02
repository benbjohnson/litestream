package litestream

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/superfly/ltx"
	"golang.org/x/sync/semaphore"
	"modernc.org/sqlite"

	"github.com/benbjohnson/litestream/internal"
)

// testReplicaClient is a minimal mock for testing that doesn't cause import cycles.
type testReplicaClient struct {
	dir string
}

type earlyReturnSnapshotClient struct {
	*testReplicaClient
}

func (c *earlyReturnSnapshotClient) WriteLTXFile(_ context.Context, level int, minTXID, maxTXID ltx.TXID, _ io.Reader) (*ltx.FileInfo, error) {
	return &ltx.FileInfo{Level: level, MinTXID: minTXID, MaxTXID: maxTXID}, nil
}

func (c *testReplicaClient) Init(_ context.Context) error { return nil }

func (c *testReplicaClient) SetLogger(_ *slog.Logger) {}

func (c *testReplicaClient) Type() string { return "test" }

func (c *testReplicaClient) LTXFiles(_ context.Context, level int, seek ltx.TXID, _ bool) (ltx.FileIterator, error) {
	internal.OperationTotalCounterVec.WithLabelValues(c.Type(), "LIST").Inc()

	levelDir := filepath.Join(c.dir, fmt.Sprintf("l%d", level))
	entries, err := os.ReadDir(levelDir)
	if os.IsNotExist(err) {
		return ltx.NewFileInfoSliceIterator(nil), nil
	} else if err != nil {
		return nil, err
	}

	var infos []*ltx.FileInfo
	for _, entry := range entries {
		minTXID, maxTXID, err := ltx.ParseFilename(entry.Name())
		if err != nil {
			continue
		}
		if minTXID < seek {
			continue
		}
		fi, _ := entry.Info()
		var size int64
		if fi != nil {
			size = fi.Size()
		}
		infos = append(infos, &ltx.FileInfo{
			Level:   level,
			MinTXID: minTXID,
			MaxTXID: maxTXID,
			Size:    size,
		})
	}
	return ltx.NewFileInfoSliceIterator(infos), nil
}

func (c *testReplicaClient) OpenLTXFile(_ context.Context, level int, minTXID, maxTXID ltx.TXID, _, _ int64) (io.ReadCloser, error) {
	internal.OperationTotalCounterVec.WithLabelValues(c.Type(), "GET").Inc()

	path := filepath.Join(c.dir, fmt.Sprintf("l%d", level), ltx.FormatFilename(minTXID, maxTXID))
	return os.Open(path)
}

func (c *testReplicaClient) WriteLTXFile(_ context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	levelDir := filepath.Join(c.dir, fmt.Sprintf("l%d", level))
	if err := os.MkdirAll(levelDir, 0o755); err != nil {
		return nil, err
	}
	path := filepath.Join(levelDir, ltx.FormatFilename(minTXID, maxTXID))
	if err := os.WriteFile(path, data, 0o600); err != nil {
		return nil, err
	}

	internal.OperationTotalCounterVec.WithLabelValues(c.Type(), "PUT").Inc()
	internal.OperationBytesCounterVec.WithLabelValues(c.Type(), "PUT").Add(float64(len(data)))

	return &ltx.FileInfo{Level: level, MinTXID: minTXID, MaxTXID: maxTXID, Size: int64(len(data))}, nil
}

func (c *testReplicaClient) DeleteLTXFiles(_ context.Context, infos []*ltx.FileInfo) error {
	internal.OperationTotalCounterVec.WithLabelValues(c.Type(), "DELETE").Add(float64(len(infos)))
	return nil
}

func (c *testReplicaClient) DeleteAll(_ context.Context) error {
	return nil
}

func mustAcquireSemaphore(s *semaphore.Weighted) {
	if err := s.Acquire(context.Background(), 1); err != nil {
		panic(err)
	}
}

func TestDB_SyncHonorsContextWaitingForExecLock(t *testing.T) {
	db := NewDB(filepath.Join(t.TempDir(), "db"))
	mustAcquireSemaphore(db.execSem)
	defer db.execSem.Release(1)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- db.Sync(ctx) }()

	// Cancel only once the sync is observably queued on the executor so the
	// error always comes from the semaphore wait, not an earlier ctx check.
	deadline := time.After(5 * time.Second)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for db.SyncDiagnostic().ExecutorWaiterCount != 1 {
		select {
		case err := <-done:
			t.Fatalf("sync returned before reporting executor wait: %v", err)
		case <-deadline:
			t.Fatal("sync diagnostic did not report executor wait")
		case <-ticker.C:
		}
	}
	cancel()

	err := <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v, want context canceled", err)
	}
	if !strings.Contains(err.Error(), "wait for db sync executor") {
		t.Fatalf("err=%q, want sync executor context", err)
	}
}

func TestDB_SyncDiagnosticReportsExecutorWait(t *testing.T) {
	db := NewDB(filepath.Join(t.TempDir(), "db"))
	mustAcquireSemaphore(db.execSem)
	defer db.execSem.Release(1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- db.Sync(ctx) }()

	deadline := time.After(100 * time.Millisecond)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()

	var diag SyncDiagnostic
	for {
		diag = db.SyncDiagnostic()
		if diag.ExecutorWaiterCount == 1 {
			break
		}

		select {
		case err := <-done:
			t.Fatalf("sync returned before reporting executor wait: %v", err)
		case <-deadline:
			t.Fatal("sync diagnostic did not report executor wait")
		case <-ticker.C:
		}
	}

	if diag.ExecutorWaitStarted == nil {
		t.Fatal("expected executor wait start time")
	}
	if diag.ExecutorWaitSeconds <= 0 {
		t.Fatalf("executor_wait_seconds=%f, want positive", diag.ExecutorWaitSeconds)
	}

	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v, want context canceled", err)
	}
	if got := db.SyncDiagnostic().ExecutorWaiterCount; got != 0 {
		t.Fatalf("executor_waiter_count=%d, want 0", got)
	}
}

func TestDB_LockExecDoesNotStarveQueuedWaiter(t *testing.T) {
	db := NewDB(filepath.Join(t.TempDir(), "db"))
	mustAcquireSemaphore(db.execSem)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		err := db.lockExec(ctx)
		done <- err
		if err == nil {
			db.execSem.Release(1)
		}
	}()

	deadline := time.After(100 * time.Millisecond)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()

	for {
		if db.SyncDiagnostic().ExecutorWaiterCount == 1 {
			break
		}

		select {
		case err := <-done:
			t.Fatalf("lockExec returned before reporting executor wait: %v", err)
		case <-deadline:
			t.Fatal("lockExec did not report executor wait")
		case <-ticker.C:
		}
	}

	hogReady := make(chan struct{})
	hogAcquired := make(chan struct{})
	hogDone := make(chan struct{})
	go func() {
		close(hogReady)
		mustAcquireSemaphore(db.execSem)
		close(hogAcquired)
		time.Sleep(150 * time.Millisecond)
		db.execSem.Release(1)
		close(hogDone)
	}()
	<-hogReady
	time.Sleep(5 * time.Millisecond)

	db.execSem.Release(1)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("lockExec returned error: %v", err)
		}
	case <-hogAcquired:
		// The hog legitimately acquires right after the queued waiter
		// releases, so only fail if the waiter had not already succeeded.
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("lockExec returned error: %v", err)
			}
		default:
			<-hogDone
			err := <-done
			t.Fatalf("later lock acquired before queued waiter; err=%v", err)
		}
	case <-ctx.Done():
		err := <-done
		t.Fatalf("lockExec timed out waiting behind later lock attempt: %v", err)
	}
}

func TestReplica_SyncHonorsContextWaitingForSyncLock(t *testing.T) {
	db := NewDB(filepath.Join(t.TempDir(), "db"))
	r := NewReplicaWithClient(db, &testReplicaClient{dir: t.TempDir()})

	mustAcquireSemaphore(r.syncSem)
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- r.Sync(ctx) }()

	select {
	case err := <-done:
		r.syncSem.Release(1)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err=%v, want context deadline exceeded", err)
		}
		if !strings.Contains(err.Error(), "wait for replica sync") {
			t.Fatalf("err=%q, want replica sync context", err)
		}
	case <-time.After(100 * time.Millisecond):
		r.syncSem.Release(1)
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("replica sync did not return after lock release")
		}
		t.Fatal("replica sync did not honor context while waiting for sync lock")
	}
}

func TestReplica_LockSyncDoesNotStarveQueuedWaiter(t *testing.T) {
	db := NewDB(filepath.Join(t.TempDir(), "db"))
	r := NewReplicaWithClient(db, &testReplicaClient{dir: t.TempDir()})
	mustAcquireSemaphore(r.syncSem)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		err := r.lockSync(ctx)
		done <- err
		if err == nil {
			r.syncSem.Release(1)
		}
	}()

	// Wait until the waiter is observably queued so the hog cannot jump
	// ahead of it in the semaphore FIFO.
	waitDeadline := time.After(5 * time.Second)
	waitTicker := time.NewTicker(time.Millisecond)
	defer waitTicker.Stop()
	for r.syncWaiters.Load() != 1 {
		select {
		case err := <-done:
			t.Fatalf("lockSync returned before queueing on semaphore: %v", err)
		case <-waitDeadline:
			t.Fatal("lockSync did not report queued waiter")
		case <-waitTicker.C:
		}
	}

	hogReady := make(chan struct{})
	hogAcquired := make(chan struct{})
	hogDone := make(chan struct{})
	go func() {
		close(hogReady)
		mustAcquireSemaphore(r.syncSem)
		close(hogAcquired)
		time.Sleep(150 * time.Millisecond)
		r.syncSem.Release(1)
		close(hogDone)
	}()
	<-hogReady
	time.Sleep(5 * time.Millisecond)

	r.syncSem.Release(1)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("lockSync returned error: %v", err)
		}
	case <-hogAcquired:
		// The hog legitimately acquires right after the queued waiter
		// releases, so only fail if the waiter had not already succeeded.
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("lockSync returned error: %v", err)
			}
		default:
			<-hogDone
			err := <-done
			t.Fatalf("later lock acquired before queued waiter; err=%v", err)
		}
	case <-ctx.Done():
		err := <-done
		t.Fatalf("lockSync timed out waiting behind later lock attempt: %v", err)
	}
}

func TestReplica_SyncOnceLimitsLTXFiles(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	client := &testReplicaClient{dir: t.TempDir()}
	r := NewReplicaWithClient(db, client)
	r.MonitorEnabled = false
	db.Replica = r
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY);`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := sqldb.Exec(`INSERT INTO t DEFAULT VALUES;`); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	dpos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	if dpos.TXID < 2 {
		t.Fatalf("db txid=%s, want at least 2", dpos.TXID)
	}
	r.SetPos(ltx.Pos{TXID: dpos.TXID - 2})

	result, err := r.syncOnce(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if !result.synced {
		t.Fatal("expected limited replica sync to upload one file")
	}
	if !result.limited {
		t.Fatal("expected limited replica sync to stop before catching up")
	}
	if got, want := r.Pos().TXID, dpos.TXID-1; got != want {
		t.Fatalf("replica txid=%s, want %s", got, want)
	}
	if db.LastSuccessfulSyncAt().IsZero() {
		t.Fatal("limited replica sync with successful uploads should record sync health")
	}

	result, err = r.syncOnce(context.Background(), 10)
	if err != nil {
		t.Fatal(err)
	}
	if !result.synced {
		t.Fatal("expected final replica sync to upload remaining files")
	}
	if result.limited {
		t.Fatal("expected final replica sync to catch up")
	}
	if got, want := r.Pos().TXID, dpos.TXID; got != want {
		t.Fatalf("replica txid=%s, want %s", got, want)
	}
	if db.LastSuccessfulSyncAt().IsZero() {
		t.Fatal("full replica sync should record sync success")
	}
}

func TestReplicaMonitor_DrainsLimitedBacklogWithoutWaitingForInterval(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	client := &testReplicaClient{dir: t.TempDir()}
	r := NewReplicaWithClient(db, client)
	r.MonitorEnabled = false
	r.MaxSyncLTXFiles = 1
	r.SyncInterval = time.Hour
	db.Replica = r
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY);`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := sqldb.Exec(`INSERT INTO t DEFAULT VALUES;`); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
	}

	dpos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	if dpos.TXID <= ltx.TXID(r.MaxSyncLTXFiles) {
		t.Fatalf("db txid=%s, want backlog larger than %d", dpos.TXID, r.MaxSyncLTXFiles)
	}

	r.MonitorEnabled = true
	if err := r.Start(db.ctx); err != nil {
		t.Fatal(err)
	}

	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		if got := r.Pos().TXID; got == dpos.TXID {
			return
		}
		select {
		case <-deadline.C:
			t.Fatalf("replica txid=%s, want %s before next sync interval", r.Pos().TXID, dpos.TXID)
		case <-ticker.C:
		}
	}
}

func TestDB_SyncDiagnostic(t *testing.T) {
	db := NewDB(filepath.Join(t.TempDir(), "db"))

	db.beginSyncDiag(diagOpSync)
	db.setSyncDiagPhase(diagPhaseWriteLTXFromWAL, func(s *diagState) {
		s.txID = ltx.TXID(7)
		s.walSize = 1024
		s.lastSyncedWALOffset = 2048
		s.snapshotting = false
		s.reason = "test reason"
	})

	diag := db.SyncDiagnostic()
	if !diag.Active {
		t.Fatal("expected active diagnostic")
	}
	if diag.Path != db.Path() {
		t.Fatalf("path=%q, want %q", diag.Path, db.Path())
	}
	if diag.Operation != "sync" {
		t.Fatalf("operation=%q, want sync", diag.Operation)
	}
	if diag.Phase != "write_ltx_from_wal" {
		t.Fatalf("phase=%q, want write_ltx_from_wal", diag.Phase)
	}
	if diag.TXID != 7 {
		t.Fatalf("txid=%d, want 7", diag.TXID)
	}
	if diag.WALSize != 1024 {
		t.Fatalf("wal_size=%d, want 1024", diag.WALSize)
	}
	if diag.LastSyncedWALOffset != 2048 {
		t.Fatalf("last_synced_wal_offset=%d, want 2048", diag.LastSyncedWALOffset)
	}
	if diag.Reason != "test reason" {
		t.Fatalf("reason=%q, want test reason", diag.Reason)
	}
	if diag.StartedAt == nil || diag.UpdatedAt == nil {
		t.Fatalf("started_at=%v updated_at=%v, want both set", diag.StartedAt, diag.UpdatedAt)
	}

	db.finishSyncDiag(errors.New("boom"))
	diag = db.SyncDiagnostic()
	if diag.Active {
		t.Fatal("expected inactive diagnostic")
	}
	if diag.Phase != "write_ltx_from_wal" {
		t.Fatalf("phase=%q, want last phase retained", diag.Phase)
	}
	if diag.Error != "boom" {
		t.Fatalf("error=%q, want boom", diag.Error)
	}
}

func TestDB_WriteLTXFromWALHonorsCanceledContext(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")
	walPath := filepath.Join(dir, "db-wal")

	walFile, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()

	db := NewDB(dbPath)
	db.pageSize = 1024
	db.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))

	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.EncodeHeader(ltx.Header{
		Version:  ltx.Version,
		Flags:    ltx.HeaderFlagNoChecksum,
		PageSize: 1024,
		Commit:   1,
		MinTXID:  1,
		MaxTXID:  1,
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err = db.writeLTXFromWAL(ctx, enc, walFile, 0, 1, map[uint32]int64{1: 0})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v, want context canceled", err)
	}
}

func TestDB_SyncChunksWALAtCommitBoundary(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.MaxSyncWALBytes = int64(WALFrameHeaderSize + 4096)
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, data BLOB);`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	for range 20 {
		if _, err := sqldb.Exec(`INSERT INTO t(data) VALUES (zeroblob(3000));`); err != nil {
			t.Fatal(err)
		}
	}

	result, err := db.syncOnce(context.Background(), db.MaxSyncWALBytes)
	if err != nil {
		t.Fatal(err)
	} else if !result.synced {
		t.Fatal("expected sync to create an LTX file")
	} else if !result.limited {
		t.Fatal("expected sync to stop at WAL byte limit")
	} else if result.syncedToWALEnd {
		t.Fatal("expected first bounded sync to leave pending WAL frames")
	}

	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	db.mu.RLock()
	syncedToWALEnd := db.syncState.syncedToWALEnd
	db.mu.RUnlock()
	if !syncedToWALEnd {
		t.Fatal("expected public Sync to finish remaining WAL chunks")
	}
}

func TestDB_SyncTruncateCheckpointFiresDuringChunkedCatchUp(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, data BLOB);`); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		if _, err := sqldb.Exec(`INSERT INTO t(data) VALUES (zeroblob(3000));`); err != nil {
			t.Fatal(err)
		}
	}

	// Sync fully with the truncate threshold disabled so the last synced WAL
	// offset ends up past the threshold without a checkpoint having run.
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	db.mu.RLock()
	lastSyncedWALOffset := db.syncState.lastSyncedWALOffset
	db.mu.RUnlock()

	db.TruncatePageN = 2
	db.MaxSyncWALBytes = int64(WALFrameHeaderSize + 4096)
	if !db.exceedsTruncateThreshold(lastSyncedWALOffset) {
		t.Fatalf("precondition: synced WAL offset %d must exceed the truncate threshold", lastSyncedWALOffset)
	}

	for range 20 {
		if _, err := sqldb.Exec(`INSERT INTO t(data) VALUES (zeroblob(3000));`); err != nil {
			t.Fatal(err)
		}
	}

	// A single bounded chunk leaves pending WAL frames, but the truncate
	// threshold has been exceeded so the checkpoint must fire anyway.
	result, err := db.syncOnce(t.Context(), db.MaxSyncWALBytes)
	if err != nil {
		t.Fatal(err)
	} else if !result.limited {
		t.Fatal("expected sync to stop at WAL byte limit")
	}

	db.mu.RLock()
	syncedOffsetAfter := db.syncState.lastSyncedWALOffset
	db.mu.RUnlock()
	if db.exceedsTruncateThreshold(syncedOffsetAfter) {
		t.Fatalf("expected checkpoint during catch-up to restart the wal: offset=%d", syncedOffsetAfter)
	}
}

func TestDB_CheckpointPassiveRestartSkipsTruncate(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, data BLOB);`); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		if _, err := sqldb.Exec(`INSERT INTO t(data) VALUES (zeroblob(3000));`); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	db.mu.RLock()
	lastSyncedWALOffset := db.syncState.lastSyncedWALOffset
	db.mu.RUnlock()

	db.TruncatePageN = 2
	if !db.exceedsTruncateThreshold(lastSyncedWALOffset) {
		t.Fatalf("precondition: synced WAL offset %d must exceed the truncate threshold", lastSyncedWALOffset)
	}

	passiveBaseline := testutil.ToFloat64(checkpointNCounterVec.WithLabelValues(db.Path(), CheckpointModePassive))
	truncateBaseline := testutil.ToFloat64(checkpointNCounterVec.WithLabelValues(db.Path(), CheckpointModeTruncate))

	db.chkMu.RLock()
	err = db.Sync(t.Context())
	db.chkMu.RUnlock()
	if err != nil {
		t.Fatal(err)
	}

	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	if got := testutil.ToFloat64(checkpointNCounterVec.WithLabelValues(db.Path(), CheckpointModePassive)) - passiveBaseline; got == 0 {
		t.Fatal("expected a passive checkpoint attempt before truncate")
	}
	if got := testutil.ToFloat64(checkpointNCounterVec.WithLabelValues(db.Path(), CheckpointModeTruncate)) - truncateBaseline; got != 0 {
		t.Fatalf("truncate checkpoints=%v, want 0 after passive restarted the wal", got)
	}

	db.mu.RLock()
	restartedOffset := db.syncState.lastSyncedWALOffset
	db.mu.RUnlock()
	if db.exceedsTruncateThreshold(restartedOffset) {
		t.Fatalf("expected passive checkpoint to restart the wal: offset=%d", restartedOffset)
	}
}

func TestDB_CheckpointTruncateSkipsRepeatedPassiveWithoutProgress(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.BusyTimeout = 50 * time.Millisecond
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, data BLOB);`); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		if _, err := sqldb.Exec(`INSERT INTO t(data) VALUES (zeroblob(3000));`); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Hold a read transaction so neither checkpoint mode can restart the WAL.
	tx, err := sqldb.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	var n int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM t`).Scan(&n); err != nil {
		t.Fatal(err)
	}

	db.mu.RLock()
	lastSyncedWALOffset := db.syncState.lastSyncedWALOffset
	db.mu.RUnlock()

	db.TruncatePageN = 2
	if !db.exceedsTruncateThreshold(lastSyncedWALOffset) {
		t.Fatalf("precondition: synced WAL offset %d must exceed the truncate threshold", lastSyncedWALOffset)
	}

	passiveBaseline := testutil.ToFloat64(checkpointNCounterVec.WithLabelValues(db.Path(), CheckpointModePassive))
	truncateBaseline := testutil.ToFloat64(checkpointNCounterVec.WithLabelValues(db.Path(), CheckpointModeTruncate))

	for range 2 {
		if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
	}

	if got := testutil.ToFloat64(checkpointNCounterVec.WithLabelValues(db.Path(), CheckpointModePassive)) - passiveBaseline; got != 1 {
		t.Fatalf("passive checkpoints=%v, want 1 across repeated blocked syncs", got)
	}

	if got := testutil.ToFloat64(checkpointNCounterVec.WithLabelValues(db.Path(), CheckpointModeTruncate)) - truncateBaseline; got != 2 {
		t.Fatalf("truncate checkpoints=%v, want 2 across repeated blocked syncs", got)
	}

	db.mu.RLock()
	blockedOffset := db.syncState.lastSyncedWALOffset
	db.mu.RUnlock()
	if !db.exceedsTruncateThreshold(blockedOffset) {
		t.Fatalf("expected wal to remain unrestarted while reader is open: offset=%d", blockedOffset)
	}

	db.TruncatePageN = DefaultTruncatePageN
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	db.TruncatePageN = 2
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	if got := testutil.ToFloat64(checkpointNCounterVec.WithLabelValues(db.Path(), CheckpointModePassive)) - passiveBaseline; got != 2 {
		t.Fatalf("passive checkpoints=%v, want 2 after threshold cleared", got)
	}
	if got := testutil.ToFloat64(checkpointNCounterVec.WithLabelValues(db.Path(), CheckpointModeTruncate)) - truncateBaseline; got != 3 {
		t.Fatalf("truncate checkpoints=%v, want 3 after threshold cleared", got)
	}

	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	db.TruncatePageN = 1
	if err := db.Checkpoint(t.Context(), CheckpointModePassive); err != nil {
		t.Fatal(err)
	}

	db.mu.RLock()
	restartedOffset := db.syncState.lastSyncedWALOffset
	db.mu.RUnlock()
	if !db.exceedsTruncateThreshold(restartedOffset) {
		t.Fatalf("precondition: restarted wal offset %d must meet the truncate threshold", restartedOffset)
	}

	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	if got := testutil.ToFloat64(checkpointNCounterVec.WithLabelValues(db.Path(), CheckpointModePassive)) - passiveBaseline; got != 4 {
		t.Fatalf("passive checkpoints=%v, want 4 after wal restart", got)
	}
	if got := testutil.ToFloat64(checkpointNCounterVec.WithLabelValues(db.Path(), CheckpointModeTruncate)) - truncateBaseline; got != 4 {
		t.Fatalf("truncate checkpoints=%v, want 4 after wal restart", got)
	}
}

func TestDB_ExceedsTruncateThreshold(t *testing.T) {
	const pageSize = 4096

	tests := []struct {
		name          string
		truncatePageN int
		walSize       int64
		want          bool
	}{
		{
			name:          "configured threshold",
			truncatePageN: 2,
			walSize:       calcWALSize(pageSize, 2),
			want:          true,
		},
		{
			name:          "zero below default threshold",
			truncatePageN: 0,
			walSize:       calcWALSize(pageSize, DefaultTruncatePageN) - 1,
			want:          false,
		},
		{
			name:          "zero at default threshold",
			truncatePageN: 0,
			walSize:       calcWALSize(pageSize, DefaultTruncatePageN),
			want:          true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db := &DB{pageSize: pageSize, TruncatePageN: tt.truncatePageN}
			if got := db.exceedsTruncateThreshold(tt.walSize); got != tt.want {
				t.Fatalf("exceedsTruncateThreshold(%d)=%t, want %t", tt.walSize, got, tt.want)
			}
		})
	}
}

func TestWALReaderPageMapLimitStopsAtCommittedFrame(t *testing.T) {
	b, err := os.ReadFile("testdata/wal-reader/ok/wal")
	if err != nil {
		t.Fatal(err)
	}

	r, err := NewWALReader(bytes.NewReader(b), slog.Default())
	if err != nil {
		t.Fatal(err)
	}

	pageMap, maxOffset, commit, limited, err := r.pageMap(context.Background(), 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !limited {
		t.Fatal("expected page map to stop at limit")
	}
	if got, want := maxOffset, int64(8272); got != want {
		t.Fatalf("maxOffset=%d, want %d", got, want)
	}
	if got, want := commit, uint32(2); got != want {
		t.Fatalf("commit=%d, want %d", got, want)
	}
	if got, want := len(pageMap), 2; got != want {
		t.Fatalf("len(pageMap)=%d, want %d", got, want)
	}
}

func TestWALReaderPageMapEndOffsetStopsBeforeStraddlingTransaction(t *testing.T) {
	// The fixture has two transactions ending at offsets 8272 and 12392.
	b, err := os.ReadFile("testdata/wal-reader/ok/wal")
	if err != nil {
		t.Fatal(err)
	}

	t.Run("MidTransaction", func(t *testing.T) {
		r, err := NewWALReader(bytes.NewReader(b), slog.Default())
		if err != nil {
			t.Fatal(err)
		}

		pageMap, maxOffset, commit, limited, err := r.pageMap(context.Background(), 0, 4152)
		if err != nil {
			t.Fatal(err)
		}
		if !limited {
			t.Fatal("expected page map to stop at end offset")
		}
		if got, want := maxOffset, int64(0); got != want {
			t.Fatalf("maxOffset=%d, want %d", got, want)
		}
		if got, want := commit, uint32(0); got != want {
			t.Fatalf("commit=%d, want %d", got, want)
		}
		if got, want := len(pageMap), 0; got != want {
			t.Fatalf("len(pageMap)=%d, want %d", got, want)
		}
	})

	t.Run("AtCommitBoundary", func(t *testing.T) {
		r, err := NewWALReader(bytes.NewReader(b), slog.Default())
		if err != nil {
			t.Fatal(err)
		}

		pageMap, maxOffset, commit, limited, err := r.pageMap(context.Background(), 0, 8272)
		if err != nil {
			t.Fatal(err)
		}
		if !limited {
			t.Fatal("expected page map to stop at end offset")
		}
		if got, want := maxOffset, int64(8272); got != want {
			t.Fatalf("maxOffset=%d, want %d", got, want)
		}
		if got, want := commit, uint32(2); got != want {
			t.Fatalf("commit=%d, want %d", got, want)
		}
		if got, want := len(pageMap), 2; got != want {
			t.Fatalf("len(pageMap)=%d, want %d", got, want)
		}
	})
}

func TestDB_SnapshotReaderStaleWALOffset(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("Restart=%t", restart), func(t *testing.T) {
			dbPath := filepath.Join(t.TempDir(), "db")
			db := NewDB(dbPath)
			db.MonitorInterval = 0
			db.Replica = NewReplica(db)
			db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
			db.Replica.MonitorEnabled = false
			if err := db.Open(); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := db.Close(context.Background()); err != nil {
					t.Fatal(err)
				}
			}()

			sqldb, err := sql.Open("sqlite", dbPath)
			if err != nil {
				t.Fatal(err)
			}
			defer sqldb.Close()
			for _, query := range []string{
				"PRAGMA journal_mode = wal",
				"CREATE TABLE t (id INTEGER PRIMARY KEY, data BLOB)",
				"INSERT INTO t(data) VALUES (zeroblob(100))",
			} {
				if _, err := sqldb.Exec(query); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, err := sqldb.Exec("INSERT INTO t(data) VALUES (zeroblob(8000))"); err != nil {
				t.Fatal(err)
			}
			if err := db.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			syncedPos, err := db.Pos()
			if err != nil {
				t.Fatal(err)
			}
			frameSize := int64(WALFrameHeaderSize) + int64(db.PageSize())
			wantEndOffset := db.syncState.lastSyncedWALOffset
			if restart {
				if err := db.releaseReadLock(); err != nil {
					t.Fatal(err)
				}
				if _, err := sqldb.Exec("PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
					t.Fatal(err)
				}
				if err := db.acquireReadLock(t.Context()); err != nil {
					t.Fatal(err)
				}
				for _, query := range []string{
					"UPDATE t SET data = zeroblob(200) WHERE id = 1",
					"INSERT INTO t(data) VALUES (zeroblob(80000))",
				} {
					if _, err := sqldb.Exec(query); err != nil {
						t.Fatal(err)
					}
				}
				wantEndOffset = WALHeaderSize
			} else {
				db.syncState.lastSyncedWALOffset -= frameSize
			}
			wal, err := os.ReadFile(db.WALPath())
			if err != nil {
				t.Fatal(err)
			}
			staleOffset := db.syncState.lastSyncedWALOffset
			if commit := binary.BigEndian.Uint32(wal[staleOffset-frameSize+4:]); commit != 0 {
				t.Fatalf("precondition: stale offset %d must land inside a transaction", staleOffset)
			}

			wantCount, wantSize := 2, 8100
			pos, r, err := db.SnapshotReader(t.Context())
			if restart {
				if r != nil {
					_ = r.Close()
				}
				if _, ok := errors.AsType[*DBNotReadyError](err); !ok {
					t.Fatalf("snapshot error=%v, want DBNotReadyError after unverified WAL reset", err)
				}
				if err := db.Sync(t.Context()); err != nil {
					t.Fatalf("sync after unverified WAL reset: %v", err)
				}
				syncedPos, err = db.Pos()
				if err != nil {
					t.Fatal(err)
				}
				wantEndOffset = db.syncState.lastSyncedWALOffset
				wantCount, wantSize = 3, 88200
				pos, r, err = db.SnapshotReader(t.Context())
			}
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			var restored bytes.Buffer
			dec := ltx.NewDecoder(r)
			if err := dec.DecodeDatabaseTo(&restored); err != nil {
				t.Fatal(err)
			}
			if pos.TXID != syncedPos.TXID || dec.Header().MaxTXID != syncedPos.TXID {
				t.Fatalf("snapshot TXID=%s, header=%s, want %s", pos.TXID, dec.Header().MaxTXID, syncedPos.TXID)
			}
			if got := dec.Header().WALOffset + dec.Header().WALSize; got != wantEndOffset {
				t.Fatalf("snapshot WAL end=%d, want %d", got, wantEndOffset)
			}
			restoredPath := filepath.Join(t.TempDir(), "restored.db")
			if err := os.WriteFile(restoredPath, restored.Bytes(), 0600); err != nil {
				t.Fatal(err)
			}
			restoredDB, err := sql.Open("sqlite", restoredPath)
			if err != nil {
				t.Fatal(err)
			}
			defer restoredDB.Close()
			var count, size int
			if err := restoredDB.QueryRow("SELECT COUNT(*), SUM(length(data)) FROM t").Scan(&count, &size); err != nil {
				t.Fatal(err)
			}
			if count != wantCount || size != wantSize {
				t.Fatalf("snapshot restored %d rows, %d blob bytes; want %d rows, %d bytes", count, size, wantCount, wantSize)
			}
		})
	}
}

// TestCalcWALSize ensures calcWALSize doesn't overflow with large page sizes.
// Regression test for uint32 overflow bug where large page sizes (>=16KB)
// caused incorrect WAL size calculations, triggering checkpoints too early.
func TestCalcWALSize(t *testing.T) {
	tests := []struct {
		name     string
		pageSize uint32
		pageN    uint32
		expected int64
	}{
		{
			name:     "4KB pages, 121359 pages (default TruncatePageN)",
			pageSize: 4096,
			pageN:    121359,
			expected: int64(WALHeaderSize) + (int64(WALFrameHeaderSize+4096) * 121359),
		},
		{
			name:     "16KB pages, 121359 pages",
			pageSize: 16384,
			pageN:    121359,
			expected: int64(WALHeaderSize) + (int64(WALFrameHeaderSize+16384) * 121359),
		},
		{
			name:     "32KB pages, 121359 pages",
			pageSize: 32768,
			pageN:    121359,
			// Expected: ~4.0 GB with 32KB pages. Bug previously overflowed.
			expected: int64(WALHeaderSize) + (int64(WALFrameHeaderSize+32768) * 121359),
		},
		{
			name:     "64KB pages, 121359 pages",
			pageSize: 65536,
			pageN:    121359,
			expected: int64(WALHeaderSize) + (int64(WALFrameHeaderSize+65536) * 121359),
		},
		{
			name:     "1KB pages, 1k pages (min checkpoint)",
			pageSize: 1024,
			pageN:    1000,
			expected: int64(WALHeaderSize) + (int64(WALFrameHeaderSize+1024) * 1000),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := calcWALSize(tt.pageSize, tt.pageN)
			if got != tt.expected {
				t.Errorf("calcWALSize(%d, %d) = %d, want %d (%.2f GB vs %.2f GB)",
					tt.pageSize, tt.pageN, got, tt.expected,
					float64(got)/(1024*1024*1024), float64(tt.expected)/(1024*1024*1024))
			}

			if got <= 0 {
				t.Errorf("calcWALSize(%d, %d) = %d, should be positive", tt.pageSize, tt.pageN, got)
			}

			if tt.pageSize >= 32768 && tt.pageN >= 100000 {
				// Sanity check: ensure result is at least (page_size * page_count)
				minExpected := int64(tt.pageSize) * int64(tt.pageN)
				if got < minExpected {
					t.Errorf("calcWALSize(%d, %d) = %d (%.2f GB), suspiciously small, possible overflow",
						tt.pageSize, tt.pageN, got, float64(got)/(1024*1024*1024))
				}
			}
		})
	}
}

// TestAddDurationToCounter ignores negative durations because Prometheus
// counters cannot decrease. Negative durations can occur when the system clock
// moves backwards between the start and end of an operation.
func TestAddDurationToCounter(t *testing.T) {
	tests := []struct {
		name     string
		duration time.Duration
		want     float64
	}{
		{name: "positive", duration: 1500 * time.Millisecond, want: 1.5},
		{name: "zero", duration: 0, want: 0},
		{name: "negative", duration: -500 * time.Millisecond, want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			counter := prometheus.NewCounter(prometheus.CounterOpts{
				Name: "test_duration_seconds",
				Help: "Test duration counter.",
			})
			addDurationToCounter(counter, tt.duration)

			if got := testutil.ToFloat64(counter); got != tt.want {
				t.Fatalf("counter value=%v, want %v", got, tt.want)
			}
		})
	}
}

// TestDB_Sync_UpdatesMetrics verifies that DB size, WAL size, and total WAL bytes
// metrics are properly updated during sync operations.
// Regression test for issue #876: metrics were defined but never updated.
func TestDB_Sync_UpdatesMetrics(t *testing.T) {
	// Set up database manually (can't use testingutil due to import cycle)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	// Create and open litestream DB
	db := NewDB(dbPath)
	db.MonitorInterval = 0 // disable background goroutine
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}()

	// Open SQL connection
	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}

	// Insert data to create DB and WAL content
	if _, err := sqldb.Exec(`CREATE TABLE t (id INT, data TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`INSERT INTO t VALUES (1, 'test data')`); err != nil {
		t.Fatal(err)
	}

	// Sync to trigger metric updates
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Verify DB size metric matches actual file size
	dbSizeMetric := dbSizeGaugeVec.WithLabelValues(db.Path())
	dbSizeValue := testutil.ToFloat64(dbSizeMetric)
	dbFileInfo, err := os.Stat(db.Path())
	if err != nil {
		t.Fatalf("failed to stat db file: %v", err)
	}
	if dbSizeValue != float64(dbFileInfo.Size()) {
		t.Fatalf("litestream_db_size=%v, want %v", dbSizeValue, dbFileInfo.Size())
	}

	// Verify WAL size metric matches actual file size
	walSizeMetric := walSizeGaugeVec.WithLabelValues(db.Path())
	walSizeValue := testutil.ToFloat64(walSizeMetric)
	walFileInfo, err := os.Stat(db.WALPath())
	if err != nil {
		t.Fatalf("failed to stat wal file: %v", err)
	}
	if walSizeValue != float64(walFileInfo.Size()) {
		t.Fatalf("litestream_wal_size=%v, want %v", walSizeValue, walFileInfo.Size())
	}

	// Verify total WAL bytes counter was incremented
	totalWALMetric := totalWALBytesCounterVec.WithLabelValues(db.Path())
	totalWALValue := testutil.ToFloat64(totalWALMetric)
	if totalWALValue <= 0 {
		t.Fatalf("litestream_total_wal_bytes=%v, want > 0", totalWALValue)
	}

	// Verify txid metric was updated (should be > 0 after writes)
	txidMetric := txIDIndexGaugeVec.WithLabelValues(db.Path())
	txidValue := testutil.ToFloat64(txidMetric)
	if txidValue <= 0 {
		t.Fatalf("litestream_txid=%v, want > 0", txidValue)
	}

	// Verify sync count was incremented
	syncCountMetric := syncNCounterVec.WithLabelValues(db.Path())
	syncCountValue := testutil.ToFloat64(syncCountMetric)
	if syncCountValue <= 0 {
		t.Fatalf("litestream_sync_count=%v, want > 0", syncCountValue)
	}

	// Verify sync seconds was recorded
	syncSecondsMetric := syncSecondsCounterVec.WithLabelValues(db.Path())
	syncSecondsValue := testutil.ToFloat64(syncSecondsMetric)
	if syncSecondsValue <= 0 {
		t.Fatalf("litestream_sync_seconds=%v, want > 0", syncSecondsValue)
	}
}

// TestDB_Checkpoint_UpdatesMetrics verifies that checkpoint metrics are updated.
func TestDB_Checkpoint_UpdatesMetrics(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}

	if _, err := sqldb.Exec(`CREATE TABLE t (id INT, data TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`INSERT INTO t VALUES (1, 'test data')`); err != nil {
		t.Fatal(err)
	}

	// Sync first to initialize database state
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Get baseline checkpoint metrics
	baselineCount := testutil.ToFloat64(checkpointNCounterVec.WithLabelValues(db.Path(), "PASSIVE"))
	baselineSeconds := testutil.ToFloat64(checkpointSecondsCounterVec.WithLabelValues(db.Path(), "PASSIVE"))

	// Force checkpoint
	if err := db.Checkpoint(context.Background(), "PASSIVE"); err != nil {
		t.Fatal(err)
	}

	// Verify checkpoint_count was incremented
	checkpointCountMetric := checkpointNCounterVec.WithLabelValues(db.Path(), "PASSIVE")
	checkpointCountValue := testutil.ToFloat64(checkpointCountMetric)
	if checkpointCountValue <= baselineCount {
		t.Fatalf("litestream_checkpoint_count=%v, want > %v", checkpointCountValue, baselineCount)
	}

	// Verify checkpoint_seconds was recorded
	checkpointSecondsMetric := checkpointSecondsCounterVec.WithLabelValues(db.Path(), "PASSIVE")
	checkpointSecondsValue := testutil.ToFloat64(checkpointSecondsMetric)
	if checkpointSecondsValue <= baselineSeconds {
		t.Fatalf("litestream_checkpoint_seconds=%v, want > %v", checkpointSecondsValue, baselineSeconds)
	}
}

// TestDB_ReplicaSync_OperationMetrics verifies that replica operation metrics
// (PUT total and bytes) are incremented when Replica.Sync() uploads LTX files.
func TestDB_ReplicaSync_OperationMetrics(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INT, data TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`INSERT INTO t VALUES (1, 'test data')`); err != nil {
		t.Fatal(err)
	}

	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	baselinePutTotal := testutil.ToFloat64(
		internal.OperationTotalCounterVec.WithLabelValues("test", "PUT"))
	baselinePutBytes := testutil.ToFloat64(
		internal.OperationBytesCounterVec.WithLabelValues("test", "PUT"))

	if err := db.Replica.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	putTotal := testutil.ToFloat64(
		internal.OperationTotalCounterVec.WithLabelValues("test", "PUT"))
	putBytes := testutil.ToFloat64(
		internal.OperationBytesCounterVec.WithLabelValues("test", "PUT"))

	if putTotal <= baselinePutTotal {
		t.Fatalf("litestream_replica_operation_total[test,PUT]=%v, want > %v", putTotal, baselinePutTotal)
	}
	if putBytes <= baselinePutBytes {
		t.Fatalf("litestream_replica_operation_bytes[test,PUT]=%v, want > %v", putBytes, baselinePutBytes)
	}
}

// TestDB_Sync_ErrorMetrics verifies that sync error counter is incremented on failure.
func TestDB_Sync_ErrorMetrics(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	workingClient := &testReplicaClient{dir: t.TempDir()}

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = workingClient
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(context.Background()) }()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`CREATE TABLE t (id INT, data TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`INSERT INTO t VALUES (1, 'test data')`); err != nil {
		t.Fatal(err)
	}

	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	if _, err := sqldb.Exec(`INSERT INTO t VALUES (2, 'more data')`); err != nil {
		t.Fatal(err)
	}

	baselineErrors := testutil.ToFloat64(syncErrorNCounterVec.WithLabelValues(db.Path()))

	if err := os.Remove(db.WALPath()); err != nil {
		t.Fatal(err)
	}

	if err := db.Sync(context.Background()); err == nil {
		t.Fatal("expected error from sync with missing WAL")
	}

	syncErrorValue := testutil.ToFloat64(syncErrorNCounterVec.WithLabelValues(db.Path()))
	if syncErrorValue <= baselineErrors {
		t.Fatalf("litestream_sync_error_count=%v, want > %v", syncErrorValue, baselineErrors)
	}
}

type enospcLTXStagingFile struct {
	failOp string
}

func (f *enospcLTXStagingFile) Write(p []byte) (int, error) {
	if f.failOp == "write" {
		return 0, syscall.ENOSPC
	}
	return len(p), nil
}

func (f *enospcLTXStagingFile) Sync() error {
	if f.failOp == "sync" {
		return syscall.ENOSPC
	}
	return nil
}

func (f *enospcLTXStagingFile) Close() error {
	if f.failOp == "close" {
		return syscall.ENOSPC
	}
	return nil
}

func isLTXStagingPath(name string) bool {
	return strings.HasSuffix(name, ".tmp") && strings.Contains(name, string(filepath.Separator)+"ltx"+string(filepath.Separator)+"0"+string(filepath.Separator))
}

type lockedLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestDB_SyncReturnsDiskFullErrorForLTXStaging(t *testing.T) {
	tests := []struct {
		name   string
		failOp string
	}{
		{name: "Open", failOp: "open"},
		{name: "Write", failOp: "write"},
		{name: "Sync", failOp: "sync"},
		{name: "Close", failOp: "close"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			dbPath := filepath.Join(dir, "db")

			db := NewDB(dbPath)
			db.MonitorInterval = 0
			db.ShutdownSyncTimeout = 0
			db.Replica = NewReplica(db)
			db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
			db.Replica.MonitorEnabled = false
			if err := db.Open(); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close(context.Background()) }()

			sqldb, err := sql.Open("sqlite", dbPath)
			if err != nil {
				t.Fatal(err)
			}
			defer sqldb.Close()

			if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
				t.Fatal(err)
			}
			if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, data TEXT)`); err != nil {
				t.Fatal(err)
			}
			if _, err := sqldb.Exec(`INSERT INTO t(data) VALUES ('initial snapshot')`); err != nil {
				t.Fatal(err)
			}

			db.openLTXFile = func(name string, flag int, perm os.FileMode) (ltxStagingFile, error) {
				if isLTXStagingPath(name) {
					if tt.failOp == "open" {
						return nil, syscall.ENOSPC
					}
					return &enospcLTXStagingFile{failOp: tt.failOp}, nil
				}
				return defaultOpenLTXFile(name, flag, perm)
			}

			err = db.Sync(context.Background())
			if err == nil {
				t.Fatal("expected disk full error")
			}

			var ltxErr *LTXError
			if !errors.As(err, &ltxErr) {
				t.Fatalf("expected *LTXError, got %T: %v", err, err)
			}
			if !errors.Is(err, ErrDiskFull) {
				t.Fatalf("expected ErrDiskFull, got %v", err)
			}
			if !errors.Is(err, syscall.ENOSPC) {
				t.Fatalf("expected ENOSPC in error chain, got %v", err)
			}
			if ltxErr.Path == "" {
				t.Fatal("expected staging path")
			}
			if want := "stage-" + tt.failOp; ltxErr.Op != want {
				t.Fatalf("op=%q, want %q", ltxErr.Op, want)
			}
			if ltxErr.MinTXID != 1 || ltxErr.MaxTXID != 1 {
				t.Fatalf("unexpected LTX identity: min=%d max=%d", ltxErr.MinTXID, ltxErr.MaxTXID)
			}
			if !strings.Contains(err.Error(), "stage-"+tt.failOp) || !strings.Contains(err.Error(), "disk full") {
				t.Fatalf("error message %q should identify disk-full staging failure", err.Error())
			}
			if got := testutil.ToFloat64(diskFullGaugeVec.WithLabelValues(db.Path())); got != 1 {
				t.Fatalf("litestream_disk_full=%v, want 1", got)
			}
		})
	}
}

func TestDB_DiskFullGaugeResetsOnOtherSyncErrors(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(context.Background()) }()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, data TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`INSERT INTO t(data) VALUES ('data')`); err != nil {
		t.Fatal(err)
	}

	db.openLTXFile = func(name string, flag int, perm os.FileMode) (ltxStagingFile, error) {
		if isLTXStagingPath(name) {
			return nil, syscall.ENOSPC
		}
		return defaultOpenLTXFile(name, flag, perm)
	}
	if err := db.Sync(context.Background()); err == nil {
		t.Fatal("expected disk full error")
	}
	if got := testutil.ToFloat64(diskFullGaugeVec.WithLabelValues(db.Path())); got != 1 {
		t.Fatalf("litestream_disk_full=%v, want 1", got)
	}

	db.openLTXFile = defaultOpenLTXFile
	if err := os.Remove(db.WALPath()); err != nil {
		t.Fatal(err)
	}
	err = db.Sync(context.Background())
	if err == nil {
		t.Fatal("expected error from sync with missing WAL")
	}
	if errors.Is(err, ErrDiskFull) {
		t.Fatalf("expected non-disk-full error, got %v", err)
	}
	if got := testutil.ToFloat64(diskFullGaugeVec.WithLabelValues(db.Path())); got != 0 {
		t.Fatalf("litestream_disk_full=%v, want 0 after a non-disk-full error", got)
	}
}

func TestDB_MonitorRetriesAndRecoversFromLTXStagingDiskFull(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")
	replicaDir := t.TempDir()

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: replicaDir}
	db.Replica.SyncInterval = 5 * time.Millisecond

	var logs lockedLogBuffer
	db.Logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	if err := db.Open(); err != nil {
		t.Fatal(err)
	}

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, data TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`INSERT INTO t(data) VALUES ('initial snapshot')`); err != nil {
		t.Fatal(err)
	}

	var stagingAttempts atomic.Int64
	var diskFull atomic.Bool
	diskFull.Store(true)

	db.openLTXFile = func(name string, flag int, perm os.FileMode) (ltxStagingFile, error) {
		if isLTXStagingPath(name) {
			stagingAttempts.Add(1)
			if diskFull.Load() {
				return &enospcLTXStagingFile{failOp: "write"}, nil
			}
		}
		return defaultOpenLTXFile(name, flag, perm)
	}

	done := make(chan struct{})
	db.MonitorInterval = 5 * time.Millisecond
	go func() {
		defer close(done)
		db.monitor()
	}()

	defer func() {
		db.cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("monitor did not stop")
		}
		db.openLTXFile = defaultOpenLTXFile
		if err := sqldb.Close(); err != nil {
			t.Errorf("close sql db: %v", err)
		}
		if err := db.Close(context.Background()); err != nil {
			t.Errorf("close db: %v", err)
		}
	}()

	waitFor := func(name string, fn func() bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if fn() {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for %s", name)
	}

	waitFor("disk-full signal", func() bool {
		s := logs.String()
		return stagingAttempts.Load() >= 1 &&
			testutil.ToFloat64(diskFullGaugeVec.WithLabelValues(db.Path())) == 1 &&
			strings.Contains(s, "disk full while staging ltx file, replication paused until space is freed")
	})

	s := logs.String()
	if strings.Contains(s, `msg="sync error"`) {
		t.Fatalf("disk-full staging error should not use generic sync error log: %s", s)
	}
	if !strings.Contains(s, ".tmp") {
		t.Fatalf("disk-full log should include staging path: %s", s)
	}

	diskFull.Store(false)

	// The base (TXID 1) is a snapshotting write, uploaded to the remote
	// snapshot level (l9) rather than remote L0, so both must be counted.
	remoteLTXCount := func() int {
		var n int
		for _, level := range []string{"l0", "l9"} {
			entries, err := os.ReadDir(filepath.Join(replicaDir, level))
			if os.IsNotExist(err) {
				continue
			} else if err != nil {
				t.Fatalf("read replica ltx dir: %v", err)
			}
			n += len(entries)
		}
		return n
	}

	waitFor("automatic recovery", func() bool {
		pos, err := db.Pos()
		return stagingAttempts.Load() >= 2 &&
			err == nil &&
			pos.TXID >= 1 &&
			remoteLTXCount() >= 1 &&
			testutil.ToFloat64(diskFullGaugeVec.WithLabelValues(db.Path())) == 0
	})

	if _, err := sqldb.Exec(`INSERT INTO t(data) VALUES ('after recovery')`); err != nil {
		t.Fatal(err)
	}

	waitFor("continued monitor sync after recovery", func() bool {
		pos, err := db.Pos()
		return stagingAttempts.Load() >= 3 &&
			err == nil &&
			pos.TXID >= 2 &&
			remoteLTXCount() >= 2
	})
}

// TestDB_Checkpoint_ErrorMetrics verifies that checkpoint error counter is incremented on failure.
func TestDB_Checkpoint_ErrorMetrics(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(context.Background()) }()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`CREATE TABLE t (id INT, data TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`INSERT INTO t VALUES (1, 'test data')`); err != nil {
		t.Fatal(err)
	}

	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	baselineErrors := testutil.ToFloat64(checkpointErrorNCounterVec.WithLabelValues(db.Path(), "PASSIVE"))

	db.db.Close()

	if _, _, err := db.execCheckpoint(context.Background(), "PASSIVE"); err == nil {
		t.Fatal("expected error from checkpoint with closed db")
	}

	checkpointErrorValue := testutil.ToFloat64(checkpointErrorNCounterVec.WithLabelValues(db.Path(), "PASSIVE"))
	if checkpointErrorValue <= baselineErrors {
		t.Fatalf("litestream_checkpoint_error_count=%v, want > %v", checkpointErrorValue, baselineErrors)
	}
}

// TestDB_L0RetentionMetrics verifies that L0 retention gauges are set during enforcement.
func TestDB_L0RetentionMetrics(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	client := &testReplicaClient{dir: t.TempDir()}

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.L0Retention = 1 * time.Nanosecond
	db.Replica = NewReplica(db)
	db.Replica.Client = client
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(context.Background()) }()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`CREATE TABLE t (id INT, data TEXT)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := db.Replica.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	// The base must be captured in a snapshot before an empty L1's first
	// compaction: Compact defers (ErrNoCompaction) until a snapshot exists,
	// rather than pulling the DB-sized base into L1's first file.
	if _, err := db.Snapshot(context.Background()); err != nil {
		t.Fatal(err)
	}

	for i := range 3 {
		if _, err := sqldb.Exec(`INSERT INTO t VALUES (?, 'data')`, i); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := db.Replica.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := db.compactor.Compact(context.Background(), 1); err != nil {
		t.Fatal(err)
	}

	dbName := filepath.Base(db.Path())
	if err := db.EnforceL0RetentionByTime(context.Background()); err != nil {
		t.Fatal(err)
	}

	eligible := testutil.ToFloat64(internal.L0RetentionGaugeVec.WithLabelValues(dbName, "eligible"))
	notCompacted := testutil.ToFloat64(internal.L0RetentionGaugeVec.WithLabelValues(dbName, "not_compacted"))
	tooRecent := testutil.ToFloat64(internal.L0RetentionGaugeVec.WithLabelValues(dbName, "too_recent"))

	if eligible+notCompacted+tooRecent == 0 {
		t.Fatalf("expected at least one L0 retention gauge > 0, got eligible=%v not_compacted=%v too_recent=%v",
			eligible, notCompacted, tooRecent)
	}
}

// TestDB_Verify_WALOffsetAtHeader tests that verify() handles the edge case where
// an LTX file has WALOffset=WALHeaderSize and WALSize=0, which means we're at the
// beginning of the WAL with no frames written yet.
// Regression test for issue #900: prev WAL offset is less than the header size: -4088
func TestDB_Verify_WALOffsetAtHeader(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}

	if _, err := sqldb.Exec(`CREATE TABLE t (id INT)`); err != nil {
		t.Fatal(err)
	}

	// Perform initial sync to set up page size and initial state
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Read the WAL header to get current salt values
	walHdr, err := readWALHeader(db.WALPath())
	if err != nil {
		t.Fatal(err)
	}
	salt1 := binary.BigEndian.Uint32(walHdr[16:])
	salt2 := binary.BigEndian.Uint32(walHdr[20:])

	// Create an LTX file with WALOffset=WALHeaderSize (32) and WALSize=0
	// This simulates the condition in issue #900
	ltxDir := db.LTXLevelDir(0)
	if err := os.MkdirAll(ltxDir, 0o755); err != nil {
		t.Fatal(err)
	}

	// Get current position to determine next TXID
	pos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	nextTXID := pos.TXID + 1

	ltxPath := db.LTXPath(0, nextTXID, nextTXID)
	f, err := os.Create(ltxPath)
	if err != nil {
		t.Fatal(err)
	}

	enc, err := ltx.NewEncoder(f)
	if err != nil {
		f.Close()
		t.Fatal(err)
	}

	// Create header with WALOffset=32 (WALHeaderSize) and WALSize=0
	hdr := ltx.Header{
		Version:   ltx.Version,
		Flags:     ltx.HeaderFlagNoChecksum,
		PageSize:  uint32(db.pageSize),
		Commit:    2,
		MinTXID:   nextTXID,
		MaxTXID:   nextTXID,
		Timestamp: 1000000,
		WALOffset: WALHeaderSize, // 32 - at start of WAL
		WALSize:   0,             // No WAL data - this triggers the bug
		WALSalt1:  salt1,
		WALSalt2:  salt2,
	}

	if err := enc.EncodeHeader(hdr); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	// Invalidate cached position since we wrote an L0 file directly.
	db.invalidatePosCache()

	// Now call verify - before the fix, this would fail with:
	// "prev WAL offset is less than the header size: -4088"
	info, err := db.verify(context.Background(), &db.syncState)
	if err != nil {
		t.Fatalf("verify() returned error: %v", err)
	}

	// Verify the returned info is sensible
	if info.offset != WALHeaderSize {
		t.Errorf("expected offset=%d, got %d", WALHeaderSize, info.offset)
	}
	// Salt matches, so snapshotting should be false
	if info.snapshotting {
		t.Errorf("expected snapshotting=false when salt matches, got true")
	}
}

// TestDB_Verify_WALOffsetAtHeader_SaltMismatch tests that verify() correctly
// triggers a snapshot when WALOffset=WALHeaderSize, WALSize=0, and the salt
// values don't match the current WAL header.
// Companion test to TestDB_Verify_WALOffsetAtHeader for full branch coverage.
func TestDB_Verify_WALOffsetAtHeader_SaltMismatch(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}

	if _, err := sqldb.Exec(`CREATE TABLE t (id INT)`); err != nil {
		t.Fatal(err)
	}

	// Perform initial sync to set up page size and initial state
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Read the WAL header to get current salt values
	walHdr, err := readWALHeader(db.WALPath())
	if err != nil {
		t.Fatal(err)
	}
	salt1 := binary.BigEndian.Uint32(walHdr[16:])
	salt2 := binary.BigEndian.Uint32(walHdr[20:])

	// Create an LTX file with WALOffset=WALHeaderSize (32) and WALSize=0
	// but with DIFFERENT salt values to simulate a salt reset
	ltxDir := db.LTXLevelDir(0)
	if err := os.MkdirAll(ltxDir, 0o755); err != nil {
		t.Fatal(err)
	}

	// Get current position to determine next TXID
	pos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	nextTXID := pos.TXID + 1

	ltxPath := db.LTXPath(0, nextTXID, nextTXID)
	f, err := os.Create(ltxPath)
	if err != nil {
		t.Fatal(err)
	}

	enc, err := ltx.NewEncoder(f)
	if err != nil {
		f.Close()
		t.Fatal(err)
	}

	// Create header with WALOffset=32 (WALHeaderSize) and WALSize=0
	// Use different salt values to trigger salt mismatch branch
	hdr := ltx.Header{
		Version:   ltx.Version,
		Flags:     ltx.HeaderFlagNoChecksum,
		PageSize:  uint32(db.pageSize),
		Commit:    2,
		MinTXID:   nextTXID,
		MaxTXID:   nextTXID,
		Timestamp: 1000000,
		WALOffset: WALHeaderSize, // 32 - at start of WAL
		WALSize:   0,             // No WAL data
		WALSalt1:  salt1 + 1,     // Different salt to trigger mismatch
		WALSalt2:  salt2 + 1,     // Different salt to trigger mismatch
	}

	if err := enc.EncodeHeader(hdr); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	// Invalidate cached position since we wrote an L0 file directly.
	db.invalidatePosCache()

	// Call verify - should succeed but indicate snapshotting due to salt mismatch
	info, err := db.verify(context.Background(), &db.syncState)
	if err != nil {
		t.Fatalf("verify() returned error: %v", err)
	}

	// Verify the returned info indicates snapshotting due to salt reset
	if info.offset != WALHeaderSize {
		t.Errorf("expected offset=%d, got %d", WALHeaderSize, info.offset)
	}
	if !info.snapshotting {
		t.Errorf("expected snapshotting=true when salt mismatches, got false")
	}
	if info.reason != "wal salt reset" {
		t.Errorf("expected reason='wal salt reset', got %q", info.reason)
	}
}

func TestDB_execCheckpoint_ReacquireError(t *testing.T) {
	db := NewDB(filepath.Join(t.TempDir(), "db"))
	var err error
	if db.db, err = sql.Open("sqlite", db.Path()); err != nil {
		t.Fatal(err)
	}
	defer db.db.Close()
	defer func() {
		if err := db.releaseReadLock(); err != nil {
			t.Error(err)
		}
	}()
	if _, err := db.db.Exec(`PRAGMA journal_mode = wal; CREATE TABLE _litestream_seq (id INTEGER);`); err != nil {
		t.Fatal(err)
	}
	if err := db.acquireReadLock(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := db.db.Exec(`DROP TABLE _litestream_seq;`); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err = db.execCheckpoint(ctx, "PASSIVE")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("checkpoint error=%v, want context.Canceled", err)
	}
	if !strings.Contains(err.Error(), "reacquire read lock") {
		t.Fatalf("checkpoint error=%v, want reacquire read lock error", err)
	}
}

func TestDB_execCheckpoint_CanceledContextRestoresGuard(t *testing.T) {
	db := NewDB(filepath.Join(t.TempDir(), "db"))
	db.MonitorInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})

	sqldb, err := sql.Open("sqlite", db.Path())
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()
	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal; CREATE TABLE t (id INT);`); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, _, err := db.execCheckpoint(ctx, "PASSIVE"); !errors.Is(err, context.Canceled) {
		t.Fatalf("checkpoint error=%v, want context.Canceled", err)
	}

	if db.rtx == nil {
		t.Fatal("missing checkpoint guard")
	}
	if _, err := db.rtx.ExecContext(context.Background(), `SELECT COUNT(1) FROM _litestream_seq;`); err != nil {
		t.Fatalf("checkpoint guard ended after canceled checkpoint: %v", err)
	}
	if _, err := sqldb.Exec(`INSERT INTO t VALUES (1);`); err != nil {
		t.Fatal(err)
	}
	var busy, log, checkpointed int
	if err := sqldb.QueryRow(`PRAGMA wal_checkpoint(TRUNCATE);`).Scan(&busy, &log, &checkpointed); err != nil {
		t.Fatal(err)
	} else if busy != 1 {
		t.Fatalf("external checkpoint busy=%d, want 1", busy)
	}
	if err := db.SyncAndWait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := sqldb.QueryRow(`PRAGMA wal_checkpoint(TRUNCATE);`).Scan(&busy, &log, &checkpointed); err != nil {
		t.Fatal(err)
	} else if busy != 0 {
		t.Fatalf("external checkpoint after close busy=%d, want 0", busy)
	}
}

// TestDB_releaseReadLock_DoubleRollback verifies that calling releaseReadLock()
// after the read transaction has already been rolled back does not return an error.
// This can happen during shutdown when concurrent checkpoint and close operations
// both attempt to release the read lock.
// Regression test for issue #934.
func TestDB_releaseReadLock_DoubleRollback(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}

	// Open SQL connection to create a WAL database
	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}

	if _, err := sqldb.Exec(`CREATE TABLE t (id INT)`); err != nil {
		t.Fatal(err)
	}

	// Sync to initialize the database and acquire read lock
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Verify read transaction exists
	if db.rtx == nil {
		t.Fatal("expected read transaction to exist after Sync")
	}

	// First rollback - simulates what happens in execCheckpoint()
	if err := db.rtx.Rollback(); err != nil {
		t.Fatalf("first rollback failed: %v", err)
	}

	// Second call to releaseReadLock() - simulates what happens in Close()
	// This should NOT return an error even though the transaction is already rolled back.
	// Before the fix, this would return "sql: transaction has already been committed or rolled back"
	if err := db.releaseReadLock(); err != nil {
		t.Fatalf("releaseReadLock() returned error after double rollback: %v", err)
	}

	// Clean up - set rtx to nil since we manually rolled it back
	db.rtx = nil

	// Close should work without error
	if err := db.Close(context.Background()); err != nil {
		t.Fatalf("Close() failed: %v", err)
	}
}

// TestDB_CheckpointDoesNotTriggerSnapshot verifies that a checkpoint
// followed by a sync does not trigger an unnecessary full snapshot.
// This is a regression test for issue #927 (runaway disk usage).
//
// The bug: After checkpoint truncates WAL, verify() sees old LTX position
// is beyond new WAL size and triggers snapshotting=true unnecessarily.
func TestDB_CheckpointDoesNotTriggerSnapshot(t *testing.T) {
	t.Run("TruncateMode", func(t *testing.T) {
		testCheckpointSnapshot(t, CheckpointModeTruncate)
	})
	t.Run("PassiveMode", func(t *testing.T) {
		testCheckpointSnapshot(t, CheckpointModePassive)
	})
}

func testCheckpointSnapshot(t *testing.T, mode string) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0    // Disable background monitor
	db.CheckpointInterval = 0 // Disable time-based checkpoints
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}

	// Create initial data
	if _, err := sqldb.Exec(`CREATE TABLE t (id INT, data TEXT)`); err != nil {
		t.Fatal(err)
	}
	// Insert enough data to have a meaningful WAL
	for i := range 100 {
		data := fmt.Sprintf("test data padding row %d with extra content", i)
		if _, err := sqldb.Exec(`INSERT INTO t VALUES (?, ?)`, i, data); err != nil {
			t.Fatal(err)
		}
	}

	ctx := context.Background()

	// Perform initial sync
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	pos1, _ := db.Pos()
	t.Logf("After initial sync: TXID=%d", pos1.TXID)

	// Make a change and sync to establish "normal" state
	if _, err := sqldb.Exec(`INSERT INTO t VALUES (9999, 'before checkpoint')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	pos2, _ := db.Pos()
	t.Logf("After pre-checkpoint sync: TXID=%d", pos2.TXID)

	// Call verify() BEFORE checkpoint to confirm snapshotting=false
	info1, err := db.verify(ctx, &db.syncState)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("Before checkpoint: verify() snapshotting=%v reason=%q", info1.snapshotting, info1.reason)

	// Perform checkpoint - this may restart the WAL with new salt
	if err := db.Checkpoint(ctx, mode); err != nil {
		t.Fatal(err)
	}
	t.Logf("Checkpoint mode=%s completed", mode)
	posAfterChk, _ := db.Pos()
	t.Logf("After checkpoint: TXID=%d", posAfterChk.TXID)

	// Make a small change to create some WAL data
	if _, err := sqldb.Exec(`INSERT INTO t VALUES (10000, 'after checkpoint')`); err != nil {
		t.Fatal(err)
	}

	// Call verify() AFTER checkpoint - THIS IS THE BUG CHECK
	// With the bug, snapshotting=true because verify() sees:
	// - Old LTX has WALOffset+WALSize pointing to old (larger) WAL
	// - New WAL is truncated (smaller)
	// - Line 973: info.offset > fi.Size() → "wal truncated" → snapshotting=true
	info2, err := db.verify(ctx, &db.syncState)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("After checkpoint: verify() snapshotting=%v reason=%q", info2.snapshotting, info2.reason)

	// The key assertion: after OUR checkpoint (not external process),
	// we should NOT require a full snapshot.
	if info2.snapshotting {
		t.Errorf("verify() returned snapshotting=true after checkpoint, reason=%q. "+
			"This is the bug: checkpoint followed by sync should NOT require full snapshot.",
			info2.reason)
	}
}

func TestDB_PersistWALOnEveryConnection(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db")

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()
	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.Replica = NewReplicaWithClient(db, &testReplicaClient{dir: t.TempDir()})
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(ctx) }()
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	var conns []*sql.Conn
	defer func() {
		for _, conn := range conns {
			_ = conn.Close()
		}
	}()
	for i := range 3 {
		conn, err := db.db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, conn)

		var persist int
		if err := conn.Raw(func(driverConn any) error {
			fc, ok := driverConn.(sqlite.FileControl)
			if !ok {
				return fmt.Errorf("driver does not implement FileControl")
			}
			persist, err = fc.FileControlPersistWAL("main", -1)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if persist != 1 {
			t.Errorf("connection %d: PERSIST_WAL=%d, want 1", i, persist)
		}
	}
}

func TestDB_CloseKeepsWALAfterMonitorCheckpoint(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db")
	client := &testReplicaClient{dir: t.TempDir()}

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()
	for _, q := range []string{
		`PRAGMA journal_mode = wal;`,
		`CREATE TABLE t (id INTEGER PRIMARY KEY, data BLOB);`,
		`INSERT INTO t (data) VALUES (randomblob(4096));`,
	} {
		if _, err := sqldb.Exec(q); err != nil {
			t.Fatal(err)
		}
	}

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.CheckpointInterval = 0
	db.MinCheckpointPageN = 10
	db.TruncatePageN = 16
	db.ShutdownSyncTimeout = 0
	db.Replica = NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	if _, err := sqldb.Exec(`INSERT INTO t (data) VALUES (randomblob(4096));`); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(db.ctx, CheckpointModePassive); err != nil {
		t.Fatal(err)
	}

	for range 20 {
		if _, err := sqldb.Exec(`INSERT INTO t (data) VALUES (randomblob(4096));`); err != nil {
			t.Fatal(err)
		}
	}

	if err := sqldb.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(db.WALPath()); err != nil {
		t.Fatalf("WAL removed on close: %v", err)
	} else if fi.Size() < WALHeaderSize {
		t.Fatalf("WAL truncated on close: %d bytes", fi.Size())
	}

	db2 := NewDB(dbPath)
	db2.MonitorInterval = 0
	db2.CheckpointInterval = 0
	db2.Replica = NewReplicaWithClient(db2, client)
	db2.Replica.MonitorEnabled = false
	if err := db2.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db2.Close(ctx) }()

	sqldb2, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb2.Close()
	if _, err := sqldb2.Exec(`INSERT INTO t (data) VALUES (randomblob(4096));`); err != nil {
		t.Fatal(err)
	}

	info, err := db2.verify(ctx, &db2.syncState)
	if err != nil {
		t.Fatal(err)
	}
	if info.snapshotting {
		t.Fatalf("restart requires a full snapshot: reason=%q", info.reason)
	}
}

// TestDB_MultipleCheckpointsWithWrites tests that multiple checkpoint cycles
// don't trigger excessive snapshots. This simulates the scenario from issue #927
// where users reported 5GB snapshots every 3-4 minutes.
func TestDB_MultipleCheckpointsWithWrites(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.CheckpointInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INT, data TEXT)`); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	snapshotCount := 0

	// Simulate multiple checkpoint cycles with writes
	for cycle := range 5 {
		// Insert some data
		for i := range 10 {
			if _, err := sqldb.Exec(`INSERT INTO t VALUES (?, ?)`, cycle*100+i, "data"); err != nil {
				t.Fatal(err)
			}
		}

		// Sync
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}

		// Check if this was a snapshot
		info, err := db.verify(ctx, &db.syncState)
		if err != nil {
			t.Fatal(err)
		}
		if info.snapshotting {
			snapshotCount++
			t.Logf("Cycle %d: SNAPSHOT triggered, reason=%q", cycle, info.reason)
		} else {
			t.Logf("Cycle %d: incremental sync", cycle)
		}

		// Checkpoint
		if err := db.Checkpoint(ctx, CheckpointModePassive); err != nil {
			t.Fatal(err)
		}
	}

	// We expect only 1 snapshot (the initial one), not one per cycle
	// With the bug, we'd see a snapshot after every checkpoint
	if snapshotCount > 1 {
		t.Errorf("Too many snapshots triggered: %d (expected 1 for initial sync)", snapshotCount)
	}
}

// TestIsDiskFullError tests the disk full error detection helper.
func TestIsDiskFullError(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		expected bool
	}{
		{
			name:     "nil error",
			err:      nil,
			expected: false,
		},
		{
			name:     "no space left on device",
			err:      errors.New("write /tmp/file: no space left on device"),
			expected: true,
		},
		{
			name:     "No Space Left On Device (uppercase)",
			err:      errors.New("No Space Left On Device"),
			expected: true,
		},
		{
			name:     "disk quota exceeded",
			err:      errors.New("write: disk quota exceeded"),
			expected: true,
		},
		{
			name:     "ENOSPC",
			err:      errors.New("ENOSPC: cannot write file"),
			expected: true,
		},
		{
			name:     "EDQUOT",
			err:      errors.New("error EDQUOT while writing"),
			expected: true,
		},
		{
			name:     "regular error",
			err:      errors.New("connection refused"),
			expected: false,
		},
		{
			name:     "permission denied",
			err:      errors.New("permission denied"),
			expected: false,
		},
		{
			name:     "wrapped disk full error",
			err:      fmt.Errorf("sync failed: %w", errors.New("no space left on device")),
			expected: true,
		},
		{
			name:     "typed ErrDiskFull",
			err:      fmt.Errorf("stage ltx: %w", ErrDiskFull),
			expected: true,
		},
		{
			name:     "typed syscall.ENOSPC",
			err:      fmt.Errorf("write: %w", syscall.ENOSPC),
			expected: true,
		},
		{
			name:     "not enough space on the disk (windows)",
			err:      errors.New("write file: There is not enough space on the disk."),
			expected: true,
		},
		{
			name:     "database or disk is full (sqlite)",
			err:      errors.New("database or disk is full (13)"),
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := isDiskFullError(tt.err)
			if result != tt.expected {
				t.Errorf("isDiskFullError(%v) = %v, want %v", tt.err, result, tt.expected)
			}
		})
	}
}

// TestIsSQLiteBusyError tests the SQLite busy error detection helper.
func TestIsSQLiteBusyError(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		expected bool
	}{
		{
			name:     "nil error",
			err:      nil,
			expected: false,
		},
		{
			name:     "database is locked",
			err:      errors.New("database is locked"),
			expected: true,
		},
		{
			name:     "SQLITE_BUSY",
			err:      errors.New("SQLITE_BUSY: cannot commit"),
			expected: true,
		},
		{
			name:     "regular error",
			err:      errors.New("connection refused"),
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := isSQLiteBusyError(tt.err)
			if result != tt.expected {
				t.Errorf("isSQLiteBusyError(%v) = %v, want %v", tt.err, result, tt.expected)
			}
		})
	}
}

// TestDB_IdleCheckpointSnapshotLoop tests for the feedback loop described in issue #997.
// After bulk inserts trigger a checkpoint, litestream should NOT enter a self-perpetuating
// loop where checkpoint triggers cause repeated LTX file creation on an idle database.
//
// The bug occurred because:
// 1. PASSIVE checkpoint completes but doesn't truncate WAL file
// 2. WAL salt changes, new _litestream_seq write goes to offset 32 with new salt
// 3. Old WAL frames (with old salt) make file size exceed checkpoint threshold
// 4. checkpointIfNeeded() uses file size, triggering another checkpoint
// 5. Loop repeats, creating LTX files every sync cycle
//
// The fix uses logical WAL offset (from LTX) instead of file size for checkpoint decisions.
func TestDB_IdleCheckpointSnapshotLoop(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "test.db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.CheckpointInterval = 0
	db.MinCheckpointPageN = 10 // Low threshold to trigger checkpoint easily
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE test (id INTEGER PRIMARY KEY, data TEXT)`); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	// Initial sync
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Bulk inserts WITHOUT transaction (as in the bug report)
	// This creates many WAL frames that will trigger a checkpoint
	for i := range 100 {
		if _, err := sqldb.Exec(`INSERT INTO test VALUES (?, ?)`, i, "test data padding"); err != nil {
			t.Fatal(err)
		}
	}

	// Sync and trigger checkpoint via size threshold
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Force a checkpoint that will reset WAL salt
	if err := db.Checkpoint(ctx, CheckpointModePassive); err != nil {
		t.Fatal(err)
	}
	afterCheckpointPos, _ := db.Pos()

	// Now the database is IDLE - no more application writes
	// Simulate multiple sync cycles (as would happen with MonitorInterval)
	for range 5 {
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}

	finalPos, _ := db.Pos()

	// The key assertion: TXID should not be incrementing every cycle.
	// With the bug, TXID would increment 5 times (one per cycle).
	// The fix ensures checkpoint decisions use logical WAL size,
	// preventing spurious checkpoints when WAL file contains stale frames.
	txidGrowth := int(finalPos.TXID - afterCheckpointPos.TXID)
	if txidGrowth > 1 {
		t.Errorf("TXID grew by %d during idle cycles (expected <= 1). "+
			"This is issue #997: checkpoint triggers infinite LTX creation loop.", txidGrowth)
	}
}

// TestDB_Issue994_RunawayDiskUsage reproduces the scenario from issue #994 where
// the local -litestream directory grows unboundedly. The reporter saw ~10MB/s growth
// in LTX files. This test verifies that after bulk writes and idle sync cycles,
// local LTX file count and total size stabilize rather than growing linearly.
func TestDB_Issue994_RunawayDiskUsage(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "test.db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.CheckpointInterval = 0
	db.MinCheckpointPageN = 10
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE test (id INTEGER PRIMARY KEY, data TEXT)`); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Bulk inserts without a wrapping transaction (matches the #994 scenario).
	// This builds up WAL frames and will trigger checkpoint thresholds.
	for i := range 200 {
		if _, err := sqldb.Exec(`INSERT INTO test VALUES (?, ?)`, i, "padding data for disk usage test"); err != nil {
			t.Fatal(err)
		}
	}

	// Sync to create LTX files from the WAL data.
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Force a checkpoint (mirrors what happens in production after bulk writes).
	if err := db.Checkpoint(ctx, CheckpointModePassive); err != nil {
		t.Fatal(err)
	}

	// Measure the baseline LTX directory size after initial sync + checkpoint.
	baselineSize := dirSize(t, db.LTXDir())
	baselineFiles := dirFileCount(t, db.LTXDir())
	t.Logf("baseline: %d bytes, %d files", baselineSize, baselineFiles)

	// Run 20 idle sync cycles (no application writes).
	// With the #994 bug, each cycle would create a new LTX snapshot file,
	// causing linear disk growth.
	for range 20 {
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}

	finalSize := dirSize(t, db.LTXDir())
	finalFiles := dirFileCount(t, db.LTXDir())
	t.Logf("after 20 idle cycles: %d bytes, %d files", finalSize, finalFiles)

	// Allow for at most 1 additional LTX file (the _litestream_seq bookkeeping write).
	// With the bug, we'd see 20+ new files.
	newFiles := finalFiles - baselineFiles
	if newFiles > 2 {
		t.Errorf("LTX file count grew by %d during 20 idle sync cycles (expected <= 2). "+
			"This indicates issue #994: runaway LTX file creation.", newFiles)
	}

	// Size should not grow significantly. Allow 2x as generous margin.
	if baselineSize > 0 && finalSize > baselineSize*2 {
		t.Errorf("LTX directory grew from %d to %d bytes during idle cycles (>2x growth). "+
			"This indicates issue #994: runaway disk usage.", baselineSize, finalSize)
	}
}

func dirSize(t *testing.T, path string) int64 {
	t.Helper()
	var size int64
	err := filepath.Walk(path, func(_ string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			size += info.Size()
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return size
}

func dirFileCount(t *testing.T, path string) int {
	t.Helper()
	var count int
	err := filepath.Walk(path, func(_ string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			count++
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return count
}

// TestDB_WALPageCoverage_AllNewPagesPresent verifies that when SQLite grows a
// database (increases page count), ALL new pages appear as WAL frames. This
// test exercises SQLite's allocateBtreePage code path which calls
// sqlite3PagerWrite on every newly allocated page.
//
// If this test passes, it confirms that SQLite does not skip WAL writes when
// growing the database — Ben Bjohnson's skepticism about the zero-fill fix
// (PR #1087 comment) is well-founded at the SQLite level.
func TestDB_WALPageCoverage_AllNewPagesPresent(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal`); err != nil {
		t.Fatal(err)
	}

	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, data BLOB)`); err != nil {
		t.Fatal(err)
	}

	for i := range 100 {
		blob := make([]byte, 3000)
		if _, err := sqldb.Exec(`INSERT INTO t VALUES (?, ?)`, i, blob); err != nil {
			t.Fatal(err)
		}
	}

	walFile, err := os.Open(dbPath + "-wal")
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()

	rd, err := NewWALReader(walFile, slog.Default())
	if err != nil {
		t.Fatal(err)
	}

	pageMap, _, commit, err := rd.PageMap(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if commit == 0 {
		t.Fatal("expected non-zero commit from WAL")
	}

	lockPgno := ltx.LockPgno(4096)
	var missing []uint32
	for pgno := uint32(1); pgno <= commit; pgno++ {
		if pgno == lockPgno {
			continue
		}
		if _, ok := pageMap[pgno]; !ok {
			missing = append(missing, pgno)
		}
	}

	t.Logf("commit=%d, pages_in_wal=%d, missing=%d", commit, len(pageMap), len(missing))
	if len(missing) > 0 {
		first := missing[0]
		last := missing[len(missing)-1]
		t.Errorf("pages missing from WAL: %d total (first=%d, last=%d, commit=%d)",
			len(missing), first, last, commit)
	}
}

// TestDB_WriteLTXFromWAL_PageGrowthCoverage verifies that an incremental LTX
// file produced by writeLTXFromWAL contains all new pages when the database
// grows between syncs. This tests the full Litestream sync path.
func TestDB_WriteLTXFromWAL_PageGrowthCoverage(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.CheckpointInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false

	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal`); err != nil {
		t.Fatal(err)
	}

	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, data BLOB)`); err != nil {
		t.Fatal(err)
	}
	for i := range 5 {
		if _, err := sqldb.Exec(`INSERT INTO t VALUES (?, ?)`, i, make([]byte, 100)); err != nil {
			t.Fatal(err)
		}
	}

	ctx := context.Background()

	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	pos1, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}

	f1, err := os.Open(db.LTXPath(0, pos1.TXID, pos1.TXID))
	if err != nil {
		t.Fatal(err)
	}
	dec1 := ltx.NewDecoder(f1)
	if err := dec1.DecodeHeader(); err != nil {
		f1.Close()
		t.Fatal(err)
	}
	prevCommit := dec1.Header().Commit
	f1.Close()
	t.Logf("after sync 1: txid=%d, commit=%d", pos1.TXID, prevCommit)

	for i := 5; i < 150; i++ {
		blob := make([]byte, 3000)
		if _, err := sqldb.Exec(`INSERT INTO t VALUES (?, ?)`, i, blob); err != nil {
			t.Fatal(err)
		}
	}

	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	pos2, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}

	f2, err := os.Open(db.LTXPath(0, pos2.TXID, pos2.TXID))
	if err != nil {
		t.Fatal(err)
	}
	defer f2.Close()

	dec2 := ltx.NewDecoder(f2)
	if err := dec2.DecodeHeader(); err != nil {
		t.Fatal(err)
	}
	newCommit := dec2.Header().Commit

	ltx2Pages := make(map[uint32]bool)
	pageBuf := make([]byte, dec2.Header().PageSize)
	for {
		var phdr ltx.PageHeader
		if err := dec2.DecodePage(&phdr, pageBuf); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		ltx2Pages[phdr.Pgno] = true
	}

	lockPgno := ltx.LockPgno(dec2.Header().PageSize)
	var missing []uint32
	for pgno := prevCommit + 1; pgno <= newCommit; pgno++ {
		if pgno == lockPgno {
			continue
		}
		if !ltx2Pages[pgno] {
			missing = append(missing, pgno)
		}
	}

	t.Logf("after sync 2: txid=%d, prevCommit=%d, newCommit=%d, pages_in_ltx=%d, missing=%d",
		pos2.TXID, prevCommit, newCommit, len(ltx2Pages), len(missing))
	if len(missing) > 0 {
		first := missing[0]
		last := missing[len(missing)-1]
		t.Errorf("pages missing from incremental LTX: %d total (first=%d, last=%d, prevCommit=%d, newCommit=%d)",
			len(missing), first, last, prevCommit, newCommit)
	}
}

func TestDB_WriteLTXFromWAL_FillsMissingGrowthPagesFromDB(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")
	walPath := filepath.Join(dir, "db-wal")

	const pageSize = 1024

	dbFile, err := os.OpenFile(dbPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer dbFile.Close()

	for pgno := 1; pgno <= 5; pgno++ {
		page := bytes.Repeat([]byte{byte(pgno)}, pageSize)
		if _, err := dbFile.WriteAt(page, int64(pgno-1)*pageSize); err != nil {
			t.Fatal(err)
		}
	}

	walFile, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer walFile.Close()

	frameSize := int64(WALFrameHeaderSize + pageSize)
	pageMap := map[uint32]int64{
		3: 0,
		5: frameSize,
	}
	for _, pgno := range []uint32{3, 5} {
		offset := pageMap[pgno] + WALFrameHeaderSize
		page := bytes.Repeat([]byte{byte(pgno + 10)}, pageSize)
		if _, err := walFile.WriteAt(page, offset); err != nil {
			t.Fatal(err)
		}
	}

	db := NewDB(dbPath)
	db.pageSize = pageSize
	db.f = dbFile
	db.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))

	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.EncodeHeader(ltx.Header{
		Version:   ltx.Version,
		Flags:     ltx.HeaderFlagNoChecksum,
		PageSize:  pageSize,
		Commit:    5,
		MinTXID:   2,
		MaxTXID:   2,
		Timestamp: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.writeLTXFromWAL(t.Context(), enc, walFile, 2, 5, pageMap); err != nil {
		t.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}

	dec := ltx.NewDecoder(bytes.NewReader(buf.Bytes()))
	if err := dec.DecodeHeader(); err != nil {
		t.Fatal(err)
	}

	var pgnos []uint32
	got := make(map[uint32][]byte)
	pageBuf := make([]byte, pageSize)
	for {
		var phdr ltx.PageHeader
		if err := dec.DecodePage(&phdr, pageBuf); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		pgnos = append(pgnos, phdr.Pgno)
		got[phdr.Pgno] = append([]byte(nil), pageBuf...)
	}

	wantPgnos := []uint32{3, 4, 5}
	if len(pgnos) != len(wantPgnos) {
		t.Fatalf("page numbers mismatch: got=%v want=%v", pgnos, wantPgnos)
	}
	for i := range wantPgnos {
		if pgnos[i] != wantPgnos[i] {
			t.Fatalf("page numbers mismatch: got=%v want=%v", pgnos, wantPgnos)
		}
	}
	if !bytes.Equal(got[3], bytes.Repeat([]byte{13}, pageSize)) {
		t.Fatal("expected page 3 to come from WAL")
	}
	if !bytes.Equal(got[4], bytes.Repeat([]byte{4}, pageSize)) {
		t.Fatal("expected page 4 to come from database")
	}
	if !bytes.Equal(got[5], bytes.Repeat([]byte{15}, pageSize)) {
		t.Fatal("expected page 5 to come from WAL")
	}

	snapshot := new(bytes.Buffer)
	snapshotEnc, err := ltx.NewEncoder(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if err := snapshotEnc.EncodeHeader(ltx.Header{
		Version:   ltx.Version,
		Flags:     ltx.HeaderFlagNoChecksum,
		PageSize:  pageSize,
		Commit:    2,
		MinTXID:   1,
		MaxTXID:   1,
		Timestamp: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	for _, pgno := range []uint32{1, 2} {
		page := bytes.Repeat([]byte{byte(pgno)}, pageSize)
		if err := snapshotEnc.EncodePage(ltx.PageHeader{Pgno: uint32(pgno)}, page); err != nil {
			t.Fatal(err)
		}
	}
	if err := snapshotEnc.Close(); err != nil {
		t.Fatal(err)
	}

	compacted := new(bytes.Buffer)
	c, err := ltx.NewCompactor(compacted, []io.Reader{
		bytes.NewReader(snapshot.Bytes()),
		bytes.NewReader(buf.Bytes()),
	})
	if err != nil {
		t.Fatal(err)
	}
	c.HeaderFlags = ltx.HeaderFlagNoChecksum
	if err := c.Compact(context.Background()); err != nil {
		t.Fatalf("compaction failed: %v", err)
	}
}

// TestDB_Sync_CompactionValidAfterGrowthAndCheckpoint verifies that compaction
// produces valid snapshots after a cycle of: grow DB, sync, checkpoint, grow
// more, sync. If the zero-fill bug existed, compaction would fail with
// "nonsequential page numbers in snapshot transaction".
func TestDB_Sync_CompactionValidAfterGrowthAndCheckpoint(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.CheckpointInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false

	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal`); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, data BLOB)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	for i := range 50 {
		blob := make([]byte, 3000)
		if _, err := sqldb.Exec(`INSERT INTO t VALUES (?, ?)`, i, blob); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	if err := db.Checkpoint(ctx, CheckpointModeTruncate); err != nil {
		t.Fatal(err)
	}

	for i := 50; i < 100; i++ {
		blob := make([]byte, 3000)
		if _, err := sqldb.Exec(`INSERT INTO t VALUES (?, ?)`, i, blob); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	pos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("final txid=%d", pos.TXID)

	// Build the restore chain by walking backward from the current position,
	// resolving each anchor the same way production code does (openLevel0Anchor),
	// to construct the history of increments ([txid, txid]) and snapshots
	// ([1,txid]).
	type ltxFile struct {
		min, max ltx.TXID
		path     string
	}
	var files []ltxFile
	for max := pos.TXID; max > 0; {
		f, min, err := db.openLevel0Anchor(max)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, ltxFile{min: min, max: max, path: f.Name()})
		f.Close()
		if min <= 1 {
			break
		}
		max = min - 1
	}

	var readers []io.ReadCloser
	// files were appended newest-first; reverse to oldest-first for the compactor.
	for _, lf := range slices.Backward(files) {
		f, err := os.Open(lf.path)
		if err != nil {
			t.Fatal(err)
		}
		readers = append(readers, f)
	}
	defer func() {
		for _, r := range readers {
			r.Close()
		}
	}()

	if len(readers) < 2 {
		t.Fatalf("expected at least 2 LTX files, got %d", len(readers))
	}

	ioReaders := make([]io.Reader, len(readers))
	for i, r := range readers {
		ioReaders[i] = r
	}

	var buf bytes.Buffer
	c, err := ltx.NewCompactor(&buf, ioReaders)
	if err != nil {
		t.Fatalf("new compactor: %v", err)
	}
	c.HeaderFlags = ltx.HeaderFlagNoChecksum
	if err := c.Compact(ctx); err != nil {
		t.Fatalf("compaction failed (this would indicate the zero-fill bug): %v", err)
	}

	t.Logf("compaction succeeded: %d bytes, %d input files", buf.Len(), len(readers))
}

// TestDB_CheckpointCreatesSnapshotL0 verifies that TRUNCATE checkpoints
// create a full snapshot L0 to guarantee complete page coverage.
//
// After a TRUNCATE checkpoint restarts the WAL, there's a TOCTOU gap where
// application commits can arrive between releasing the write lock and the
// checkpoint executing. Those frames get checkpointed from WAL to DB but
// are never captured in an L0 file. The post-checkpoint snapshot ensures
// all pages are captured. See issues #927, #1198.
func TestDB_CheckpointCreatesSnapshotL0(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.CheckpointInterval = 0
	db.MinCheckpointPageN = 1000000
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, data BLOB)`); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	// Initial sync
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Write data to grow WAL
	for i := range 50 {
		blob := make([]byte, 2000)
		if _, err := sqldb.Exec(`INSERT INTO t VALUES (?, ?)`, i, blob); err != nil {
			t.Fatal(err)
		}
	}

	// Sync all frames
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Record L0 file count before checkpoint
	l0Dir := db.LTXLevelDir(0)
	l0BeforeEntries, _ := os.ReadDir(l0Dir)
	l0BeforeNames := make(map[string]bool)
	for _, e := range l0BeforeEntries {
		l0BeforeNames[e.Name()] = true
	}

	// TRUNCATE checkpoint should create a full snapshot L0 to ensure
	// complete page coverage across the checkpoint boundary.
	if err := db.checkpoint(ctx, CheckpointModeTruncate, &db.syncState); err != nil {
		t.Fatal(err)
	}

	// Verify a snapshot L0 was created during checkpoint. A TRUNCATE
	// checkpoint reports zero frame counts, so it cannot prove that no
	// commits landed between the pre-checkpoint sync and the checkpoint;
	// it must take the boundary snapshot unconditionally. An incremental
	// (non-snapshot) L0 here would silently drop those commits.
	l0AfterEntries, _ := os.ReadDir(l0Dir)
	newL0Count, newSnapshotCount := 0, 0
	for _, entry := range l0AfterEntries {
		if l0BeforeNames[entry.Name()] {
			continue
		}
		newL0Count++

		f, err := os.Open(filepath.Join(l0Dir, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		dec := ltx.NewDecoder(f)
		if err := dec.DecodeHeader(); err != nil {
			f.Close()
			t.Fatalf("decode header %s: %v", entry.Name(), err)
		}
		hdr := dec.Header()
		pageCount := 0
		pageData := make([]byte, hdr.PageSize)
		for {
			var phdr ltx.PageHeader
			if err := dec.DecodePage(&phdr, pageData); err == io.EOF {
				break
			} else if err != nil {
				f.Close()
				t.Fatalf("decode page %s: %v", entry.Name(), err)
			}
			pageCount++
		}
		f.Close()

		// A boundary snapshot contains every page up to the commit.
		if uint32(pageCount) == hdr.Commit {
			newSnapshotCount++
		}
	}
	if newL0Count == 0 {
		t.Fatal("expected checkpoint to create at least one new L0 file")
	}
	if newSnapshotCount == 0 {
		t.Fatal("expected TRUNCATE checkpoint to create a boundary snapshot L0")
	}
}

// TestDB_CheckpointPageGapWithConcurrentWrites verifies that pages written
// concurrently with checkpoint execution are not lost.
//
// Root cause: checkpoint() does a pre-checkpoint sync to capture WAL state,
// then executes PRAGMA wal_checkpoint(TRUNCATE). Under concurrent writes,
// new commits can arrive between the pre-sync and the checkpoint. These commits
// are checkpointed (moved from WAL to DB file) and then the WAL is truncated.
// The post-checkpoint sync reads only the NEW WAL — the missed pages are in
// the DB file but not in any L0 file. When compaction merges L0 files into
// a snapshot (MinTXID=1), the missing pages cause "nonsequential page numbers".
//
// This test exercises the race by:
// 1. Doing an initial sync (snapshot L0)
// 2. Writing data to grow the database
// 3. Syncing to capture the growth
// 4. Running checkpoint CONCURRENTLY with more writes
// 5. Verifying all pages are covered across L0 files
func TestDB_CheckpointPageGapWithConcurrentWrites(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.CheckpointInterval = 0
	db.BusyTimeout = 5 * time.Second
	db.MinCheckpointPageN = 1000000
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()
	sqldb.SetMaxOpenConns(1)

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, data BLOB)`); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	// Step 1: Initial sync — creates snapshot L0 with all current pages
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Step 2: Write data to grow the database significantly
	for i := range 100 {
		blob := make([]byte, 4000)
		if _, err := sqldb.Exec(`INSERT INTO t VALUES (?, ?)`, i, blob); err != nil {
			t.Fatal(err)
		}
	}

	// Step 3: Sync to capture the growth — creates incremental L0
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	pos1, _ := db.Pos()
	t.Logf("after growth sync: txid=%d", pos1.TXID)

	// Step 4: Run checkpoint CONCURRENTLY with more writes.
	// The writer goroutine continuously inserts rows while checkpoint runs.
	// This exercises the TOCTOU window where frames arrive after the
	// pre-checkpoint sync but before WAL truncation.
	writerCtx, cancelWriter := context.WithCancel(ctx)
	writerDone := make(chan error, 1)
	writerStarted := make(chan struct{})
	var writtenRows atomic.Int64

	go func() {
		var i int64 = 100
		started := false
		for {
			select {
			case <-writerCtx.Done():
				writerDone <- nil
				return
			default:
				blob := make([]byte, 4000)
				_, err := sqldb.Exec(`INSERT INTO t VALUES (?, ?)`, i, blob)
				if err != nil {
					// SQLITE_BUSY is expected during concurrent checkpoint - retry
					if strings.Contains(err.Error(), "database is locked") ||
						strings.Contains(err.Error(), "SQLITE_BUSY") {
						time.Sleep(time.Millisecond)
						continue
					}
					writerDone <- err
					return
				}
				writtenRows.Add(1)
				if !started {
					close(writerStarted)
					started = true
				}
				i++
				time.Sleep(time.Millisecond)
			}
		}
	}()

	// Wait for the writer to confirm at least one successful write before
	// starting the checkpoint. This avoids a timing-dependent 10ms sleep.
	select {
	case <-writerStarted:
	case err := <-writerDone:
		t.Fatalf("writer exited before starting: %v", err)
	}
	checkpointDeadline := time.Now().Add(5 * time.Second)
	for {
		err := db.Checkpoint(ctx, CheckpointModeTruncate)
		if err == nil {
			break
		}
		if !isSQLiteBusyError(err) || time.Now().After(checkpointDeadline) {
			cancelWriter()
			<-writerDone
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	cancelWriter()
	if err := <-writerDone; err != nil {
		t.Fatal(err)
	}

	rows := writtenRows.Load()
	t.Logf("concurrent writer inserted %d rows during/around checkpoint", rows)
	if rows == 0 {
		t.Fatal("concurrent writer inserted 0 rows — race was not exercised")
	}

	// Log diagnostic info about what we expect
	pos2, _ := db.Pos()
	t.Logf("after checkpoint: txid=%d", pos2.TXID)

	// Check the DB file size — the checkpoint should have extended it
	dbInfo, _ := os.Stat(dbPath)
	dbPages := dbInfo.Size() / 4096
	t.Logf("DB file: %d bytes (%d pages)", dbInfo.Size(), dbPages)

	// Log each L0 file's header and page count
	for txid := ltx.TXID(1); txid <= pos2.TXID; txid++ {
		path := db.LTXPath(0, txid, txid)
		f, err := os.Open(path)
		if err != nil {
			continue
		}
		dec := ltx.NewDecoder(f)
		if err := dec.DecodeHeader(); err != nil {
			f.Close()
			continue
		}
		hdrInfo := dec.Header()
		// Count pages in this L0 file
		var pageCount int
		var firstPgno, lastPgno uint32
		data := make([]byte, hdrInfo.PageSize)
		for {
			var phdr ltx.PageHeader
			if err := dec.DecodePage(&phdr, data); err == io.EOF {
				break
			} else if err != nil {
				t.Logf("  decode error: %v", err)
				break
			}
			pageCount++
			if firstPgno == 0 {
				firstPgno = phdr.Pgno
			}
			lastPgno = phdr.Pgno
		}
		fi, _ := os.Stat(path)
		t.Logf("L0 %s: commit=%d, pages=%d [%d..%d], size=%d, isSnapshot=%v",
			filepath.Base(path), hdrInfo.Commit, pageCount, firstPgno, lastPgno,
			fi.Size(), hdrInfo.IsSnapshot())
		f.Close()
	}

	// Step 6: Verify all pages are covered across L0 files.
	// The last L0's commit tells us the database has N pages. ALL pages
	// 1..N (except the lock page) must exist in at least one L0 file.
	// If the checkpoint race caused page loss, pages between the pre-checkpoint
	// sync's coverage and the final commit will be missing.
	allPages := make(map[uint32]bool)
	var maxCommit uint32
	for txid := ltx.TXID(1); txid <= pos2.TXID; txid++ {
		path := db.LTXPath(0, txid, txid)
		f, err := os.Open(path)
		if err != nil {
			continue
		}
		dec := ltx.NewDecoder(f)
		if err := dec.DecodeHeader(); err != nil {
			f.Close()
			continue
		}
		hdr := dec.Header()
		if hdr.Commit > maxCommit {
			maxCommit = hdr.Commit
		}
		data := make([]byte, hdr.PageSize)
		for {
			var phdr ltx.PageHeader
			if err := dec.DecodePage(&phdr, data); err == io.EOF {
				break
			} else if err != nil {
				break
			}
			allPages[phdr.Pgno] = true
		}
		f.Close()
	}

	lockPgno := ltx.LockPgno(4096)
	var missing []uint32
	for pgno := uint32(1); pgno <= maxCommit; pgno++ {
		if pgno == lockPgno {
			continue
		}
		if !allPages[pgno] {
			missing = append(missing, pgno)
		}
	}

	if len(missing) > 0 {
		// Show first few missing pages
		show := missing
		if len(show) > 10 {
			show = show[:10]
		}
		t.Fatalf("FAIL: %d pages missing from L0 files (commit=%d, have %d pages). "+
			"Pages lost between pre-checkpoint sync and checkpoint execution. "+
			"First missing: %v",
			len(missing), maxCommit, len(allPages), show)
	}

	t.Logf("all %d pages present across L0 files (commit=%d)", len(allPages), maxCommit)

	replicaDir := t.TempDir()
	replicaL0Dir := filepath.Join(replicaDir, "l0")
	if err := os.Mkdir(replicaL0Dir, 0o755); err != nil {
		t.Fatal(err)
	}
	l0Entries, err := os.ReadDir(db.LTXLevelDir(0))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range l0Entries {
		srcPath := filepath.Join(db.LTXLevelDir(0), entry.Name())
		dstPath := filepath.Join(replicaL0Dir, entry.Name())

		src, err := os.Open(srcPath)
		if err != nil {
			t.Fatal(err)
		}
		dst, err := os.Create(dstPath)
		if err != nil {
			_ = src.Close()
			t.Fatal(err)
		}
		if _, err := io.Copy(dst, src); err != nil {
			_ = src.Close()
			_ = dst.Close()
			t.Fatal(err)
		}
		if err := src.Close(); err != nil {
			_ = dst.Close()
			t.Fatal(err)
		}
		if err := dst.Close(); err != nil {
			t.Fatal(err)
		}
	}

	restorePath := filepath.Join(dir, "restored.db")
	restoreDB := NewDB(restorePath)
	restoreReplica := NewReplica(restoreDB)
	restoreReplica.Client = &testReplicaClient{dir: replicaDir}

	restoreOpt := NewRestoreOptions()
	restoreOpt.OutputPath = restorePath
	restoreOpt.IntegrityCheck = IntegrityCheckFull

	if err := restoreReplica.Restore(ctx, restoreOpt); err != nil {
		t.Fatalf("restore from local ltx chain: %v", err)
	}
}

// TestDB_Sync_InitErrorMetrics verifies that sync error counter is incremented
// when db.init() fails. Regression test for issue #1128.
func TestDB_Sync_InitErrorMetrics(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	// Create a directory at the DB path so init() will fail when trying to
	// open it as a SQLite database.

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = db.Close(context.Background())
	}()

	if err := os.Mkdir(dbPath, 0o755); err != nil {
		t.Fatal(err)
	}

	baselineErrors := testutil.ToFloat64(syncErrorNCounterVec.WithLabelValues(db.Path()))

	err := db.Sync(context.Background())
	if err == nil {
		t.Fatal("expected Sync to return error when init fails, got nil")
	}

	syncErrorValue := testutil.ToFloat64(syncErrorNCounterVec.WithLabelValues(db.Path()))
	if syncErrorValue <= baselineErrors {
		t.Fatalf("litestream_sync_error_count=%v, want > %v (init error should be counted)", syncErrorValue, baselineErrors)
	}
}

func TestDB_Pos_OpenErrorReturnsLTXError(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("test requires non-root (chmod 000 has no effect as root)")
	}

	db := NewDB(filepath.Join(t.TempDir(), "test.db"))

	ltxDir := db.LTXLevelDir(0)
	if err := os.MkdirAll(ltxDir, 0o755); err != nil {
		t.Fatal(err)
	}

	ltxPath := db.LTXPath(0, 1, 1)
	if err := os.WriteFile(ltxPath, []byte("dummy"), 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(ltxPath, 0o644) })

	_, err := db.Pos()
	if err == nil {
		t.Fatal("expected error")
	}

	var ltxErr *LTXError
	if !errors.As(err, &ltxErr) {
		t.Fatalf("expected *LTXError, got %T: %v", err, err)
	}
	if ltxErr.Op != "open" {
		t.Fatalf("expected op=open, got %q", ltxErr.Op)
	}
	if ltxErr.IsAutoRecoverable() {
		t.Fatal("permission-denied error should not be auto-recoverable")
	}
}

func TestDB_Pos_VerifyErrorReturnsLTXError(t *testing.T) {
	db := NewDB(filepath.Join(t.TempDir(), "test.db"))

	ltxDir := db.LTXLevelDir(0)
	if err := os.MkdirAll(ltxDir, 0o755); err != nil {
		t.Fatal(err)
	}

	ltxPath := db.LTXPath(0, 1, 1)
	if err := os.WriteFile(ltxPath, []byte("not a valid ltx file"), 0o644); err != nil {
		t.Fatal(err)
	}

	_, err := db.Pos()
	if err == nil {
		t.Fatal("expected error")
	}

	var ltxErr *LTXError
	if !errors.As(err, &ltxErr) {
		t.Fatalf("expected *LTXError, got %T: %v", err, err)
	}
	if ltxErr.Op != "verify" {
		t.Fatalf("expected op=verify, got %q", ltxErr.Op)
	}
	if !errors.Is(err, ErrLTXCorrupted) {
		t.Fatal("verify error should wrap ErrLTXCorrupted")
	}
	if !ltxErr.IsAutoRecoverable() {
		t.Fatal("corruption error should be auto-recoverable")
	}
}

func TestApplySyncResult(t *testing.T) {
	db := NewDB(filepath.Join(t.TempDir(), "test.db"))

	t.Run("WALState", func(t *testing.T) {
		db.mu.Lock()
		defer db.mu.Unlock()

		db.applySyncResult(&db.syncState, syncResult{newWALSize: 12345, syncedToWALEnd: true})
		if got := db.syncState.lastSyncedWALOffset; got != 12345 {
			t.Fatalf("lastSyncedWALOffset=%d, want 12345", got)
		}
		if !db.syncState.syncedToWALEnd {
			t.Fatal("syncedToWALEnd=false, want true")
		}
	})

	t.Run("Pos", func(t *testing.T) {
		db.mu.Lock()
		defer db.mu.Unlock()

		pos := ltx.Pos{TXID: 42}
		db.applySyncResult(&db.syncState, syncResult{pos: &pos})

		db.pos.Lock()
		got := db.pos.value
		db.pos.Unlock()
		if got == nil || got.TXID != 42 {
			t.Fatalf("pos=%v, want TXID=42", got)
		}
	})

	t.Run("NilPosPreservesExisting", func(t *testing.T) {
		db.mu.Lock()
		defer db.mu.Unlock()

		existing := ltx.Pos{TXID: 99}
		db.pos.Lock()
		db.pos.value = &existing
		db.pos.Unlock()

		db.applySyncResult(&db.syncState, syncResult{})

		db.pos.Lock()
		got := db.pos.value
		db.pos.Unlock()
		if got == nil || got.TXID != 99 {
			t.Fatalf("pos=%v, want TXID=99", got)
		}
	})

	t.Run("L0FileInfo", func(t *testing.T) {
		db.mu.Lock()
		defer db.mu.Unlock()

		info := &ltx.FileInfo{Level: 0, MinTXID: 1, MaxTXID: 1}
		db.applySyncResult(&db.syncState, syncResult{l0FileInfo: info})

		db.maxLTXFileInfos.Lock()
		got := db.maxLTXFileInfos.m[0]
		db.maxLTXFileInfos.Unlock()
		// recordMaxLTXFile copies the info defensively, so compare by value
		// rather than pointer identity.
		if got == nil || *got != *info {
			t.Fatalf("l0FileInfo=%v, want %v", got, info)
		}
	})
}

func TestVerifyAndSync_DelaysStateMutationUntilApply(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.CheckpointInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false

	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = db.Close(context.Background())
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, data TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`INSERT INTO t VALUES (1, 'before')`); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// The first sync above is the base (a snapshotting write): it doesn't
	// populate maxLTXFileInfos[0], since snapshotting writes are recorded at
	// the snapshot level, not L0. A genuine increment is needed so the L0
	// cache this test inspects below is populated.
	if _, err := sqldb.Exec(`INSERT INTO t VALUES (2, 'after')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	if _, err := sqldb.Exec(`INSERT INTO t VALUES (3, 'after2')`); err != nil {
		t.Fatal(err)
	}

	db.mu.Lock()
	defer db.mu.Unlock()

	oldWALOffset := db.syncState.lastSyncedWALOffset
	oldSyncedToWALEnd := db.syncState.syncedToWALEnd

	db.pos.Lock()
	if db.pos.value == nil {
		db.pos.Unlock()
		t.Fatal("cached pos is nil after initial sync")
	}
	oldPos := *db.pos.value
	db.pos.Unlock()

	db.maxLTXFileInfos.Lock()
	oldL0 := db.maxLTXFileInfos.m[0]
	db.maxLTXFileInfos.Unlock()
	if oldL0 == nil {
		t.Fatal("cached l0 file info is nil after initial sync")
	}

	result, err := db.verifyAndSync(ctx, false, &db.syncState)
	if err != nil {
		t.Fatal(err)
	}
	if !result.synced {
		t.Fatal("verifyAndSync did not report a sync after new writes")
	}
	if result.newWALSize == oldWALOffset {
		t.Fatalf("newWALSize=%d, want change from %d", result.newWALSize, oldWALOffset)
	}
	if result.pos == nil || result.pos.TXID <= oldPos.TXID {
		t.Fatalf("result.pos=%v, want TXID > %d", result.pos, oldPos.TXID)
	}
	if result.l0FileInfo == nil || result.l0FileInfo.MaxTXID <= oldL0.MaxTXID {
		t.Fatalf("result.l0FileInfo=%v, want MaxTXID > %d", result.l0FileInfo, oldL0.MaxTXID)
	}

	if db.syncState.lastSyncedWALOffset != oldWALOffset {
		t.Fatalf("lastSyncedWALOffset mutated early: got %d, want %d", db.syncState.lastSyncedWALOffset, oldWALOffset)
	}
	if db.syncState.syncedToWALEnd != oldSyncedToWALEnd {
		t.Fatalf("syncedToWALEnd mutated early: got %t, want %t", db.syncState.syncedToWALEnd, oldSyncedToWALEnd)
	}

	db.pos.Lock()
	gotPosBeforeApply := db.pos.value
	db.pos.Unlock()
	if gotPosBeforeApply == nil || gotPosBeforeApply.TXID != oldPos.TXID {
		t.Fatalf("cached pos mutated early: got %v, want TXID=%d", gotPosBeforeApply, oldPos.TXID)
	}

	db.maxLTXFileInfos.Lock()
	gotL0BeforeApply := db.maxLTXFileInfos.m[0]
	db.maxLTXFileInfos.Unlock()
	if gotL0BeforeApply == nil || gotL0BeforeApply.MaxTXID != oldL0.MaxTXID {
		t.Fatalf("cached l0 file info mutated early: got %v, want MaxTXID=%d", gotL0BeforeApply, oldL0.MaxTXID)
	}

	db.applySyncResult(&db.syncState, result)

	if db.syncState.lastSyncedWALOffset != result.newWALSize {
		t.Fatalf("lastSyncedWALOffset=%d, want %d", db.syncState.lastSyncedWALOffset, result.newWALSize)
	}
	if db.syncState.syncedToWALEnd != result.syncedToWALEnd {
		t.Fatalf("syncedToWALEnd=%t, want %t", db.syncState.syncedToWALEnd, result.syncedToWALEnd)
	}

	db.pos.Lock()
	gotPosAfterApply := db.pos.value
	db.pos.Unlock()
	if gotPosAfterApply == nil || gotPosAfterApply.TXID != result.pos.TXID {
		t.Fatalf("cached pos=%v, want TXID=%d", gotPosAfterApply, result.pos.TXID)
	}

	db.maxLTXFileInfos.Lock()
	gotL0AfterApply := db.maxLTXFileInfos.m[0]
	db.maxLTXFileInfos.Unlock()
	if gotL0AfterApply == nil || gotL0AfterApply.MaxTXID != result.l0FileInfo.MaxTXID {
		t.Fatalf("cached l0 file info=%v, want MaxTXID=%d", gotL0AfterApply, result.l0FileInfo.MaxTXID)
	}
}

func TestVerifyAndSync_TruncationWithoutNewWritesTakesSnapshot(t *testing.T) {
	db, sqldb := newWALResetTestDB(t)
	ctx := t.Context()
	insertWALResetRows(t, sqldb, 80)
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.releaseReadLock(); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`PRAGMA wal_checkpoint(TRUNCATE)`); err != nil {
		t.Fatal(err)
	}
	if err := db.acquireReadLock(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	pages, commit := walResetLTXPageCount(t, db)
	if pages != int(commit) {
		t.Fatalf("encoded pages=%d, want %d", pages, commit)
	}
	assertWALResetRestore(t, db, 80)
}

func TestApplySyncExecutor_PreservesInvalidatedPosCache(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.CheckpointInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false

	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = db.Close(context.Background())
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, data TEXT)`); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Snapshot an executor that performs no sync work, then invalidate the
	// position cache as ResetLocalState would while the executor is in flight.
	exec, err := db.newSyncExecutor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	db.invalidatePosCache()

	db.applySyncExecutor(exec, true)

	db.pos.Lock()
	value := db.pos.value
	db.pos.Unlock()
	if value != nil {
		t.Fatalf("pos cache republished by no-op executor: got %v, want invalidated", *value)
	}
}

func TestReplicaMonitor_IdleRecordsSyncHealth(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.CheckpointInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.SyncInterval = 10 * time.Millisecond

	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = db.Close(context.Background())
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, data TEXT)`); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for db.LastSuccessfulSyncAt().IsZero() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for initial replica sync")
		}
		time.Sleep(time.Millisecond)
	}

	// With no further writes, the monitor must keep recording sync health
	// on its interval so heartbeat monitoring does not go stale.
	first := db.LastSuccessfulSyncAt()
	for !db.LastSuccessfulSyncAt().After(first) {
		if time.Now().After(deadline) {
			t.Fatal("idle database stopped recording successful syncs")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestReplicaMonitor_RecoversFromPositionError(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.CheckpointInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.SyncInterval = 10 * time.Millisecond
	db.Replica.AutoRecoverEnabled = true

	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = db.Close(context.Background())
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, data TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`INSERT INTO t VALUES (1, 'before')`); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for db.LastSuccessfulSyncAt().IsZero() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for initial replica sync")
		}
		time.Sleep(time.Millisecond)
	}

	// Corrupt the newest L0 file and invalidate the cache so db.Pos() fails.
	pos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(db.LTXPath(0, pos.TXID, pos.TXID), []byte("corrupt"), 0o644); err != nil {
		t.Fatal(err)
	}
	db.invalidatePosCache()
	if _, err := db.Pos(); err == nil {
		t.Fatal("expected position error after corrupting newest LTX file")
	}
	first := db.LastSuccessfulSyncAt()

	// The monitor must survive the position error and auto-recover by
	// resetting local state, after which syncs succeed again.
	for {
		if err := db.Sync(ctx); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("db.Sync never recovered; replica monitor likely exited on position error")
		}
		time.Sleep(5 * time.Millisecond)
	}

	for !db.LastSuccessfulSyncAt().After(first) {
		if time.Now().After(deadline) {
			t.Fatal("replication did not resume after auto-recovery")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestDB_CloseWithCanceledContextStillCleansUp(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.CheckpointInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false

	if err := db.Open(); err != nil {
		t.Fatal(err)
	}

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// A canceled context may fail the final sync, but cleanup (read lock
	// release, handle closes, state reset) must always run.
	_ = db.Close(ctx)

	db.mu.Lock()
	opened, sqlDB, f, rtx := db.opened, db.db, db.f, db.rtx
	db.mu.Unlock()

	if opened {
		t.Fatal("db still marked open after Close with canceled context")
	}
	if sqlDB != nil {
		t.Fatal("sql handle not released after Close with canceled context")
	}
	if f != nil {
		t.Fatal("file handle not released after Close with canceled context")
	}
	if rtx != nil {
		t.Fatal("read lock not released after Close with canceled context")
	}
}

// syncRestoreIntegrityConfig parameterizes runSyncRestoreIntegrity with the
// pieces that differ between the sync/restore integrity test variants.
type syncRestoreIntegrityConfig struct {
	configure  func(db *DB)
	schema     string
	iterations int
	insertRows func(t *testing.T, ctx context.Context, sqldb *sql.DB, iteration int)
	afterSync  func(t *testing.T, ctx context.Context, sqldb *sql.DB, iteration int)
	countQuery string
	wantRows   int
}

// runSyncRestoreIntegrity opens a replicated database, runs insert/sync
// iterations, closes everything, restores from the replica, and verifies
// integrity and row count of the restored database.
func runSyncRestoreIntegrity(t *testing.T, cfg syncRestoreIntegrityConfig) {
	t.Helper()

	if testing.Short() {
		t.Skip("skipping in short mode")
	}

	dbPath := filepath.Join(t.TempDir(), "test.db")
	replicaDir := t.TempDir()

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: replicaDir}
	db.Replica.MonitorEnabled = false
	db.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg.configure(db)
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sqldb.Close() }()
	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`PRAGMA busy_timeout = 5000`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(cfg.schema); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	for i := 0; i < cfg.iterations; i++ {
		cfg.insertRows(t, ctx, sqldb, i)

		if err := db.Sync(ctx); err != nil {
			t.Fatalf("sync iteration %d: %v", i, err)
		}

		if cfg.afterSync != nil {
			cfg.afterSync(t, ctx, sqldb, i)
		}
	}

	if err := db.Sync(ctx); err != nil {
		t.Fatalf("final sync: %v", err)
	}
	if err := sqldb.Close(); err != nil {
		t.Fatalf("close sqlite db: %v", err)
	}
	if err := db.Close(ctx); err != nil {
		t.Fatalf("close db: %v", err)
	}

	restorePath := filepath.Join(t.TempDir(), "restored.db")
	restoreDB := NewDB(restorePath)
	restoreDB.Replica = NewReplica(restoreDB)
	restoreDB.Replica.Client = &testReplicaClient{dir: replicaDir}
	restoreDB.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := restoreDB.Replica.Restore(ctx, RestoreOptions{OutputPath: restorePath}); err != nil {
		t.Fatalf("restore: %v", err)
	}

	restoredDB, err := sql.Open("sqlite", restorePath)
	if err != nil {
		t.Fatalf("open restored db: %v", err)
	}
	defer func() { _ = restoredDB.Close() }()

	rows, err := restoredDB.QueryContext(ctx, `PRAGMA integrity_check`)
	if err != nil {
		t.Fatalf("integrity check: %v", err)
	}
	defer rows.Close()

	var results []string
	for rows.Next() {
		var result string
		if err := rows.Scan(&result); err != nil {
			t.Fatal(err)
		}
		results = append(results, result)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(results) == 0 {
		t.Fatal("integrity check returned no results")
	}
	if results[0] != "ok" {
		t.Fatalf("integrity check failed on restored database: %v", results)
	}

	var count int
	if err := restoredDB.QueryRowContext(ctx, cfg.countQuery).Scan(&count); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if count != cfg.wantRows {
		t.Fatalf("restored row count=%d, want %d", count, cfg.wantRows)
	}
}

func TestSyncRestoreIntegrity(t *testing.T) {
	runSyncRestoreIntegrity(t, syncRestoreIntegrityConfig{
		configure: func(db *DB) {
			db.MinCheckpointPageN = 50
			db.CheckpointInterval = 100 * time.Millisecond
		},
		schema: `
			CREATE TABLE IF NOT EXISTS data (
				ROWID INTEGER PRIMARY KEY AUTOINCREMENT,
				_uid TEXT NOT NULL,
				_resource_version INTEGER NOT NULL,
				_updated_at DATETIME NOT NULL,
				name TEXT,
				data_json BLOB,
				is_active INTEGER,
				UNIQUE (_uid, _resource_version)
			);
			CREATE INDEX IF NOT EXISTS data_uid_idx ON data (_uid);
			CREATE INDEX IF NOT EXISTS data_name_idx ON data (name);
		`,
		iterations: 20,
		insertRows: func(t *testing.T, ctx context.Context, sqldb *sql.DB, i int) {
			t.Helper()
			for j := range 10 {
				uid := fmt.Sprintf("uid-%d-%d", i, j)
				_, err := sqldb.ExecContext(ctx,
					`INSERT INTO data (_uid, _resource_version, _updated_at, name, data_json, is_active)
					 VALUES (?, 1, datetime('now'), ?, ?, ?)`,
					uid, fmt.Sprintf("item-%d-%d", i, j),
					[]byte(fmt.Sprintf(`{"key":"k%d","value":%d}`, j, j)),
					j%2,
				)
				if err != nil {
					t.Fatal(err)
				}
			}
		},
		countQuery: `SELECT COUNT(*) FROM data`,
		wantRows:   20 * 10,
	})
}

func TestSyncRestoreIntegrity_WithCheckpoints(t *testing.T) {
	var checkpointN int
	runSyncRestoreIntegrity(t, syncRestoreIntegrityConfig{
		configure: func(db *DB) {
			db.MinCheckpointPageN = 20
			db.TruncatePageN = 200
			db.CheckpointInterval = 50 * time.Millisecond
		},
		schema:     `CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT, extra BLOB)`,
		iterations: 30,
		insertRows: func(t *testing.T, ctx context.Context, sqldb *sql.DB, i int) {
			t.Helper()
			for j := range 20 {
				_, err := sqldb.ExecContext(ctx,
					`INSERT INTO t (val, extra) VALUES (?, ?)`,
					fmt.Sprintf("val-%d-%d", i, j),
					bytes.Repeat([]byte{byte(i)}, 512),
				)
				if err != nil {
					t.Fatal(err)
				}
			}
		},
		afterSync: func(t *testing.T, ctx context.Context, sqldb *sql.DB, i int) {
			t.Helper()
			if i%5 != 4 {
				return
			}
			if _, err := sqldb.ExecContext(ctx, `PRAGMA wal_checkpoint(PASSIVE)`); err != nil {
				t.Logf("passive checkpoint %d: %v", i, err)
				return
			}
			checkpointN++
		},
		countQuery: `SELECT COUNT(*) FROM t`,
		wantRows:   30 * 20,
	})
	if checkpointN == 0 {
		t.Fatal("no passive checkpoints succeeded; variant did not exercise the checkpoint path")
	}
}

func TestDB_SnapshotClosesReaderWhenReplicaReturnsEarly(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &earlyReturnSnapshotClient{testReplicaClient: &testReplicaClient{dir: t.TempDir()}}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(context.Background()) }()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	if _, err := db.Snapshot(t.Context()); err != nil {
		t.Fatal(err)
	}

	if !db.chkMu.TryLock() {
		t.Fatal("checkpoint lock remains held after Snapshot returns")
	}
	db.chkMu.Unlock()
}

// TestDB_SnapshotReaderConsistentDuringConcurrentCheckpoints verifies that a
// snapshot's content matches its advertised position while checkpoints and
// writes run concurrently. The position capture and chkMu read lock must be
// atomic with respect to checkpoints: if a checkpoint can run between them,
// the snapshot reads post-position pages from the database file while its
// header still claims the earlier transaction — the #1164 corruption class.
func TestDB_SnapshotReaderConsistentDuringConcurrentCheckpoints(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode")
	}

	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.CheckpointInterval = 0
	db.MinCheckpointPageN = 1000000
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	db.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(context.Background()) }()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`PRAGMA busy_timeout = 5000`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE kv (id INTEGER PRIMARY KEY, v INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`INSERT INTO kv VALUES (1, 0)`); err != nil {
		t.Fatal(err)
	}

	ctx := t.Context()
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// valueAt records which kv value was current at each synced position so
	// snapshots can be checked against the state their header advertises.
	var valueMu sync.Mutex
	valueAt := map[ltx.TXID]int64{}
	recordPos := func(v int64) error {
		pos, err := db.Pos()
		if err != nil {
			return err
		}
		valueMu.Lock()
		valueAt[pos.TXID] = v
		valueMu.Unlock()
		return nil
	}
	if err := recordPos(0); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	errCh := make(chan error, 2)
	var wg sync.WaitGroup

	wg.Go(func() {
		for v := int64(1); ; v++ {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := sqldb.Exec(`UPDATE kv SET v = ? WHERE id = 1`, v); err != nil {
				errCh <- err
				return
			}
			if err := db.Sync(ctx); err != nil {
				errCh <- err
				return
			}
			if err := recordPos(v); err != nil {
				errCh <- err
				return
			}
		}
	})

	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			// TRUNCATE resets the WAL so subsequent snapshots must read
			// cold pages from the database file — the path that exposes
			// a checkpoint racing the position capture.
			if err := db.Checkpoint(ctx, CheckpointModeTruncate); err != nil {
				if !isSQLiteBusyError(err) {
					errCh <- err
					return
				}
				time.Sleep(time.Millisecond)
			}
		}
	})

	var loMatchN, hiMatchN int
	for i := range 15 {
		select {
		case err := <-errCh:
			t.Fatal(err)
		default:
		}

		pos, r, err := db.SnapshotReader(ctx)
		if err != nil {
			t.Fatal(err)
		}

		dec := ltx.NewDecoder(r)
		if err := dec.DecodeHeader(); err != nil {
			t.Fatal(err)
		}
		hdr := dec.Header()
		if hdr.MaxTXID != pos.TXID {
			t.Fatalf("snapshot header txid=%s, want advertised position %s", hdr.MaxTXID, pos.TXID)
		}

		restorePath := filepath.Join(t.TempDir(), fmt.Sprintf("restore-%d.db", i))
		rf, err := os.Create(restorePath)
		if err != nil {
			t.Fatal(err)
		}
		pageData := make([]byte, hdr.PageSize)
		for {
			var phdr ltx.PageHeader
			if err := dec.DecodePage(&phdr, pageData); err == io.EOF {
				break
			} else if err != nil {
				t.Fatal(err)
			}
			if _, err := rf.WriteAt(pageData, int64(phdr.Pgno-1)*int64(hdr.PageSize)); err != nil {
				t.Fatal(err)
			}
		}
		if err := dec.Close(); err != nil {
			t.Fatal(err)
		}
		if err := rf.Close(); err != nil {
			t.Fatal(err)
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}

		restoredDB, err := sql.Open("sqlite", restorePath)
		if err != nil {
			t.Fatal(err)
		}
		var integrity string
		if err := restoredDB.QueryRow(`PRAGMA integrity_check`).Scan(&integrity); err != nil {
			t.Fatal(err)
		}
		var got int64
		if err := restoredDB.QueryRow(`SELECT v FROM kv WHERE id = 1`).Scan(&got); err != nil {
			t.Fatal(err)
		}
		restoredDB.Close()
		if integrity != "ok" {
			t.Fatalf("snapshot %d integrity check failed: %s", i, integrity)
		}

		// The snapshot content must match the kv value recorded at a mapped
		// TXID bracketing the snapshot position: the nearest at or before it,
		// or the nearest after it. The writer records its commit under
		// db.Pos() read after Sync returns, so a concurrent TRUNCATE boundary
		// snapshot can mint the next TXID first and the commit lands under
		// that later TXID while the commit's own TXID stays unmapped. Skip if
		// recording lags behind the snapshot position entirely.
		valueMu.Lock()
		var wantLo, wantHi int64
		var loTXID, hiTXID, maxTXID ltx.TXID
		for txid, val := range valueAt {
			if txid > maxTXID {
				maxTXID = txid
			}
			if txid <= pos.TXID && txid >= loTXID {
				loTXID, wantLo = txid, val
			}
			if txid > pos.TXID && (hiTXID == 0 || txid < hiTXID) {
				hiTXID, wantHi = txid, val
			}
		}
		valueMu.Unlock()
		if pos.TXID > maxTXID {
			continue
		}
		switch {
		case loTXID != 0 && got == wantLo:
			loMatchN++
		case hiTXID != 0 && got == wantHi:
			hiMatchN++
		default:
			t.Fatalf("snapshot at txid %s contains v=%d, want %d (recorded at txid %s) or %d (recorded at txid %s): content inconsistent with advertised position",
				pos.TXID, got, wantLo, loTXID, wantHi, hiTXID)
		}
	}

	// A hi-bracket match is ambiguous: it tolerates the rare recording race
	// but is also what a snapshot with content ahead of its advertised
	// position produces. The race is a narrow window while a chkMu handoff
	// regression is systematic, so require at least one unambiguous match.
	if loMatchN == 0 {
		t.Fatalf("no snapshot matched the value recorded at or before its position (hi-bracket matches=%d): content may be ahead of advertised position", hiMatchN)
	}

	close(stop)
	wg.Wait()
	select {
	case err := <-errCh:
		t.Fatal(err)
	default:
	}
}

// Ensures the long-running read transaction outlives the context that was
// passed to the call that acquired it. The control socket runs sync requests
// on a request-scoped context that is cancelled when the request returns, and
// database/sql rolls back a transaction when its BeginTx context is cancelled.
// Regression test for issue #1578.
func TestDB_ReadLockSurvivesContextCancel(t *testing.T) {
	// assertLocked fails if the read transaction was rolled back under us.
	assertLocked := func(t *testing.T, db *DB) {
		t.Helper()
		// database/sql rolls back asynchronously after cancellation, so give
		// it time to happen before checking.
		time.Sleep(200 * time.Millisecond)
		if db.rtx == nil {
			t.Fatal("expected read transaction")
		}
		if _, err := db.rtx.ExecContext(context.Background(), `SELECT COUNT(1) FROM _litestream_seq`); err != nil {
			t.Fatalf("read lock was lost: %v", err)
		}
	}

	setup := func(t *testing.T) (*DB, *sql.DB) {
		t.Helper()
		dbPath := filepath.Join(t.TempDir(), "db")

		db := NewDB(dbPath)
		db.MonitorInterval = 0
		db.Replica = NewReplica(db)
		db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
		db.Replica.MonitorEnabled = false
		if err := db.Open(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close(context.Background()) })

		sqldb, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = sqldb.Close() })
		sqldb.SetMaxOpenConns(1)
		if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
			t.Fatal(err)
		}
		if _, err := sqldb.Exec(`CREATE TABLE t (id INT)`); err != nil {
			t.Fatal(err)
		}
		return db, sqldb
	}

	t.Run("Init", func(t *testing.T) {
		db, _ := setup(t)

		// The first sync does the DB setup using the caller's context.
		ctx, cancel := context.WithCancel(context.Background())
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		cancel()

		assertLocked(t, db)
	})

	t.Run("Checkpoint", func(t *testing.T) {
		db, _ := setup(t)
		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		if _, _, err := db.execCheckpoint(ctx, CheckpointModePassive); err != nil {
			t.Fatal(err)
		}
		cancel()

		assertLocked(t, db)
	})
}

// mustOpenMetricsDB opens a DB backed by a temp-dir test replica.
func mustOpenMetricsDB(t *testing.T, path string) *DB {
	t.Helper()
	db := NewDB(path)
	db.MonitorInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	return db
}

func mustWriteAndSyncMetricsDB(t *testing.T, db *DB) {
	t.Helper()
	sqldb, err := sql.Open("sqlite", db.Path())
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()
	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal; CREATE TABLE IF NOT EXISTS t (x); INSERT INTO t VALUES (1)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// gatherDBSeries returns the names of series in the default registry whose db
// label is one of values.
func gatherDBSeries(t *testing.T, values ...string) (names []string) {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range families {
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "db" && slices.Contains(values, lp.GetValue()) {
					names = append(names, mf.GetName()+"{db="+lp.GetValue()+"}")
				}
			}
		}
	}
	return names
}

func TestDB_CloseDeletesMetrics(t *testing.T) {
	dir := t.TempDir()

	var dbs []*DB
	var values []string
	for _, name := range []string{"close-metrics-a", "close-metrics-b"} {
		path := filepath.Join(dir, name)
		db := mustOpenMetricsDB(t, path)
		mustWriteAndSyncMetricsDB(t, db)
		if err := db.Checkpoint(context.Background(), CheckpointModePassive); err != nil {
			t.Fatal(err)
		}
		if err := db.EnforceL0RetentionByTime(context.Background()); err != nil {
			t.Fatal(err)
		}
		// Only created on error, so touch it directly.
		db.checkpointErrorNCounterVec.WithLabelValues(CheckpointModePassive).Inc()
		dbs = append(dbs, db)
		values = append(values, path, name)
	}

	// Closing one database must leave the other's series alone.
	if err := dbs[0].Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := gatherDBSeries(t, values[0], values[1]); len(got) != 0 {
		t.Fatalf("series remain after close: %v", got)
	}
	if got := gatherDBSeries(t, values[2], values[3]); len(got) == 0 {
		t.Fatal("closing one db deleted the other's series")
	}

	if err := dbs[1].Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := gatherDBSeries(t, values...); len(got) != 0 {
		t.Fatalf("series remain after close: %v", got)
	}
}

func TestDB_ReopenKeepsMetrics(t *testing.T) {
	path := filepath.Join(t.TempDir(), "reopen-metrics")
	db := mustOpenMetricsDB(t, path)
	mustWriteAndSyncMetricsDB(t, db)
	if err := db.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}()
	mustWriteAndSyncMetricsDB(t, db)

	// Gather before reading the vec, since reading would recreate the series.
	if got := gatherDBSeries(t, path); len(got) == 0 {
		t.Fatal("no series for reopened db")
	}
	if got := testutil.ToFloat64(syncNCounterVec.WithLabelValues(path)); got < 1 {
		t.Fatalf("litestream_sync_count=%v after reopen, want >= 1", got)
	}
}

func TestDB_ClosePreservesSharedMetrics(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "shared-metrics")
	active := mustOpenMetricsDB(t, path)
	t.Cleanup(func() {
		if err := active.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	duplicate := mustOpenMetricsDB(t, path)
	t.Cleanup(func() {
		if err := duplicate.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	if err := duplicate.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := duplicate.Close(ctx); err != nil {
		t.Fatal(err)
	}
	active.syncNCounter.Inc()
	if got := gatherDBSeries(t, path); len(got) == 0 {
		t.Fatal("closing duplicate deleted active database metrics")
	}
	if got := testutil.ToFloat64(syncNCounterVec.WithLabelValues(path)); got != 1 {
		t.Fatalf("sync count=%v, want 1", got)
	}
	if err := duplicate.Open(); err != nil {
		t.Fatal(err)
	}
	if err := active.Close(ctx); err != nil {
		t.Fatal(err)
	}
	duplicate.syncNCounter.Inc()
	if got := gatherDBSeries(t, path); len(got) == 0 {
		t.Fatal("closing original deleted reopened database metrics")
	}
	if got := testutil.ToFloat64(syncNCounterVec.WithLabelValues(path)); got != 2 {
		t.Fatalf("sync count=%v, want 2", got)
	}
	if err := duplicate.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got := gatherDBSeries(t, path); len(got) != 0 {
		t.Fatalf("series remain after last close: %v", got)
	}
}

func TestDB_ClosePreservesSharedRetentionMetrics(t *testing.T) {
	ctx := context.Background()
	name := t.Name()
	a := mustOpenMetricsDB(t, filepath.Join(t.TempDir(), name))
	b := mustOpenMetricsDB(t, filepath.Join(t.TempDir(), name))
	for _, db := range []*DB{a, b} {
		t.Cleanup(func() {
			if err := db.Close(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	if err := b.EnforceL0RetentionByTime(ctx); err != nil {
		t.Fatal(err)
	}
	if got := gatherDBSeries(t, name); len(got) != 3 {
		t.Fatalf("retention series=%v, want three", got)
	}
	if err := a.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got := gatherDBSeries(t, name); len(got) != 3 {
		t.Fatalf("closing same-basename database removed retention series: %v", got)
	}
	if err := b.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got := gatherDBSeries(t, name); len(got) != 0 {
		t.Fatalf("retention series remain after last close: %v", got)
	}
}

func TestDB_ConcurrentMetricOwners(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "concurrent-metrics")
	active := NewDB(path)
	t.Cleanup(func() {
		if err := active.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			for range 20 {
				db := NewDB(path)
				db.syncNCounter.Inc()
				if err := db.Close(ctx); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	if got := gatherDBSeries(t, path); len(got) == 0 {
		t.Fatal("concurrent closes deleted active database metrics")
	}
	if got := testutil.ToFloat64(syncNCounterVec.WithLabelValues(path)); got != 400 {
		t.Fatalf("sync count=%v, want 400", got)
	}
	if err := active.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got := gatherDBSeries(t, path); len(got) != 0 {
		t.Fatalf("series remain after last close: %v", got)
	}
}

func TestDB_LastPageMatch_ReusesVerifiedPage(t *testing.T) {
	const pageSize = 512
	const frameSize = WALFrameHeaderSize + pageSize
	db := NewDB(filepath.Join(t.TempDir(), "db"))
	data := bytes.Repeat([]byte{3}, pageSize)
	frame := make([]byte, frameSize)
	binary.BigEndian.PutUint32(frame, 3)
	binary.BigEndian.PutUint32(frame[8:], 1)
	binary.BigEndian.PutUint32(frame[12:], 2)
	copy(frame[WALFrameHeaderSize:], data)
	wal := make([]byte, WALHeaderSize+2*frameSize)
	copy(wal[WALHeaderSize+frameSize:], frame)
	if err := os.WriteFile(db.WALPath(), wal, 0o600); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.EncodeHeader(ltx.Header{Version: ltx.Version, Flags: ltx.HeaderFlagNoChecksum, PageSize: pageSize, Commit: 3, MinTXID: 1, MaxTXID: 1, WALOffset: WALHeaderSize, WALSize: 2 * frameSize, WALSalt1: 1, WALSalt2: 2}); err != nil {
		t.Fatal(err)
	}
	for pgno := uint32(1); pgno <= 3; pgno++ {
		if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, data); err != nil {
			t.Fatal(err)
		}
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	for _, input := range [][]byte{buf.Bytes(), buf.Bytes()[:ltx.HeaderSize]} {
		dec := ltx.NewDecoder(bytes.NewReader(input))
		if err := dec.DecodeHeader(); err != nil {
			t.Fatal(err)
		}
		if match, err := db.lastPageMatch(t.Context(), dec, WALHeaderSize+frameSize, frameSize); err != nil || !match {
			t.Fatalf("lastPageMatch = %v, %v", match, err)
		}
	}
}

func TestDB_LastPageMatch_RejectsChangedWAL(t *testing.T) {
	const pageSize = 512
	const frameSize = WALFrameHeaderSize + pageSize
	for _, field := range []string{"data", "page", "salt", "txid", "offset"} {
		t.Run(field, func(t *testing.T) {
			db := NewDB(filepath.Join(t.TempDir(), "db"))
			header := ltx.Header{Version: ltx.Version, Flags: ltx.HeaderFlagNoChecksum, PageSize: pageSize, Commit: 3, MinTXID: 1, MaxTXID: 1, WALOffset: WALHeaderSize, WALSize: 2 * frameSize, WALSalt1: 1, WALSalt2: 2}
			data := bytes.Repeat([]byte{3}, pageSize)
			db.lastLTXPage = &verifiedLTXPage{header: header, pgno: 3, data: bytes.Clone(data)}
			frame := make([]byte, frameSize)
			binary.BigEndian.PutUint32(frame, 3)
			binary.BigEndian.PutUint32(frame[8:], 1)
			binary.BigEndian.PutUint32(frame[12:], 2)
			copy(frame[WALFrameHeaderSize:], data)
			switch field {
			case "data":
				frame[WALFrameHeaderSize]++
			case "page":
				binary.BigEndian.PutUint32(frame, 2)
			case "salt":
				frame[8]++
			case "txid":
				header.MinTXID, header.MaxTXID = 2, 2
			case "offset":
				header.WALOffset += frameSize
			}
			wal := make([]byte, WALHeaderSize+2*frameSize)
			copy(wal[WALHeaderSize+frameSize:], frame)
			if err := os.WriteFile(db.WALPath(), wal, 0o600); err != nil {
				t.Fatal(err)
			}
			b, err := header.MarshalBinary()
			if err != nil {
				t.Fatal(err)
			}
			dec := ltx.NewDecoder(bytes.NewReader(b))
			if err := dec.DecodeHeader(); err != nil {
				t.Fatal(err)
			}
			if match, err := db.lastPageMatch(t.Context(), dec, WALHeaderSize+frameSize, frameSize); err != nil || match {
				t.Fatalf("lastPageMatch = %v, %v", match, err)
			}
		})
	}
}

type verificationLogHandler struct {
	slog.Handler
	verify func()
}

func (h *verificationLogHandler) Handle(ctx context.Context, record slog.Record) error {
	if record.Message == "verify" {
		h.verify()
	}
	return h.Handler.Handle(ctx, record)
}

func TestDB_CheckpointPassive_CachesLastLTXPage(t *testing.T) {
	for _, cold := range []bool{false, true} {
		t.Run(fmt.Sprintf("cold=%v", cold), func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "db")
			sqldb, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			defer sqldb.Close()
			sqldb.SetMaxOpenConns(1)
			if _, err := sqldb.Exec(`PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; CREATE TABLE t (data BLOB); INSERT INTO t VALUES (zeroblob(4194304)); PRAGMA wal_checkpoint(TRUNCATE);`); err != nil {
				t.Fatal(err)
			}
			db := NewDB(path)
			db.MonitorInterval = 0
			db.CheckpointInterval = 0
			db.MinCheckpointPageN = 1 << 30
			db.TruncatePageN = 1 << 30
			db.Replica = NewReplica(db)
			db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
			db.Replica.MonitorEnabled = false
			if err := db.Open(); err != nil {
				t.Fatal(err)
			}
			defer func() {
				db.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
				if err := db.Close(context.Background()); err != nil {
					t.Error(err)
				}
			}()
			if err := db.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			assertCached := func() {
				t.Helper()
				page := db.lastLTXPage
				if page == nil {
					t.Fatal("last LTX page not cached")
				}
				f, err := os.Open(db.LTXPath(0, page.header.MinTXID, page.header.MaxTXID))
				if err != nil {
					t.Fatal(err)
				}
				defer f.Close()
				dec := ltx.NewDecoder(io.LimitReader(f, ltx.HeaderSize))
				if err := dec.DecodeHeader(); err != nil {
					t.Fatal(err)
				}
				if dec.Header() != page.header {
					t.Fatal("cached header differs from persisted LTX header")
				}
				frameSize := int64(WALFrameHeaderSize + db.pageSize)
				offset := page.header.WALOffset + page.header.WALSize - frameSize
				if match, err := db.lastPageMatch(ctx, dec, offset, frameSize); err != nil || !match {
					t.Fatalf("cached match = %v, %v", match, err)
				}
			}
			assertCached()
			if cold {
				db.lastLTXPage = nil
			}
			barriers := 0
			db.Logger = slog.New(&verificationLogHandler{
				Handler: slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug}),
				verify: func() {
					if _, err := sqldb.Exec(`BEGIN IMMEDIATE`); err == nil {
						if _, err := sqldb.Exec(`ROLLBACK`); err != nil {
							t.Fatal(err)
						}
						return
					} else if !isSQLiteBusyError(err) {
						t.Fatal(err)
					}
					barriers++
					assertCached()
				},
			})
			if err := db.Checkpoint(ctx, CheckpointModePassive); err != nil {
				t.Fatal(err)
			}
			if barriers == 0 {
				t.Fatal("did not observe verification under the write barrier")
			}
			db.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
			if _, err := sqldb.Exec(`INSERT INTO t VALUES (zeroblob(8192))`); err != nil {
				t.Fatal(err)
			}
			if err := db.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			assertCached()
		})
	}
}

func TestDB_WALIndexMaxFrame(t *testing.T) {
	for _, name := range []string{"committed", "canceled", "closed", "no WAL", "generation changed", "missing WAL", "busy"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "db")
			sqldb, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := sqldb.Close(); err != nil {
					t.Error(err)
				}
			}()
			db := &DB{db: sqldb, path: path}
			if name == "no WAL" {
				if _, err := db.walIndexMaxFrame(ctx, 0, 0); err == nil {
					t.Fatal("expected unavailable boundary error")
				}
				return
			}
			if _, err := sqldb.ExecContext(ctx, `PRAGMA journal_mode=WAL; CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)`); err != nil {
				t.Fatal(err)
			}
			hdr, err := readWALHeader(path + "-wal")
			if err != nil {
				t.Fatal(err)
			}
			salt1, salt2 := binary.BigEndian.Uint32(hdr[16:]), binary.BigEndian.Uint32(hdr[20:])
			switch name {
			case "canceled":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			case "closed":
				if err := sqldb.Close(); err != nil {
					t.Fatal(err)
				}
			case "generation changed":
				salt1++
			case "missing WAL":
				db.path = filepath.Join(t.TempDir(), "missing")
			case "busy":
				conn, err := sqldb.Conn(ctx)
				if err != nil {
					t.Fatal(err)
				}
				var busy, frames, backfill int
				queryErr := sqldb.QueryRowContext(ctx, `PRAGMA main.wal_checkpoint(NOOP)`).Scan(&busy, &frames, &backfill)
				if err := errors.Join(queryErr, conn.Close()); err != nil {
					t.Fatal(err)
				}
				tx, err := sqldb.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := tx.Rollback(); err != nil {
						t.Error(err)
					}
				}()
				if _, err := tx.ExecContext(ctx, `INSERT INTO t VALUES (2)`); err != nil {
					t.Fatal(err)
				}
				headerPath := filepath.Join(t.TempDir(), "header")
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDB_WriterKilledBeforeWALIndexUpdate$", "--", "save", path+"-shm", headerPath)
				if output, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("save SHM: %v\n%s", err, output)
				}
				defer func() {
					cmd := exec.CommandContext(context.Background(), os.Args[0], "-test.run=^TestDB_WriterKilledBeforeWALIndexUpdate$", "--", "restore", path+"-shm", headerPath)
					if output, err := cmd.CombinedOutput(); err != nil {
						t.Errorf("restore SHM: %v\n%s", err, output)
					}
				}()
				invalidPath := filepath.Join(t.TempDir(), "invalid")
				if err := os.WriteFile(invalidPath, make([]byte, 96), 0600); err != nil {
					t.Fatal(err)
				}
				cmd = exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDB_WriterKilledBeforeWALIndexUpdate$", "--", "restore", path+"-shm", invalidPath)
				if output, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("invalidate SHM: %v\n%s", err, output)
				}
			}
			n, err := db.walIndexMaxFrame(ctx, salt1, salt2)
			if name == "committed" {
				if err != nil || n != 3 {
					t.Fatalf("frames=%d, error=%v; want 3, nil", n, err)
				}
			} else if err == nil {
				t.Fatal("expected boundary error")
			}
			if name == "busy" && !isSQLiteBusyError(err) {
				t.Fatalf("got %v, want recognizable SQLITE_BUSY", err)
			}
			if name == "canceled" && !errors.Is(err, context.Canceled) {
				t.Fatalf("got %v, want context.Canceled", err)
			}
			if name == "missing WAL" && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("got %v, want os.ErrNotExist", err)
			}
		})
	}
}

type retentionTestClient struct {
	sync.Mutex
	*testReplicaClient
	l1MaxTXID     ltx.TXID
	listCounts    [2]int
	iteratorErr   error
	failedLevel   int
	createdAt     time.Time
	deleteErr     error
	deleted       []*ltx.FileInfo
	listStarted   chan struct{}
	listResume    <-chan struct{}
	useFiles      bool
	omitCreatedAt bool
	nextErr       error
}

func (c *retentionTestClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	c.Lock()
	defer c.Unlock()
	if c.useFiles {
		return c.testReplicaClient.LTXFiles(ctx, level, seek, useMetadata)
	}
	c.listCounts[level]++
	if level == 0 && c.listStarted != nil {
		c.listStarted <- struct{}{}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.listResume:
		}
	}
	var files []*ltx.FileInfo
	if level == 1 {
		if c.l1MaxTXID != 0 {
			files = []*ltx.FileInfo{{Level: 1, MinTXID: 1, MaxTXID: c.l1MaxTXID}}
		}
	} else {
		for txid := ltx.TXID(2); txid <= 3; txid++ {
			files = append(files, &ltx.FileInfo{
				Level: 0, MinTXID: txid, MaxTXID: txid,
				CreatedAt: c.createdAt,
			})
		}
	}
	for _, info := range files {
		if info.CreatedAt.IsZero() && !c.omitCreatedAt {
			info.CreatedAt = time.Now().Add(-2 * time.Hour)
		}
	}
	itr := ltx.NewFileInfoSliceIterator(files)
	if (c.iteratorErr != nil || c.nextErr != nil) && level == c.failedLevel {
		return &retentionErrorIterator{FileIterator: itr, err: c.nextErr, closeErr: c.iteratorErr}, nil
	}
	return itr, nil
}

func (c *retentionTestClient) DeleteLTXFiles(ctx context.Context, files []*ltx.FileInfo) error {
	c.Lock()
	defer c.Unlock()
	if c.deleteErr != nil {
		return c.deleteErr
	}
	if c.useFiles {
		return c.testReplicaClient.DeleteLTXFiles(ctx, files)
	}
	c.deleted = append(c.deleted, files...)
	return nil
}

type retentionErrorIterator struct {
	ltx.FileIterator
	err      error
	closeErr error
}

func (itr *retentionErrorIterator) Close() error {
	return errors.Join(itr.FileIterator.Close(), itr.closeErr)
}
func (itr *retentionErrorIterator) Err() error { return itr.err }

func TestDB_EnforceL0RetentionByTime_CachedL1(t *testing.T) {
	for _, maxTXID := range []ltx.TXID{0, 1} {
		t.Run(maxTXID.String(), func(t *testing.T) {
			db := NewDB(filepath.Join(t.TempDir(), "db"))
			db.L0Retention = time.Hour
			client := &retentionTestClient{testReplicaClient: &testReplicaClient{}, l1MaxTXID: maxTXID}
			db.Replica = NewReplicaWithClient(db, client)
			for range 2 {
				if err := db.EnforceL0RetentionByTime(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			wantL0Lists := 2
			if maxTXID == 0 {
				wantL0Lists = 0
			}
			if client.listCounts != [2]int{wantL0Lists, 1} {
				t.Fatalf("LIST counts=%v, want [%d 1]", client.listCounts, wantL0Lists)
			}
			if len(client.deleted) != 0 {
				t.Fatal("deleted L0 files before compaction")
			}

			db.compactor.CacheSetter(1, &ltx.FileInfo{Level: 1, MinTXID: 1, MaxTXID: 3})
			if err := db.EnforceL0RetentionByTime(t.Context()); err != nil {
				t.Fatal(err)
			}
			if client.listCounts != [2]int{wantL0Lists + 1, 1} {
				t.Fatalf("LIST counts after compaction=%v, want [%d 1]", client.listCounts, wantL0Lists+1)
			}
			if len(client.deleted) != 1 || client.deleted[0].MaxTXID != 2 {
				t.Fatalf("deleted=%v, want only TXID 2, preserving newest L0", client.deleted)
			}
		})
	}
}

func TestDB_EnforceL0RetentionByTime_IteratorError(t *testing.T) {
	for _, tt := range []struct {
		name  string
		level int
		close bool
	}{{"L0Close", 0, true}, {"L1Close", 1, true}, {"L0Next", 0, false}, {"L1Next", 1, false}} {
		level := tt.level
		t.Run(tt.name, func(t *testing.T) {
			db := NewDB(filepath.Join(t.TempDir(), "db"))
			db.L0Retention = time.Hour
			failure := errors.New("listing failed")
			client := &retentionTestClient{
				testReplicaClient: &testReplicaClient{}, l1MaxTXID: 3,
				failedLevel: level,
			}
			if tt.close {
				client.iteratorErr = failure
			} else {
				client.nextErr = failure
			}
			db.Replica = NewReplicaWithClient(db, client)
			if err := db.EnforceL0RetentionByTime(t.Context()); !errors.Is(err, failure) {
				t.Fatalf("error=%v, want %v", err, failure)
			}
			if len(client.deleted) != 0 {
				t.Fatal("deleted files after failed listing")
			}
			client.iteratorErr, client.nextErr = nil, nil
			if err := db.EnforceL0RetentionByTime(t.Context()); err != nil {
				t.Fatal(err)
			}
			if client.listCounts[level] != 2 {
				t.Fatalf("failed L%d listing was not retried: counts=%v", level, client.listCounts)
			}
			if len(client.deleted) != 1 || client.deleted[0].MaxTXID != 2 {
				t.Fatalf("deleted=%v, want only TXID 2 after retry", client.deleted)
			}
			l1Lists := client.listCounts[1]
			if err := db.EnforceL0RetentionByTime(t.Context()); err != nil {
				t.Fatal(err)
			}
			if client.listCounts[1] != l1Lists {
				t.Fatal("successful L1 retry was not cached")
			}
		})
	}
}

func testL0RetentionMonitor(t *testing.T, run func(*testing.T, *DB, *retentionTestClient, func(time.Duration))) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		db := NewDB(filepath.Join(t.TempDir(), "db"))
		db.opened = true
		client := &retentionTestClient{testReplicaClient: &testReplicaClient{}, l1MaxTXID: 1}
		db.Replica = NewReplicaWithClient(db, client)
		store := NewStore([]*DB{db}, nil)
		store.L0RetentionCheckInterval = 15 * time.Second
		db.L0Retention = time.Hour
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go store.monitorL0Retention(ctx)
		synctest.Wait()
		advance := func(d time.Duration) {
			client.Lock()
			timer := time.NewTimer(d)
			client.Unlock()
			<-timer.C
			synctest.Wait()
		}
		run(t, db, client, advance)
	})
}

func TestStore_L0RetentionMonitor_IdleBound(t *testing.T) {
	for _, recent := range []bool{false, true} {
		t.Run(fmt.Sprintf("Recent=%t", recent), func(t *testing.T) {
			testL0RetentionMonitor(t, func(t *testing.T, db *DB, client *retentionTestClient, advance func(time.Duration)) {
				if recent {
					client.createdAt = time.Now()
				}
				advance(15 * time.Second)
				if client.listCounts != [2]int{1, 1} {
					t.Fatalf("initial LIST counts=%v, want [1 1]", client.listCounts)
				}
				advance(5*time.Minute - 15*time.Second)
				if client.listCounts[0] != 1 {
					t.Fatalf("idle LIST count=%d, want 1", client.listCounts[0])
				}
				advance(15 * time.Second)
				if client.listCounts != [2]int{2, 1} {
					t.Fatalf("bounded retry LIST counts=%v, want [2 1]", client.listCounts)
				}
			})
		})
	}
}

func TestStore_L0RetentionMonitor_Expiry(t *testing.T) {
	testL0RetentionMonitor(t, func(t *testing.T, db *DB, client *retentionTestClient, advance func(time.Duration)) {
		client.l1MaxTXID = 3
		client.createdAt = time.Now().Add(-time.Hour + 45*time.Second)
		advance(30 * time.Second)
		if client.listCounts[0] != 1 || len(client.deleted) != 0 {
			t.Fatalf("before expiry: LISTs=%v deleted=%v", client.listCounts, client.deleted)
		}
		advance(15 * time.Second)
		if client.listCounts[0] != 2 || len(client.deleted) != 1 || client.deleted[0].MaxTXID != 2 {
			t.Fatalf("at expiry: LISTs=%v deleted=%v, want second scan deleting only TXID 2", client.listCounts, client.deleted)
		}
		advance(15 * time.Second)
		if client.listCounts[0] != 2 {
			t.Fatal("monitor did not resume idle delay after cleanup")
		}
	})
}

func TestStore_L0RetentionMonitor_ExplicitSweep(t *testing.T) {
	testL0RetentionMonitor(t, func(t *testing.T, db *DB, client *retentionTestClient, advance func(time.Duration)) {
		advance(15 * time.Second)
		db.compactor.CacheSetter(1, &ltx.FileInfo{Level: 1, MinTXID: 1, MaxTXID: 3})
		if err := db.EnforceL0RetentionByTime(t.Context()); err != nil {
			t.Fatal(err)
		}
		if client.listCounts[0] != 2 || len(client.deleted) != 1 {
			t.Fatalf("explicit sweep did not bypass delay: LISTs=%v deleted=%v", client.listCounts, client.deleted)
		}
		advance(15 * time.Second)
		if client.listCounts[0] != 2 {
			t.Fatal("monitor ignored the successful explicit sweep")
		}
	})
}

func TestStore_L0RetentionMonitor_RetryFailure(t *testing.T) {
	for _, operation := range []string{"list", "delete"} {
		t.Run(operation, func(t *testing.T) {
			testL0RetentionMonitor(t, func(t *testing.T, db *DB, client *retentionTestClient, advance func(time.Duration)) {
				advance(15 * time.Second)
				db.compactor.CacheSetter(1, &ltx.FileInfo{Level: 1, MinTXID: 1, MaxTXID: 3})
				failure := errors.New("retention failed")
				if operation == "list" {
					client.iteratorErr = failure
				} else {
					client.deleteErr = failure
				}
				if err := db.EnforceL0RetentionByTime(t.Context()); !errors.Is(err, failure) {
					t.Fatalf("error=%v, want %v", err, failure)
				}
				client.iteratorErr, client.deleteErr = nil, nil
				advance(15 * time.Second)
				if client.listCounts[0] != 3 || len(client.deleted) != 1 {
					t.Fatalf("failure not retried on next tick: LISTs=%v deleted=%v", client.listCounts, client.deleted)
				}
			})
		})
	}
}

func TestStore_L0RetentionMonitor_Reset(t *testing.T) {
	testL0RetentionMonitor(t, func(t *testing.T, db *DB, client *retentionTestClient, advance func(time.Duration)) {
		advance(30 * time.Second)
		if client.listCounts != [2]int{1, 1} {
			t.Fatalf("idle counts=%v, want [1 1]", client.listCounts)
		}
		if err := db.ResetLocalState(t.Context()); err != nil {
			t.Fatal(err)
		}
		advance(15 * time.Second)
		if client.listCounts != [2]int{2, 2} {
			t.Fatalf("LIST counts after reset=%v, want [2 2]", client.listCounts)
		}
	})
}

func TestDB_EnforceL0RetentionByTime_Cancellation(t *testing.T) {
	for _, operation := range []string{"sweep", "reset"} {
		t.Run(operation, func(t *testing.T) {
			db := NewDB(filepath.Join(t.TempDir(), "db"))
			resume := make(chan struct{})
			client := &retentionTestClient{testReplicaClient: &testReplicaClient{}, l1MaxTXID: 1, listStarted: make(chan struct{}, 2), listResume: resume}
			db.Replica = NewReplicaWithClient(db, client)
			first := make(chan error, 1)
			go func() { first <- db.EnforceL0RetentionByTime(t.Context()) }()
			<-client.listStarted
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() {
				if operation == "reset" {
					done <- db.ResetLocalState(ctx)
				} else {
					done <- db.EnforceL0RetentionByTime(ctx)
				}
			}()
			cancel()
			returned := false
			select {
			case err := <-done:
				returned = true
				if !errors.Is(err, context.Canceled) {
					t.Errorf("canceled %s returned %v", operation, err)
				}
			case <-time.After(time.Second):
				t.Errorf("canceled %s blocked behind active retention", operation)
			}
			close(resume)
			if err := <-first; err != nil {
				t.Error(err)
			}
			if !returned {
				if err := <-done; !errors.Is(err, context.Canceled) {
					t.Errorf("canceled %s returned %v after releasing retention", operation, err)
				}
			}
			if client.listCounts != [2]int{1, 1} {
				t.Fatalf("canceled operation changed retention state: counts=%v", client.listCounts)
			}
		})
	}
}

func TestStore_L0RetentionMonitor_LocalError(t *testing.T) {
	for _, operation := range []string{"stat", "remove"} {
		t.Run(operation, func(t *testing.T) {
			testL0RetentionMonitor(t, func(t *testing.T, db *DB, client *retentionTestClient, advance func(time.Duration)) {
				advance(15 * time.Second)
				db.compactor.CacheSetter(1, &ltx.FileInfo{Level: 1, MinTXID: 1, MaxTXID: 3})
				localPath := db.LTXPath(0, 2, 2)
				metaPath := db.metaPath
				if operation == "stat" {
					client.omitCreatedAt = true
					db.metaPath += "\x00"
				} else {
					if err := os.MkdirAll(localPath, 0700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(filepath.Join(localPath, "blocked"), []byte("blocked"), 0600); err != nil {
						t.Fatal(err)
					}
				}
				if err := db.EnforceL0RetentionByTime(t.Context()); err == nil {
					t.Fatal("local error was not returned")
				}
				if len(client.deleted) != 0 {
					t.Fatal("remote files removed before local cleanup succeeded")
				}
				if operation == "stat" {
					db.metaPath = metaPath
				} else if err := os.Rename(localPath, localPath+".blocked"); err != nil {
					t.Fatal(err)
				}
				advance(15 * time.Second)
				if client.listCounts[0] != 3 || len(client.deleted) != 1 || client.deleted[0].MaxTXID != 2 {
					t.Fatalf("local failure was not retried: counts=%v deleted=%v", client.listCounts, client.deleted)
				}
				advance(15 * time.Second)
				if client.listCounts[0] != 3 {
					t.Fatal("successful retry did not resume idle delay")
				}
			})
		})
	}
}

func TestDB_Compact_ReturnsL0RetentionError(t *testing.T) {
	ctx := t.Context()
	db := NewDB(filepath.Join(t.TempDir(), "db"))
	db.MonitorInterval = 0
	db.L0Retention = time.Nanosecond
	failure := errors.New("remote deletion failed")
	client := &retentionTestClient{testReplicaClient: &testReplicaClient{dir: t.TempDir()}, useFiles: true, deleteErr: failure}
	db.Replica = NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	sqldb, err := sql.Open("sqlite", db.Path())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := sqldb.Close(); err != nil {
			t.Error(err)
		}
	}()
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER)`); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if _, err := sqldb.Exec(`INSERT INTO t VALUES (?)`, i); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Compact(ctx, 1); !errors.Is(err, failure) {
		t.Fatalf("compaction error=%v, want %v", err, failure)
	}
}

func TestDB_SyncExternalWALResetTakesBoundarySnapshot(t *testing.T) {
	for _, mode := range []string{CheckpointModeTruncate, CheckpointModeRestart} {
		t.Run(mode, func(t *testing.T) {
			db, sqldb := newWALResetTestDB(t)
			ctx := t.Context()
			insertWALResetRows(t, sqldb, 80)
			if err := db.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if !db.syncState.syncedToWALEnd {
				t.Fatal("initial sync did not reach WAL end")
			}
			if err := db.releaseReadLock(); err != nil {
				t.Fatal(err)
			}
			insertWALResetRows(t, sqldb, 121)
			var busy, log, checkpointed int
			if err := sqldb.QueryRow(`PRAGMA wal_checkpoint(`+mode+`)`).Scan(&busy, &log, &checkpointed); err != nil {
				t.Fatal(err)
			}
			if busy != 0 || log != checkpointed {
				t.Fatalf("checkpoint: %d,%d,%d", busy, log, checkpointed)
			}
			if _, err := sqldb.Exec(`INSERT INTO heartbeat VALUES (1)`); err != nil {
				t.Fatal(err)
			}
			if err := db.acquireReadLock(ctx); err != nil {
				t.Fatal(err)
			}
			if err := db.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			assertWALResetRestore(t, db, 201)
			pages, commit := walResetLTXPageCount(t, db)
			if pages != int(commit) {
				t.Fatalf("encoded pages=%d, want full database=%d", pages, commit)
			}
		})
	}
}

func newWALResetTestDB(t *testing.T) (*DB, *sql.DB) {
	t.Helper()
	db := NewDB(filepath.Join(t.TempDir(), "db"))
	db.MonitorInterval = 0
	db.CheckpointInterval = 0
	db.MinCheckpointPageN = 100000
	db.TruncatePageN = 1000000
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	sqldb, err := sql.Open("sqlite", db.Path())
	if err != nil {
		t.Fatal(err)
	}
	sqldb.SetMaxOpenConns(1)
	t.Cleanup(func() {
		if err := sqldb.Close(); err != nil {
			t.Error(err)
		}
	})
	if _, err := sqldb.Exec(`PRAGMA journal_mode=wal; PRAGMA wal_autocheckpoint=0; CREATE TABLE data (id INTEGER PRIMARY KEY, value BLOB); CREATE TABLE heartbeat (value INTEGER);`); err != nil {
		t.Fatal(err)
	}
	return db, sqldb
}

func insertWALResetRows(t *testing.T, sqldb *sql.DB, n int) {
	t.Helper()
	for range n {
		if _, err := sqldb.Exec(`INSERT INTO data(value) VALUES (zeroblob(3500))`); err != nil {
			t.Fatal(err)
		}
	}
}

func walResetLTXPageCount(t *testing.T, db *DB) (int, uint32) {
	t.Helper()
	pos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(db.LTXPath(0, pos.TXID, pos.TXID))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	}()
	dec := ltx.NewDecoder(f)
	if err := dec.DecodeHeader(); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, dec.Header().PageSize)
	n := 0
	for {
		var hdr ltx.PageHeader
		if err := dec.DecodePage(&hdr, buf); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		n++
	}
	if err := dec.Close(); err != nil {
		t.Fatal(err)
	}
	return n, dec.Header().Commit
}

func assertWALResetRestore(t *testing.T, db *DB, want int) *sql.DB {
	t.Helper()
	ctx := t.Context()
	if err := db.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "restored.db")
	restored := NewDB(path)
	restored.Replica = NewReplica(restored)
	restored.Replica.Client = db.Replica.Client
	if err := restored.Replica.Restore(ctx, RestoreOptions{OutputPath: path}); err != nil {
		t.Fatal(err)
	}
	sqldb, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := sqldb.Close(); err != nil {
			t.Error(err)
		}
	})
	var integrity string
	if err := sqldb.QueryRow(`PRAGMA integrity_check`).Scan(&integrity); err != nil {
		t.Fatal(err)
	}
	if integrity != "ok" {
		t.Fatalf("integrity_check=%s", integrity)
	}
	var got int
	if err := sqldb.QueryRow(`SELECT count(*) FROM data`).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("restored row count=%d, want %d", got, want)
	}
	var wantHeartbeat int
	if err := db.db.QueryRow(`SELECT count(*) FROM heartbeat`).Scan(&wantHeartbeat); err != nil {
		t.Fatal(err)
	}
	if err := sqldb.QueryRow(`SELECT count(*) FROM heartbeat`).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != wantHeartbeat {
		t.Fatalf("restored heartbeat count=%d, want %d", got, wantHeartbeat)
	}
	return sqldb
}

func TestDB_PassiveCheckpointSealedWALStaysIncremental(t *testing.T) {
	db, sqldb := newWALResetTestDB(t)
	insertWALResetRows(t, sqldb, 100)
	ctx := t.Context()
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	insertWALResetRows(t, sqldb, 1)
	before, err := readWALHeader(db.WALPath())
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(ctx, CheckpointModePassive); err != nil {
		t.Fatal(err)
	}
	after, err := readWALHeader(db.WALPath())
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(before[16:24], after[16:24]) {
		t.Fatal("PASSIVE checkpoint did not restart WAL")
	}
	pages, commit := walResetLTXPageCount(t, db)
	if pages >= int(commit) {
		t.Fatalf("encoded pages=%d, want fewer than full database=%d", pages, commit)
	}
	assertWALResetRestore(t, db, 101)
}

func TestVerifyAndSync_DelaysResetSnapshotStateMutationUntilApply(t *testing.T) {
	for _, failure := range []string{"none", "open", "write", "sync", "close", "cancel"} {
		t.Run(failure, func(t *testing.T) {
			db, sqldb := newWALResetTestDB(t)
			ctx := t.Context()
			insertWALResetRows(t, sqldb, 80)
			if err := db.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := db.releaseReadLock(); err != nil {
				t.Fatal(err)
			}
			insertWALResetRows(t, sqldb, 121)
			if _, err := sqldb.Exec(`PRAGMA wal_checkpoint(TRUNCATE); INSERT INTO heartbeat VALUES (1)`); err != nil {
				t.Fatal(err)
			}
			if err := db.acquireReadLock(ctx); err != nil {
				t.Fatal(err)
			}
			db.syncState.truncatePassiveFailed = true
			exec, err := db.newSyncExecutor(ctx)
			if err != nil {
				t.Fatal(err)
			}
			oldState, oldPos, oldL0 := exec.state, exec.pos, db.maxLTXFileInfos.m[0]
			injected := errors.New("snapshot staging failure")
			var wantErr error
			switch failure {
			case "open":
				wantErr = injected
				db.openLTXFile = func(string, int, os.FileMode) (ltxStagingFile, error) { return nil, injected }
			case "write", "sync", "close":
				wantErr = syscall.ENOSPC
				db.openLTXFile = func(string, int, os.FileMode) (ltxStagingFile, error) {
					return &enospcLTXStagingFile{failOp: failure}, nil
				}
			case "cancel":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				defer cancel()
				wantErr = context.Canceled
				db.openLTXFile = func(name string, flag int, perm os.FileMode) (ltxStagingFile, error) {
					cancel()
					return defaultOpenLTXFile(name, flag, perm)
				}
			}
			result, err := db.verifyAndSyncWithExecutor(ctx, false, exec, 0)
			db.openLTXFile = defaultOpenLTXFile
			if wantErr != nil {
				if !errors.Is(err, wantErr) {
					t.Fatalf("error=%v, want %v", err, wantErr)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if exec.state != oldState || exec.pos != oldPos || db.syncState != oldState || *db.pos.value != oldPos || db.maxLTXFileInfos.m[0] != oldL0 {
				t.Fatal("reset snapshot mutated state before apply")
			}
			if wantErr != nil {
				return
			}
			if result.pos == nil || result.pos.TXID != oldPos.TXID+1 {
				t.Fatalf("result position=%v", result.pos)
			}
			exec.applySyncResult(result)
			db.applySyncExecutor(exec, false)
			if db.syncState.truncatePassiveFailed {
				t.Fatal("reset state was not applied")
			}
			pages, commit := walResetLTXPageCount(t, db)
			if pages != int(commit) {
				t.Fatalf("encoded pages=%d, want %d", pages, commit)
			}
			assertWALResetRestore(t, db, 201)
		})
	}
}

func TestDB_VerifyWALResetProof(t *testing.T) {
	for _, name := range []string{"sealed", "missing", "position", "offset", "salt", "later-generation", "overwritten-frame"} {
		t.Run(name, func(t *testing.T) {
			db, sqldb := newWALResetTestDB(t)
			ctx := t.Context()
			insertWALResetRows(t, sqldb, 80)
			if err := db.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			exec, err := db.newSyncExecutor(ctx)
			if err != nil {
				t.Fatal(err)
			}
			tx, err := db.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := rollback(tx); err != nil {
					t.Error(err)
				}
			}()
			if _, err := tx.Exec(`INSERT INTO _litestream_lock (id) VALUES (1)`); err != nil {
				t.Fatal(err)
			}
			result, err := db.verifyAndSyncWithExecutor(ctx, true, exec, 0)
			if err != nil {
				t.Fatal(err)
			}
			exec.applySyncResult(result)
			sealed, err := db.verifyWithExecutor(ctx, exec, nil)
			if err != nil {
				t.Fatal(err)
			}
			if sealed.snapshotting {
				t.Fatal("sealed WAL requires snapshot")
			}
			proof := &walResetProof{pos: exec.pos, offset: sealed.offset, salt1: sealed.salt1, salt2: sealed.salt2}
			if _, _, err := db.execCheckpoint(ctx, CheckpointModePassive); err != nil {
				t.Fatal(err)
			}
			if err := rollback(tx); err != nil {
				t.Fatal(err)
			}
			if _, err := sqldb.Exec(`INSERT INTO heartbeat VALUES (1)`); err != nil {
				t.Fatal(err)
			}
			switch name {
			case "missing":
				proof = nil
			case "position":
				proof.pos.TXID++
			case "offset":
				proof.offset += int64(db.pageSize + WALFrameHeaderSize)
			case "salt":
				proof.salt2++
			case "overwritten-frame":
				tx, err := sqldb.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := rollback(tx); err != nil {
						t.Error(err)
					}
				}()
				for n := int64(0); n < sealed.offset/int64(db.pageSize); n++ {
					if _, err := tx.Exec(`INSERT INTO heartbeat VALUES (zeroblob(3500))`); err != nil {
						t.Fatal(err)
					}
				}
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
			case "later-generation":
				if err := db.releaseReadLock(); err != nil {
					t.Fatal(err)
				}
				if _, err := sqldb.Exec(`PRAGMA wal_checkpoint(RESTART); INSERT INTO heartbeat VALUES (2)`); err != nil {
					t.Fatal(err)
				}
				if err := db.acquireReadLock(ctx); err != nil {
					t.Fatal(err)
				}
			}
			info, err := db.verifyWithExecutor(ctx, exec, proof)
			if err != nil {
				t.Fatal(err)
			}
			if !info.resetWAL {
				t.Fatal("WAL did not reset")
			}
			if want := name != "sealed"; info.snapshotting != want {
				t.Fatalf("snapshotting=%t, want %t", info.snapshotting, want)
			}
		})
	}
}

func TestDB_PassiveCheckpointProofWithPinnedGeneration(t *testing.T) {
	for _, mode := range []string{CheckpointModeTruncate, CheckpointModeRestart} {
		t.Run(mode, func(t *testing.T) {
			db, sqldb := newWALResetTestDB(t)
			ctx := t.Context()
			insertWALResetRows(t, sqldb, 80)
			if err := db.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			reader, err := db.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := rollback(reader); err != nil {
					t.Error(err)
				}
			}()
			var count int
			if err := reader.QueryRow(`SELECT count(*) FROM data`).Scan(&count); err != nil {
				t.Fatal(err)
			}
			exec, err := db.newSyncExecutor(ctx)
			if err != nil {
				t.Fatal(err)
			}
			barrier, err := db.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := rollback(barrier); err != nil {
					t.Error(err)
				}
			}()
			if _, err := barrier.Exec(`INSERT INTO _litestream_lock (id) VALUES (1)`); err != nil {
				t.Fatal(err)
			}
			result, err := db.verifyAndSyncWithExecutor(ctx, true, exec, 0)
			if err != nil {
				t.Fatal(err)
			}
			exec.applySyncResult(result)
			sealed, err := db.verifyWithExecutor(ctx, exec, nil)
			if err != nil {
				t.Fatal(err)
			}
			proof := &walResetProof{pos: exec.pos, offset: sealed.offset, salt1: sealed.salt1, salt2: sealed.salt2}
			if _, _, err := db.execCheckpoint(ctx, CheckpointModePassive); err != nil {
				t.Fatal(err)
			}
			if err := rollback(barrier); err != nil {
				t.Fatal(err)
			}
			insertWALResetRows(t, sqldb, 121)
			header, err := readWALHeader(db.WALPath())
			if err != nil {
				t.Fatal(err)
			}
			if binary.BigEndian.Uint32(header[16:]) != sealed.salt1 {
				t.Fatal("reader did not pin source generation")
			}
			if err := rollback(reader); err != nil {
				t.Fatal(err)
			}
			if err := db.releaseReadLock(); err != nil {
				t.Fatal(err)
			}
			if _, err := sqldb.Exec(`PRAGMA wal_checkpoint(` + mode + `); INSERT INTO heartbeat VALUES (1)`); err != nil {
				t.Fatal(err)
			}
			if err := db.acquireReadLock(ctx); err != nil {
				t.Fatal(err)
			}
			result, err = db.verifyAndSyncWithProof(ctx, true, exec, 0, proof)
			if err != nil {
				t.Fatal(err)
			}
			exec.applySyncResult(result)
			db.applySyncExecutor(exec, false)
			assertWALResetRestore(t, db, 201)
		})
	}
}

func TestDB_ReadLockSurvivesCallerCancellation(t *testing.T) {
	db, _ := newWALResetTestDB(t)
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := db.releaseReadLock(); err != nil {
		t.Fatal(err)
	}
	db.db.SetMaxOpenConns(1)
	defer db.db.SetMaxOpenConns(0)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := db.acquireReadLock(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	waitCtx, cancelWait := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancelWait()
	conn, err := db.db.Conn(waitCtx)
	if conn != nil {
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("read transaction released its connection after caller cancellation: %v", err)
	}
}

func TestDB_SyncReacquiresReadLockAfterCheckpointError(t *testing.T) {
	db, sqldb := newWALResetTestDB(t)
	insertWALResetRows(t, sqldb, 80)
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`DROP TABLE _litestream_seq`); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.execCheckpoint(context.Background(), CheckpointModePassive); err == nil {
		t.Fatal("expected checkpoint reacquire error with missing _litestream_seq")
	}
	if db.rtx != nil {
		t.Fatal("failed checkpoint unexpectedly reacquired read lock")
	}
	if _, err := sqldb.Exec(`CREATE TABLE _litestream_seq (id INTEGER PRIMARY KEY, seq INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if db.rtx == nil {
		t.Fatal("sync proceeded without reacquiring read lock")
	}
}

func TestDB_WALResetSnapshotConsistentWithCompetingCheckpoint(t *testing.T) {
	for _, name := range []string{"caller-canceled", "fully-checkpointed"} {
		t.Run(name, func(t *testing.T) {
			db, sqldb := newWALResetTestDB(t)
			ctx := t.Context()
			insertWALResetRows(t, sqldb, 80)
			if err := db.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := db.releaseReadLock(); err != nil {
				t.Fatal(err)
			}
			insertWALResetRows(t, sqldb, 121)
			if _, err := sqldb.Exec(`PRAGMA wal_checkpoint(TRUNCATE); INSERT INTO heartbeat VALUES (1)`); err != nil {
				t.Fatal(err)
			}
			if name == "fully-checkpointed" {
				if _, err := sqldb.Exec(`PRAGMA wal_checkpoint(PASSIVE)`); err != nil {
					t.Fatal(err)
				}
			}
			readCtx, cancelRead := context.WithCancel(ctx)
			defer cancelRead()
			if err := db.acquireReadLock(readCtx); err != nil {
				t.Fatal(err)
			}
			if name == "caller-canceled" {
				cancelRead()
			}
			attempted := false
			var checkpointBusy int
			db.openLTXFile = func(name string, flag int, perm os.FileMode) (ltxStagingFile, error) {
				attempted = true
				tx, err := sqldb.Begin()
				if err != nil {
					return nil, err
				}
				if _, err := tx.Exec(`UPDATE data SET value='late' WHERE id=1; UPDATE heartbeat SET value=2`); err != nil {
					rollbackErr := rollback(tx)
					if !isSQLiteBusyError(err) {
						return nil, errors.Join(err, rollbackErr)
					}
					if rollbackErr != nil {
						return nil, rollbackErr
					}
				} else if err := tx.Commit(); err != nil {
					return nil, err
				}
				var busy, log, checkpointed int
				if err := sqldb.QueryRow(`PRAGMA wal_checkpoint(RESTART)`).Scan(&busy, &log, &checkpointed); err != nil {
					return nil, err
				}
				checkpointBusy = busy
				return defaultOpenLTXFile(name, flag, perm)
			}
			err := db.Sync(ctx)
			db.openLTXFile = defaultOpenLTXFile
			if err != nil {
				t.Fatal(err)
			}
			if !attempted {
				t.Fatal("snapshot staging was not reached")
			}
			restored := assertWALResetRestore(t, db, 201)
			var size, heartbeat int
			if err := restored.QueryRow(`SELECT length(value) FROM data WHERE id=1`).Scan(&size); err != nil {
				t.Fatal(err)
			}
			if err := restored.QueryRow(`SELECT value FROM heartbeat`).Scan(&heartbeat); err != nil {
				t.Fatal(err)
			}
			if size != 3500 || heartbeat != 1 {
				t.Fatalf("mixed snapshot: data size=%d, heartbeat=%d, checkpoint busy=%d", size, heartbeat, checkpointBusy)
			}
			if checkpointBusy != 1 {
				t.Fatalf("competing checkpoint busy=%d, want 1", checkpointBusy)
			}
		})
	}
}

func TestDB_WALResetAfterReopen(t *testing.T) {
	for _, mode := range []string{CheckpointModeTruncate, CheckpointModeRestart} {
		t.Run(mode, func(t *testing.T) {
			db, sqldb := newWALResetTestDB(t)
			ctx := t.Context()
			insertWALResetRows(t, sqldb, 80)
			if err := db.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			exec, err := db.newSyncExecutor(ctx)
			if err != nil {
				t.Fatal(err)
			}
			barrier, err := db.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := rollback(barrier); err != nil {
					t.Error(err)
				}
			}()
			if _, err := barrier.Exec(`INSERT INTO _litestream_lock (id) VALUES (1)`); err != nil {
				t.Fatal(err)
			}
			result, err := db.verifyAndSyncWithExecutor(ctx, true, exec, 0)
			if err != nil {
				t.Fatal(err)
			}
			exec.applySyncResult(result)
			sealed, err := db.verifyWithExecutor(ctx, exec, nil)
			if err != nil {
				t.Fatal(err)
			}
			if sealed.snapshotting {
				t.Fatal("source generation was not sealed")
			}
			if err := rollback(barrier); err != nil {
				t.Fatal(err)
			}
			closeCtx, cancel := context.WithCancel(ctx)
			cancel()
			if err := db.Close(closeCtx); !errors.Is(err, context.Canceled) {
				t.Fatalf("close error=%v, want cancellation", err)
			}
			insertWALResetRows(t, sqldb, 121)
			if _, err := sqldb.Exec(`PRAGMA wal_checkpoint(` + mode + `); INSERT INTO heartbeat VALUES (1)`); err != nil {
				t.Fatal(err)
			}
			reopened := NewDB(db.Path())
			reopened.MonitorInterval = 0
			reopened.CheckpointInterval = 0
			reopened.MinCheckpointPageN = db.MinCheckpointPageN
			reopened.TruncatePageN = db.TruncatePageN
			reopened.Replica = NewReplica(reopened)
			reopened.Replica.Client = db.Replica.Client
			reopened.Replica.MonitorEnabled = false
			if err := reopened.Open(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := reopened.Close(context.Background()); err != nil {
					t.Error(err)
				}
			})
			if err := reopened.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			pages, commit := walResetLTXPageCount(t, reopened)
			if pages != int(commit) {
				t.Fatalf("encoded pages=%d, want %d", pages, commit)
			}
			assertWALResetRestore(t, reopened, 201)
		})
	}
}

func TestDB_SyncSnapshotsWhenWALResetsAfterVerification(t *testing.T) {
	db, sqldb := newWALResetTestDB(t)
	ctx := t.Context()
	insertWALResetRows(t, sqldb, 80)
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.releaseReadLock(); err != nil {
		t.Fatal(err)
	}
	insertWALResetRows(t, sqldb, 121)
	if _, err := sqldb.Exec(`PRAGMA wal_checkpoint(PASSIVE)`); err != nil {
		t.Fatal(err)
	}
	exec, err := db.newSyncExecutor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	info, err := db.verifyWithExecutor(ctx, exec, nil)
	if err != nil {
		t.Fatal(err)
	}
	if info.snapshotting {
		t.Fatal("WAL unexpectedly reset before verification")
	}
	tx, err := sqldb.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := rollback(tx); err != nil {
			t.Error(err)
		}
	}()
	for n := int64(0); n < info.offset/int64(db.pageSize); n++ {
		if _, err := tx.Exec(`INSERT INTO heartbeat VALUES (zeroblob(3500))`); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	result, err := db.sync(ctx, false, exec, info, 0)
	if err != nil {
		t.Fatal(err)
	}
	exec.applySyncResult(result)
	db.applySyncExecutor(exec, false)
	assertWALResetRestore(t, db, 201)
	pages, commit := walResetLTXPageCount(t, db)
	if pages != int(commit) {
		t.Fatalf("encoded pages=%d, want full database=%d", pages, commit)
	}
}

func TestDB_SyncRejectsWALResetDuringPageCopy(t *testing.T) {
	db, sqldb := newWALResetTestDB(t)
	ctx := t.Context()
	insertWALResetRows(t, sqldb, 80)
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.releaseReadLock(); err != nil {
		t.Fatal(err)
	}
	insertWALResetRows(t, sqldb, 121)
	if _, err := sqldb.Exec(`PRAGMA wal_checkpoint(PASSIVE)`); err != nil {
		t.Fatal(err)
	}
	before, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	oldState := db.syncState
	walSize, err := db.walFileSize()
	if err != nil {
		t.Fatal(err)
	}
	attempted := false
	db.openLTXFile = func(name string, flag int, perm os.FileMode) (ltxStagingFile, error) {
		attempted = true
		tx, err := sqldb.Begin()
		if err != nil {
			return nil, err
		}
		defer func() {
			if err := rollback(tx); err != nil {
				t.Error(err)
			}
		}()
		for n := int64(0); n < walSize/int64(db.pageSize); n++ {
			if _, err := tx.Exec(`INSERT INTO heartbeat VALUES (zeroblob(3500))`); err != nil {
				return nil, err
			}
		}
		if err := tx.Commit(); err != nil {
			return nil, err
		}
		return defaultOpenLTXFile(name, flag, perm)
	}
	err = db.Sync(ctx)
	db.openLTXFile = defaultOpenLTXFile
	if !attempted {
		t.Fatal("page-copy interleaving was not reached")
	}
	if err == nil || !strings.Contains(err.Error(), "wal changed while copying pages") {
		t.Fatalf("sync error=%v, want WAL change detection", err)
	}
	after, posErr := db.Pos()
	if posErr != nil {
		t.Fatal(posErr)
	}
	if after != before || db.syncState != oldState {
		t.Fatal("failed page copy published sync state")
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	assertWALResetRestore(t, db, 201)
}

func TestDB_PassiveCheckpoint_AppWriteBeforeSeqBump(t *testing.T) {
	for _, journalLimit := range []int64{-1, 0, 16384} {
		t.Run(fmt.Sprintf("JournalLimit=%d", journalLimit), func(t *testing.T) {
			for _, tt := range []struct {
				name         string
				walRows      int
				hook         func(t *testing.T, db *DB, app *sql.DB)
				wantSnapshot bool
			}{
				{"WriteWithinOldWAL", 20, func(t *testing.T, db *DB, app *sql.DB) {
					mustExecApp(t, app, `INSERT INTO t (data) VALUES (x'02')`)
				}, false},
				{"WriteOverwritesOldWAL", 1, func(t *testing.T, db *DB, app *sql.DB) {
					mustExecApp(t, app, `INSERT INTO t (data) SELECT randomblob(4000) FROM t LIMIT 20`)
				}, false},
				{"ReaderReplacedSnapshots", 20, func(t *testing.T, db *DB, app *sql.DB) {
					mustExecApp(t, app, `INSERT INTO t (data) VALUES (x'02')`)
					if err := db.releaseReadLock(); err != nil {
						t.Fatal(err)
					}
					if err := db.acquireReadLock(context.Background()); err != nil {
						t.Fatal(err)
					}
				}, true},
				{"SecondRestartSnapshots", 1, func(t *testing.T, db *DB, app *sql.DB) {
					mustExecApp(t, app, `INSERT INTO t (data) SELECT randomblob(4000) FROM t LIMIT 20`)
					if err := db.releaseReadLock(); err != nil {
						t.Fatal(err)
					}
					mustExecApp(t, app, `PRAGMA wal_checkpoint(PASSIVE)`)
					mustExecApp(t, app, `INSERT INTO t (data) SELECT randomblob(4000) FROM t LIMIT 5`)
					if err := db.acquireReadLock(context.Background()); err != nil {
						t.Fatal(err)
					}
				}, true},
			} {
				t.Run(tt.name, func(t *testing.T) {
					ctx := t.Context()
					dbPath := filepath.Join(t.TempDir(), "db")
					var logs bytes.Buffer
					db := NewDB(dbPath)
					db.Logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
					db.MonitorInterval, db.CheckpointInterval = 0, 0
					db.Replica = NewReplica(db)
					db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
					db.Replica.MonitorEnabled = false
					if err := db.Open(); err != nil {
						t.Fatal(err)
					}
					defer func() { _ = db.Close(ctx) }()

					app, err := sql.Open("sqlite", dbPath)
					if err != nil {
						t.Fatal(err)
					}
					defer app.Close()
					app.SetMaxOpenConns(1)
					mustExecApp(t, app, `PRAGMA wal_autocheckpoint = 0`)
					mustExecApp(t, app, fmt.Sprintf("PRAGMA journal_size_limit=%d", journalLimit))
					mustExecApp(t, app, `PRAGMA busy_timeout = 5000`)
					mustExecApp(t, app, `CREATE TABLE t (id INTEGER PRIMARY KEY, data BLOB)`)
					for range 50 {
						mustExecApp(t, app, `INSERT INTO t (data) VALUES (randomblob(500))`)
					}
					if err := db.Sync(ctx); err != nil {
						t.Fatal(err)
					}
					if err := db.Checkpoint(ctx, CheckpointModePassive); err != nil {
						t.Fatal(err)
					}
					for range tt.walRows {
						mustExecApp(t, app, `INSERT INTO t (data) VALUES (x'01')`)
					}
					if err := db.Sync(ctx); err != nil {
						t.Fatal(err)
					}

					db.afterPassiveBarrierRelease = func() {
						db.afterPassiveBarrierRelease = nil
						tt.hook(t, db, app)
					}
					logs.Reset()
					if err := db.Checkpoint(ctx, CheckpointModePassive); err != nil {
						t.Fatal(err)
					}
					if err := db.Sync(ctx); err != nil {
						t.Fatal(err)
					}
					if got := strings.Contains(logs.String(), "snap=true"); got != tt.wantSnapshot {
						t.Fatalf("snapshot=%v, want %v\n%s", got, tt.wantSnapshot, logs.String())
					}

					if err := db.Replica.Sync(ctx); err != nil {
						t.Fatal(err)
					}
					opt := NewRestoreOptions()
					opt.OutputPath = filepath.Join(t.TempDir(), "restored.db")
					opt.IntegrityCheck = IntegrityCheckFull
					if err := db.Replica.Restore(ctx, opt); err != nil {
						t.Fatal(err)
					}
					restored, err := sql.Open("sqlite", opt.OutputPath)
					if err != nil {
						t.Fatal(err)
					}
					defer restored.Close()
					var want, got int
					if err := app.QueryRow(`SELECT count(*) FROM t`).Scan(&want); err != nil {
						t.Fatal(err)
					}
					if err := restored.QueryRow(`SELECT count(*) FROM t`).Scan(&got); err != nil {
						t.Fatal(err)
					}
					if got != want {
						t.Fatalf("restored %d rows, want %d", got, want)
					}
				})
			}
		})
	}
}

func mustExecApp(t *testing.T, db *sql.DB, query string) {
	t.Helper()
	if _, err := db.Exec(query); err != nil {
		t.Fatal(err)
	}
}

func TestDB_WALResetWhileStoppedWithStaleFrame(t *testing.T) {
	for _, limit := range []string{"-1", "0"} {
		t.Run(limit, func(t *testing.T) {
			ctx := t.Context()
			db, app := newWALResetTestDB(t)
			insertWALResetRows(t, app, 80)
			if err := db.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(ctx); err != nil {
				t.Fatal(err)
			}
			old, err := os.ReadFile(db.WALPath())
			if err != nil {
				t.Fatal(err)
			}
			pos, err := db.Pos()
			if err != nil {
				t.Fatal(err)
			}
			f, err := os.Open(db.LTXPath(0, pos.TXID, pos.TXID))
			if err != nil {
				t.Fatal(err)
			}
			dec := ltx.NewDecoder(f)
			err = dec.DecodeHeader()
			if closeErr := f.Close(); err != nil || closeErr != nil {
				t.Fatal(errors.Join(err, closeErr))
			}
			offset := dec.Header().WALOffset + dec.Header().WALSize
			frameSize := int64(db.pageSize + WALFrameHeaderSize)
			mustExecApp(t, app, "PRAGMA journal_size_limit="+limit)
			mustExecApp(t, app, `PRAGMA wal_checkpoint(PASSIVE)`)
			mustExecApp(t, app, `BEGIN; WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<121) INSERT INTO data(value) SELECT zeroblob(3500) FROM n; COMMIT`)
			for i := range 5 {
				mustExecApp(t, app, `PRAGMA wal_checkpoint(PASSIVE)`)
				mustExecApp(t, app, fmt.Sprintf(`INSERT INTO heartbeat VALUES (zeroblob(%d))`, 600000+i*20000))
			}
			current, err := os.ReadFile(db.WALPath())
			if err != nil {
				t.Fatal(err)
			}
			stale := int64(len(current)) >= offset && bytes.Equal(old[offset-frameSize:offset], current[offset-frameSize:offset])
			t.Logf("limit=%s old_size=%d new_size=%d offset=%d salt_delta=%d stale_frame=%v", limit, len(old), len(current), offset, binary.BigEndian.Uint32(current[16:20])-binary.BigEndian.Uint32(old[16:20]), stale)
			if limit == "-1" && !stale {
				t.Fatal("reproducer did not retain saved frame")
			}
			reopened := NewDB(db.Path())
			reopened.MonitorInterval = 0
			reopened.CheckpointInterval = 0
			reopened.MinCheckpointPageN = 100000
			reopened.TruncatePageN = 1000000
			reopened.Replica = NewReplica(reopened)
			reopened.Replica.Client = db.Replica.Client
			reopened.Replica.MonitorEnabled = false
			if err := reopened.Open(); err != nil {
				t.Fatal(err)
			}
			defer reopened.Close(ctx)
			if err := reopened.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			assertWALResetRestore(t, reopened, 201)
		})
	}
}

func TestDB_ReadMarkZeroPermitsOneWALRestart(t *testing.T) {
	ctx := t.Context()
	db, app := newWALResetTestDB(t)
	insertWALResetRows(t, app, 80)
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.releaseReadLock(); err != nil {
		t.Fatal(err)
	}
	mustExecApp(t, app, `PRAGMA wal_checkpoint(PASSIVE)`)
	if err := db.acquireReadLock(ctx); err != nil {
		t.Fatal(err)
	}
	before, err := readWALHeader(db.WALPath())
	if err != nil {
		t.Fatal(err)
	}
	mustExecApp(t, app, `INSERT INTO heartbeat VALUES (1)`)
	after, err := readWALHeader(db.WALPath())
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(before[16:24], after[16:24]) {
		t.Fatal("expected restart with reader held")
	}
	insertWALResetRows(t, app, 5)
	var busy, log, backfill int
	if err := app.QueryRow(`PRAGMA wal_checkpoint(PASSIVE)`).Scan(&busy, &log, &backfill); err != nil {
		t.Fatal(err)
	}
	t.Logf("reader permits first restart; subsequent checkpoint=%d,%d,%d", busy, log, backfill)
	if backfill != 0 {
		t.Fatal("read-mark zero did not prevent backfill")
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	assertWALResetRestore(t, db, 85)
}

func TestDB_PassiveCheckpointReclaimsWAL(t *testing.T) {
	for _, pageN := range []int{16, -1} {
		t.Run(fmt.Sprintf("TruncatePages=%d", pageN), func(t *testing.T) {
			db, app := newWALResetTestDB(t)
			db.TruncatePageN = pageN
			mustExecApp(t, app, `PRAGMA journal_size_limit=16384`)
			insertWALResetRows(t, app, 80)
			before, err := os.Stat(db.WALPath())
			if err != nil {
				t.Fatal(err)
			}
			if err := db.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			if pageN < 0 {
				if err := db.Checkpoint(t.Context(), CheckpointModePassive); err != nil {
					t.Fatal(err)
				}
			}
			after, err := os.Stat(db.WALPath())
			if err != nil {
				t.Fatal(err)
			}
			if pageN > 0 {
				limit := calcWALSize(uint32(db.pageSize), uint32(pageN))
				if before.Size() <= limit || after.Size() > limit {
					t.Fatalf("physical WAL size before=%d after=%d limit=%d", before.Size(), after.Size(), limit)
				}
				pages, commit := walResetLTXPageCount(t, db)
				if pages >= int(commit) {
					t.Fatalf("checkpoint encoded %d/%d pages", pages, commit)
				}
			} else if after.Size() < before.Size() {
				t.Fatalf("disabled limit shrank WAL size: %d to %d", before.Size(), after.Size())
			}
			var conns []*sql.Conn
			defer func() {
				for _, conn := range conns {
					if err := conn.Close(); err != nil {
						t.Error(err)
					}
				}
			}()
			for i := range 3 {
				conn, err := db.db.Conn(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				conns = append(conns, conn)
				var limit int64
				if err := conn.QueryRowContext(t.Context(), "PRAGMA journal_size_limit").Scan(&limit); err != nil {
					t.Fatal(err)
				}
				if limit != -1 {
					t.Fatalf("connection %d retained journal limit %d", i, limit)
				}
			}
			pos, err := db.Pos()
			if err != nil {
				t.Fatal(err)
			}
			for range 3 {
				if err := db.Sync(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			next, err := db.Pos()
			if err != nil {
				t.Fatal(err)
			}
			if next != pos {
				t.Fatalf("idle sync advanced position: %s to %s", pos, next)
			}
			assertWALResetRestore(t, db, 80)
		})
	}
}

func TestDB_OpenReturnsLocalInitializationError(t *testing.T) {
	t.Run("PathIsDirectory", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "db")
		if err := os.Mkdir(path, 0755); err != nil {
			t.Fatal(err)
		}
		db := NewDB(path)
		db.MonitorInterval = 0
		db.Replica = NewReplicaWithClient(db, &testReplicaClient{dir: t.TempDir()})
		if err := db.Open(); err == nil {
			t.Fatal("expected local initialization error")
		}
		if db.db != nil || db.f != nil || db.rtx != nil || db.opened || db.PageSize() != 0 {
			t.Fatal("failed Open retained local resources")
		}
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("MetaPathBlockedResetsPageSize", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "db")
		sqldb, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sqldb.Exec(`PRAGMA journal_mode = wal; CREATE TABLE t (id INT);`); err != nil {
			_ = sqldb.Close()
			t.Fatal(err)
		}
		if err := sqldb.Close(); err != nil {
			t.Fatal(err)
		}

		db := NewDB(path)
		db.MonitorInterval = 0
		db.Replica = NewReplicaWithClient(db, &testReplicaClient{dir: t.TempDir()})
		// Block MkdirAll(db.metaPath) with a regular file so initLocal fails after reading PRAGMA page_size.
		if err := os.WriteFile(db.MetaPath(), []byte("not-a-dir"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := db.Open(); err == nil {
			t.Fatal("expected local initialization error when metaPath is blocked")
		}
		if db.db != nil || db.f != nil || db.rtx != nil || db.opened || db.PageSize() != 0 {
			t.Fatalf("failed Open retained local state: db=%v f=%v rtx=%v opened=%v pageSize=%d", db.db != nil, db.f != nil, db.rtx != nil, db.opened, db.PageSize())
		}
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestDB_SequenceWriteFailureRestoresJournalLimit(t *testing.T) {
	db, app := newWALResetTestDB(t)
	db.BusyTimeout = time.Millisecond
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	tx, err := app.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := rollback(tx); err != nil {
			t.Error(err)
		}
	}()
	if _, err := tx.ExecContext(t.Context(), "INSERT INTO heartbeat VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	if err := db.bumpLitestreamSeq(t.Context()); !isSQLiteBusyError(err) {
		t.Fatalf("sequence write error=%v, want SQLITE_BUSY", err)
	}
	conn, err := db.db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var limit int64
	if err := conn.QueryRowContext(t.Context(), "PRAGMA journal_size_limit").Scan(&limit); err != nil {
		t.Fatal(err)
	}
	if limit != -1 {
		t.Fatalf("failed sequence write left journal_size_limit=%d", limit)
	}
}

func TestDB_SnapshotRejectsResetAfterFailedCheckpoint(t *testing.T) {
	db, app := newWALResetTestDB(t)
	insertWALResetRows(t, app, 80)
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	before, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	db.afterPassiveBarrierRelease = func() {
		db.afterPassiveBarrierRelease = nil
		mustExecApp(t, app, "UPDATE data SET value=x'1234' WHERE id=1")
		cancel()
	}
	if err := db.Checkpoint(ctx, CheckpointModePassive); !errors.Is(err, context.Canceled) {
		t.Fatalf("checkpoint error=%v, want cancellation", err)
	}
	after, err := db.Pos()
	if err != nil || after != before {
		t.Fatalf("checkpoint position=%s, want %s: %v", after, before, err)
	}
	_, r, err := db.SnapshotReader(t.Context())
	if r != nil {
		_ = r.Close()
	}
	if _, ok := errors.AsType[*DBNotReadyError](err); !ok {
		t.Fatalf("snapshot error=%v, want unverified boundary rejection", err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Snapshot(t.Context()); err != nil {
		t.Fatal(err)
	}
	restored := assertWALResetRestore(t, db, 80)
	var value string
	if err := restored.QueryRow("SELECT hex(value) FROM data WHERE id=1").Scan(&value); err != nil {
		t.Fatal(err)
	}
	if value != "1234" {
		t.Fatalf("restored value=%s, want 1234", value)
	}
}

func TestDB_SnapshotRejectsMissingReadLock(t *testing.T) {
	db, app := newWALResetTestDB(t)
	insertWALResetRows(t, app, 80)
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.releaseReadLock(); err != nil {
		t.Fatal(err)
	}
	_, r, err := db.SnapshotReader(t.Context())
	if r != nil {
		_ = r.Close()
	}
	if _, ok := errors.AsType[*DBNotReadyError](err); !ok {
		t.Fatalf("snapshot error=%v, want missing reader rejection", err)
	}
}

func TestDB_SnapshotRejectsWALGenerationChange(t *testing.T) {
	for _, phase := range []string{"before-copy", "during-copy"} {
		t.Run(phase, func(t *testing.T) {
			db, app := newWALResetTestDB(t)
			insertWALResetRows(t, app, 80)
			mustExecApp(t, app, "UPDATE data SET value=randomblob(3500)")
			if err := db.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := db.releaseReadLock(); err != nil {
				t.Fatal(err)
			}
			mustExecApp(t, app, "PRAGMA wal_checkpoint(PASSIVE)")
			if err := db.acquireReadLock(t.Context()); err != nil {
				t.Fatal(err)
			}
			pos, err := db.snapshotPosition(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer pos.close()
			if phase == "before-copy" {
				mustExecApp(t, app, "UPDATE data SET value=randomblob(3500)")
			}
			r, err := db.snapshotReader(t.Context(), pos)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			if phase == "during-copy" {
				hdr := make([]byte, ltx.HeaderSize)
				if _, err := io.ReadFull(r, hdr); err != nil {
					t.Fatal(err)
				}
				mustExecApp(t, app, "UPDATE data SET value=randomblob(3500)")
			}
			if _, err := io.Copy(io.Discard, r); err == nil || !strings.Contains(err.Error(), "wal changed") {
				t.Fatalf("snapshot copy error=%v, want generation change rejection", err)
			}
		})
	}
}

func TestDB_PassiveCheckpointFullBackfillProofUsesSealedOffset(t *testing.T) {
	db, app := newWALResetTestDB(t)
	ctx := t.Context()
	insertWALResetRows(t, app, 40)
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Simulate post-restart state where the latest LTX matches the WAL end
	// (no new WAL pages to sync) and in-memory lastSyncedWALOffset is 0.
	db.syncState.lastSyncedWALOffset = 0
	db.afterPassiveBarrierRelease = func() {
		// Overwrite more frames than the old WAL so only the full-backfill
		// proof can keep the post-checkpoint sync incremental.
		insertWALResetRows(t, app, 60)
	}
	defer func() { db.afterPassiveBarrierRelease = nil }()

	if err := db.Checkpoint(ctx, CheckpointModePassive); err != nil {
		t.Fatal(err)
	}
	pages, commit := walResetLTXPageCount(t, db)
	if pages >= int(commit) {
		t.Fatalf("encoded pages=%d, commit=%d; expected incremental LTX, not full snapshot", pages, commit)
	}
	assertWALResetRestore(t, db, 100)
}

func TestDB_NewEncoderSpills(t *testing.T) {
	db := NewDB(filepath.Join(t.TempDir(), "db"))
	if err := os.MkdirAll(db.MetaPath(), 0700); err != nil {
		t.Fatal(err)
	}
	db.MonitorInterval = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if db.compactor.SpillDir != db.MetaPath() {
		t.Fatal("compaction spill directory must be configured before the first sync")
	}
	enc, err := db.newEncoder(io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := enc.Cleanup(); err != nil {
			t.Error(err)
		}
	})
	enc.SetSpillThreshold(1)
	if err := enc.EncodeHeader(ltx.Header{Version: ltx.Version, Flags: ltx.HeaderFlagNoChecksum, PageSize: 512, Commit: 3, MinTXID: 1, MaxTXID: 1}); err != nil {
		t.Fatal(err)
	}
	for pgno := uint32(1); pgno <= 3; pgno++ {
		if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, make([]byte, 512)); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := os.ReadDir(db.MetaPath())
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) == 0 {
		t.Fatal("encoder did not spill into database metadata directory")
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	entries, err = os.ReadDir(db.MetaPath())
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("encoder left %d spill files after close", len(entries))
	}
}

func TestDB_SnapshotReaderSpillCleanupError(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fault injection renames an open spill file")
	}
	db := NewDB(filepath.Join(t.TempDir(), "db"))
	db.pageSize = 512
	if err := os.MkdirAll(db.MetaPath(), 0700); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(db.Path())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	}()
	db.f = f
	if err := f.Truncate(int64(ltx.DefaultSpillThreshold+64) * 512); err != nil {
		t.Fatal(err)
	}
	hdr := make([]byte, WALHeaderSize)
	binary.BigEndian.PutUint32(hdr, 0x377f0682)
	binary.BigEndian.PutUint32(hdr[4:], 3007000)
	binary.BigEndian.PutUint32(hdr[8:], 512)
	c1, c2 := WALChecksum(binary.LittleEndian, 0, 0, hdr[:24])
	binary.BigEndian.PutUint32(hdr[24:], c1)
	binary.BigEndian.PutUint32(hdr[28:], c2)
	if err := os.WriteFile(db.WALPath(), hdr, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	db.chkMu.RLock()
	r, err := db.snapshotReader(ctx, &snapshotReadPosition{db: db, f: f, pageSize: 512, walEndOffset: WALHeaderSize, pos: ltx.Pos{TXID: 1}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := r.Close(); err != nil && !strings.Contains(err.Error(), "cleanup snapshot encoder") {
			t.Error(err)
		}
	}()
	dec := ltx.NewDecoder(r)
	if err := dec.DecodeHeader(); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 512)
	for range ltx.DefaultSpillThreshold + 1 {
		var ph ltx.PageHeader
		if err := dec.DecodePage(&ph, data); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := filepath.Glob(filepath.Join(db.MetaPath(), ".ltx-page-index-*.tmp"))
	if err != nil || len(entries) != 1 {
		t.Fatalf("expected spill file: %v %v", entries, err)
	}
	if err := os.Rename(entries[0], entries[0]+".saved"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(entries[0], 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(entries[0], "block-removal"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	cancel()
	_, err = io.Copy(io.Discard, r)
	if !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "cleanup") {
		t.Fatalf("expected cancellation and spill cleanup error, got %v", err)
	}
	if err := r.Close(); err == nil || !strings.Contains(err.Error(), "cleanup snapshot encoder") {
		t.Fatalf("reader close hid spill cleanup error: %v", err)
	}
}

func TestDB_CloseSkipsCheckpoint(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db")
	client := &testReplicaClient{dir: t.TempDir()}

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal; CREATE TABLE t (id INTEGER PRIMARY KEY, data BLOB);`); err != nil {
		t.Fatal(err)
	}

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.CheckpointInterval = 0
	db.MinCheckpointPageN = 2
	db.ShutdownSyncTimeout = time.Second
	db.ShutdownSyncInterval = 10 * time.Millisecond
	db.Replica = NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	for range 10 {
		if _, err := sqldb.Exec(`INSERT INTO t (data) VALUES (randomblob(4096));`); err != nil {
			t.Fatal(err)
		}
	}

	var beforeSeq int
	if err := sqldb.QueryRow(`SELECT COALESCE(MAX(seq), 0) FROM _litestream_seq`).Scan(&beforeSeq); err != nil {
		t.Fatal(err)
	}

	if err := db.Close(ctx); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	var afterSeq int
	if err := sqldb.QueryRow(`SELECT COALESCE(MAX(seq), 0) FROM _litestream_seq`).Scan(&afterSeq); err != nil {
		t.Fatal(err)
	}
	if afterSeq != beforeSeq {
		t.Fatalf("Close triggered checkpoint: _litestream_seq changed %d -> %d", beforeSeq, afterSeq)
	}

	restoredPath := filepath.Join(t.TempDir(), "restored.db")
	opt := NewRestoreOptions()
	opt.OutputPath = restoredPath
	r := NewReplicaWithClient(nil, client)
	if err := r.Restore(ctx, opt); err != nil {
		t.Fatalf("Restore failed: %v", err)
	}
	restoredDB, err := sql.Open("sqlite", restoredPath)
	if err != nil {
		t.Fatal(err)
	}
	defer restoredDB.Close()

	var count int
	if err := restoredDB.QueryRow(`SELECT COUNT(*) FROM t`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 10 {
		t.Fatalf("restored rows=%d, want 10", count)
	}
}

type stubShutdownSyncer struct {
	attempts atomic.Int32
	fn       func(ctx context.Context, attempt int32) error
}

func (s *stubShutdownSyncer) Sync(ctx context.Context) error {
	return s.fn(ctx, s.attempts.Add(1))
}

func TestDB_SyncDBForShutdownWithRetry(t *testing.T) {
	newTestDB := func(timeout, interval time.Duration) *DB {
		db := NewDB(filepath.Join(t.TempDir(), "db"))
		db.ShutdownSyncTimeout = timeout
		db.ShutdownSyncInterval = interval
		return db
	}

	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "WALBoundaryBusy", err: fmt.Errorf("read committed wal boundary: %w", errWALBoundaryBusy)},
		{name: "WALGenerationChanged", err: fmt.Errorf("read committed wal boundary: %w", errWALGenerationChanged)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newTestDB(2*time.Second, 10*time.Millisecond)
			syncer := &stubShutdownSyncer{
				fn: func(_ context.Context, attempt int32) error {
					if attempt <= 2 {
						return tc.err
					}
					return nil
				},
			}

			if err := db.syncDBForShutdownWithRetry(t.Context(), syncer); err != nil {
				t.Fatalf("syncDBForShutdownWithRetry failed: %v", err)
			}
			if got := syncer.attempts.Load(); got != 3 {
				t.Fatalf("attempts=%d, want 3", got)
			}
		})
	}

	t.Run("SlowFirstAttemptNotShortenedByRetryTimeout", func(t *testing.T) {
		db := newTestDB(30*time.Millisecond, 10*time.Millisecond)
		syncer := &stubShutdownSyncer{
			fn: func(ctx context.Context, _ int32) error {
				timer := time.NewTimer(80 * time.Millisecond)
				defer timer.Stop()
				select {
				case <-ctx.Done():
					return context.Cause(ctx)
				case <-timer.C:
					return nil
				}
			},
		}

		if err := db.syncDBForShutdownWithRetry(t.Context(), syncer); err != nil {
			t.Fatalf("slow first attempt failed: %v", err)
		}
		if got := syncer.attempts.Load(); got != 1 {
			t.Fatalf("attempts=%d, want 1", got)
		}
	})

	t.Run("NonTransientAndMixedErrorsFailFast", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			err  error
		}{
			{
				name: "PlainIOError",
				err:  errors.New("disk I/O error"),
			},
			{
				name: "PathContainingSQLITEBusy",
				err:  fmt.Errorf("open ltx: %w", &os.PathError{Op: "open", Path: "/tmp/SQLITE_BUSY.db", Err: syscall.EIO}),
			},
			{
				name: "PathContainingDatabaseIsLocked",
				err:  fmt.Errorf("open ltx: %w", &os.PathError{Op: "open", Path: "/tmp/database is locked.db", Err: syscall.EIO}),
			},
			{
				name: "MixedRetryableAndPermanent",
				err:  fmt.Errorf("sync: %w", errors.Join(errWALBoundaryBusy, syscall.EIO)),
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				db := newTestDB(2*time.Second, 10*time.Millisecond)
				syncer := &stubShutdownSyncer{
					fn: func(_ context.Context, _ int32) error {
						return tc.err
					},
				}

				err := db.syncDBForShutdownWithRetry(t.Context(), syncer)
				if !errors.Is(err, tc.err) {
					t.Fatalf("error=%v, want %v", err, tc.err)
				}
				if got := syncer.attempts.Load(); got != 1 {
					t.Fatalf("attempts=%d, want 1", got)
				}
			})
		}
	})

	t.Run("Timeout", func(t *testing.T) {
		db := newTestDB(60*time.Millisecond, 10*time.Millisecond)
		syncer := &stubShutdownSyncer{
			fn: func(_ context.Context, _ int32) error {
				return errWALBoundaryBusy
			},
		}

		err := db.syncDBForShutdownWithRetry(t.Context(), syncer)
		if err == nil || !strings.Contains(err.Error(), "shutdown db sync timeout") {
			t.Fatalf("error=%v, want shutdown db sync timeout", err)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("error=%v, want errors.Is(context.DeadlineExceeded)", err)
		}
		if !errors.Is(err, errWALBoundaryBusy) {
			t.Fatalf("error=%v, want errors.Is(errWALBoundaryBusy)", err)
		}
		if got := syncer.attempts.Load(); got < 2 {
			t.Fatalf("attempts=%d, want >= 2", got)
		}
	})

	t.Run("CallerCancelDuringBackoffPreservesCause", func(t *testing.T) {
		db := newTestDB(2*time.Second, 50*time.Millisecond)
		customCause := errors.New("operator shutdown canceled")
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)

		syncer := &stubShutdownSyncer{
			fn: func(_ context.Context, attempt int32) error {
				if attempt == 1 {
					go func() {
						time.Sleep(5 * time.Millisecond)
						cancel(customCause)
					}()
				}
				return errWALGenerationChanged
			},
		}

		err := db.syncDBForShutdownWithRetry(ctx, syncer)
		if err == nil {
			t.Fatal("expected error on caller cancel")
		}
		if strings.Contains(err.Error(), "timeout") {
			t.Fatalf("caller cancel mislabeled as timeout: %v", err)
		}
		if !errors.Is(err, customCause) {
			t.Fatalf("error=%v, want errors.Is(customCause)", err)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error=%v, want errors.Is(context.Canceled)", err)
		}
		if !errors.Is(err, errWALGenerationChanged) {
			t.Fatalf("error=%v, want errors.Is(errWALGenerationChanged)", err)
		}
	})

	t.Run("InterruptedByDoneAndReuseNoRace", func(t *testing.T) {
		db := newTestDB(2*time.Second, 20*time.Millisecond)
		done := make(chan struct{})
		db.Done = done

		syncer := &stubShutdownSyncer{
			fn: func(_ context.Context, attempt int32) error {
				if attempt == 1 {
					close(done)
				}
				return errWALBoundaryBusy
			},
		}

		err := db.syncDBForShutdownWithRetry(t.Context(), syncer)
		if !errors.Is(err, ErrShutdownInterrupted) {
			t.Fatalf("error=%v, want ErrShutdownInterrupted", err)
		}

		db.Done = nil
		syncer2 := &stubShutdownSyncer{
			fn: func(_ context.Context, _ int32) error { return nil },
		}
		if err := db.syncDBForShutdownWithRetry(t.Context(), syncer2); err != nil {
			t.Fatalf("reuse after clearing Done failed: %v", err)
		}
	})

	t.Run("ZeroTimeoutNoRetry", func(t *testing.T) {
		db := newTestDB(0, 10*time.Millisecond)
		syncer := &stubShutdownSyncer{
			fn: func(_ context.Context, _ int32) error {
				return errWALBoundaryBusy
			},
		}

		err := db.syncDBForShutdownWithRetry(t.Context(), syncer)
		if !errors.Is(err, errWALBoundaryBusy) {
			t.Fatalf("error=%v, want errWALBoundaryBusy", err)
		}
		if got := syncer.attempts.Load(); got != 1 {
			t.Fatalf("attempts=%d, want 1", got)
		}
	})
}

func TestDB_CloseUnderConcurrentWrites(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "db")
	client := &testReplicaClient{dir: t.TempDir()}

	sqldb, err := sql.Open("sqlite", dbPath+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal; CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT);`); err != nil {
		t.Fatal(err)
	}

	db := NewDB(dbPath)
	db.MonitorInterval = 50 * time.Millisecond
	db.MinCheckpointPageN = 10
	db.ShutdownSyncTimeout = 5 * time.Second
	db.ShutdownSyncInterval = 10 * time.Millisecond
	db.Replica = NewReplicaWithClient(db, client)
	db.Replica.SyncInterval = 50 * time.Millisecond
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	// Establish the initial snapshot before starting the tight-loop writer so
	// Close tests WAL-contention shutdown sync rather than racing the initial
	// snapshot write barrier against an unthrottled writer.
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	writerCtx, stopWriter := context.WithCancel(ctx)
	var written atomic.Int64
	var wg sync.WaitGroup
	wg.Go(func() {
		for writerCtx.Err() == nil {
			if _, err := sqldb.ExecContext(writerCtx, `INSERT INTO t (v) VALUES ('row')`); err == nil {
				written.Add(1)
			}
		}
	})

	deadline := time.Now().Add(5 * time.Second)
	for written.Load() < 50 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	minExpected := written.Load()
	if minExpected == 0 {
		stopWriter()
		wg.Wait()
		t.Fatal("writer made no progress")
	}

	if err := db.Close(ctx); err != nil {
		stopWriter()
		wg.Wait()
		t.Fatalf("Close failed under concurrent writes: %v", err)
	}
	stopWriter()
	wg.Wait()

	restoredPath := filepath.Join(t.TempDir(), "restored.db")
	opt := NewRestoreOptions()
	opt.OutputPath = restoredPath
	r := NewReplicaWithClient(nil, client)
	if err := r.Restore(ctx, opt); err != nil {
		t.Fatalf("Restore failed: %v", err)
	}
	restoredDB, err := sql.Open("sqlite", restoredPath)
	if err != nil {
		t.Fatal(err)
	}
	defer restoredDB.Close()

	var integrity string
	if err := restoredDB.QueryRow(`PRAGMA integrity_check`).Scan(&integrity); err != nil {
		t.Fatal(err)
	}
	if integrity != "ok" {
		t.Fatalf("integrity_check=%q, want ok", integrity)
	}
	var count int
	if err := restoredDB.QueryRow(`SELECT COUNT(*) FROM t`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if int64(count) < minExpected {
		t.Fatalf("restored rows=%d, want >= %d", count, minExpected)
	}
}

func skipIfWindowsSharingRefusedInternal(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		return
	}
	if runtime.GOOS == "windows" && (errors.Is(err, os.ErrPermission) || strings.Contains(strings.ToLower(err.Error()), "being used by another process")) {
		t.Skipf("Windows refused live replacement of open database file: %v", err)
	}
	t.Fatal(err)
}

func TestDB_VerifyFileIdentity(t *testing.T) {
	dir := t.TempDir()
	path1 := filepath.Join(dir, "db1")
	path2 := filepath.Join(dir, "db2")
	if err := os.WriteFile(path1, []byte("one"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path2, []byte("two"), 0o600); err != nil {
		t.Fatal(err)
	}

	f1, err := os.Open(path1)
	if err != nil {
		t.Fatal(err)
	}
	defer f1.Close()

	db := NewDB(path1)
	if err := db.verifyFileIdentity(f1); err != nil {
		t.Fatalf("expected matching file identity to pass, got: %v", err)
	}

	// Nil handle must fail closed.
	if err := db.verifyFileIdentity(nil); err == nil {
		t.Fatal("expected error for nil file handle")
	}

	// Pointing db.path at a distinct file must report replacement.
	dbOther := NewDB(path2)
	if err := dbOther.verifyFileIdentity(f1); err == nil || !strings.Contains(err.Error(), "database file replaced") {
		t.Fatalf("expected database file replaced error for distinct file, got: %v", err)
	}

	// Missing path must wrap os.ErrNotExist.
	dbMissing := NewDB(filepath.Join(dir, "missing"))
	if err := dbMissing.verifyFileIdentity(f1); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected os.ErrNotExist for missing path, got: %v", err)
	}

	// Closed handle must fail closed.
	if err := f1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.verifyFileIdentity(f1); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("expected os.ErrClosed for closed handle, got: %v", err)
	}
}

func TestDB_Sync_ReplacedMidSync(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")
	replicaDir := t.TempDir()

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: replicaDir}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = db.Close(ctx)
		}
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()
	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal; CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);`); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 50; i++ {
		if _, err := sqldb.Exec(`INSERT INTO t (id, v) VALUES (?, ?)`, i, fmt.Sprintf("row-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	posBefore, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}

	// Prepare a replacement file on the same filesystem.
	replacementPath := filepath.Join(dir, "replacement.db")
	if err := os.WriteFile(replacementPath, []byte("replacement"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Write new WAL frames so the next Sync enters staging.
	if _, err := sqldb.Exec(`UPDATE t SET v = 'updated' WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if err := sqldb.Close(); err != nil {
		t.Fatal(err)
	}

	// Swap only the main file during staging (after entry checks and WAL open),
	// keeping the WAL and its salts unchanged.
	var swapped bool
	var swapErr error
	db.openLTXFile = func(name string, flag int, perm os.FileMode) (ltxStagingFile, error) {
		f, err := defaultOpenLTXFile(name, flag, perm)
		if err != nil {
			return nil, err
		}
		if !swapped && isLTXStagingPath(name) {
			swapped = true
			swapErr = os.Rename(replacementPath, dbPath)
		}
		return f, nil
	}

	syncErr := db.Sync(ctx)
	db.openLTXFile = defaultOpenLTXFile
	if swapErr != nil {
		skipIfWindowsSharingRefusedInternal(t, swapErr)
	}
	if !swapped {
		t.Fatal("expected staging hook to run during Sync")
	}
	if syncErr == nil || !strings.Contains(syncErr.Error(), "database file replaced") {
		t.Fatalf("expected database file replaced error from mid-sync replacement, got: %v", syncErr)
	}

	// Verify no L0 file or temp file was left behind and Pos did not advance.
	posAfter, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	if posAfter != posBefore {
		t.Fatalf("db.Pos() advanced after mid-sync replacement: got %v, want %v", posAfter, posBefore)
	}
	nextTXID := posBefore.TXID + 1
	if _, err := os.Stat(db.LTXPath(0, nextTXID, nextTXID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no published L0 file for txid %s, stat err=%v", nextTXID, err)
	}
	entries, err := os.ReadDir(db.LTXLevelDir(0))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".tmp") {
			t.Fatalf("unexpected leftover temp staging file: %s", entry.Name())
		}
	}

	closed = true
	if err := db.Close(ctx); err == nil || !strings.Contains(err.Error(), "database file replaced") {
		t.Fatalf("expected database file replaced error from Close, got: %v", err)
	}

	// Restore after shutdown with an independent client.
	restoredPath := filepath.Join(t.TempDir(), "restored.db")
	opt := NewRestoreOptions()
	opt.OutputPath = restoredPath
	r := NewReplicaWithClient(nil, &testReplicaClient{dir: replicaDir})
	if err := r.Restore(ctx, opt); err != nil {
		t.Fatalf("Restore after shutdown failed: %v", err)
	}
	restoredDB, err := sql.Open("sqlite", restoredPath)
	if err != nil {
		t.Fatal(err)
	}
	defer restoredDB.Close()
	var integrity string
	if err := restoredDB.QueryRow(`PRAGMA integrity_check`).Scan(&integrity); err != nil || integrity != "ok" {
		t.Fatalf("integrity_check=(%q, %v), want (\"ok\", nil)", integrity, err)
	}
	var count int
	if err := restoredDB.QueryRow(`SELECT COUNT(*) FROM t`).Scan(&count); err != nil || count != 50 {
		t.Fatalf("restored row count=(%d, %v), want (50, nil)", count, err)
	}
}

func TestDB_SnapshotReader_CloseRaceBeforeFinalVerify(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")
	replicaDir := t.TempDir()

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: replicaDir}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = db.Close(ctx)
		}
	}()

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()
	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal; CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); CREATE INDEX idx_v ON t(v);`); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 500; i++ {
		if _, err := sqldb.Exec(`INSERT INTO t (id, v) VALUES (?, ?)`, i, fmt.Sprintf("race-value-%04d-%040d", i, i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(ctx, CheckpointModeTruncate); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := sqldb.Close(); err != nil {
		t.Fatal(err)
	}

	replacementPath := filepath.Join(dir, "replacement.db")
	if err := os.WriteFile(replacementPath, []byte("replacement"), 0o600); err != nil {
		t.Fatal(err)
	}

	_, r, err := db.SnapshotReader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	// Read a small prefix so the snapshot producer is paused on pipe writes
	// before final verification.
	prefix := make([]byte, 4096)
	if _, err := io.ReadFull(r, prefix); err != nil {
		t.Fatalf("read snapshot prefix: %v", err)
	}

	// Replace only the main file, preserving WAL salts.
	if err := os.Rename(replacementPath, dbPath); err != nil {
		skipIfWindowsSharingRefusedInternal(t, err)
	}

	// Close the DB while the caller-owned SnapshotReader is still paused.
	closed = true
	if err := db.Close(ctx); err == nil || !strings.Contains(err.Error(), "database file replaced") {
		t.Fatalf("expected database file replaced error from Close, got: %v", err)
	}

	// Resuming the reader must fail instead of reaching EOF cleanly.
	if _, err := io.Copy(io.Discard, r); err == nil {
		t.Fatal("expected SnapshotReader drain to fail after replacement and Close, got nil")
	}
	if err := r.Close(); err != nil {
		t.Fatalf("close SnapshotReader: %v", err)
	}

	// Verify backup remains clean after shutdown.
	restoredPath := filepath.Join(t.TempDir(), "restored.db")
	opt := NewRestoreOptions()
	opt.OutputPath = restoredPath
	rep := NewReplicaWithClient(nil, &testReplicaClient{dir: replicaDir})
	if err := rep.Restore(ctx, opt); err != nil {
		t.Fatalf("Restore after shutdown failed: %v", err)
	}
	restoredDB, err := sql.Open("sqlite", restoredPath)
	if err != nil {
		t.Fatal(err)
	}
	defer restoredDB.Close()
	var integrity string
	if err := restoredDB.QueryRow(`PRAGMA integrity_check`).Scan(&integrity); err != nil || integrity != "ok" {
		t.Fatalf("integrity_check=(%q, %v), want (\"ok\", nil)", integrity, err)
	}
}

type blockingLTXListClient struct {
	ReplicaClient
	gateOnce sync.Once
	entered  chan struct{}
	release  chan struct{}
}

func (c *blockingLTXListClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	if level == 0 {
		c.gateOnce.Do(func() {
			close(c.entered)
			<-c.release
		})
	}
	return c.ReplicaClient.LTXFiles(ctx, level, seek, useMetadata)
}

// TestDB_CloseSync_ConcurrentResetAndSnapshot verifies that DB.Close acquires
// syncSem before execSem, preventing lock-order inversion deadlocks when a
// direct ResetLocalState or Snapshot runs concurrently with shutdown sync
// (even with ShutdownSyncTimeout == 0 and an uncancelled caller context).
func TestDB_CloseSync_ConcurrentResetAndSnapshot(t *testing.T) {
	for _, op := range []string{"ResetLocalState", "Snapshot"} {
		t.Run(op, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			dbPath := filepath.Join(dir, "db")

			baseClient := &testReplicaClient{dir: t.TempDir()}
			db := NewDB(dbPath)
			db.MonitorInterval = 0
			db.CheckpointInterval = 0
			db.ShutdownSyncTimeout = 0 // no timeout to mask a lock-order cycle
			db.Replica = NewReplicaWithClient(db, baseClient)
			db.Replica.MonitorEnabled = false

			if err := db.Open(); err != nil {
				t.Fatal(err)
			}
			sqldb, err := sql.Open("sqlite", dbPath)
			if err != nil {
				t.Fatal(err)
			}
			defer sqldb.Close()

			if _, err := sqldb.ExecContext(ctx, `PRAGMA journal_mode = wal;`); err != nil {
				t.Fatal(err)
			}
			if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY)`); err != nil {
				t.Fatal(err)
			}
			if err := db.SyncAndWait(ctx); err != nil {
				t.Fatal(err)
			}

			// Trigger localStateReset so Close's final DB sync lists L0 in
			// checkDatabaseBehindReplica while holding syncSem + execSem.
			if err := db.ResetLocalState(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := sqldb.ExecContext(ctx, `INSERT INTO t (id) VALUES (1)`); err != nil {
				t.Fatal(err)
			}

			gate := &blockingLTXListClient{
				ReplicaClient: baseClient,
				entered:       make(chan struct{}),
				release:       make(chan struct{}),
			}
			db.Replica.Client = gate

			closeErrCh := make(chan error, 1)
			go func() {
				closeErrCh <- db.Close(ctx)
			}()
			<-gate.entered

			// Launch concurrent ResetLocalState or Snapshot while Close is
			// paused inside final DB sync. ResetLocalState queues on syncSem
			// and Snapshot queues on snapshotGate behind Close rather than
			// inverting the lock order against execSem.
			opErrCh := make(chan error, 1)
			go func() {
				if op == "ResetLocalState" {
					opErrCh <- db.ResetLocalState(ctx)
					return
				}
				_, err := db.Snapshot(ctx)
				opErrCh <- err
			}()

			waiterCount := func() int64 {
				if op == "ResetLocalState" {
					return db.Replica.syncWaiters.Load()
				}
				return db.snapshotGateWaiters.Load()
			}
			deadline := time.Now().Add(2 * time.Second)
			for waiterCount() < 1 {
				if time.Now().After(deadline) {
					close(gate.release)
					t.Fatalf("%s did not queue behind Close while Close was paused", op)
				}
				time.Sleep(time.Millisecond)
			}

			close(gate.release)

			select {
			case err := <-closeErrCh:
				if err != nil {
					t.Fatalf("Close failed: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("Close deadlocked with concurrent %s", op)
			}

			select {
			case err := <-opErrCh:
				// ResetLocalState succeeds after Close; Snapshot may return
				// DBNotReadyError since Close clears startupVerified/rtx.
				if op == "ResetLocalState" && err != nil {
					t.Fatalf("ResetLocalState after Close failed: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("concurrent %s hung after Close completed", op)
			}
		})
	}
}

type countingLTXStagingFile struct {
	ltxStagingFile
	writeCalls atomic.Int64
	writeBytes atomic.Int64
	failErr    error
}

func (f *countingLTXStagingFile) Write(p []byte) (int, error) {
	f.writeCalls.Add(1)
	if f.failErr != nil {
		return 0, f.failErr
	}
	n, err := f.ltxStagingFile.Write(p)
	f.writeBytes.Add(int64(n))
	return n, err
}

func TestDB_SyncSnapshotBuffersStagingWrites(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal;`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, data BLOB);`); err != nil {
		t.Fatal(err)
	}

	// Insert ~2.5 MiB of incompressible data so the snapshot spans multiple 1 MiB buffers.
	const rowCount = 700
	tx, err := sqldb.Begin()
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := tx.Prepare(`INSERT INTO t (id, data) VALUES (?, ?)`)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 3500)
	var state uint64 = 0x9e3779b97f4a7c15
	for i := range rowCount {
		for j := 0; j+8 <= len(buf); j += 8 {
			state ^= state >> 12
			state ^= state << 25
			state ^= state >> 27
			binary.LittleEndian.PutUint64(buf[j:], state*2685821657736338717)
		}
		if _, err := stmt.Exec(i+1, buf); err != nil {
			t.Fatal(err)
		}
	}
	if err := stmt.Close(); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`PRAGMA wal_checkpoint(TRUNCATE);`); err != nil {
		t.Fatal(err)
	}

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(ctx) }()

	var counter *countingLTXStagingFile
	db.openLTXFile = func(name string, flag int, perm os.FileMode) (ltxStagingFile, error) {
		f, err := defaultOpenLTXFile(name, flag, perm)
		if err != nil {
			return nil, err
		}
		if isLTXStagingPath(name) {
			counter = &countingLTXStagingFile{ltxStagingFile: f}
			return counter, nil
		}
		return f, nil
	}

	if err := db.Sync(ctx); err != nil {
		t.Fatalf("initial snapshot sync failed: %v", err)
	}
	if counter == nil {
		t.Fatal("expected staging file to be opened")
	}

	gotCalls := counter.writeCalls.Load()
	gotBytes := counter.writeBytes.Load()
	maxExpectedCalls := gotBytes/(1<<20) + 2
	if gotCalls > maxExpectedCalls {
		t.Fatalf("snapshot staging write calls=%d for %d bytes, want <= %d", gotCalls, gotBytes, maxExpectedCalls)
	}

	// Replicate and restore to verify data integrity and row count.
	if err := db.Replica.Sync(ctx); err != nil {
		t.Fatalf("replica sync failed: %v", err)
	}
	restorePath := filepath.Join(dir, "restored.db")
	if err := db.Replica.Restore(ctx, RestoreOptions{OutputPath: restorePath}); err != nil {
		t.Fatalf("restore failed: %v", err)
	}

	restoredDB, err := sql.Open("sqlite", restorePath)
	if err != nil {
		t.Fatal(err)
	}
	defer restoredDB.Close()

	var integrity string
	if err := restoredDB.QueryRow(`PRAGMA integrity_check;`).Scan(&integrity); err != nil {
		t.Fatal(err)
	}
	if integrity != "ok" {
		t.Fatalf("integrity_check=%q, want ok", integrity)
	}
	var gotRows int
	if err := restoredDB.QueryRow(`SELECT COUNT(*) FROM t;`).Scan(&gotRows); err != nil {
		t.Fatal(err)
	}
	if gotRows != rowCount {
		t.Fatalf("restored row count=%d, want %d", gotRows, rowCount)
	}
}

func TestDB_SyncSnapshotFlushFailureDoesNotPublishOrAdvance(t *testing.T) {
	injectedIOErr := errors.New("injected staging flush error")
	tests := []struct {
		name        string
		failErr     error
		wantDiskFul bool
	}{
		{name: "DiskFull", failErr: syscall.ENOSPC, wantDiskFul: true},
		{name: "IOError", failErr: injectedIOErr, wantDiskFul: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			dbPath := filepath.Join(dir, "db")

			sqldb, err := sql.Open("sqlite", dbPath)
			if err != nil {
				t.Fatal(err)
			}
			defer sqldb.Close()

			if _, err := sqldb.Exec(`PRAGMA journal_mode = wal; CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1);`); err != nil {
				t.Fatal(err)
			}

			db := NewDB(dbPath)
			db.MonitorInterval = 0
			db.ShutdownSyncTimeout = 0
			db.Replica = NewReplica(db)
			db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
			db.Replica.MonitorEnabled = false
			if err := db.Open(); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close(ctx) }()

			var counter *countingLTXStagingFile
			db.openLTXFile = func(name string, flag int, perm os.FileMode) (ltxStagingFile, error) {
				f, err := defaultOpenLTXFile(name, flag, perm)
				if err != nil {
					return nil, err
				}
				if isLTXStagingPath(name) {
					counter = &countingLTXStagingFile{ltxStagingFile: f, failErr: tt.failErr}
					return counter, nil
				}
				return f, nil
			}

			err = db.Sync(ctx)
			if err == nil {
				t.Fatal("expected sync error")
			}
			if counter == nil {
				t.Fatal("expected staging file to be opened")
			}
			if gotCalls := counter.writeCalls.Load(); gotCalls != 1 {
				t.Fatalf("expected single buffered flush write call, got %d", gotCalls)
			}
			if !errors.Is(err, tt.failErr) {
				t.Fatalf("error=%v, want %v", err, tt.failErr)
			}
			if tt.wantDiskFul {
				var ltxErr *LTXError
				if !errors.As(err, &ltxErr) {
					t.Fatalf("expected *LTXError, got %T: %v", err, err)
				}
				if !errors.Is(err, ErrDiskFull) {
					t.Fatalf("expected ErrDiskFull, got %v", err)
				}
				if ltxErr.Op != "stage-write" {
					t.Fatalf("op=%q, want stage-write", ltxErr.Op)
				}
			}

			// Verify position did not advance and no staged or published L0 files remain.
			if pos, err := db.Pos(); err != nil {
				t.Fatal(err)
			} else if pos.TXID != 0 {
				t.Fatalf("pos.TXID=%d, want 0", pos.TXID)
			}
			entries, err := os.ReadDir(db.LTXLevelDir(0))
			if err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
			if len(entries) != 0 {
				t.Fatalf("expected no L0 files after failed flush, found %d", len(entries))
			}
		})
	}
}

func TestDB_SyncIncrementalAvoidsSnapshotWriteBuffer(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal; CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'init');`); err != nil {
		t.Fatal(err)
	}

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(ctx) }()

	// Perform initial snapshot sync.
	if err := db.Sync(ctx); err != nil {
		t.Fatalf("initial sync failed: %v", err)
	}

	// Track writes on a small incremental sync.
	var counter *countingLTXStagingFile
	db.openLTXFile = func(name string, flag int, perm os.FileMode) (ltxStagingFile, error) {
		f, err := defaultOpenLTXFile(name, flag, perm)
		if err != nil {
			return nil, err
		}
		if isLTXStagingPath(name) {
			counter = &countingLTXStagingFile{ltxStagingFile: f}
			return counter, nil
		}
		return f, nil
	}

	if _, err := sqldb.Exec(`INSERT INTO t VALUES (2, 'small incremental update');`); err != nil {
		t.Fatal(err)
	}

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if err := db.Sync(ctx); err != nil {
		t.Fatalf("incremental sync failed: %v", err)
	}
	runtime.ReadMemStats(&after)

	if counter == nil {
		t.Fatal("expected incremental staging file to be opened")
	}
	// An unbuffered incremental sync issues multiple small writes (header, page, trailer)
	// rather than buffering behind a 1 MiB snapshot writer.
	if gotCalls := counter.writeCalls.Load(); gotCalls <= 1 {
		t.Fatalf("expected unbuffered incremental writes (>1 call), got %d", gotCalls)
	}
	// Total allocations for a tiny incremental sync should stay well below 1 MiB.
	if allocDelta := after.TotalAlloc - before.TotalAlloc; allocDelta >= 1<<20 {
		t.Fatalf("small incremental sync allocated %d bytes, want < %d", allocDelta, 1<<20)
	}
}

func TestDB_SyncIncrementalBuffersLargeWrites(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal; CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB); INSERT INTO t VALUES (1, randomblob(100));`); err != nil {
		t.Fatal(err)
	}

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(ctx) }()

	if err := db.Sync(ctx); err != nil {
		t.Fatalf("initial sync failed: %v", err)
	}

	// Write enough distinct pages (~2 MiB) to exceed the incremental buffering threshold.
	const addedRows = 500
	if _, err := sqldb.Exec(`WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < ?) INSERT INTO t (v) SELECT randomblob(3000) FROM c`, addedRows); err != nil {
		t.Fatal(err)
	}

	var counter *countingLTXStagingFile
	db.openLTXFile = func(name string, flag int, perm os.FileMode) (ltxStagingFile, error) {
		f, err := defaultOpenLTXFile(name, flag, perm)
		if err != nil {
			return nil, err
		}
		if isLTXStagingPath(name) {
			counter = &countingLTXStagingFile{ltxStagingFile: f}
			return counter, nil
		}
		return f, nil
	}

	if err := db.Sync(ctx); err != nil {
		t.Fatalf("large incremental sync failed: %v", err)
	}
	if counter == nil {
		t.Fatal("expected incremental staging file to be opened")
	}

	gotCalls := counter.writeCalls.Load()
	gotBytes := counter.writeBytes.Load()
	maxExpectedCalls := gotBytes/(1<<20) + 2
	if gotCalls > maxExpectedCalls {
		t.Fatalf("large incremental staging write calls=%d for %d bytes, want <= %d", gotCalls, gotBytes, maxExpectedCalls)
	}

	// Replicate and restore to verify data integrity and row count.
	if err := db.Replica.Sync(ctx); err != nil {
		t.Fatalf("replica sync failed: %v", err)
	}
	restorePath := filepath.Join(dir, "restored.db")
	if err := db.Replica.Restore(ctx, RestoreOptions{OutputPath: restorePath}); err != nil {
		t.Fatalf("restore failed: %v", err)
	}

	restoredDB, err := sql.Open("sqlite", restorePath)
	if err != nil {
		t.Fatal(err)
	}
	defer restoredDB.Close()

	var integrity string
	if err := restoredDB.QueryRow(`PRAGMA integrity_check;`).Scan(&integrity); err != nil {
		t.Fatal(err)
	}
	if integrity != "ok" {
		t.Fatalf("integrity_check=%q, want ok", integrity)
	}
	var gotRows int
	if err := restoredDB.QueryRow(`SELECT COUNT(*) FROM t;`).Scan(&gotRows); err != nil {
		t.Fatal(err)
	}
	if wantRows := addedRows + 1; gotRows != wantRows {
		t.Fatalf("restored row count=%d, want %d", gotRows, wantRows)
	}
}

func TestDB_SyncIncrementalBufferingGate(t *testing.T) {
	tests := []struct {
		name         string
		pageSize     int
		write        func(t *testing.T, sqldb *sql.DB)
		wantBuffered bool
	}{
		{
			name:     "Page64K_SinglePage",
			pageSize: 65536,
			write: func(t *testing.T, sqldb *sql.DB) {
				if _, err := sqldb.Exec(`UPDATE t SET v = randomblob(100) WHERE id = 1`); err != nil {
					t.Fatal(err)
				}
			},
			wantBuffered: false,
		},
		{
			name:     "OverwritesFewPages",
			pageSize: 4096,
			write: func(t *testing.T, sqldb *sql.DB) {
				for range 50 {
					if _, err := sqldb.Exec(`UPDATE t SET v = randomblob(100) WHERE id = 1`); err != nil {
						t.Fatal(err)
					}
				}
			},
			wantBuffered: false,
		},
		{
			name:     "BelowPageThreshold",
			pageSize: 4096,
			write: func(t *testing.T, sqldb *sql.DB) {
				if _, err := sqldb.Exec(`WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 5) INSERT INTO t (v) SELECT randomblob(3000) FROM c`); err != nil {
					t.Fatal(err)
				}
			},
			wantBuffered: false,
		},
		{
			name:     "AbovePageThreshold",
			pageSize: 4096,
			write: func(t *testing.T, sqldb *sql.DB) {
				if _, err := sqldb.Exec(`WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 20) INSERT INTO t (v) SELECT randomblob(3000) FROM c`); err != nil {
					t.Fatal(err)
				}
			},
			wantBuffered: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			dbPath := filepath.Join(dir, "db")

			sqldb, err := sql.Open("sqlite", dbPath)
			if err != nil {
				t.Fatal(err)
			}
			defer sqldb.Close()

			if _, err := sqldb.Exec(fmt.Sprintf(`PRAGMA page_size = %d; PRAGMA journal_mode = wal; PRAGMA wal_autocheckpoint = 0; CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB); INSERT INTO t (id, v) VALUES (1, randomblob(100));`, tt.pageSize)); err != nil {
				t.Fatal(err)
			}

			db := NewDB(dbPath)
			db.MonitorInterval = 0
			db.ShutdownSyncTimeout = 0
			db.Replica = NewReplica(db)
			db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
			db.Replica.MonitorEnabled = false
			if err := db.Open(); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close(ctx) }()

			if err := db.Sync(ctx); err != nil {
				t.Fatalf("initial sync failed: %v", err)
			}

			var counter *countingLTXStagingFile
			db.openLTXFile = func(name string, flag int, perm os.FileMode) (ltxStagingFile, error) {
				f, err := defaultOpenLTXFile(name, flag, perm)
				if err != nil {
					return nil, err
				}
				if isLTXStagingPath(name) {
					counter = &countingLTXStagingFile{ltxStagingFile: f}
					return counter, nil
				}
				return f, nil
			}

			tt.write(t, sqldb)
			if err := db.Sync(ctx); err != nil {
				t.Fatalf("incremental sync failed: %v", err)
			}
			if counter == nil {
				t.Fatal("expected incremental staging file to be opened")
			}

			gotCalls := counter.writeCalls.Load()
			if tt.wantBuffered {
				if gotCalls > 2 {
					t.Fatalf("expected buffered incremental writes (<=2 calls), got %d", gotCalls)
				}
			} else {
				if gotCalls <= 2 {
					t.Fatalf("expected unbuffered incremental writes (>2 calls), got %d", gotCalls)
				}
			}
		})
	}
}

func TestDB_SyncIncrementalFlushFailureDoesNotPublishOrAdvance(t *testing.T) {
	injectedIOErr := errors.New("injected incremental staging flush error")
	tests := []struct {
		name         string
		failErr      error
		wantDiskFull bool
	}{
		{name: "DiskFull", failErr: syscall.ENOSPC, wantDiskFull: true},
		{name: "IOError", failErr: injectedIOErr, wantDiskFull: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			dbPath := filepath.Join(dir, "db")

			sqldb, err := sql.Open("sqlite", dbPath)
			if err != nil {
				t.Fatal(err)
			}
			defer sqldb.Close()

			if _, err := sqldb.Exec(`PRAGMA journal_mode = wal; CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB); INSERT INTO t VALUES (1, randomblob(100));`); err != nil {
				t.Fatal(err)
			}

			db := NewDB(dbPath)
			db.MonitorInterval = 0
			db.ShutdownSyncTimeout = 0
			db.Replica = NewReplica(db)
			db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
			db.Replica.MonitorEnabled = false
			if err := db.Open(); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close(ctx) }()

			if err := db.Sync(ctx); err != nil {
				t.Fatalf("initial sync failed: %v", err)
			}
			initialPos, err := db.Pos()
			if err != nil {
				t.Fatal(err)
			}
			if initialPos.TXID != 1 {
				t.Fatalf("initial pos.TXID=%d, want 1", initialPos.TXID)
			}

			// Write enough distinct pages to trigger incremental buffering, while staying
			// within a single buffer so the failure happens during bw.Flush().
			const addedRows = 30
			if _, err := sqldb.Exec(`WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < ?) INSERT INTO t (v) SELECT randomblob(3000) FROM c`, addedRows); err != nil {
				t.Fatal(err)
			}

			var counter *countingLTXStagingFile
			db.openLTXFile = func(name string, flag int, perm os.FileMode) (ltxStagingFile, error) {
				f, err := defaultOpenLTXFile(name, flag, perm)
				if err != nil {
					return nil, err
				}
				if isLTXStagingPath(name) {
					counter = &countingLTXStagingFile{ltxStagingFile: f, failErr: tt.failErr}
					return counter, nil
				}
				return f, nil
			}

			err = db.Sync(ctx)
			if err == nil {
				t.Fatal("expected sync error")
			}
			if counter == nil {
				t.Fatal("expected staging file to be opened")
			}
			if gotCalls := counter.writeCalls.Load(); gotCalls != 1 {
				t.Fatalf("expected single buffered flush write call, got %d", gotCalls)
			}
			if !errors.Is(err, tt.failErr) {
				t.Fatalf("error=%v, want %v", err, tt.failErr)
			}
			if tt.wantDiskFull {
				var ltxErr *LTXError
				if !errors.As(err, &ltxErr) {
					t.Fatalf("expected *LTXError, got %T: %v", err, err)
				}
				if !errors.Is(err, ErrDiskFull) {
					t.Fatalf("expected ErrDiskFull, got %v", err)
				}
				if ltxErr.Op != "stage-write" {
					t.Fatalf("op=%q, want stage-write", ltxErr.Op)
				}
			}

			// Verify position did not advance and only the initial L0 file exists (no .tmp or TXID 2).
			if pos, err := db.Pos(); err != nil {
				t.Fatal(err)
			} else if pos.TXID != initialPos.TXID {
				t.Fatalf("pos.TXID=%d, want %d", pos.TXID, initialPos.TXID)
			}
			entries, err := os.ReadDir(db.LTXLevelDir(0))
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 1 {
				t.Fatalf("expected only initial L0 file after failed flush, found %d", len(entries))
			}

			// Clear fault injection and verify recovery + restore integrity.
			db.openLTXFile = defaultOpenLTXFile
			if err := db.Sync(ctx); err != nil {
				t.Fatalf("recovery sync failed: %v", err)
			}
			if err := db.Replica.Sync(ctx); err != nil {
				t.Fatalf("replica sync failed: %v", err)
			}
			restorePath := filepath.Join(dir, "restored.db")
			if err := db.Replica.Restore(ctx, RestoreOptions{OutputPath: restorePath}); err != nil {
				t.Fatalf("restore failed: %v", err)
			}
			restoredDB, err := sql.Open("sqlite", restorePath)
			if err != nil {
				t.Fatal(err)
			}
			defer restoredDB.Close()

			var gotRows int
			if err := restoredDB.QueryRow(`SELECT COUNT(*) FROM t;`).Scan(&gotRows); err != nil {
				t.Fatal(err)
			}
			if wantRows := addedRows + 1; gotRows != wantRows {
				t.Fatalf("restored row count=%d, want %d", gotRows, wantRows)
			}
		})
	}
}

func BenchmarkDB_SyncIncremental(b *testing.B) {
	cases := []struct {
		name     string
		pageSize int
		seedRows int
		write    func(b *testing.B, sqldb *sql.DB, iter int)
	}{
		{
			name:     "frames1",
			pageSize: 4096,
			seedRows: 1,
			write: func(b *testing.B, sqldb *sql.DB, _ int) {
				if _, err := sqldb.Exec(`UPDATE t SET v = randomblob(100) WHERE id = 1`); err != nil {
					b.Fatal(err)
				}
			},
		},
		{
			name:     "frames15",
			pageSize: 4096,
			seedRows: 20,
			write: func(b *testing.B, sqldb *sql.DB, _ int) {
				// Updating 15 pre-populated 3KB rows touches 15 distinct 4KiB pages (below 16-page gate).
				if _, err := sqldb.Exec(`UPDATE t SET v = randomblob(3000) WHERE id <= 15`); err != nil {
					b.Fatal(err)
				}
			},
		},
		{
			name:     "frames16",
			pageSize: 4096,
			seedRows: 20,
			write: func(b *testing.B, sqldb *sql.DB, _ int) {
				// Updating 16 pre-populated 3KB rows touches 16 distinct 4KiB pages (at 16-page gate).
				if _, err := sqldb.Exec(`UPDATE t SET v = randomblob(3000) WHERE id <= 16`); err != nil {
					b.Fatal(err)
				}
			},
		},
		{
			name:     "page64k_frames1",
			pageSize: 65536,
			seedRows: 1,
			write: func(b *testing.B, sqldb *sql.DB, _ int) {
				if _, err := sqldb.Exec(`UPDATE t SET v = randomblob(100) WHERE id = 1`); err != nil {
					b.Fatal(err)
				}
			},
		},
		{
			name:     "overwrites",
			pageSize: 4096,
			seedRows: 1,
			write: func(b *testing.B, sqldb *sql.DB, _ int) {
				for range 50 {
					if _, err := sqldb.Exec(`UPDATE t SET v = randomblob(100) WHERE id = 1`); err != nil {
						b.Fatal(err)
					}
				}
			},
		},
		{
			name:     "frames20000",
			pageSize: 4096,
			seedRows: 1,
			write: func(b *testing.B, sqldb *sql.DB, _ int) {
				if _, err := sqldb.Exec(`WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 20000) INSERT INTO t (v) SELECT randomblob(3000) FROM c`); err != nil {
					b.Fatal(err)
				}
			},
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			ctx := context.Background()
			dir := b.TempDir()
			dbPath := filepath.Join(dir, "db")

			sqldb, err := sql.Open("sqlite", dbPath)
			if err != nil {
				b.Fatal(err)
			}
			defer sqldb.Close()

			if _, err := sqldb.Exec(fmt.Sprintf(`PRAGMA page_size = %d; PRAGMA journal_mode = wal; PRAGMA wal_autocheckpoint = 0; CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB);`, tc.pageSize)); err != nil {
				b.Fatal(err)
			}
			if _, err := sqldb.Exec(`WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < ?) INSERT INTO t (id, v) SELECT x, randomblob(3000) FROM c`, tc.seedRows); err != nil {
				b.Fatal(err)
			}

			db := NewDB(dbPath)
			db.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
			db.MonitorInterval = 0
			db.ShutdownSyncTimeout = 0
			db.MinCheckpointPageN = 1 << 20
			db.TruncatePageN = 0
			db.CheckpointInterval = 0
			db.Replica = NewReplica(db)
			db.Replica.Client = &testReplicaClient{dir: b.TempDir()}
			db.Replica.MonitorEnabled = false
			if err := db.Open(); err != nil {
				b.Fatal(err)
			}
			defer func() { _ = db.Close(ctx) }()

			// Perform initial snapshot sync.
			if err := db.Sync(ctx); err != nil {
				b.Fatal(err)
			}

			var counters []*countingLTXStagingFile
			db.openLTXFile = func(name string, flag int, perm os.FileMode) (ltxStagingFile, error) {
				f, err := defaultOpenLTXFile(name, flag, perm)
				if err != nil {
					return nil, err
				}
				if isLTXStagingPath(name) {
					c := &countingLTXStagingFile{ltxStagingFile: f}
					counters = append(counters, c)
					return c, nil
				}
				return f, nil
			}

			var totalWrites int64
			var iters int
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				b.StopTimer()
				tc.write(b, sqldb, iters)
				counters = counters[:0]
				b.StartTimer()

				if err := db.Sync(ctx); err != nil {
					b.Fatal(err)
				}

				b.StopTimer()
				for _, c := range counters {
					totalWrites += c.writeCalls.Load()
				}
				iters++
				b.StartTimer()
			}
			if iters > 0 {
				b.ReportMetric(float64(totalWrites)/float64(iters), "writes/op")
			}
		})
	}
}
