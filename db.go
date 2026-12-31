package litestream

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc64"
	"io"
	"log/slog"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/superfly/ltx"
	"golang.org/x/sync/semaphore"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"

	"github.com/benbjohnson/litestream/internal"
)

// Default DB settings.
const (
	DefaultMonitorInterval      = 1 * time.Second
	DefaultCheckpointInterval   = 1 * time.Minute
	DefaultBusyTimeout          = 1 * time.Second
	DefaultMinCheckpointPageN   = 1000
	DefaultTruncatePageN        = 121359 // ~500MB with 4KB page size
	DefaultMaxSyncWALBytes      = 64 << 20
	DefaultShutdownSyncTimeout  = 30 * time.Second
	DefaultShutdownSyncInterval = 500 * time.Millisecond

	// Minimum interval between idle local LTX directory scans for metrics.
	defaultLocalLTXMetricsInterval = 15 * time.Second

	// Sync error backoff configuration.
	// When sync errors occur repeatedly (e.g., disk full), backoff doubles each time.
	DefaultSyncBackoffMax = 5 * time.Minute  // Maximum backoff between retries
	SyncErrorLogInterval  = 30 * time.Second // Rate-limit repeated error logging
)

// DB represents a managed instance of a SQLite database in the file system.
//
// Checkpoint Strategy:
// Litestream uses a progressive 3-tier checkpoint approach to balance WAL size
// management with write availability:
//
//  1. MinCheckpointPageN (PASSIVE): Non-blocking checkpoint at ~1k pages (~4MB).
//     Attempts checkpoint but allows concurrent readers/writers.
//
//  2. CheckpointInterval (PASSIVE): Time-based non-blocking checkpoint.
//     Ensures regular checkpointing even with low write volume.
//
//  3. TruncatePageN (TRUNCATE): Blocking checkpoint at ~121k pages (~500MB).
//     Emergency brake for runaway WAL growth. Can block writes while waiting
//     for long-lived read transactions. Configurable with a default backstop.
//
// The RESTART checkpoint mode was permanently removed due to production issues
// with indefinite write blocking (issue #724). All checkpoints now use either
// PASSIVE (non-blocking) or TRUNCATE (emergency only) modes.
type DB struct {
	mu                  sync.RWMutex
	execSem             *semaphore.Weighted
	snapshotGate        *semaphore.Weighted
	snapshotGateWaiters atomic.Int64  // diagnostic instrumentation: goroutines queued on snapshotGate
	path                string        // part to database
	metaPath            string        // Path to the database metadata.
	db                  *sql.DB       // target database
	f                   *os.File      // long-running db file descriptor
	rtx                 *sql.Tx       // long running read transaction
	pageSize            int           // page size, in bytes
	notify              chan struct{} // closes on WAL change
	chkMu               sync.RWMutex  // checkpoint lock
	// maintenanceMu serializes snapshots & compactions per database; held via
	// TryLock by Store.CompactDB so overlapping maintenance is refused with
	// ErrMaintenanceBusy rather than queued (issue #1477).
	maintenanceMu sync.Mutex
	opened        bool // true if Open() was called and Close() not yet called
	syncState     syncState
	syncDiag      diagState

	lastLTXPage                *verifiedLTXPage
	replicaInitialized         bool
	localStateReset            bool // true until the replica head is re-staged after ResetLocalState()
	localStateCleanupPending   bool // true if ResetLocalState() failed before finishing LTXDir() removal
	startupVerified            bool
	baselineTXID               ltx.TXID
	afterPassiveBarrierRelease func()

	// last file info for each level
	maxLTXFileInfos struct {
		sync.Mutex
		m map[int]*ltx.FileInfo
	}

	l0Retention struct {
		sem         *semaphore.Weighted
		nextCheckAt time.Time
	}

	// Cached position from the latest L0 LTX file.
	// nil means cache is invalid; non-nil is the cached position.
	pos struct {
		sync.Mutex
		value *ltx.Pos
	}

	fileInfo os.FileInfo // db info cached during init
	dirInfo  os.FileInfo // parent dir info cached during init

	// openLTXFile opens LTX staging files; overridable in tests to
	// inject filesystem errors such as ENOSPC.
	openLTXFile func(name string, flag int, perm os.FileMode) (ltxStagingFile, error)

	ctx    context.Context
	cancel func()
	wg     sync.WaitGroup
	Done   <-chan struct{}

	// Metrics
	metricsRegistered           bool
	dbSizeGauge                 prometheus.Gauge
	walSizeGauge                prometheus.Gauge
	totalWALBytesCounter        prometheus.Counter
	txIDGauge                   prometheus.Gauge
	syncNCounter                prometheus.Counter
	syncErrorNCounter           prometheus.Counter
	syncSecondsCounter          prometheus.Counter
	diskFullGauge               prometheus.Gauge
	localLTXFilesGauge          prometheus.Gauge
	localLTXBytesGauge          prometheus.Gauge
	localLTXMetricsMu           sync.Mutex
	lastLocalLTXMetricsAt       time.Time
	checkpointNCounterVec       *prometheus.CounterVec
	checkpointErrorNCounterVec  *prometheus.CounterVec
	checkpointSecondsCounterVec *prometheus.CounterVec

	// Minimum threshold of WAL size, in pages, before a passive checkpoint.
	// A passive checkpoint will attempt a checkpoint but fail if there are
	// active transactions occurring at the same time.
	//
	// Uses PASSIVE checkpoint mode (non-blocking). Keeps WAL size manageable
	// for faster restores. Default: 1000 pages (~4MB with 4KB page size).
	MinCheckpointPageN int

	// Threshold of WAL size, in pages, before a forced truncation checkpoint.
	// A forced truncation checkpoint will block new transactions and wait for
	// existing transactions to finish before issuing a checkpoint and
	// truncating the WAL.
	//
	// Uses TRUNCATE checkpoint mode (blocking). Prevents unbounded WAL growth
	// from long-lived read transactions. Default: 121359 pages (~500MB with 4KB
	// page size). Set to 0 to retain the default emergency threshold.
	TruncatePageN int

	// Time between automatic checkpoints in the WAL. This is done to allow
	// more fine-grained WAL files so that restores can be performed with
	// better precision.
	//
	// Uses PASSIVE checkpoint mode (non-blocking). Default: 1 minute.
	// Set to 0 to disable time-based checkpoints.
	CheckpointInterval time.Duration

	// Frequency at which to perform db sync.
	MonitorInterval time.Duration

	// Maximum WAL bytes to process in a single sync executor run.
	// The limit is checked at commit boundaries so a single transaction
	// larger than this may exceed it. Set to zero to process all
	// committed WAL frames in one run.
	MaxSyncWALBytes int64

	// The timeout to wait for EBUSY from SQLite.
	BusyTimeout time.Duration

	// Minimum time to retain L0 files after they have been compacted into L1.
	L0Retention time.Duration

	// VerifyCompaction enables post-compaction TXID consistency verification.
	// When enabled, verifies that files at the destination level have
	// contiguous TXID ranges after each compaction.
	VerifyCompaction bool

	// RetentionEnabled controls whether Litestream actively deletes old files
	// during retention enforcement. When false, cloud provider lifecycle
	// policies handle retention instead. Local file cleanup still occurs.
	RetentionEnabled bool

	// Remote replica for the database.
	// Must be set before calling Open().
	Replica *Replica

	// Compactor handles shared compaction logic.
	// Created in NewDB with nil client; client set once in Open() from Replica.Client.
	compactor *Compactor

	// Shutdown sync retry settings.
	// ShutdownSyncTimeout is the total time to retry syncing on shutdown.
	// ShutdownSyncInterval is the time between retry attempts.
	ShutdownSyncTimeout  time.Duration
	ShutdownSyncInterval time.Duration

	// lastSuccessfulSyncAt tracks when replication last succeeded.
	// Used by heartbeat monitoring to determine if a ping should be sent.
	lastSuccessfulSyncMu sync.RWMutex
	lastSuccessfulSyncAt time.Time

	// Where to send log messages, defaults to global slog with database epath.
	Logger *slog.Logger
}

type verifiedLTXPage struct {
	header ltx.Header
	pgno   uint32
	data   []byte
}

type ltxPageEncoder interface {
	Header() ltx.Header
	EncodePage(ltx.PageHeader, []byte) error
}

type verifyingLTXEncoder struct {
	*ltx.Encoder
	page verifiedLTXPage
}

func (enc *verifyingLTXEncoder) EncodePage(hdr ltx.PageHeader, data []byte) error {
	if err := enc.Encoder.EncodePage(hdr, data); err != nil {
		return err
	}
	if hdr.Pgno == enc.page.pgno {
		enc.page.header = enc.Header()
		enc.page.data = bytes.Clone(data)
	}
	return nil
}

// syncState holds mutable sync-tracking fields extracted from DB.
// These fields are threaded through sync/checkpoint methods via pointer.
type syncState struct {
	truncatePassiveFailed bool
	walContinuityVerified bool

	// syncedSinceCheckpoint tracks whether any data has been synced since
	// the last checkpoint. Used to prevent time-based checkpoints from
	// triggering when there are no actual database changes, which would
	// otherwise create unnecessary LTX files. See issue #896.
	syncedSinceCheckpoint bool

	syncedToWALEnd bool

	// lastSyncedWALOffset tracks the logical end of the WAL content after
	// the last successful sync. This is the WALOffset + WALSize from the
	// last LTX file. Used for checkpoint threshold decisions instead of
	// file size, which may include stale frames with old salt values after
	// a checkpoint. This prevents issue #997 where PASSIVE checkpoints
	// trigger a feedback loop because stale file size exceeds threshold.
	lastSyncedWALOffset int64
}

type syncExecutor struct {
	writeTx             *sql.Tx
	state               syncState
	pos                 ltx.Pos
	posChanged          bool
	l0FileInfo          *ltx.FileInfo
	synced              bool
	checkpointAttempted bool
}

type diagOp string

const (
	diagOpSync       diagOp = "sync"
	diagOpCheckpoint diagOp = "checkpoint"
)

type diagPhase string

const (
	diagPhaseStarting                       diagPhase = "starting"
	diagPhaseEnsureWAL                      diagPhase = "ensure_wal"
	diagPhaseVerifyAndSync                  diagPhase = "verify_and_sync"
	diagPhaseCheckpointIfNeeded             diagPhase = "checkpoint_if_needed"
	diagPhaseUpdateMetrics                  diagPhase = "update_metrics"
	diagPhaseStatWAL                        diagPhase = "stat_wal"
	diagPhaseVerify                         diagPhase = "verify"
	diagPhaseSyncLTX                        diagPhase = "sync_ltx"
	diagPhaseSyncOpenLTX                    diagPhase = "sync_open_ltx"
	diagPhaseSyncPageMap                    diagPhase = "sync_page_map"
	diagPhaseSyncPrepareLTX                 diagPhase = "sync_prepare_ltx"
	diagPhaseWriteLTXFromDB                 diagPhase = "write_ltx_from_db"
	diagPhaseWriteLTXFromWAL                diagPhase = "write_ltx_from_wal"
	diagPhaseCloseLTX                       diagPhase = "close_ltx"
	diagPhaseFsyncLTX                       diagPhase = "fsync_ltx"
	diagPhaseRenameLTX                      diagPhase = "rename_ltx"
	diagPhaseSyncComplete                   diagPhase = "sync_complete"
	diagPhaseCheckpointLock                 diagPhase = "checkpoint_lock"
	diagPhaseCheckpointReadWALHeader        diagPhase = "checkpoint_read_wal_header"
	diagPhaseCheckpointCopyBefore           diagPhase = "checkpoint_copy_before"
	diagPhaseCheckpointExec                 diagPhase = "checkpoint_exec"
	diagPhaseCheckpointVerifyRestart        diagPhase = "checkpoint_verify_restart"
	diagPhaseCheckpointSnapshotBoundaryLock diagPhase = "checkpoint_snapshot_boundary_lock"
	diagPhaseCheckpointSnapshotBoundary     diagPhase = "checkpoint_snapshot_boundary"
)

type diagState struct {
	sync.RWMutex
	active              bool
	operation           diagOp
	phase               diagPhase
	startedAt           time.Time
	updatedAt           time.Time
	txID                ltx.TXID
	walSize             int64
	lastSyncedWALOffset int64
	snapshotting        bool
	checkpointMode      string
	reason              string
	err                 string
	executorWaiterCount int
	executorWaitStarted time.Time
}

// SyncDiagnostic reports the latest DB sync/checkpoint activity.
type SyncDiagnostic struct {
	Path                string     `json:"path"`
	Active              bool       `json:"active"`
	Operation           string     `json:"operation,omitempty"`
	Phase               string     `json:"phase,omitempty"`
	StartedAt           *time.Time `json:"started_at,omitempty"`
	UpdatedAt           *time.Time `json:"updated_at,omitempty"`
	ElapsedSeconds      float64    `json:"elapsed_seconds,omitempty"`
	TXID                uint64     `json:"txid,omitempty"`
	WALSize             int64      `json:"wal_size,omitempty"`
	LastSyncedWALOffset int64      `json:"last_synced_wal_offset,omitempty"`
	Snapshotting        bool       `json:"snapshotting,omitempty"`
	CheckpointMode      string     `json:"checkpoint_mode,omitempty"`
	Reason              string     `json:"reason,omitempty"`
	Error               string     `json:"error,omitempty"`
	ExecutorWaiterCount int        `json:"executor_waiter_count,omitempty"`
	ExecutorWaitStarted *time.Time `json:"executor_wait_started_at,omitempty"`
	ExecutorWaitSeconds float64    `json:"executor_wait_seconds,omitempty"`
}

// NewDB returns a new instance of DB for a given path.
func NewDB(path string) *DB {
	dir, file := filepath.Split(path)

	db := &DB{
		path:         path,
		metaPath:     filepath.Join(dir, "."+file+MetaDirSuffix),
		execSem:      semaphore.NewWeighted(1),
		snapshotGate: semaphore.NewWeighted(1),
		notify:       make(chan struct{}),

		MinCheckpointPageN:   DefaultMinCheckpointPageN,
		TruncatePageN:        DefaultTruncatePageN,
		CheckpointInterval:   DefaultCheckpointInterval,
		MonitorInterval:      DefaultMonitorInterval,
		MaxSyncWALBytes:      DefaultMaxSyncWALBytes,
		BusyTimeout:          DefaultBusyTimeout,
		L0Retention:          DefaultL0Retention,
		RetentionEnabled:     true,
		ShutdownSyncTimeout:  DefaultShutdownSyncTimeout,
		ShutdownSyncInterval: DefaultShutdownSyncInterval,
		Logger:               slog.With(LogKeyDB, filepath.Base(path)),
	}
	db.l0Retention.sem = semaphore.NewWeighted(1)
	db.maxLTXFileInfos.m = make(map[int]*ltx.FileInfo)
	db.openLTXFile = defaultOpenLTXFile

	db.ctx, db.cancel = context.WithCancel(context.Background())

	// Initialize compactor with nil client (set once in Open() from Replica.Client).
	db.compactor = NewCompactor(nil, db.Logger.With(LogKeySubsystem, LogSubsystemCompactor))
	db.compactor.LocalFileOpener = db.openLocalLTXFile
	db.compactor.LocalFileDeleter = db.deleteLocalLTXFile
	db.initMetrics()
	db.compactor.CacheGetter = func(level int) (*ltx.FileInfo, bool) {
		db.maxLTXFileInfos.Lock()
		defer db.maxLTXFileInfos.Unlock()
		info, ok := db.maxLTXFileInfos.m[level]
		return info, ok
	}
	db.compactor.CacheSetter = func(level int, info *ltx.FileInfo) {
		db.recordMaxLTXFile(level, info)
	}
	db.compactor.SourceGapHandler = func(srcLevel int, expectedMinTXID, actualMinTXID ltx.TXID) {
		// Only L0 gaps are recoverable: the replica re-uploads the missing
		// files from disk once its position is invalidated.
		if srcLevel != 0 || db.Replica == nil {
			return
		}
		db.Replica.InvalidatePos()
	}

	return db
}

// initMetrics creates the per-database Prometheus series.
// Open calls it again because Close deletes them.
func (db *DB) initMetrics() {
	dbMetricOwners.Lock()
	defer dbMetricOwners.Unlock()
	if db.metricsRegistered {
		return
	}
	db.metricsRegistered = true
	dbMetricOwners.paths[db.path]++
	dbMetricOwners.basenames[filepath.Base(db.path)]++

	db.dbSizeGauge = dbSizeGaugeVec.WithLabelValues(db.path)
	db.walSizeGauge = walSizeGaugeVec.WithLabelValues(db.path)
	db.totalWALBytesCounter = totalWALBytesCounterVec.WithLabelValues(db.path)
	db.txIDGauge = txIDIndexGaugeVec.WithLabelValues(db.path)
	db.syncNCounter = syncNCounterVec.WithLabelValues(db.path)
	db.syncErrorNCounter = syncErrorNCounterVec.WithLabelValues(db.path)
	db.syncSecondsCounter = syncSecondsCounterVec.WithLabelValues(db.path)
	db.diskFullGauge = diskFullGaugeVec.WithLabelValues(db.path)
	db.localLTXFilesGauge = localLTXFilesGaugeVec.WithLabelValues(db.path)
	db.localLTXBytesGauge = localLTXBytesGaugeVec.WithLabelValues(db.path)
	db.checkpointNCounterVec = checkpointNCounterVec.MustCurryWith(prometheus.Labels{"db": db.path})
	db.checkpointErrorNCounterVec = checkpointErrorNCounterVec.MustCurryWith(prometheus.Labels{"db": db.path})
	db.checkpointSecondsCounterVec = checkpointSecondsCounterVec.MustCurryWith(prometheus.Labels{"db": db.path})
	db.compactor.CompactionVerifyErrorCounter = compactionVerifyErrorCounterVec.WithLabelValues(db.path)
}

// deleteMetrics removes every per-database series so a process that opens many
// databases over its lifetime does not accumulate series forever.
func (db *DB) deleteMetrics() {
	dbMetricOwners.Lock()
	defer dbMetricOwners.Unlock()
	if !db.metricsRegistered {
		return
	}
	db.metricsRegistered = false

	name := filepath.Base(db.path)
	dbMetricOwners.basenames[name]--
	if dbMetricOwners.basenames[name] == 0 {
		delete(dbMetricOwners.basenames, name)
		internal.L0RetentionGaugeVec.DeletePartialMatch(prometheus.Labels{"db": name})
	}

	dbMetricOwners.paths[db.path]--
	if dbMetricOwners.paths[db.path] != 0 {
		return
	}
	delete(dbMetricOwners.paths, db.path)

	labels := prometheus.Labels{"db": db.path}
	dbSizeGaugeVec.DeletePartialMatch(labels)
	walSizeGaugeVec.DeletePartialMatch(labels)
	totalWALBytesCounterVec.DeletePartialMatch(labels)
	txIDIndexGaugeVec.DeletePartialMatch(labels)
	syncNCounterVec.DeletePartialMatch(labels)
	syncErrorNCounterVec.DeletePartialMatch(labels)
	syncSecondsCounterVec.DeletePartialMatch(labels)
	diskFullGaugeVec.DeletePartialMatch(labels)
	compactionVerifyErrorCounterVec.DeletePartialMatch(labels)
	checkpointNCounterVec.DeletePartialMatch(labels)
	checkpointErrorNCounterVec.DeletePartialMatch(labels)
	checkpointSecondsCounterVec.DeletePartialMatch(labels)
	localLTXFilesGaugeVec.DeletePartialMatch(labels)
	localLTXBytesGaugeVec.DeletePartialMatch(labels)
}

// publishMetrics runs fn while holding dbMetricOwners if this DB's metrics are
// still registered, preventing a late refresh from recreating series after Close.
func (db *DB) publishMetrics(fn func()) bool {
	dbMetricOwners.Lock()
	defer dbMetricOwners.Unlock()
	if !db.metricsRegistered {
		return false
	}
	fn()
	return true
}

// SetLogger updates the database logger and propagates to subsystems.
func (db *DB) SetLogger(logger *slog.Logger) {
	if logger == nil {
		logger = slog.Default()
	}
	db.Logger = logger
	if db.compactor != nil {
		db.compactor.setLogger(logger.With(LogKeySubsystem, LogSubsystemCompactor))
	}
	if db.Replica != nil && db.Replica.Client != nil {
		db.Replica.Client.SetLogger(db.Replica.Logger())
	}
}

// SQLDB returns a reference to the underlying sql.DB connection.
func (db *DB) SQLDB() *sql.DB {
	return db.db
}

// Path returns the path to the database.
func (db *DB) Path() string {
	return db.path
}

// SyncDiagnostic returns the latest sync/checkpoint diagnostic snapshot.
func (db *DB) SyncDiagnostic() SyncDiagnostic {
	db.syncDiag.RLock()
	defer db.syncDiag.RUnlock()

	diag := SyncDiagnostic{
		Path:                db.path,
		Active:              db.syncDiag.active,
		Operation:           string(db.syncDiag.operation),
		Phase:               string(db.syncDiag.phase),
		TXID:                uint64(db.syncDiag.txID),
		WALSize:             db.syncDiag.walSize,
		LastSyncedWALOffset: db.syncDiag.lastSyncedWALOffset,
		Snapshotting:        db.syncDiag.snapshotting,
		CheckpointMode:      db.syncDiag.checkpointMode,
		Reason:              db.syncDiag.reason,
		Error:               db.syncDiag.err,
		ExecutorWaiterCount: db.syncDiag.executorWaiterCount,
	}
	if !db.syncDiag.executorWaitStarted.IsZero() {
		startedAt := db.syncDiag.executorWaitStarted
		diag.ExecutorWaitStarted = &startedAt
		diag.ExecutorWaitSeconds = time.Since(db.syncDiag.executorWaitStarted).Seconds()
	}
	if !db.syncDiag.startedAt.IsZero() {
		startedAt := db.syncDiag.startedAt
		diag.StartedAt = &startedAt
	}
	if !db.syncDiag.updatedAt.IsZero() {
		updatedAt := db.syncDiag.updatedAt
		diag.UpdatedAt = &updatedAt
	}
	if !db.syncDiag.startedAt.IsZero() {
		end := db.syncDiag.updatedAt
		if db.syncDiag.active || end.IsZero() {
			end = time.Now()
		}
		diag.ElapsedSeconds = end.Sub(db.syncDiag.startedAt).Seconds()
	}
	return diag
}

func (db *DB) beginSyncDiag(operation diagOp) {
	now := time.Now()
	walSize, _ := db.walFileSize()

	db.syncDiag.Lock()
	db.syncDiag.active = true
	db.syncDiag.operation = operation
	db.syncDiag.phase = diagPhaseStarting
	db.syncDiag.startedAt = now
	db.syncDiag.updatedAt = now
	db.syncDiag.txID = 0
	db.syncDiag.walSize = walSize
	db.syncDiag.lastSyncedWALOffset = db.syncState.lastSyncedWALOffset
	db.syncDiag.snapshotting = false
	db.syncDiag.checkpointMode = ""
	db.syncDiag.reason = ""
	db.syncDiag.err = ""
	db.syncDiag.Unlock()
}

func (db *DB) setSyncDiagPhase(phase diagPhase, updates ...func(*diagState)) {
	db.syncDiag.Lock()
	defer db.syncDiag.Unlock()
	if !db.syncDiag.active {
		return
	}
	db.syncDiag.phase = phase
	db.syncDiag.updatedAt = time.Now()
	for _, update := range updates {
		update(&db.syncDiag)
	}
}

func (db *DB) finishSyncDiag(err error) {
	db.syncDiag.Lock()
	defer db.syncDiag.Unlock()
	if !db.syncDiag.active {
		return
	}
	db.syncDiag.active = false
	db.syncDiag.updatedAt = time.Now()
	if err != nil {
		db.syncDiag.err = err.Error()
	}
}

func (db *DB) beginSyncExecutorWait() {
	db.syncDiag.Lock()
	defer db.syncDiag.Unlock()
	if db.syncDiag.executorWaiterCount == 0 {
		db.syncDiag.executorWaitStarted = time.Now()
	}
	db.syncDiag.executorWaiterCount++
}

func (db *DB) finishSyncExecutorWait() {
	db.syncDiag.Lock()
	defer db.syncDiag.Unlock()
	db.syncDiag.executorWaiterCount--
	if db.syncDiag.executorWaiterCount == 0 {
		db.syncDiag.executorWaitStarted = time.Time{}
	}
}

// IsOpen returns true if the database has been opened.
func (db *DB) IsOpen() bool {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.opened
}

// WALPath returns the path to the database's WAL file.
func (db *DB) WALPath() string {
	return db.path + "-wal"
}

// MetaPath returns the path to the database metadata.
func (db *DB) MetaPath() string {
	return db.metaPath
}

// SetMetaPath sets the path to database metadata.
func (db *DB) SetMetaPath(path string) {
	db.metaPath = path
}

// LTXDir returns path of the root LTX directory.
func (db *DB) LTXDir() string {
	return filepath.Join(db.metaPath, "ltx")
}

// ResetLocalState removes local LTX files. The next sync continues from the
// replica's latest TXID or, if the replica is empty, starts with a snapshot.
// This is useful for recovering from corrupted or missing LTX files.
// The database file itself is not modified.
func (db *DB) ResetLocalState(ctx context.Context) error {
	// Drain outstanding replica uploads and snapshots before deleting local
	// state. Acquire locks in global order: syncSem -> snapshotGate -> execSem.
	if db.Replica != nil {
		if err := db.Replica.lockSync(ctx); err != nil {
			return err
		}
		defer db.Replica.syncSem.Release(1)
	}

	if err := db.lockSnapshotGate(ctx); err != nil {
		return err
	}
	defer db.snapshotGate.Release(1)

	// Exclude in-flight syncs, which would otherwise write back stale state.
	if err := db.lockExec(ctx); err != nil {
		return err
	}
	defer db.execSem.Release(1)

	if err := db.l0Retention.sem.Acquire(ctx, 1); err != nil {
		return err
	}
	defer db.l0Retention.sem.Release(1)
	db.l0Retention.nextCheckAt = time.Time{}

	db.Logger.Info("resetting local litestream state",
		"meta_path", db.metaPath,
		"ltx_dir", db.LTXDir())

	// In-memory state describes the files being removed. Clear it first so that
	// a partial removal still retries cleanup and re-checks the replica on the
	// next sync.
	db.mu.Lock()
	db.localStateReset = true
	db.localStateCleanupPending = true
	db.baselineTXID = 0
	db.startupVerified = false
	db.syncState = syncState{}
	db.mu.Unlock()
	db.lastLTXPage = nil

	// Clear the replica upload cursor and pending gap list while holding
	// syncSem so an empty remote cannot leave a stale cursor behind.
	if db.Replica != nil {
		db.Replica.resetSyncStateLocked()
	}

	// Always invalidate local caches on exit, including after partial removal,
	// so surviving or deleted files cannot be masked by stale cached state.
	defer db.invalidateLocalCaches()

	// Remove all LTX files
	if err := os.RemoveAll(db.LTXDir()); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove ltx directory: %w", err)
	}

	db.mu.Lock()
	db.localStateCleanupPending = false
	db.mu.Unlock()

	db.Logger.Info("local state reset complete, next sync will resume from replica position")
	return nil
}

func (db *DB) invalidateLocalCaches() {
	db.maxLTXFileInfos.Lock()
	db.maxLTXFileInfos.m = make(map[int]*ltx.FileInfo)
	db.maxLTXFileInfos.Unlock()
	db.invalidatePosCache()
}

func (db *DB) isLocalStateReset() bool {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.localStateReset
}

// LTXLevelDir returns path of the given LTX compaction level.
// Panics if level is negative.
func (db *DB) LTXLevelDir(level int) string {
	return filepath.Join(db.LTXDir(), strconv.Itoa(level))
}

// LTXPath returns the local path of a single LTX file.
// Panics if level or either txn ID is negative.
func (db *DB) LTXPath(level int, minTXID, maxTXID ltx.TXID) string {
	assert(level >= 0, "level cannot be negative")
	return filepath.Join(db.LTXLevelDir(level), ltx.FormatFilename(minTXID, maxTXID))
}

// openLocalLTXFile opens a local LTX file for reading.
// Used by the Compactor to prefer local files over remote.
func (db *DB) openLocalLTXFile(level int, minTXID, maxTXID ltx.TXID) (io.ReadCloser, error) {
	return os.Open(db.LTXPath(level, minTXID, maxTXID))
}

// deleteLocalLTXFile deletes a local LTX file.
// Used by the Compactor for retention enforcement.
func (db *DB) deleteLocalLTXFile(level int, minTXID, maxTXID ltx.TXID) error {
	path := db.LTXPath(level, minTXID, maxTXID)
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	if level == 0 {
		db.invalidatePosCache()
	}
	return nil
}

// LTXStats holds aggregated statistics about LTX files.
type LTXStats struct {
	TotalFiles int64
	TotalBytes int64
	ByLevel    map[int]LTXLevelStats
}

// LTXLevelStats holds statistics for a single compaction level.
type LTXLevelStats struct {
	Files int64
	Bytes int64
}

// LocalLTXStats returns statistics about local LTX files in the metadata directory.
// Scans the LTX directory and aggregates file counts and sizes across all levels.
func (db *DB) LocalLTXStats() (LTXStats, error) {
	stats := LTXStats{ByLevel: make(map[int]LTXLevelStats)}

	ltxDir := db.LTXDir()
	entries, err := os.ReadDir(ltxDir)
	if errors.Is(err, os.ErrNotExist) {
		return stats, nil
	} else if err != nil {
		return stats, fmt.Errorf("read ltx dir: %w", err)
	}

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}

		// Skip non-numeric or non-canonical directories (e.g., "00", "-1").
		level, err := strconv.Atoi(entry.Name())
		if err != nil || level < 0 || strconv.Itoa(level) != entry.Name() {
			continue
		}

		subdir := filepath.Join(ltxDir, entry.Name())
		files, err := os.ReadDir(subdir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			return stats, fmt.Errorf("read ltx level dir %d: %w", level, err)
		}

		var levelStats LTXLevelStats
		for _, file := range files {
			if file.IsDir() {
				continue
			}
			if _, _, err := ltx.ParseFilename(file.Name()); err != nil {
				continue // skip non-LTX files
			}

			info, err := file.Info()
			if errors.Is(err, os.ErrNotExist) {
				continue // file removed concurrently by retention
			} else if err != nil {
				return stats, fmt.Errorf("stat ltx file %s: %w", file.Name(), err)
			}

			levelStats.Files++
			levelStats.Bytes += info.Size()
		}

		if levelStats.Files > 0 {
			stats.ByLevel[level] = levelStats
			stats.TotalFiles += levelStats.Files
			stats.TotalBytes += levelStats.Bytes
		}
	}

	return stats, nil
}

// updateLocalLTXMetrics updates Prometheus metrics for local LTX files.
func (db *DB) updateLocalLTXMetrics() {
	stats, err := db.LocalLTXStats()
	if err != nil {
		db.Logger.Debug("failed to collect local LTX stats", "error", err)
		return
	}

	db.publishMetrics(func() {
		db.localLTXFilesGauge.Set(float64(stats.TotalFiles))
		db.localLTXBytesGauge.Set(float64(stats.TotalBytes))
	})
}

// maybeUpdateLocalLTXMetrics refreshes local LTX metrics outside execSem.
// When synced is true it updates immediately; idle ticks are throttled.
func (db *DB) maybeUpdateLocalLTXMetrics(synced bool) {
	if !db.localLTXMetricsMu.TryLock() {
		return
	}
	defer db.localLTXMetricsMu.Unlock()

	if !synced && !db.lastLocalLTXMetricsAt.IsZero() && time.Since(db.lastLocalLTXMetricsAt) < defaultLocalLTXMetricsInterval {
		return
	}

	db.updateLocalLTXMetrics()
	db.lastLocalLTXMetricsAt = time.Now()
}

// MaxLTX returns the last LTX file written to level 0.
func (db *DB) MaxLTX() (minTXID, maxTXID ltx.TXID, err error) {
	ents, err := os.ReadDir(db.LTXLevelDir(0))
	if os.IsNotExist(err) {
		return 0, 0, nil // no LTX files written
	} else if err != nil {
		return 0, 0, err
	}

	// Find highest txn ID.
	for _, ent := range ents {
		if min, max, err := ltx.ParseFilename(ent.Name()); err != nil {
			continue // invalid LTX filename
		} else if max > maxTXID {
			minTXID, maxTXID = min, max
		}
	}
	return minTXID, maxTXID, nil
}

// openLevel0Anchor opens the local L0 file with MaxTXID == maxTXID (either a
// snapshot [1, maxTXID], including [1,1], or a [maxTXID, maxTXID] file for maxTXID > 1).
func (db *DB) openLevel0Anchor(maxTXID ltx.TXID) (f *os.File, minTXID ltx.TXID, err error) {
	minTXID = maxTXID
	path := db.LTXPath(0, minTXID, maxTXID)
	f, err = os.Open(path)
	if errors.Is(err, os.ErrNotExist) && maxTXID > 1 {
		minTXID = 1
		path = db.LTXPath(0, minTXID, maxTXID)
		f, err = os.Open(path)
	}
	if err != nil {
		return nil, 0, NewLTXError("open", path, 0, uint64(minTXID), uint64(maxTXID), err)
	}
	return f, minTXID, nil
}

// uploadTarget resolves the local L0 file to upload for fromTXID and its
// destination remote level: [1, k] snapshots (including the initial [1,1] base)
// go to SnapshotLevel (L9); [k, k] files with k > 1 (increments and full
// checkpoint-boundary images) go to L0. Returned maxTXID may exceed fromTXID
// when a wider local snapshot subsumes it.
func (db *DB) uploadTarget(fromTXID ltx.TXID) (minTXID, maxTXID ltx.TXID, remoteLevel int, err error) {
	if _, err := os.Stat(db.LTXPath(0, 1, fromTXID)); err == nil {
		return 1, fromTXID, SnapshotLevel, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return 0, 0, 0, err
	}
	if _, err := os.Stat(db.LTXPath(0, fromTXID, fromTXID)); err == nil {
		return fromTXID, fromTXID, 0, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return 0, 0, 0, err
	}

	if k, err := db.currentSnapshotMaxTXID(); err != nil {
		return 0, 0, 0, err
	} else if k >= fromTXID {
		return 1, k, SnapshotLevel, nil
	}

	path := db.LTXPath(0, fromTXID, fromTXID)
	return 0, 0, 0, NewLTXError("open", path, 0, uint64(fromTXID), uint64(fromTXID), os.ErrNotExist)
}

// currentSnapshotMaxTXID returns the highest MaxTXID among local L0 snapshot
// files ([1, k]), or 0 if none exist.
func (db *DB) currentSnapshotMaxTXID() (ltx.TXID, error) {
	ents, err := os.ReadDir(db.LTXLevelDir(0))
	if err != nil {
		return 0, err
	}
	var maxTXID ltx.TXID
	for _, ent := range ents {
		min, max, err := ltx.ParseFilename(ent.Name())
		if err != nil {
			continue
		}
		if min == 1 && max > maxTXID {
			maxTXID = max
		}
	}
	return maxTXID, nil
}

func (db *DB) reconcileLocalSnapshots(remoteTXID ltx.TXID) error {
	entries, err := os.ReadDir(db.LTXLevelDir(0))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		minTXID, maxTXID, err := ltx.ParseFilename(entry.Name())
		if err != nil || minTXID != 1 || maxTXID >= remoteTXID {
			continue
		}
		if err := os.Remove(filepath.Join(db.LTXLevelDir(0), entry.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

// deleteSupersededLocalSnapshot removes the local staging copy of a sync-path
// snapshot once the replica advances past it. Sync-path snapshots upload to L9
// and are not cleaned up by EnforceL0RetentionByTime.
func (db *DB) deleteSupersededLocalSnapshot(prevTXID, curMinTXID, curMaxTXID ltx.TXID) {
	if prevTXID == 0 {
		return
	}
	stalePath := db.LTXPath(0, 1, prevTXID)
	if stalePath == db.LTXPath(0, curMinTXID, curMaxTXID) {
		return
	}
	// Best-effort cleanup; reconcileLocalSnapshots removes leftovers on resume.
	if err := os.Remove(stalePath); err != nil && !errors.Is(err, os.ErrNotExist) {
		db.Logger.Debug("failed to remove superseded local snapshot file", "path", stalePath, "error", err)
	}
}

// FileInfo returns the cached file stats for the database file when it was initialized.
func (db *DB) FileInfo() os.FileInfo {
	return db.fileInfo
}

// DirInfo returns the cached file stats for the parent directory of the database file when it was initialized.
func (db *DB) DirInfo() os.FileInfo {
	return db.dirInfo
}

// Pos returns the current replication position of the database.
// The result is cached and invalidated when L0 LTX files change.
func (db *DB) Pos() (ltx.Pos, error) {
	db.pos.Lock()
	defer db.pos.Unlock()

	if db.pos.value != nil {
		return *db.pos.value, nil
	}

	minTXID, maxTXID, err := db.MaxLTX()
	if err != nil {
		return ltx.Pos{}, err
	} else if minTXID == 0 {
		return ltx.Pos{}, nil // no replication yet
	}

	ltxPath := db.LTXPath(0, minTXID, maxTXID)
	f, err := os.Open(ltxPath)
	if err != nil {
		return ltx.Pos{}, NewLTXError("open", ltxPath, 0, uint64(minTXID), uint64(maxTXID), err)
	}
	defer func() { _ = f.Close() }()

	dec := ltx.NewDecoder(f)
	if err := dec.Verify(); err != nil {
		return ltx.Pos{}, NewLTXError("verify", ltxPath, 0, uint64(minTXID), uint64(maxTXID), fmt.Errorf("%w: %w", ErrLTXCorrupted, err))
	}

	pos := dec.PostApplyPos()
	db.pos.value = &pos

	return pos, nil
}

// invalidatePosCache clears the cached position so the next call to Pos()
// recomputes it from disk. Call this when L0 LTX files are deleted or
// when the L0 directory is cleared.
func (db *DB) invalidatePosCache() {
	db.pos.Lock()
	db.pos.value = nil
	db.pos.Unlock()
}

// Notify returns a channel that closes when the shadow WAL changes.
func (db *DB) Notify() <-chan struct{} {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.notify
}

// PageSize returns the page size of the underlying database.
// Only valid after database exists & Init() has successfully run.
func (db *DB) PageSize() int {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.pageSize
}

func (db *DB) checkStartupReady() error {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if !db.startupVerified {
		return &DBNotReadyError{Reason: "startup WAL verification pending"}
	}
	return nil
}

// RecordSuccessfulSync marks the current time as a successful sync.
// Used by heartbeat monitoring to determine if a ping should be sent.
func (db *DB) RecordSuccessfulSync() {
	db.lastSuccessfulSyncMu.Lock()
	defer db.lastSuccessfulSyncMu.Unlock()
	db.lastSuccessfulSyncAt = time.Now()
}

// LastSuccessfulSyncAt returns the time of the last successful sync.
func (db *DB) LastSuccessfulSyncAt() time.Time {
	db.lastSuccessfulSyncMu.RLock()
	defer db.lastSuccessfulSyncMu.RUnlock()
	return db.lastSuccessfulSyncAt
}

// SyncStatus represents the current replication state of the database.
type SyncStatus struct {
	LocalTXID  ltx.TXID
	RemoteTXID ltx.TXID
	InSync     bool
}

// SyncStatus returns the current replication status of the database, comparing
// the local transaction position against the replica's calculated resume
// position. This method may perform remote I/O.
func (db *DB) SyncStatus(ctx context.Context) (SyncStatus, error) {
	if db.Replica == nil {
		return SyncStatus{}, fmt.Errorf("no replica configured")
	}

	localPos, err := db.Pos()
	if err != nil {
		return SyncStatus{}, fmt.Errorf("local position: %w", err)
	}

	remotePos, _, err := db.Replica.calcPos(ctx)
	if err != nil {
		return SyncStatus{}, fmt.Errorf("remote position: %w", err)
	}

	return SyncStatus{
		LocalTXID:  localPos.TXID,
		RemoteTXID: remotePos.TXID,
		InSync:     localPos.TXID > 0 && localPos.TXID == remotePos.TXID,
	}, nil
}

// SyncAndWait performs a full sync: WAL to LTX files, then LTX files to remote
// replica. Blocks until both stages complete.
func (db *DB) SyncAndWait(ctx context.Context) error {
	if db.Replica == nil {
		return fmt.Errorf("no replica configured")
	}

	if err := db.Sync(ctx); err != nil {
		return fmt.Errorf("db sync: %w", err)
	}
	if err := db.Replica.Sync(ctx); err != nil {
		return fmt.Errorf("replica sync: %w", err)
	}
	return nil
}

// EnsureExists restores the database from the configured replica if the local
// database file does not exist. If no backup is available, it returns nil and
// a fresh database will be created on Open(). Must be called before Open().
func (db *DB) EnsureExists(ctx context.Context) error {
	if db.Replica == nil {
		return fmt.Errorf("no replica configured")
	}
	if db.Replica.Client == nil {
		return fmt.Errorf("no replica client configured")
	}

	if _, err := os.Stat(db.Path()); err == nil {
		return nil
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("stat database: %w", err)
	}

	if dir := filepath.Dir(db.Path()); dir != "." {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return fmt.Errorf("create parent directory: %w", err)
		}
	}

	opt := NewRestoreOptions()
	opt.OutputPath = db.Path()
	opt.IntegrityCheck = IntegrityCheckQuick

	if err := db.Replica.Restore(ctx, opt); err != nil {
		if errors.Is(err, ErrTxNotAvailable) || errors.Is(err, ErrNoSnapshots) {
			db.Logger.Debug("no backup found, will create fresh database")
			return nil
		}
		return fmt.Errorf("restore from backup: %w", err)
	}

	db.Logger.Info("database restored from backup", "path", db.Path())
	return nil
}

// Open initializes the background monitoring goroutine.
func (db *DB) Open() (err error) {
	db.mu.Lock()
	if db.opened {
		db.mu.Unlock()
		return nil // already open
	}
	// Recreate context for fresh start (handles reopen after close)
	db.ctx, db.cancel = context.WithCancel(context.Background())
	db.syncState.walContinuityVerified = false
	db.mu.Unlock()

	// Close deletes the per-database series, so recreate them.
	db.initMetrics()

	// Validate fields on database.
	if db.Replica == nil {
		return fmt.Errorf("replica required before opening database")
	}
	if db.Replica.Client == nil {
		return fmt.Errorf("replica client required before opening database")
	}
	if db.MinCheckpointPageN <= 0 {
		return fmt.Errorf("minimum checkpoint page count required")
	}

	// Clear old temporary files that my have been left from a crash.
	if err := removeTmpFiles(db.metaPath); err != nil {
		return fmt.Errorf("cannot remove tmp files: %w", err)
	}

	// Set the compactor client once before starting any goroutines.
	db.compactor.VerifyCompaction = db.VerifyCompaction
	db.compactor.RetentionEnabled = db.RetentionEnabled
	db.compactor.client = db.Replica.Client
	db.compactor.SpillDir = db.metaPath

	db.mu.Lock()
	err = db.initLocal(db.ctx)
	db.mu.Unlock()
	if err != nil {
		db.cancel()
		return fmt.Errorf("initialize local database: %w", err)
	}

	// Start monitoring SQLite database in a separate goroutine.
	if db.MonitorInterval > 0 {
		db.wg.Go(db.monitor)
	}

	// Mark as opened only after successful initialization.
	db.mu.Lock()
	db.opened = true
	db.mu.Unlock()

	return nil
}

// Close flushes outstanding WAL writes to replicas, releases the read lock,
// and closes the database. If Done is set, closing it interrupts the shutdown
// sync retry loop and cancels any in-flight sync attempt.
func (db *DB) Close(ctx context.Context) (err error) {
	db.cancel()
	db.wg.Wait()

	// Stop the replica monitor before acquiring syncSem/execSem so an in-flight
	// replica sync taking a fallback snapshot cannot deadlock waiting for execSem.
	if db.Replica != nil {
		if e := db.Replica.Stop(false); e != nil && err == nil {
			err = e
		}
	}

	// Acquire syncSem -> snapshotGate -> execSem to match the global lock order
	// used by ResetLocalState, Snapshot, and Replica.syncOnce (gap repair).
	// Acquire without honoring caller cancellation: the cleanup below (read lock
	// release, handle closes, state reset) must always run or the DB is left
	// half-closed with its read lock held. Semaphore acquisition fails
	// immediately on an already-done context even when the semaphore is free.
	if db.Replica != nil {
		if err := db.Replica.syncSem.Acquire(context.WithoutCancel(ctx), 1); err != nil {
			return err
		}
		defer db.Replica.syncSem.Release(1)
	}
	if err := db.snapshotGate.Acquire(context.WithoutCancel(ctx), 1); err != nil {
		return err
	}
	defer db.snapshotGate.Release(1)
	if err := db.execSem.Acquire(context.WithoutCancel(ctx), 1); err != nil {
		return err
	}
	defer db.execSem.Release(1)

	// Perform a final db sync, if initialized. Skip reporting os.ErrNotExist
	// when the database file itself was already removed on disk (e.g., when
	// DirectoryMonitor unregisters a deleted database).
	if db.db != nil {
		if e := db.syncDBForShutdownWithRetry(ctx, dbShutdownSyncer{db: db}); e != nil {
			if !errors.Is(e, os.ErrNotExist) {
				err = e
			} else if _, statErr := os.Stat(db.path); !errors.Is(statErr, os.ErrNotExist) {
				err = e
			}
		}
	}

	// Ensure replicas perform a final sync and stop replicating.
	if db.Replica != nil {
		if db.db != nil {
			if e := db.syncReplicaWithRetry(db.withShutdownLocks(ctx)); e != nil && err == nil {
				err = e
			}
		}
		if e := db.Replica.Stop(true); e != nil && err == nil {
			err = e
		}
	}

	// Release the read lock to allow other applications to handle checkpointing.
	if db.rtx != nil {
		if e := db.releaseReadLock(); e != nil && err == nil {
			err = e
		}
	}

	db.mu.Lock()
	sqlDB := db.db
	f := db.f
	db.db = nil
	db.f = nil
	db.opened = false
	db.replicaInitialized = false
	db.localStateReset = false
	db.localStateCleanupPending = false
	db.baselineTXID = 0
	db.startupVerified = false
	db.syncState = syncState{}
	db.rtx = nil
	db.mu.Unlock()

	if sqlDB != nil {
		if e := sqlDB.Close(); e != nil && err == nil {
			err = e
		}
	}

	if f != nil {
		if e := f.Close(); e != nil && err == nil {
			err = e
		}
	}

	// Remove this database's series now that the final sync has recorded
	// its last values.
	db.deleteMetrics()

	return err
}

type shutdownSyncer interface {
	Sync(ctx context.Context) error
}

type dbShutdownSyncer struct {
	db *DB
}

func (s dbShutdownSyncer) Sync(ctx context.Context) error {
	_, err := s.db.syncLocked(ctx, 0, false)
	return err
}

var (
	errWALBoundaryBusy       = errors.New("SQLITE_BUSY: committed WAL boundary unavailable")
	errWALGenerationChanged  = errors.New("WAL generation changed while reading committed boundary")
	errShutdownDBSyncTimeout = errors.New("shutdown db sync retry timeout")
)

func withDoneCancel(ctx context.Context, done <-chan struct{}) (context.Context, func()) {
	if done == nil {
		return ctx, func() {}
	}
	doneCtx, cancel := context.WithCancelCause(ctx)
	select {
	case <-done:
		cancel(ErrShutdownInterrupted)
		return doneCtx, func() {}
	default:
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		select {
		case <-done:
			cancel(ErrShutdownInterrupted)
		case <-doneCtx.Done():
		}
	})
	return doneCtx, func() {
		cancel(nil)
		wg.Wait()
	}
}

func isShutdownSyncRetryable(err error) bool {
	if err == nil {
		return false
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		hasNonNil := false
		for _, e := range multi.Unwrap() {
			if e == nil {
				continue
			}
			hasNonNil = true
			if !isShutdownSyncRetryable(e) {
				return false
			}
		}
		return hasNonNil
	}
	if wrapped := errors.Unwrap(err); wrapped != nil {
		return isShutdownSyncRetryable(wrapped)
	}
	if sqliteErr, ok := errors.AsType[*sqlite.Error](err); ok {
		return sqliteErr.Code()&0xff == sqlite3.SQLITE_BUSY
	}
	return errors.Is(err, errWALBoundaryBusy) || errors.Is(err, errWALGenerationChanged)
}

func shutdownCallerCancelError(ctx context.Context, lastErr error) error {
	cause := context.Cause(ctx)
	if cause != nil && !errors.Is(cause, ctx.Err()) {
		return errors.Join(cause, ctx.Err(), lastErr)
	}
	return errors.Join(cause, lastErr)
}

func (db *DB) syncDBForShutdownWithRetry(ctx context.Context, syncer shutdownSyncer) error {
	done := db.Done
	startTime := time.Now()

	if done != nil {
		select {
		case <-done:
			db.Logger.Warn("shutdown db sync skipped, interrupted by signal",
				"attempts", 0,
				"duration", time.Since(startTime))
			return fmt.Errorf("shutdown db sync after 0 attempts: %w", ErrShutdownInterrupted)
		default:
		}
	}

	baseCtx, cancelDone := withDoneCancel(ctx, done)
	defer cancelDone()

	attempt := 1
	lastErr := syncer.Sync(baseCtx)
	if lastErr == nil {
		return nil
	}
	if errors.Is(context.Cause(baseCtx), ErrShutdownInterrupted) {
		db.Logger.Warn("shutdown db sync interrupted by signal",
			"attempts", attempt,
			"duration", time.Since(startTime),
			"error", lastErr)
		return fmt.Errorf("shutdown db sync after %d attempts: %w", attempt, ErrShutdownInterrupted)
	}
	if ctx.Err() != nil {
		return shutdownCallerCancelError(ctx, lastErr)
	}

	timeout := db.ShutdownSyncTimeout
	if timeout == 0 || !isShutdownSyncRetryable(lastErr) {
		return lastErr
	}

	interval := db.ShutdownSyncInterval
	if interval == 0 {
		interval = DefaultShutdownSyncInterval
	}
	retryInterval := min(interval, 50*time.Millisecond)

	retryCtx, retryCancel := context.WithTimeoutCause(baseCtx, timeout, errShutdownDBSyncTimeout)
	defer retryCancel()

	handleRetryStop := func() error {
		if errors.Is(context.Cause(retryCtx), ErrShutdownInterrupted) {
			db.Logger.Warn("shutdown db sync interrupted by signal",
				"attempts", attempt,
				"duration", time.Since(startTime),
				"error", lastErr)
			return fmt.Errorf("shutdown db sync after %d attempts: %w", attempt, ErrShutdownInterrupted)
		}
		if ctx.Err() != nil {
			return shutdownCallerCancelError(ctx, lastErr)
		}
		db.Logger.Error("shutdown db sync failed after timeout",
			"attempts", attempt,
			"duration", time.Since(startTime),
			"error", lastErr)
		return fmt.Errorf("shutdown db sync timeout after %d attempts: %w", attempt, errors.Join(retryCtx.Err(), lastErr))
	}

	for {
		db.Logger.Debug("shutdown db sync busy, retrying",
			"attempts", attempt,
			"error", lastErr,
			"retry_in", retryInterval)

		timer := time.NewTimer(retryInterval)
		select {
		case <-retryCtx.Done():
			timer.Stop()
			return handleRetryStop()
		case <-timer.C:
		}

		if retryCtx.Err() != nil {
			return handleRetryStop()
		}

		attempt++
		if err := syncer.Sync(retryCtx); err == nil {
			db.Logger.Info("shutdown db sync succeeded after retry",
				"attempts", attempt,
				"duration", time.Since(startTime))
			return nil
		} else {
			lastErr = err
		}

		if retryCtx.Err() != nil {
			return handleRetryStop()
		}
		if !isShutdownSyncRetryable(lastErr) {
			return lastErr
		}
	}
}

// syncReplicaWithRetry attempts to sync the replica with retry logic for shutdown.
// It retries until success, timeout, or context cancellation. If db.Done is non-nil,
// closing it cancels any in-flight sync attempt and exits the retry loop.
// If ShutdownSyncTimeout is 0, it performs a single sync attempt without retries.
func (db *DB) syncReplicaWithRetry(ctx context.Context) error {
	if db.Replica == nil {
		return nil
	}

	done := db.Done
	timeout := db.ShutdownSyncTimeout
	interval := db.ShutdownSyncInterval

	if timeout == 0 {
		return db.Replica.Sync(ctx)
	}

	if interval == 0 {
		interval = DefaultShutdownSyncInterval
	}

	deadlineCtx, deadlineCancel := context.WithTimeout(ctx, timeout)
	defer deadlineCancel()

	syncCtx, cancelDone := withDoneCancel(deadlineCtx, done)
	defer cancelDone()

	var lastErr error
	attempt := 0
	startTime := time.Now()

	for {
		if done != nil {
			select {
			case <-done:
				db.Logger.Warn("shutdown sync skipped, interrupted by signal",
					"attempts", attempt,
					"duration", time.Since(startTime))
				return fmt.Errorf("after %d attempts: %w", attempt, ErrShutdownInterrupted)
			default:
			}
		}

		attempt++

		if err := db.Replica.Sync(syncCtx); err == nil {
			if attempt > 1 {
				db.Logger.Info("shutdown sync succeeded after retry",
					"attempts", attempt,
					"duration", time.Since(startTime))
			}
			return nil
		} else {
			lastErr = err
		}

		select {
		case <-deadlineCtx.Done():
			db.Logger.Error("shutdown sync failed after timeout",
				"attempts", attempt,
				"duration", time.Since(startTime),
				"error", lastErr)
			return fmt.Errorf("shutdown sync timeout after %d attempts: %w", attempt, lastErr)
		case <-done:
			db.Logger.Warn("shutdown sync interrupted by signal",
				"attempts", attempt,
				"duration", time.Since(startTime),
				"error", lastErr)
			return fmt.Errorf("after %d attempts: %w", attempt, ErrShutdownInterrupted)
		default:
		}

		if done != nil {
			db.Logger.Warn("shutdown sync failed, retrying (press Ctrl+C again to skip)",
				"attempts", attempt,
				"error", lastErr,
				"elapsed", time.Since(startTime),
				"remaining", time.Until(startTime.Add(timeout)))
		} else {
			db.Logger.Warn("shutdown sync failed, retrying",
				"attempts", attempt,
				"error", lastErr,
				"elapsed", time.Since(startTime),
				"remaining", time.Until(startTime.Add(timeout)))
		}

		timer := time.NewTimer(interval)
		select {
		case <-timer.C:
		case <-deadlineCtx.Done():
			timer.Stop()
			return fmt.Errorf("shutdown sync timeout after %d attempts: %w", attempt, lastErr)
		case <-done:
			timer.Stop()
			db.Logger.Warn("shutdown sync interrupted by signal",
				"attempts", attempt,
				"duration", time.Since(startTime))
			return fmt.Errorf("after %d attempts: %w", attempt, ErrShutdownInterrupted)
		}
	}
}

const persistWALDriverName = "litestream-sqlite"

func init() {
	drv := &sqlite.Driver{}
	drv.RegisterConnectionHook(func(conn sqlite.ExecQuerierContext, _ string) error {
		fc, ok := conn.(sqlite.FileControl)
		if !ok {
			return fmt.Errorf("driver does not implement FileControl")
		}
		if _, err := fc.FileControlPersistWAL("main", 1); err != nil {
			return fmt.Errorf("FileControlPersistWAL: %w", err)
		}
		return nil
	})
	sql.Register(persistWALDriverName, drv)
}

func sqliteFileURI(path string) string {
	return "file:" + url.PathEscape(path)
}

// init initializes the connection to the database.
// Skipped if already initialized or if the database file does not exist.
func (db *DB) init(ctx context.Context) error {
	if err := db.initLocal(ctx); err != nil {
		return err
	} else if db.db == nil || (db.replicaInitialized && !db.localStateReset) {
		return nil
	}

	if db.localStateCleanupPending {
		err := os.RemoveAll(db.LTXDir())
		db.invalidateLocalCaches()
		if err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove ltx directory: %w", err)
		}
		db.localStateCleanupPending = false
	}

	if db.Replica != nil {
		if err := db.checkDatabaseBehindReplica(ctx); err != nil {
			return fmt.Errorf("check database behind replica: %w", err)
		}
	}
	db.localStateReset = false

	// The replica monitor is already running if this follows a local state reset.
	if db.replicaInitialized {
		return nil
	}

	if db.Replica != nil {
		if err := db.Replica.Start(db.ctx); err != nil {
			return err
		}
	}

	db.replicaInitialized = true
	return nil
}

func (db *DB) initLocal(ctx context.Context) (err error) {
	// Exit if already initialized.
	if db.db != nil {
		return nil
	}

	// Exit if no database file exists.
	fi, err := os.Stat(db.path)
	if os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	db.fileInfo = fi

	// Obtain permissions for parent directory.
	if fi, err = os.Stat(filepath.Dir(db.path)); err != nil {
		return err
	}
	db.dirInfo = fi

	dsn := fmt.Sprintf("%s?_pragma=busy_timeout(%d)&_pragma=wal_autocheckpoint(0)",
		sqliteFileURI(db.path), db.BusyTimeout.Milliseconds())

	if db.db, err = sql.Open(persistWALDriverName, dsn); err != nil {
		return err
	}

	// Open long-running database file descriptor. Required for non-OFD locks.
	if db.f, err = os.Open(db.path); err != nil {
		err = errors.Join(fmt.Errorf("open db file descriptor: %w", err), db.db.Close())
		db.db = nil
		return err
	}

	// Ensure database is closed if init fails.
	// Initialization can retry on next sync.
	defer func() {
		if err != nil {
			_ = db.releaseReadLock()
			db.db.Close()
			db.f.Close()
			db.db, db.f = nil, nil
			db.pageSize = 0
		}
	}()

	// Enable WAL and ensure it is set. New mode should be returned on success:
	// https://www.sqlite.org/pragma.html#pragma_journal_mode
	var mode string
	if err := db.db.QueryRowContext(ctx, `PRAGMA journal_mode = wal;`).Scan(&mode); err != nil {
		return err
	} else if mode != "wal" {
		return fmt.Errorf("enable wal failed, mode=%q", mode)
	}

	// Create a table to force writes to the WAL when empty.
	// There should only ever be one row with id=1.
	if _, err := db.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS _litestream_seq (id INTEGER PRIMARY KEY, seq INTEGER);`); err != nil {
		return fmt.Errorf("create _litestream_seq table: %w", err)
	}

	// Create a lock table to force write locks during sync.
	// The sync write transaction always rolls back so no data should be in this table.
	if _, err := db.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS _litestream_lock (id INTEGER);`); err != nil {
		return fmt.Errorf("create _litestream_lock table: %w", err)
	}

	// Start a long-running read transaction to prevent other transactions
	// from checkpointing.
	if err := db.acquireReadLock(ctx); err != nil {
		return fmt.Errorf("acquire read lock: %w", err)
	}

	// Read page size.
	if err := db.db.QueryRowContext(ctx, `PRAGMA page_size;`).Scan(&db.pageSize); err != nil {
		return fmt.Errorf("read page size: %w", err)
	} else if db.pageSize <= 0 {
		return fmt.Errorf("invalid db page size: %d", db.pageSize)
	}

	// Ensure meta directory structure exists.
	if err := internal.MkdirAll(db.metaPath, db.dirInfo); err != nil {
		return err
	}

	// Ensure WAL has at least one frame in it.
	if err := db.ensureWALExists(ctx); err != nil {
		return fmt.Errorf("ensure wal exists: %w", err)
	}

	return nil
}

/*
// verifyHeadersMatch returns an error if
func (db *DB) verifyHeadersMatch() error {
	pos, err := db.Pos()
	if err != nil {
		return false, fmt.Errorf("cannot determine position: %w", err)
	} else if pos.TXID == 0 {
		return true, nil // no replication performed yet
	}

	hdr0, err := readWALHeader(db.WALPath())
	if os.IsNotExist(err) {
		return false, fmt.Errorf("no wal: %w", err)
	} else if err != nil {
		return false, fmt.Errorf("read wal header: %w", err)
	}
	salt1 := binary.BigEndian.Uint32(hdr0[16:])
	salt2 := binary.BigEndian.Uint32(hdr0[20:])

	ltxPath := db.LTXPath(0, pos.TXID, pos.TXID)
	f, err := os.Open(ltxPath)
	if err != nil {
		return false, fmt.Errorf("open ltx path: %w", err)
	}
	defer func() { _ = f.Close() }()

	dec := ltx.NewDecoder(f)
	if err := dec.DecodeHeader(); err != nil {
		return false, fmt.Errorf("decode ltx header: %w", err)
	}
	hdr1 := dec.Header()
	if salt1 != hdr1.WALSalt1 || salt2 != hdr1.WALSalt2 {
		db.Logger.Log(internal.LevelTrace, "salt mismatch",
			"path", ltxPath,
			"wal", [2]uint32{salt1, salt2},
			"ltx", [2]uint32{hdr1.WALSalt1, hdr1.WALSalt2})
		return false, nil
	}
	return true, nil
}
*/

// acquireReadLock begins a read transaction on the database to prevent checkpointing.
func (db *DB) acquireReadLock(ctx context.Context) error {
	if db.rtx != nil {
		return nil
	}

	// Start long running read-transaction to prevent checkpoints. The
	// transaction outlives this call, and database/sql rolls it back when its
	// BeginTx context is cancelled, so detach it from the caller's context
	// (e.g. a control socket request that is cancelled when it returns).
	tx, err := db.db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return err
	}

	// Execute read query to obtain read lock.
	if _, err := tx.ExecContext(ctx, `SELECT COUNT(1) FROM _litestream_seq;`); err != nil {
		_ = tx.Rollback()
		return err
	}

	// Track transaction so we can release it later before checkpoint.
	db.rtx = tx
	return nil
}

// releaseReadLock rolls back the long-running read transaction.
func (db *DB) releaseReadLock() error {
	// Ignore if we do not have a read lock.
	if db.rtx == nil {
		return nil
	}

	// Rollback & clear read transaction.
	// Use rollback() helper to suppress "already rolled back" errors that can
	// occur during shutdown when concurrent checkpoint and close operations
	// both attempt to release the read lock. See issue #934.
	err := rollback(db.rtx)
	db.rtx = nil
	return err
}

// Sync copies pending data from the WAL to the shadow WAL.
func (db *DB) Sync(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return context.Cause(ctx)
		}

		result, err := db.syncOnce(ctx, db.MaxSyncWALBytes)
		if err != nil {
			return err
		} else if !result.synced || !result.limited || result.syncedToWALEnd {
			return nil
		}
	}
}

func (db *DB) syncOnce(ctx context.Context, maxSyncWALBytes int64) (syncResult, error) {
	result, err := func() (syncResult, error) {
		if err := db.lockExec(ctx); err != nil {
			return syncResult{}, err
		}
		defer db.execSem.Release(1)
		return db.syncLocked(ctx, maxSyncWALBytes, true)
	}()
	if err == nil && !result.limited {
		db.maybeUpdateLocalLTXMetrics(result.synced)
	}
	return result, err
}

func (db *DB) lockExec(ctx context.Context) error {
	if db.execSem.TryAcquire(1) {
		return nil
	}
	db.beginSyncExecutorWait()
	defer db.finishSyncExecutorWait()

	if err := db.execSem.Acquire(ctx, 1); err != nil {
		return fmt.Errorf("wait for db sync executor: %w", context.Cause(ctx))
	}
	return nil
}

// addDurationToCounter records positive durations without allowing a clock
// adjustment to panic a Prometheus counter.
func addDurationToCounter(counter prometheus.Counter, d time.Duration) {
	if d > 0 {
		counter.Add(d.Seconds())
	}
}

func (db *DB) syncLocked(ctx context.Context, maxSyncWALBytes int64, checkpoint bool) (result syncResult, err error) {
	db.beginSyncDiag(diagOpSync)
	defer func() { db.finishSyncDiag(err) }()

	// Track total sync metrics.
	t := time.Now()
	defer func() {
		db.syncNCounter.Inc()
		if err != nil {
			db.syncErrorNCounter.Inc()
		}
		if isDiskFullError(err) {
			db.diskFullGauge.Set(1)
		} else {
			db.diskFullGauge.Set(0)
		}
		addDurationToCounter(db.syncSecondsCounter, time.Since(t))
	}()

	exec, err := db.newSyncExecutor(ctx)
	if err != nil {
		return result, err
	} else if exec == nil {
		db.Logger.Debug("sync: no database found")
		return result, nil
	}
	defer func() {
		db.applySyncExecutor(exec, true)
		if err == nil {
			db.mu.Lock()
			db.startupVerified = true
			db.mu.Unlock()
		}
	}()

	// Ensure WAL has at least one frame in it.
	db.setSyncDiagPhase(diagPhaseEnsureWAL, func(s *diagState) {
		s.lastSyncedWALOffset = exec.state.lastSyncedWALOffset
	})
	if err := db.ensureWALExists(ctx); err != nil {
		return result, fmt.Errorf("ensure wal exists: %w", err)
	}

	db.setSyncDiagPhase(diagPhaseVerifyAndSync, func(s *diagState) {
		s.txID = exec.pos.TXID + 1
	})
	result, err = db.verifyAndSyncWithExecutor(ctx, false, exec, maxSyncWALBytes)
	if err != nil {
		return result, err
	}
	exec.applySyncResult(result)

	// Track that data was synced for time-based checkpoint decisions.
	if result.synced {
		exec.state.syncedSinceCheckpoint = true
	}

	// Checkpoint checks normally wait until the WAL is fully synced, but the
	// emergency truncate threshold must be honored even mid catch-up:
	// sustained writes could otherwise keep every chunk limited and defer the
	// truncate checkpoint indefinitely, growing the WAL without bound.
	if checkpoint && (!result.limited || result.syncedToWALEnd || db.exceedsTruncateThreshold(result.origWALSize)) {
		db.setSyncDiagPhase(diagPhaseCheckpointIfNeeded, func(s *diagState) {
			s.txID = exec.pos.TXID
			s.lastSyncedWALOffset = exec.state.lastSyncedWALOffset
		})
		if err := db.checkpointIfNeeded(ctx, exec, result.origWALSize, result.newWALSize); err != nil {
			return result, fmt.Errorf("checkpoint: %w", err)
		}
	}

	db.setSyncDiagPhase(diagPhaseUpdateMetrics, func(s *diagState) {
		s.txID = exec.pos.TXID
		s.lastSyncedWALOffset = exec.state.lastSyncedWALOffset
	})

	// Compute current index and total shadow WAL size.
	db.txIDGauge.Set(float64(exec.pos.TXID))

	// Update file size metrics.
	if fi, err := os.Stat(db.path); err == nil {
		db.dbSizeGauge.Set(float64(fi.Size()))
	}
	db.walSizeGauge.Set(float64(exec.state.lastSyncedWALOffset))

	return result, nil
}

func (db *DB) verifyAndSync(ctx context.Context, checkpointing bool, state *syncState) (syncResult, error) {
	pos, err := db.Pos()
	if err != nil {
		return syncResult{}, fmt.Errorf("pos: %w", err)
	}

	return db.verifyAndSyncWithExecutor(ctx, checkpointing, &syncExecutor{
		state: *state,
		pos:   pos,
	}, 0)
}

func (db *DB) verifyAndSyncWithExecutor(ctx context.Context, checkpointing bool, exec *syncExecutor, maxSyncWALBytes int64) (syncResult, error) {
	return db.verifyAndSyncWithProof(ctx, checkpointing, exec, maxSyncWALBytes, nil)
}

func (db *DB) verifyAndSyncWithProof(ctx context.Context, checkpointing bool, exec *syncExecutor, maxSyncWALBytes int64, proof *walResetProof) (syncResult, error) {
	db.setSyncDiagPhase(diagPhaseStatWAL, func(s *diagState) {
		s.txID = exec.pos.TXID + 1
		s.lastSyncedWALOffset = exec.state.lastSyncedWALOffset
	})

	// Use the last synced WAL offset as the logical size for checkpoint decisions.
	// This avoids using file size which may include stale frames with old salt
	// values after a checkpoint. See issue #997.
	origWALSize := exec.state.lastSyncedWALOffset
	if origWALSize == 0 {
		// First sync - use file size as fallback
		var err error
		origWALSize, err = db.walFileSize()
		if err != nil {
			return syncResult{}, fmt.Errorf("stat wal before sync: %w", err)
		}
	}

	// Verify our last sync matches the current state of the WAL.
	// This ensures that the last sync position of the real WAL hasn't
	// been overwritten by another process.
	db.setSyncDiagPhase(diagPhaseVerify)
	info, err := db.verifyWithExecutor(ctx, exec, proof)
	if err != nil {
		return syncResult{}, fmt.Errorf("cannot verify wal state: %w", err)
	}

	db.setSyncDiagPhase(diagPhaseSyncLTX, func(s *diagState) {
		s.txID = exec.pos.TXID + 1
		s.snapshotting = info.snapshotting
		s.reason = info.reason
		s.lastSyncedWALOffset = exec.state.lastSyncedWALOffset
	})
	result, err := db.sync(ctx, checkpointing, exec, info, maxSyncWALBytes)
	if err != nil {
		return syncResult{}, fmt.Errorf("sync: %w", err)
	}

	result.origWALSize = origWALSize
	return result, nil
}

// checkpointIfNeeded performs a checkpoint based on configured thresholds.
// Checks thresholds in priority order: TruncatePageN → MinCheckpointPageN → CheckpointInterval.
//
// TruncatePageN uses TRUNCATE mode (blocking). Others use PASSIVE mode, which
// briefly holds the write lock to seal the WAL and can be skipped when the
// database is busy.
//
// Time-based checkpoints only trigger if exec.state.syncedSinceCheckpoint is true, indicating
// that data has been synced since the last checkpoint. This prevents creating unnecessary
// LTX files when the only WAL data is from internal bookkeeping (like _litestream_seq
// updates from previous checkpoints). See issue #896.
func (db *DB) checkpointIfNeeded(ctx context.Context, exec *syncExecutor, origWALSize, newWALSize int64) error {
	if db.pageSize == 0 {
		return nil
	}
	if !db.exceedsTruncateThreshold(exec.state.lastSyncedWALOffset) {
		exec.state.truncatePassiveFailed = false
	}

	// Priority 1: Emergency truncate checkpoint (TRUNCATE mode, blocking)
	// This prevents unbounded WAL growth from long-lived read transactions.
	if db.exceedsTruncateThreshold(origWALSize) {
		truncateThreshold := calcWALSize(uint32(db.pageSize), uint32(db.effectiveTruncatePageN()))

		if !exec.state.truncatePassiveFailed {
			// Try a PASSIVE checkpoint first: if it restarts the WAL and brings
			// the synced offset below the threshold, the blocking TRUNCATE and
			// its mandatory boundary snapshot are skipped.
			if restarted, err := db.checkpointWithExecutor(ctx, CheckpointModePassive, exec); err != nil {
				if !isSQLiteBusyError(err) {
					return err
				}
				exec.state.truncatePassiveFailed = true
				db.Logger.Log(ctx, internal.LevelTrace, "passive checkpoint skipped", "reason", "database busy")
			} else if restarted {
				exec.state.truncatePassiveFailed = false
				if !db.exceedsTruncateThreshold(exec.state.lastSyncedWALOffset) {
					db.Logger.Info("wal restarted by passive checkpoint, skipping truncate checkpoint",
						"wal_size", origWALSize,
						"threshold", truncateThreshold)
					return nil
				}
			} else if exec.checkpointAttempted {
				exec.state.truncatePassiveFailed = true
			}
		}

		db.Logger.Info("forcing truncate checkpoint",
			"wal_size", origWALSize,
			"threshold", truncateThreshold)
		restarted, err := db.checkpointWithExecutor(ctx, CheckpointModeTruncate, exec)
		if restarted || !db.exceedsTruncateThreshold(exec.state.lastSyncedWALOffset) {
			exec.state.truncatePassiveFailed = false
		}
		return err
	}

	// Priority 2: Regular checkpoint at min threshold (PASSIVE mode)
	if newWALSize >= calcWALSize(uint32(db.pageSize), uint32(db.MinCheckpointPageN)) {
		if _, err := db.checkpointWithExecutor(ctx, CheckpointModePassive, exec); err != nil {
			// PASSIVE checkpoints can fail with SQLITE_BUSY when database is locked.
			// This is expected behavior and not an error - just log and continue.
			if isSQLiteBusyError(err) {
				db.Logger.Log(ctx, internal.LevelTrace, "passive checkpoint skipped", "reason", "database busy")
				return nil
			}
			return err
		}
		return nil
	}

	// Priority 3: Time-based checkpoint (PASSIVE mode)
	// Only trigger if there have been actual changes synced since the last
	// checkpoint. This prevents creating unnecessary LTX files when the only
	// WAL data is from internal bookkeeping (like _litestream_seq updates).
	if db.CheckpointInterval > 0 && exec.state.syncedSinceCheckpoint {
		// Get database file modification time
		fi, err := db.f.Stat()
		if err != nil {
			return fmt.Errorf("stat database: %w", err)
		}

		// Only checkpoint if enough time has passed and WAL has data
		if time.Since(fi.ModTime()) > db.CheckpointInterval && newWALSize > calcWALSize(uint32(db.pageSize), 1) {
			if _, err := db.checkpointWithExecutor(ctx, CheckpointModePassive, exec); err != nil {
				// PASSIVE checkpoints can fail with SQLITE_BUSY when database is locked.
				// This is expected behavior and not an error - just log and continue.
				if isSQLiteBusyError(err) {
					db.Logger.Log(ctx, internal.LevelTrace, "passive checkpoint skipped", "reason", "database busy")
					return nil
				}
				return err
			}
			return nil
		}
	}

	return nil
}

// exceedsTruncateThreshold returns true once walSize has grown past the
// emergency truncate checkpoint threshold.
func (db *DB) exceedsTruncateThreshold(walSize int64) bool {
	truncatePageN := db.effectiveTruncatePageN()
	return truncatePageN > 0 && db.pageSize != 0 &&
		walSize >= calcWALSize(uint32(db.pageSize), uint32(truncatePageN))
}

func (db *DB) effectiveTruncatePageN() int {
	if db.TruncatePageN == 0 {
		return DefaultTruncatePageN
	}
	return db.TruncatePageN
}

// isSQLiteBusyError returns true if the error is an SQLITE_BUSY error.
func isSQLiteBusyError(err error) bool {
	if err == nil {
		return false
	}
	// Check for "database is locked" or "SQLITE_BUSY" in error message
	errStr := err.Error()
	return strings.Contains(errStr, "database is locked") ||
		strings.Contains(errStr, "SQLITE_BUSY")
}

// isDiskFullError returns true if the error indicates disk space issues.
// This includes "no space left on device" (ENOSPC) and "disk quota exceeded" (EDQUOT).
func isDiskFullError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrDiskFull) || errors.Is(err, syscall.ENOSPC) {
		return true
	}
	errStr := strings.ToLower(err.Error())
	return strings.Contains(errStr, "no space left on device") ||
		strings.Contains(errStr, "disk quota exceeded") ||
		strings.Contains(errStr, "not enough space on the disk") ||
		strings.Contains(errStr, "database or disk is full") ||
		strings.Contains(errStr, "enospc") ||
		strings.Contains(errStr, "edquot")
}

type ltxStagingFile interface {
	io.Writer
	Sync() error
	Close() error
}

func defaultOpenLTXFile(name string, flag int, perm os.FileMode) (ltxStagingFile, error) {
	return os.OpenFile(name, flag, perm)
}

// walFileSize returns the size of the WAL file in bytes.
func (db *DB) walFileSize() (int64, error) {
	fi, err := os.Stat(db.WALPath())
	if os.IsNotExist(err) {
		return 0, nil
	} else if err != nil {
		return 0, err
	}
	return fi.Size(), nil
}

// calcWALSize returns the size of the WAL for a given page size & count.
// Casts to int64 before multiplication to prevent uint32 overflow with large page sizes.
func calcWALSize(pageSize uint32, pageN uint32) int64 {
	return int64(WALHeaderSize) + (int64(WALFrameHeaderSize+pageSize) * int64(pageN))
}

func (db *DB) bumpLitestreamSeq(ctx context.Context) (err error) {
	conn, err := db.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("get sequence connection: %w", err)
	}
	defer func() { err = errors.Join(err, conn.Close()) }()
	if pageN := db.effectiveTruncatePageN(); pageN > 0 && db.pageSize > 0 {
		limit := calcWALSize(uint32(db.pageSize), uint32(pageN))
		defer func() {
			if _, restoreErr := conn.ExecContext(context.WithoutCancel(ctx), "PRAGMA journal_size_limit = -1"); restoreErr != nil {
				err = errors.Join(err, fmt.Errorf("restore persistent journal size limit: %w", restoreErr))
			}
		}()
		if _, err := conn.ExecContext(ctx, fmt.Sprintf("PRAGMA journal_size_limit = %d", limit)); err != nil {
			return fmt.Errorf("set restart journal size limit: %w", err)
		}
	}
	_, err = conn.ExecContext(ctx, `INSERT INTO _litestream_seq (id, seq) VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET seq = seq + 1`)
	return err
}

// ensureWALExists checks that the real WAL exists and has a header.
func (db *DB) ensureWALExists(ctx context.Context) (err error) {
	// Exit early if WAL header exists.
	if fi, err := os.Stat(db.WALPath()); err == nil && fi.Size() >= WALHeaderSize {
		return nil
	}

	// Otherwise create transaction that updates the internal litestream table.
	return db.bumpLitestreamSeq(ctx)
}

// checkDatabaseBehindReplica detects when local LTX state lags the replica's
// durable head (e.g. after restoring to a fresh volume, issue #781, or after
// ResetLocalState). When the remote head is a contiguous L0 or L9 file it
// stages that file as the local L0 anchor and seeds the replica position. When
// the remote head is in a compacted level (L1-L8) or has a coverage gap, it
// sets baselineTXID so the next sync publishes a full covering L9 snapshot one
// TXID past the head.
func (db *DB) checkDatabaseBehindReplica(ctx context.Context) error {
	db.baselineTXID = 0

	// Get database position from local L0 files
	dbPos, err := db.Pos()
	if err != nil {
		return fmt.Errorf("get database position: %w", err)
	}

	// Litestream-managed retention always keeps the newest L0 file, so L0 and L9
	// identify the head for a database with local state. A database without local
	// state, after ResetLocalState, or a replica pruned by lifecycle rules can
	// have its head in L1-L8 or a coverage gap requiring all-level verification.
	headInfo, headLevel, covered, err := db.Replica.remoteHeadAndCoverage(ctx, dbPos.TXID, dbPos.TXID == 0 || !db.RetentionEnabled || db.localStateReset)
	if err != nil {
		return fmt.Errorf("get replica head: %w", err)
	} else if headInfo.MaxTXID == 0 {
		// Remote is confirmed empty: invalidate any stale upload cursor so a
		// fresh local TXID 1 is not skipped on the next replica sync.
		if !db.Replica.Pos().IsZero() {
			db.Replica.SetPos(ltx.Pos{})
			db.Replica.InvalidatePos()
		}
		return nil // No remote replica data yet
	}

	// Check if database is behind replica
	if dbPos.TXID >= headInfo.MaxTXID {
		return nil // Database is ahead or equal
	}

	// Stage directly only when the remote head is an L0 or L9 file ([k,k] or
	// [1,k]) with contiguous restore coverage from a base L9 snapshot through
	// headInfo.MaxTXID. Otherwise schedule a covering L9 snapshot [1, head+1].
	needsCoveringSnapshot := (headLevel != 0 && headLevel != SnapshotLevel) || !covered

	db.Logger.Info("detected database behind replica",
		"db_txid", dbPos.TXID,
		"replica_txid", headInfo.MaxTXID,
		"replica_level", headLevel,
		"covering_snapshot", needsCoveringSnapshot)

	// Clear local L0 files
	l0Dir := db.LTXLevelDir(0)
	if err := os.RemoveAll(l0Dir); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove L0 directory: %w", err)
	}
	db.invalidatePosCache()

	if needsCoveringSnapshot {
		// Defer TXID allocation to the next sync, which will write a covering
		// [1, headInfo.MaxTXID+1] snapshot to local L0 for upload to L9.
		db.baselineTXID = headInfo.MaxTXID
		db.Replica.SetPos(ltx.Pos{TXID: headInfo.MaxTXID})
		db.Logger.Info("replica head requires new snapshot baseline",
			"replica_txid", headInfo.MaxTXID,
			"replica_level", headLevel,
			"covered", covered)
		return nil
	}

	if err := internal.MkdirAll(l0Dir, db.dirInfo); err != nil {
		return fmt.Errorf("recreate L0 directory: %w", err)
	}

	minTXID, maxTXID := headInfo.MinTXID, headInfo.MaxTXID
	reader, err := db.Replica.Client.OpenLTXFile(ctx, headLevel, minTXID, maxTXID, 0, 0)
	if err != nil {
		return fmt.Errorf("open remote head file: %w", err)
	}
	defer func() { _ = reader.Close() }()

	// Write to temp file and atomically rename
	localPath := db.LTXPath(0, minTXID, maxTXID)
	tmpPath := localPath + ".tmp"

	tmpFile, err := os.Create(tmpPath)
	if err != nil {
		return fmt.Errorf("create temp L0 file: %w", err)
	}
	defer func() { _ = os.Remove(tmpPath) }() // Clean up temp file on error

	if _, err := io.Copy(tmpFile, reader); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("copy head file: %w", err)
	}

	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("sync L0 file: %w", err)
	}

	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("close L0 file: %w", err)
	}

	// Atomically rename temp file to final path
	if err := os.Rename(tmpPath, localPath); err != nil {
		return fmt.Errorf("rename L0 file: %w", err)
	}
	db.invalidatePosCache()

	// Seed replica position to the staged head; safe because L0 was just cleared
	// down to this single anchor, avoiding re-uploading a snapshot head (k > 1).
	db.Replica.SetPos(ltx.Pos{TXID: maxTXID})

	db.Logger.Info("fetched replica head file",
		"min_txid", minTXID,
		"max_txid", maxTXID,
		"ltx_level", headLevel)

	return nil
}

// verify ensures the current LTX state matches where it left off from
// the real WAL. Check info.ok if verification was successful.
func (db *DB) verify(ctx context.Context, state *syncState) (info syncInfo, err error) {
	pos, err := db.Pos()
	if err != nil {
		return info, fmt.Errorf("pos: %w", err)
	}

	return db.verifyWithExecutor(ctx, &syncExecutor{
		state: *state,
		pos:   pos,
	}, nil)
}

type walResetProof struct {
	pos              ltx.Pos
	offset           int64
	salt1            uint32
	salt2            uint32
	backfilledReader *sql.Tx
}

func (db *DB) verifyWithExecutor(ctx context.Context, exec *syncExecutor, proof *walResetProof) (info syncInfo, err error) {
	frameSize := int64(db.pageSize + WALFrameHeaderSize)
	info.snapshotting = true

	if exec.pos.TXID == 0 {
		info.offset = WALHeaderSize
		exec.state.walContinuityVerified = true
		return info, nil // first sync
	}

	// Determine last WAL offset we save from.
	ltxFile, minTXID, err := db.openLevel0Anchor(exec.pos.TXID)
	if err != nil {
		return info, err
	}
	defer func() { _ = ltxFile.Close() }()

	dec := ltx.NewDecoder(ltxFile)
	if err := dec.DecodeHeader(); err != nil {
		// Decode failure indicates corruption
		ltxPath := db.LTXPath(0, minTXID, exec.pos.TXID)
		ltxErr := NewLTXError("decode", ltxPath, 0, uint64(minTXID), uint64(exec.pos.TXID), fmt.Errorf("%w: %w", ErrLTXCorrupted, err))
		return info, ltxErr
	}
	info.offset = dec.Header().WALOffset + dec.Header().WALSize
	info.salt1 = dec.Header().WALSalt1
	info.salt2 = dec.Header().WALSalt2
	info.prevCommit = dec.Header().Commit

	fi, err := os.Stat(db.WALPath())
	if err != nil {
		return info, fmt.Errorf("stat wal file: %w", err)
	}
	hdr0, err := readWALHeader(db.WALPath())
	if err != nil {
		return info, fmt.Errorf("cannot read wal header: %w", err)
	}
	salt1 := binary.BigEndian.Uint32(hdr0[16:])
	salt2 := binary.BigEndian.Uint32(hdr0[20:])
	saltMatch := salt1 == info.salt1 && salt2 == info.salt2
	if info.offset > fi.Size() || !saltMatch {
		proven := proof != nil && proof.pos == exec.pos &&
			proof.offset == info.offset && proof.salt1 == info.salt1 && proof.salt2 == info.salt2 &&
			salt1 == proof.salt1+1
		if proven && proof.backfilledReader != nil && proof.backfilledReader != db.rtx {
			proven = false
		}
		fullyBackfilled := proven && proof.backfilledReader != nil
		if proven && !fullyBackfilled {
			proven = info.offset <= fi.Size() && info.offset > WALHeaderSize+frameSize
		}
		if proven && !fullyBackfilled {
			proven, err = db.lastPageMatch(ctx, dec, ltxFile, info.offset-frameSize, frameSize)
			if err != nil {
				return info, fmt.Errorf("verify sealed wal frame: %w", err)
			}
		}
		if proven && !fullyBackfilled {
			tail, err := readWALFileAt(db.WALPath(), info.offset, WALFrameHeaderSize)
			if err != nil && (!errors.Is(err, io.EOF) || len(tail) != 0) {
				return info, fmt.Errorf("verify sealed wal tail: %w", err)
			}
			if len(tail) != 0 && binary.BigEndian.Uint32(tail[8:]) == proof.salt1 && binary.BigEndian.Uint32(tail[12:]) == proof.salt2 {
				proven = false
			}
		}
		info.reason = "wal salt reset"
		if info.offset > fi.Size() {
			info.reason = "wal truncated"
		}
		info.offset = WALHeaderSize
		info.salt1, info.salt2 = salt1, salt2
		info.snapshotting = !proven
		info.resetWAL = true
		db.Logger.Debug("wal reset", "reason", info.reason, "proof_available", proof != nil, "continuity_proven", proven, "snapshotting", info.snapshotting)
		return info, nil
	} else if !exec.state.walContinuityVerified && info.offset > WALHeaderSize {
		ok, err := db.verifyWALContinuity(ctx, uint64(exec.pos.TXID), info.offset, info.salt1, info.salt2)
		if err != nil {
			return info, fmt.Errorf("verify wal continuity: %w", err)
		}
		if !ok {
			info.offset = WALHeaderSize
			info.salt1, info.salt2 = salt1, salt2
			info.snapshotting = true
			info.reason = "wal continuity checksum mismatch or unavailable"
			return info, nil
		}
		exec.state.walContinuityVerified = true
	} else {
		exec.state.walContinuityVerified = true
	}

	// Handle edge case where we're at WAL header (WALOffset=32, WALSize=0).
	// This can happen when an LTX file represents a state at the beginning of the WAL
	// with no frames written yet. We must check this before computing prevWALOffset
	// to avoid underflow (32 - 4120 = -4088).
	// See: https://github.com/benbjohnson/litestream/issues/900
	if info.offset == WALHeaderSize {
		db.Logger.Debug("verify", "saltMatch", saltMatch, "atWALHeader", true)
		info.snapshotting = false
		return info, nil
	}

	// If offset is at the beginning of the first page, we can't check for previous page.
	prevWALOffset := info.offset - frameSize
	db.Logger.Debug("verify", "saltMatch", saltMatch, "prevWALOffset", prevWALOffset)

	if prevWALOffset == WALHeaderSize {
		info.snapshotting = false
		return info, nil
	} else if prevWALOffset < WALHeaderSize {
		return info, fmt.Errorf("prev WAL offset is less than the header size: %d", prevWALOffset)
	}

	// If we can't verify the last page is in the last LTX file, then we need to snapshot.
	lastPageMatch, err := db.lastPageMatch(ctx, dec, ltxFile, prevWALOffset, frameSize)
	if err != nil {
		return info, fmt.Errorf("last page match: %w", err)
	} else if !lastPageMatch {
		// A snapshot must hold every frame not yet in the database file,
		// including those before the stale offset.
		info.offset = WALHeaderSize
		info.reason = "last page does not exist in last ltx file, wal overwritten by another process"
		return info, nil
	}

	db.Logger.Debug("verify.2", "lastPageMatch", lastPageMatch)

	info.snapshotting = false

	return info, nil
}

func (db *DB) walIndexMaxFrame(ctx context.Context, salt1, salt2 uint32) (int, error) {
	const maxAttempts = 10
	var err error
	for attempt := range maxAttempts {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return 0, ctx.Err()
			case <-time.After(time.Millisecond):
			}
		}
		var busy, n, backfill int
		err = db.db.QueryRowContext(ctx, `PRAGMA main.wal_checkpoint(NOOP)`).Scan(&busy, &n, &backfill)
		if err != nil {
			if isSQLiteBusyError(err) {
				continue
			}
			return 0, fmt.Errorf("query committed WAL frames: %w", err)
		} else if busy != 0 {
			err = errWALBoundaryBusy
			continue
		} else if n < 0 {
			return 0, fmt.Errorf("committed WAL boundary unavailable: frames=%d", n)
		}
		hdr, err := readWALHeader(db.WALPath())
		if err != nil {
			return 0, fmt.Errorf("verify WAL generation: %w", err)
		} else if binary.BigEndian.Uint32(hdr[16:]) != salt1 || binary.BigEndian.Uint32(hdr[20:]) != salt2 {
			return 0, errWALGenerationChanged
		}
		return n, nil
	}
	return 0, fmt.Errorf("query committed WAL frames after %d attempts: %w", maxAttempts, err)
}

// lastPageMatch checks if the last page read in the WAL exists in the last LTX file.
func (db *DB) lastPageMatch(ctx context.Context, dec *ltx.Decoder, r io.ReaderAt, prevWALOffset, frameSize int64) (bool, error) {
	if prevWALOffset <= WALHeaderSize {
		return false, nil
	}

	frame, err := readWALFileAt(db.WALPath(), prevWALOffset, frameSize)
	if err != nil {
		return false, fmt.Errorf("cannot read last synced wal page: %w", err)
	}
	pgno := binary.BigEndian.Uint32(frame[0:])
	fsalt1 := binary.BigEndian.Uint32(frame[8:])
	fsalt2 := binary.BigEndian.Uint32(frame[12:])
	data := frame[WALFrameHeaderSize:]

	if fsalt1 != dec.Header().WALSalt1 || fsalt2 != dec.Header().WALSalt2 {
		return false, nil
	}

	if page := db.lastLTXPage; page != nil && page.header == dec.Header() && page.pgno == pgno {
		return bytes.Equal(data, page.data), nil
	}

	if r != nil {
		if pageData, ok, err := readLTXPageByIndex(ctx, r, dec.Header(), pgno); err != nil {
			return false, err
		} else if ok {
			if pageData == nil || !bytes.Equal(data, pageData) {
				return false, nil
			}
			db.lastLTXPage = &verifiedLTXPage{header: dec.Header(), pgno: pgno, data: bytes.Clone(pageData)}
			return true, nil
		}
	}

	// Verify that the last page in the WAL exists in the last LTX file.
	buf := make([]byte, dec.Header().PageSize)
	for {
		if err := context.Cause(ctx); err != nil {
			return false, err
		}
		var hdr ltx.PageHeader
		if err := dec.DecodePage(&hdr, buf); errors.Is(err, io.EOF) {
			return false, nil // page not found in LTX file
		} else if err != nil {
			return false, fmt.Errorf("decode ltx page: %w", err)
		}

		if pgno != hdr.Pgno {
			continue // page number doesn't match
		}
		if !bytes.Equal(data, buf) {
			continue // page data doesn't match
		}
		db.lastLTXPage = &verifiedLTXPage{header: dec.Header(), pgno: pgno, data: bytes.Clone(buf)}
		return true, nil // Page matches
	}
}

// readLTXPageByIndex locates and decodes a single page from r using the LTX
// tail page index without materializing the index map. It returns (data, true, nil)
// when the page is found, (nil, true, nil) when the index is valid and does not
// contain pgno, (nil, false, nil) when the index is unavailable or invalid so
// the caller falls back to sequential decoding, and a non-nil error on context
// cancellation or stat failure.
func readLTXPageByIndex(ctx context.Context, r io.ReaderAt, hdr ltx.Header, pgno uint32) ([]byte, bool, error) {
	if err := context.Cause(ctx); err != nil {
		return nil, false, err
	}

	fileSize, err := readerAtSize(r)
	if err != nil {
		return nil, false, fmt.Errorf("stat ltx file: %w", err)
	}
	// Minimum valid LTX file: header + empty page header + 1-byte index end marker + 8-byte index size + trailer.
	const minFileSize = ltx.HeaderSize + ltx.PageHeaderSize + 1 + 8 + ltx.TrailerSize
	if fileSize < minFileSize {
		return nil, false, nil
	}

	sizeOffset := fileSize - ltx.TrailerSize - 8
	var footer [9]byte
	if n, err := r.ReadAt(footer[:], sizeOffset-1); err != nil && (!errors.Is(err, io.EOF) || n != len(footer)) {
		return nil, false, nil
	}
	if footer[0] != 0 {
		return nil, false, nil
	}
	indexSize := binary.BigEndian.Uint64(footer[1:])
	maxIndexSize := sizeOffset - ltx.HeaderSize - ltx.PageHeaderSize
	if indexSize < 1 || indexSize > uint64(maxIndexSize) {
		return nil, false, nil
	}

	indexOffset := sizeOffset - int64(indexSize)
	pageBlockEnd := indexOffset - ltx.PageHeaderSize

	sectionLen := ltx.PageHeaderSize + int64(indexSize)
	bufSize := int(min(max(sectionLen, 64), 64*1024))
	br := bufio.NewReaderSize(io.NewSectionReader(r, pageBlockEnd, sectionLen), bufSize)

	var endPageHdr [ltx.PageHeaderSize]byte
	if _, err := io.ReadFull(br, endPageHdr[:]); err != nil || endPageHdr != ([ltx.PageHeaderSize]byte{}) {
		return nil, false, nil
	}

	lockPgno := hdr.LockPgno()
	var prevPgno uint32
	prevEnd := int64(ltx.HeaderSize)
	var pageOffset, pageSize int64
	var found bool
	for i := 0; ; i++ {
		if i&4095 == 0 {
			if err := context.Cause(ctx); err != nil {
				return nil, false, err
			}
		}

		entryPgno, err := binary.ReadUvarint(br)
		if err != nil {
			return nil, false, nil
		}
		if entryPgno == 0 {
			if _, err := br.ReadByte(); !errors.Is(err, io.EOF) {
				return nil, false, nil
			}
			break
		}
		if entryPgno > math.MaxUint32 || uint32(entryPgno) <= prevPgno || uint32(entryPgno) > hdr.Commit || uint32(entryPgno) == lockPgno {
			return nil, false, nil
		}

		offset, err := binary.ReadUvarint(br)
		if err != nil {
			return nil, false, nil
		}
		size, err := binary.ReadUvarint(br)
		if err != nil {
			return nil, false, nil
		}
		if offset > math.MaxInt64 || size > math.MaxInt64 {
			return nil, false, nil
		}
		off, sz := int64(offset), int64(size)
		if off < prevEnd || sz <= ltx.PageHeaderSize || off > pageBlockEnd-sz {
			return nil, false, nil
		}
		prevPgno = uint32(entryPgno)
		prevEnd = off + sz

		if prevPgno == pgno {
			pageOffset, pageSize, found = off, sz, true
			break
		}
		if prevPgno > pgno {
			break
		}
	}
	if !found {
		return nil, true, nil
	}

	if err := context.Cause(ctx); err != nil {
		return nil, false, err
	}
	maxFrameSize := int64(hdr.PageSize)*2 + 1024
	if pageSize > maxFrameSize {
		return nil, false, nil
	}

	frameBuf := make([]byte, pageSize)
	if n, err := r.ReadAt(frameBuf, pageOffset); err != nil && (!errors.Is(err, io.EOF) || int64(n) != pageSize) {
		return nil, false, nil
	}
	var pageHdr ltx.PageHeader
	if err := pageHdr.UnmarshalBinary(frameBuf); err != nil || pageHdr.Validate() != nil || pageHdr.Pgno != pgno {
		return nil, false, nil
	}
	if pageHdr.Flags&ltx.PageHeaderFlagSize == 0 {
		// Legacy LZ4 frame format: fall back to dec.DecodePage, which bounds decompression to hdr.PageSize.
		return nil, false, nil
	}
	if len(frameBuf) < ltx.PageHeaderSize+4 || uint64(binary.BigEndian.Uint32(frameBuf[ltx.PageHeaderSize:])) > uint64(len(frameBuf)-ltx.PageHeaderSize-4) {
		return nil, false, nil
	}
	_, pageData, err := ltx.DecodePageData(frameBuf)
	if err != nil || uint32(len(pageData)) != hdr.PageSize {
		return nil, false, nil
	}
	return pageData, true, nil
}

func readerAtSize(r io.ReaderAt) (int64, error) {
	switch r := r.(type) {
	case interface{ Stat() (os.FileInfo, error) }:
		fi, err := r.Stat()
		if err != nil {
			return 0, err
		}
		return fi.Size(), nil
	case interface{ Size() int64 }:
		return r.Size(), nil
	default:
		return -1, nil
	}
}

type syncInfo struct {
	offset       int64 // end of the previous LTX read
	salt1        uint32
	salt2        uint32
	prevCommit   uint32
	snapshotting bool   // if true, a full snapshot is required
	reason       string // reason for snapshot
	resetWAL     bool
}

type syncResult struct {
	resetWAL       bool
	origWALSize    int64
	newWALSize     int64
	synced         bool
	limited        bool
	syncedToWALEnd bool
	pos            *ltx.Pos
	l0FileInfo     *ltx.FileInfo
}

func (db *DB) applySyncResult(state *syncState, result syncResult) {
	if result.resetWAL {
		state.truncatePassiveFailed = false
	}
	state.lastSyncedWALOffset = result.newWALSize
	state.syncedToWALEnd = result.syncedToWALEnd
	if result.pos != nil {
		db.pos.Lock()
		db.pos.value = result.pos
		db.pos.Unlock()
	}
	if result.l0FileInfo != nil {
		db.recordMaxLTXFile(0, result.l0FileInfo)
	}
}

// verifyFileIdentity ensures f still refers to the same underlying file at
// db.path. Replacing the database file while Litestream is running leaves db.f
// pointing at the old unlinked file while WAL reads open db.WALPath(), which
// would otherwise publish mixed-state LTX. Note that in-place overwrites
// (truncate/copy without replacing the file) preserve file identity and remain
// unsafe while Litestream is running.
func (db *DB) verifyFileIdentity(f *os.File) error {
	if f == nil {
		return fmt.Errorf("database file handle unavailable for %q", db.path)
	}
	openInfo, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat open database file: %w", err)
	}
	pathInfo, err := os.Stat(db.path)
	if err != nil {
		return fmt.Errorf("stat database path %q: %w", db.path, err)
	}
	if !os.SameFile(openInfo, pathInfo) {
		return fmt.Errorf("database file replaced at %q; stop litestream before replacing or restoring the database", db.path)
	}
	return nil
}

func (db *DB) newSyncExecutor(ctx context.Context) (*syncExecutor, error) {
	db.mu.Lock()
	defer db.mu.Unlock()

	if err := db.init(ctx); err != nil {
		return nil, err
	} else if db.db == nil {
		return nil, nil
	}
	if err := db.verifyFileIdentity(db.f); err != nil {
		return nil, err
	}
	if err := db.acquireReadLock(ctx); err != nil {
		return nil, fmt.Errorf("acquire read lock: %w", err)
	}

	pos, err := db.Pos()
	if err != nil {
		return nil, fmt.Errorf("pos: %w", err)
	}

	return &syncExecutor{
		state: db.syncState,
		pos:   pos,
	}, nil
}

func (db *DB) applySyncExecutor(exec *syncExecutor, notify bool) {
	if exec == nil {
		return
	}

	// Only publish the position if this executor advanced it. Republishing
	// the snapshot taken at executor start would clobber concurrent cache
	// invalidation (e.g. ResetLocalState) with a stale position.
	if exec.posChanged {
		db.pos.Lock()
		pos := exec.pos
		db.pos.value = &pos
		db.pos.Unlock()
	}

	if exec.l0FileInfo != nil {
		db.recordMaxLTXFile(0, exec.l0FileInfo)
	}

	db.mu.Lock()
	db.syncState = exec.state
	if notify && exec.synced {
		close(db.notify)
		db.notify = make(chan struct{})
	}
	db.mu.Unlock()
}

func (exec *syncExecutor) applySyncResult(result syncResult) {
	if result.resetWAL {
		exec.state.truncatePassiveFailed = false
	}
	exec.state.lastSyncedWALOffset = result.newWALSize
	exec.state.syncedToWALEnd = result.syncedToWALEnd
	if result.pos != nil {
		exec.pos = *result.pos
		exec.posChanged = true
	}
	if result.l0FileInfo != nil {
		info := *result.l0FileInfo
		exec.l0FileInfo = &info
	}
	exec.synced = exec.synced || result.synced
}

// sync copies pending bytes from the real WAL to LTX.
// Returns synced=true if an LTX file was created (i.e., there were new pages to sync).
func (db *DB) sync(ctx context.Context, checkpointing bool, exec *syncExecutor, info syncInfo, maxSyncWALBytes int64) (result syncResult, err error) {
	result.resetWAL = info.resetWAL
	result.newWALSize = exec.state.lastSyncedWALOffset
	result.syncedToWALEnd = exec.state.syncedToWALEnd
	if info.resetWAL {
		result.syncedToWALEnd = false
	}

	// Determine the next sequential transaction ID.
	txID := exec.pos.TXID + 1
	if exec.pos.TXID == 0 {
		txID = db.baselineTXID + 1
	}
	db.setSyncDiagPhase(diagPhaseSyncOpenLTX,
		func(s *diagState) {
			s.txID = txID
			s.snapshotting = info.snapshotting
			s.reason = info.reason
		})

	minTXID := txID
	if exec.pos.TXID == 0 {
		minTXID = 1
	}
	filename := db.LTXPath(0, minTXID, txID)

	logArgs := []any{
		"txid", txID.String(),
		"offset", info.offset,
	}
	if checkpointing {
		logArgs = append(logArgs, "chkpt", "true")
	}
	if info.snapshotting {
		logArgs = append(logArgs, "snap", "true")
	}
	if info.reason != "" {
		logArgs = append(logArgs, "reason", info.reason)
	}
	db.Logger.Debug("sync", logArgs...)

	// Prevent internal checkpoints during sync. Ignore if already in a checkpoint.
	if !checkpointing {
		db.chkMu.RLock()
		defer db.chkMu.RUnlock()
	}

	var snapshotTx *sql.Tx
	defer func() {
		if snapshotTx != nil {
			if rollbackErr := rollback(snapshotTx); rollbackErr != nil {
				err = errors.Join(err, fmt.Errorf("rollback snapshot barrier: %w", rollbackErr))
			}
		}
	}()
	lockSnapshot := func() error {
		if exec.writeTx == nil {
			var err error
			snapshotTx, err = db.db.BeginTx(ctx, nil)
			if err != nil {
				return fmt.Errorf("begin snapshot barrier: %w", err)
			}
			if _, err := snapshotTx.ExecContext(ctx, `INSERT INTO _litestream_lock (id) VALUES (1);`); err != nil {
				return fmt.Errorf("acquire snapshot barrier: %w", err)
			}
		}
		info.snapshotting = true
		info.offset = WALHeaderSize
		return nil
	}
	if err := db.verifyFileIdentity(db.f); err != nil {
		return result, err
	}

	if info.snapshotting {
		if err := lockSnapshot(); err != nil {
			return result, err
		}
	}

	walFile, err := os.Open(db.WALPath())
	if err != nil {
		return result, err
	}
	defer walFile.Close()

	walReaderLogger := db.Logger.With(LogKeySubsystem, LogSubsystemWALReader)
	var rd *WALReader
	if info.offset == WALHeaderSize {
		if rd, err = NewWALReader(walFile, walReaderLogger); err != nil {
			return result, fmt.Errorf("new wal reader: %w", err)
		}
	} else {
		// If we cannot verify the previous frame
		var pfmError *PrevFrameMismatchError
		if rd, err = NewWALReaderWithOffset(ctx, walFile, info.offset, info.salt1, info.salt2, walReaderLogger); errors.As(err, &pfmError) {
			if err := lockSnapshot(); err != nil {
				return result, err
			}
			info.reason = "wal changed after verification"
			result.resetWAL = true
			result.syncedToWALEnd = false
			db.Logger.Debug("wal reset", "reason", info.reason, "proof_available", false, "continuity_proven", false, "snapshotting", true)
			if rd, err = NewWALReader(walFile, walReaderLogger); err != nil {
				return result, fmt.Errorf("new wal reader after reset: %w", err)
			}
		} else if err != nil {
			return result, fmt.Errorf("new wal reader with offset: %w", err)
		}
	}

	// Never read past the last frame committed to the wal-index.
	n, err := db.walIndexMaxFrame(ctx, rd.salt1, rd.salt2)
	if err != nil {
		return result, fmt.Errorf("read committed wal boundary: %w", err)
	}
	rd.SetEnd(WALHeaderSize + int64(n)*int64(db.pageSize+WALFrameHeaderSize))

	fi, err := db.f.Stat()
	if err != nil {
		return result, err
	}
	mode := fi.Mode()
	commit := uint32(fi.Size() / int64(db.pageSize))

	// Build a mapping of changed page numbers and their latest content.
	db.setSyncDiagPhase(diagPhaseSyncPageMap,
		func(s *diagState) {
			s.txID = txID
			s.snapshotting = info.snapshotting
			s.reason = info.reason
		})
	if info.snapshotting {
		maxSyncWALBytes = 0
	}
	pageMap, maxOffset, walCommit, limited, err := rd.pageMap(ctx, maxSyncWALBytes, 0)
	if err != nil {
		return result, fmt.Errorf("page map: %w", err)
	}
	result.limited = limited
	if walCommit > 0 {
		commit = walCommit
	}
	var sz int64
	if maxOffset > 0 {
		sz = maxOffset - info.offset
	}
	assert(sz >= 0, fmt.Sprintf("wal size must be positive: sz=%d, maxOffset=%d, info.offset=%d", sz, maxOffset, info.offset))
	db.setSyncDiagPhase(diagPhaseSyncPrepareLTX,
		func(s *diagState) {
			s.txID = txID
			s.walSize = sz
			s.snapshotting = info.snapshotting
			s.reason = info.reason
		})

	// Track total WAL bytes synced.
	if sz > 0 {
		db.totalWALBytesCounter.Add(float64(sz))
	}

	// Exit if we have no new WAL pages and we aren't snapshotting.
	if !info.snapshotting && sz == 0 {
		db.Logger.Log(ctx, internal.LevelTrace, "sync: skip", "reason", "no new wal pages")
		return result, nil
	}

	tmpFilename := filename + ".tmp"
	if err := internal.MkdirAll(filepath.Dir(tmpFilename), db.dirInfo); err != nil {
		if isDiskFullError(err) {
			return result, NewLTXError("stage-mkdir", tmpFilename, 0, uint64(txID), uint64(txID), fmt.Errorf("%w: %w", ErrDiskFull, err))
		}
		return result, err
	}

	ltxFile, err := db.openLTXFile(tmpFilename, os.O_RDWR|os.O_CREATE|os.O_TRUNC, mode)
	if err != nil {
		if isDiskFullError(err) {
			return result, NewLTXError("stage-open", tmpFilename, 0, uint64(txID), uint64(txID), fmt.Errorf("%w: %w", ErrDiskFull, err))
		}
		return result, fmt.Errorf("open temp ltx file: %w", err)
	}
	defer func() { _ = os.Remove(tmpFilename) }()
	defer func() { _ = ltxFile.Close() }()

	uid, gid := internal.Fileinfo(db.fileInfo)
	_ = os.Chown(tmpFilename, uid, gid)

	db.Logger.Log(ctx, internal.LevelTrace, "encode header",
		"txid", txID.String(),
		"commit", commit,
		"walOffset", info.offset,
		"walSize", sz,
		"salt1", rd.salt1,
		"salt2", rd.salt2)

	timestamp := time.Now()
	enc, err := db.newEncoder(ltxFile)
	if err != nil {
		return result, fmt.Errorf("new ltx encoder: %w", err)
	}
	defer func() {
		if cleanupErr := enc.Cleanup(); cleanupErr != nil {
			err = errors.Join(err, fmt.Errorf("cleanup ltx encoder: %w", cleanupErr))
		}
	}()
	if err := enc.EncodeHeader(ltx.Header{
		Version:   ltx.Version,
		Flags:     ltx.HeaderFlagNoChecksum,
		PageSize:  uint32(db.pageSize),
		Commit:    commit,
		MinTXID:   minTXID,
		MaxTXID:   txID,
		Timestamp: timestamp.UnixMilli(),
		WALOffset: info.offset,
		WALSize:   sz,
		WALSalt1:  rd.salt1,
		WALSalt2:  rd.salt2,
	}); err != nil {
		if isDiskFullError(err) {
			return result, NewLTXError("stage-write", tmpFilename, 0, uint64(txID), uint64(txID), fmt.Errorf("%w: %w", ErrDiskFull, err))
		}
		return result, fmt.Errorf("encode ltx header: %w", err)
	}

	pageEncoder := &verifyingLTXEncoder{Encoder: enc}
	if sz > 0 {
		lastFrameOffset := info.offset + sz - int64(WALFrameHeaderSize+db.pageSize)
		for pgno, offset := range pageMap {
			if offset == lastFrameOffset {
				pageEncoder.page.pgno = pgno
				break
			}
		}
	}

	// If we need a full snapshot, then copy from the database & WAL.
	// Otherwise, just copy incrementally from the WAL.
	if info.snapshotting {
		db.setSyncDiagPhase(diagPhaseWriteLTXFromDB,
			func(s *diagState) {
				s.txID = txID
				s.walSize = sz
				s.snapshotting = true
				s.reason = info.reason
			})
		if err := db.writeLTXFromDB(ctx, pageEncoder, db.f, walFile, commit, pageMap); err != nil {
			if isDiskFullError(err) {
				return result, NewLTXError("stage-write", tmpFilename, 0, uint64(txID), uint64(txID), fmt.Errorf("%w: %w", ErrDiskFull, err))
			}
			return result, fmt.Errorf("write ltx from db: %w", err)
		}
	} else {
		db.setSyncDiagPhase(diagPhaseWriteLTXFromWAL,
			func(s *diagState) {
				s.txID = txID
				s.walSize = sz
				s.snapshotting = false
				s.reason = info.reason
			})
		if err := db.writeLTXFromWAL(ctx, pageEncoder, walFile, info.prevCommit, commit, pageMap); err != nil {
			if isDiskFullError(err) {
				return result, NewLTXError("stage-write", tmpFilename, 0, uint64(txID), uint64(txID), fmt.Errorf("%w: %w", ErrDiskFull, err))
			}
			return result, fmt.Errorf("write ltx from wal: %w", err)
		}
	}

	// Encode final trailer to the end of the LTX file.
	db.setSyncDiagPhase(diagPhaseCloseLTX, func(s *diagState) {
		s.txID = txID
		s.walSize = sz
	})
	if err := enc.Close(); err != nil {
		if isDiskFullError(err) {
			return result, NewLTXError("stage-write", tmpFilename, 0, uint64(txID), uint64(txID), fmt.Errorf("%w: %w", ErrDiskFull, err))
		}
		return result, fmt.Errorf("close ltx encoder: %w", err)
	}

	hdr, err := readWALHeader(db.WALPath())
	if err != nil {
		return result, fmt.Errorf("verify wal after copying pages: %w", err)
	}
	if binary.BigEndian.Uint32(hdr[16:]) != rd.salt1 || binary.BigEndian.Uint32(hdr[20:]) != rd.salt2 {
		return result, errors.New("wal changed while copying pages")
	}
	if err := db.verifyFileIdentity(db.f); err != nil {
		return result, err
	}

	// Sync & close LTX file.
	db.setSyncDiagPhase(diagPhaseFsyncLTX, func(s *diagState) {
		s.txID = txID
		s.walSize = sz
	})
	if err := ltxFile.Sync(); err != nil {
		if isDiskFullError(err) {
			return result, NewLTXError("stage-sync", tmpFilename, 0, uint64(txID), uint64(txID), fmt.Errorf("%w: %w", ErrDiskFull, err))
		}
		return result, fmt.Errorf("sync ltx file: %w", err)
	}
	if err := ltxFile.Close(); err != nil {
		if isDiskFullError(err) {
			return result, NewLTXError("stage-close", tmpFilename, 0, uint64(txID), uint64(txID), fmt.Errorf("%w: %w", ErrDiskFull, err))
		}
		return result, fmt.Errorf("close ltx file: %w", err)
	}
	finalOffset := info.offset + sz
	checksum1, checksum2 := rd.CommitChecksum()

	// Atomically rename file to final path.
	db.setSyncDiagPhase(diagPhaseRenameLTX, func(s *diagState) {
		s.txID = txID
		s.walSize = sz
	})
	if err := os.Rename(tmpFilename, filename); err != nil {
		db.maxLTXFileInfos.Lock()
		delete(db.maxLTXFileInfos.m, 0) // clear cache if in unknown state
		db.maxLTXFileInfos.Unlock()
		db.invalidatePosCache()
		return result, fmt.Errorf("rename ltx file: %w", err)
	}
	db.baselineTXID = 0
	if err := internal.FsyncDir(filepath.Dir(filename)); err != nil {
		db.maxLTXFileInfos.Lock()
		delete(db.maxLTXFileInfos.m, 0) // clear cache if in unknown state
		db.maxLTXFileInfos.Unlock()
		db.invalidatePosCache()
		return result, fmt.Errorf("sync ltx dir: %w", err)
	}
	if err := db.writeWALContinuityChecksum(uint64(txID), finalOffset, rd.salt1, rd.salt2, checksum1, checksum2); err != nil {
		db.Logger.Warn("failed to persist wal continuity checksum", "error", err)
	}

	db.lastLTXPage = nil
	if pageEncoder.page.data != nil {
		db.lastLTXPage = &pageEncoder.page
	}

	result.synced = true
	// Initial and covering snapshots ([1, k]) go directly to L9. All [k, k]
	// files (k > 1), including checkpoint-boundary images, advance the L0 cache.
	if minTXID > 1 {
		result.l0FileInfo = &ltx.FileInfo{
			Level:     0,
			MinTXID:   txID,
			MaxTXID:   txID,
			CreatedAt: time.Now(),
			Size:      enc.N(),
		}
	}

	encPos := enc.PostApplyPos()
	result.pos = &encPos

	// Track the logical end of WAL content for checkpoint decisions.
	// This is the WALOffset + WALSize from the LTX we just created.
	// Using this instead of file size prevents issue #997 where stale
	// frames with old salt values cause perpetual checkpoint triggering.
	result.newWALSize = finalOffset
	exec.state.walContinuityVerified = true

	if walSize, err := db.walFileSize(); err == nil {
		result.syncedToWALEnd = finalOffset == walSize
	} else {
		result.syncedToWALEnd = false
	}
	db.setSyncDiagPhase(diagPhaseSyncComplete,
		func(s *diagState) {
			s.txID = txID
			s.walSize = sz
			s.lastSyncedWALOffset = finalOffset
			s.snapshotting = info.snapshotting
			s.reason = info.reason
		})

	db.Logger.Debug("db sync", "status", "ok")

	return result, nil
}

func (db *DB) writeLTXFromDB(ctx context.Context, enc ltxPageEncoder, dbFile, walFile *os.File, commit uint32, pageMap map[uint32]int64) error {
	lockPgno := ltx.LockPgno(uint32(db.pageSize))
	data := make([]byte, db.pageSize)

	for pgno := uint32(1); pgno <= commit; pgno++ {
		if pgno == lockPgno {
			continue
		}

		// Check if the caller has canceled during processing.
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		default:
		}

		// If page exists in the WAL, read from there.
		if offset, ok := pageMap[pgno]; ok {
			db.Logger.Log(ctx, internal.LevelTrace, "encode page from wal", "txid", enc.Header().MinTXID, "offset", offset, "pgno", pgno, "type", "db+wal")

			if n, err := walFile.ReadAt(data, offset+WALFrameHeaderSize); err != nil {
				return fmt.Errorf("read page %d @ %d: %w", pgno, offset, err)
			} else if n != len(data) {
				return fmt.Errorf("short read page %d @ %d", pgno, offset)
			}

			if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, data); err != nil {
				return fmt.Errorf("encode ltx frame (pgno=%d): %w", pgno, err)
			}
			continue
		}

		offset := int64(pgno-1) * int64(db.pageSize)
		db.Logger.Log(ctx, internal.LevelTrace, "encode page from database", "offset", offset, "pgno", pgno)

		// Otherwise read directly from the database file.
		if _, err := dbFile.ReadAt(data, offset); err != nil {
			return fmt.Errorf("read database page %d: %w", pgno, err)
		}
		if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, data); err != nil {
			return fmt.Errorf("encode ltx frame (pgno=%d): %w", pgno, err)
		}
	}

	return nil
}

func (db *DB) writeLTXFromWAL(ctx context.Context, enc ltxPageEncoder, walFile *os.File, prevCommit, commit uint32, pageMap map[uint32]int64) error {
	// Create an ordered list of page numbers since the LTX encoder requires it.
	pgnos := make([]uint32, 0, len(pageMap))
	for pgno := range pageMap {
		pgnos = append(pgnos, pgno)
	}
	lockPgno := ltx.LockPgno(uint32(db.pageSize))
	if commit > prevCommit {
		walPgnoN := len(pgnos)
		for pgno := prevCommit + 1; pgno <= commit; pgno++ {
			if pgno == lockPgno {
				continue
			}
			if _, ok := pageMap[pgno]; ok {
				continue
			}
			pgnos = append(pgnos, pgno)
		}
		if growthPgnoN := len(pgnos) - walPgnoN; growthPgnoN > 0 {
			db.Logger.Debug("filling wal growth pages from database",
				"txid", enc.Header().MinTXID,
				"n", growthPgnoN,
				"prev_commit", prevCommit,
				"commit", commit)
		}
	}
	slices.Sort(pgnos)

	data := make([]byte, db.pageSize)
	for _, pgno := range pgnos {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		default:
		}
		if offset, ok := pageMap[pgno]; ok {
			db.Logger.Log(ctx, internal.LevelTrace, "encode page from wal", "txid", enc.Header().MinTXID, "offset", offset, "pgno", pgno, "type", "walonly")

			if n, err := walFile.ReadAt(data, offset+WALFrameHeaderSize); err != nil {
				return fmt.Errorf("read page %d @ %d: %w", pgno, offset, err)
			} else if n != len(data) {
				return fmt.Errorf("short read page %d @ %d", pgno, offset)
			}
		} else {
			offset := int64(pgno-1) * int64(db.pageSize)
			db.Logger.Log(ctx, internal.LevelTrace, "encode page from database", "txid", enc.Header().MinTXID, "offset", offset, "pgno", pgno, "type", "walgrowth")

			if _, err := db.f.ReadAt(data, offset); err != nil {
				return fmt.Errorf("read database page %d: %w", pgno, err)
			}
		}

		if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, data); err != nil {
			return fmt.Errorf("encode ltx frame (pgno=%d): %w", pgno, err)
		}
	}
	return nil
}

// Checkpoint performs a checkpoint on the WAL file.
func (db *DB) Checkpoint(ctx context.Context, mode string) (err error) {
	if err := db.lockExec(ctx); err != nil {
		return err
	}
	defer db.execSem.Release(1)
	db.beginSyncDiag(diagOpCheckpoint)
	defer func() { db.finishSyncDiag(err) }()

	exec, err := db.newSyncExecutor(ctx)
	if err != nil {
		return err
	} else if exec == nil {
		return nil
	}
	defer db.applySyncExecutor(exec, true)

	_, err = db.checkpointWithExecutor(ctx, mode, exec)
	return err
}

// checkpoint performs a checkpoint on the WAL file and initializes a
// new shadow WAL file.
func (db *DB) checkpoint(ctx context.Context, mode string, state *syncState) error {
	pos, err := db.Pos()
	if err != nil {
		return fmt.Errorf("pos: %w", err)
	}

	exec := &syncExecutor{
		state: *state,
		pos:   pos,
	}
	if _, err := db.checkpointWithExecutor(ctx, mode, exec); err != nil {
		return err
	}

	*state = exec.state
	db.pos.Lock()
	pos = exec.pos
	db.pos.value = &pos
	db.pos.Unlock()
	if exec.l0FileInfo != nil {
		db.recordMaxLTXFile(0, exec.l0FileInfo)
	}
	return nil
}

// checkpointWithExecutor performs a checkpoint in the given mode and reports
// whether the checkpoint restarted the WAL. It returns false without
// checkpointing when the checkpoint lock is held by an in-progress snapshot.
func (db *DB) checkpointWithExecutor(ctx context.Context, mode string, exec *syncExecutor) (walRestarted bool, err error) {
	exec.checkpointAttempted = false
	db.setSyncDiagPhase(diagPhaseCheckpointLock,
		func(s *diagState) {
			s.checkpointMode = mode
			s.lastSyncedWALOffset = exec.state.lastSyncedWALOffset
		})
	// Try getting a checkpoint lock, will fail during snapshots. Skipping is
	// safe since the next sync retries.
	if !db.chkMu.TryLock() {
		if mode == CheckpointModeTruncate {
			db.Logger.Info("checkpoint skipped, snapshot in progress", "mode", mode)
		} else {
			db.Logger.Log(ctx, internal.LevelTrace, "checkpoint skipped, snapshot in progress", "mode", mode)
		}
		return false, nil
	}
	defer db.chkMu.Unlock()
	exec.checkpointAttempted = true

	// Read WAL header before checkpoint to check if it has been restarted.
	db.setSyncDiagPhase(diagPhaseCheckpointReadWALHeader,
		func(s *diagState) {
			s.checkpointMode = mode
			s.lastSyncedWALOffset = exec.state.lastSyncedWALOffset
		})
	hdr, err := readWALHeader(db.WALPath())
	if err != nil {
		return false, err
	}

	// Copy end of WAL before checkpoint to copy as much as possible.
	db.setSyncDiagPhase(diagPhaseCheckpointCopyBefore,
		func(s *diagState) {
			s.checkpointMode = mode
			s.lastSyncedWALOffset = exec.state.lastSyncedWALOffset
		})
	result, err := db.verifyAndSyncWithExecutor(ctx, true, exec, 0)
	if err != nil {
		return false, fmt.Errorf("cannot copy wal before checkpoint: %w", err)
	}
	exec.applySyncResult(result)

	var proof *walResetProof
	var barrierTx *sql.Tx
	if mode == CheckpointModePassive {
		barrierTx, err = db.db.BeginTx(ctx, nil)
		if err != nil {
			return false, fmt.Errorf("begin passive checkpoint barrier: %w", err)
		}
		defer func() {
			if barrierTx != nil {
				_ = rollback(barrierTx)
			}
		}()

		if _, err := barrierTx.ExecContext(ctx, `INSERT INTO _litestream_lock (id) VALUES (1);`); err != nil {
			return false, fmt.Errorf("_litestream_lock: %w", err)
		}

		exec.writeTx = barrierTx
		defer func() { exec.writeTx = nil }()

		result, err = db.verifyAndSyncWithExecutor(ctx, true, exec, 0)
		if err != nil {
			return false, fmt.Errorf("cannot seal wal before passive checkpoint: %w", err)
		}
		exec.applySyncResult(result)
		sealed, err := db.verifyWithExecutor(ctx, exec, nil)
		if err != nil {
			return false, fmt.Errorf("verify sealed wal before passive checkpoint: %w", err)
		}
		if !sealed.snapshotting {
			proof = &walResetProof{pos: exec.pos, offset: sealed.offset, salt1: sealed.salt1, salt2: sealed.salt2}
		}
	}

	frameSize := int64(db.pageSize + WALFrameHeaderSize)
	preCheckpointFrameN := 0
	if exec.state.lastSyncedWALOffset > WALHeaderSize {
		preCheckpointFrameN = int((exec.state.lastSyncedWALOffset - WALHeaderSize) / frameSize)
	}

	// Execute checkpoint and immediately issue a write to the WAL to ensure
	// a new page is written.
	db.setSyncDiagPhase(diagPhaseCheckpointExec,
		func(s *diagState) {
			s.checkpointMode = mode
			s.lastSyncedWALOffset = exec.state.lastSyncedWALOffset
		})
	walFrameN, ckptFrameN, err := db.execCheckpoint(ctx, mode)
	if err != nil {
		return false, err
	}

	if barrierTx != nil {
		if proof != nil && proof.offset >= WALHeaderSize && walFrameN == ckptFrameN && walFrameN == int((proof.offset-WALHeaderSize)/frameSize) {
			proof.backfilledReader = db.rtx
		}
		if err = rollback(barrierTx); err != nil {
			return false, fmt.Errorf("rollback passive checkpoint barrier: %w", err)
		}
		barrierTx = nil
		exec.writeTx = nil
		if db.afterPassiveBarrierRelease != nil {
			db.afterPassiveBarrierRelease()
		}
	}

	if err = db.bumpLitestreamSeq(ctx); err != nil {
		return false, fmt.Errorf("bump litestream seq: %w", err)
	}

	// If WAL hasn't been restarted, exit.
	db.setSyncDiagPhase(diagPhaseCheckpointVerifyRestart,
		func(s *diagState) {
			s.checkpointMode = mode
			s.lastSyncedWALOffset = exec.state.lastSyncedWALOffset
		})
	other, err := readWALHeader(db.WALPath())
	if err != nil {
		return false, err
	} else if bytes.Equal(hdr, other) {
		exec.state.syncedSinceCheckpoint = false
		return false, nil
	}
	if mode == CheckpointModePassive {
		result, err = db.verifyAndSyncWithProof(ctx, true, exec, 0, proof)
		if err != nil {
			return false, fmt.Errorf("cannot copy wal after passive checkpoint: %w", err)
		}
		exec.applySyncResult(result)
		exec.state.syncedSinceCheckpoint = false
		return true, nil
	}

	// A successful TRUNCATE checkpoint always reports zero frames because
	// the WAL is reset before the counters are read, so the comparison
	// below can never prove that no commits landed between the sealed
	// sync and the checkpoint taking the writer lock. Those commits are
	// backfilled and truncated unseen, so TRUNCATE must take the boundary
	// snapshot unconditionally.
	if mode != CheckpointModeTruncate && walFrameN <= preCheckpointFrameN {
		result, err = db.verifyAndSyncWithExecutor(ctx, true, exec, 0)
		if err != nil {
			return false, fmt.Errorf("cannot copy wal after checkpoint: %w", err)
		}
		exec.applySyncResult(result)
		exec.state.syncedSinceCheckpoint = false
		return true, nil
	}

	// Start a transaction. This will be promoted immediately after.
	db.setSyncDiagPhase(diagPhaseCheckpointSnapshotBoundaryLock,
		func(s *diagState) {
			s.checkpointMode = mode
			s.lastSyncedWALOffset = exec.state.lastSyncedWALOffset
		})
	tx, err := db.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = rollback(tx) }()

	// Insert into the lock table to promote to a write tx. The lock table
	// insert will never actually occur because our tx will be rolled back,
	// however, it will ensure our tx grabs the write lock. Unfortunately,
	// we can't call "BEGIN IMMEDIATE" as we are already in a transaction.
	if _, err := tx.ExecContext(ctx, `INSERT INTO _litestream_lock (id) VALUES (1);`); err != nil {
		return false, fmt.Errorf("_litestream_lock: %w", err)
	}

	exec.writeTx = tx
	defer func() { exec.writeTx = nil }()

	// Copy anything that may have occurred after the checkpoint.
	db.setSyncDiagPhase(diagPhaseCheckpointSnapshotBoundary,
		func(s *diagState) {
			s.checkpointMode = mode
			s.lastSyncedWALOffset = exec.state.lastSyncedWALOffset
		})
	snapshotInfo := syncInfo{
		offset:       WALHeaderSize,
		salt1:        binary.BigEndian.Uint32(other[16:]),
		salt2:        binary.BigEndian.Uint32(other[20:]),
		snapshotting: true,
		reason:       "checkpoint boundary snapshot",
		resetWAL:     true,
	}
	result, err = db.sync(ctx, true, exec, snapshotInfo, 0)
	if err != nil {
		return false, fmt.Errorf("cannot snapshot after checkpoint: %w", err)
	}
	exec.applySyncResult(result)

	// Release write lock before exiting.
	// Use rollback() helper for consistency with releaseReadLock() and the
	// defer above. See issue #934.
	if err := rollback(tx); err != nil {
		return false, fmt.Errorf("rollback post-checkpoint tx: %w", err)
	}

	exec.state.syncedSinceCheckpoint = false
	return true, nil
}

// execCheckpoint issues a wal_checkpoint PRAGMA in the given mode and returns
// the number of frames in the WAL as reported by the checkpoint.
func (db *DB) execCheckpoint(ctx context.Context, mode string) (walFrameN, ckptFrameN int, err error) {
	// Ignore if there is no underlying database.
	if db.db == nil {
		return 0, 0, nil
	}

	// Track checkpoint metrics.
	t := time.Now()
	defer func() {
		labels := prometheus.Labels{"mode": mode}
		db.checkpointNCounterVec.With(labels).Inc()
		if err != nil {
			db.checkpointErrorNCounterVec.With(labels).Inc()
		}
		addDurationToCounter(db.checkpointSecondsCounterVec.With(labels), time.Since(t))
	}()

	// Ensure the read lock has been removed before issuing a checkpoint.
	// We defer the re-acquire to ensure it occurs even on an early return.
	if err := db.releaseReadLock(); err != nil {
		return 0, 0, fmt.Errorf("release read lock: %w", err)
	}
	defer func() {
		if e := db.acquireReadLock(context.WithoutCancel(ctx)); e != nil {
			err = errors.Join(err, fmt.Errorf("reacquire read lock: %w", e))
		}
	}()

	// A non-forced checkpoint is issued as "PASSIVE". This will only checkpoint
	// if there are not pending transactions. A forced checkpoint ("RESTART")
	// will wait for pending transactions to end & block new transactions before
	// forcing the checkpoint and restarting the WAL.
	//
	// See: https://www.sqlite.org/pragma.html#pragma_wal_checkpoint
	rawsql := `PRAGMA wal_checkpoint(` + mode + `);`

	var row [3]int
	if err := db.db.QueryRowContext(ctx, rawsql).Scan(&row[0], &row[1], &row[2]); err != nil {
		return 0, 0, err
	}
	db.Logger.Debug("checkpoint", "mode", mode, "result", fmt.Sprintf("%d,%d,%d", row[0], row[1], row[2]))

	// Reacquire the read lock immediately after the checkpoint.
	if err := db.acquireReadLock(ctx); err != nil {
		return 0, 0, fmt.Errorf("reacquire read lock: %w", err)
	}

	return row[1], row[2], nil
}

type snapshotReadPosition struct {
	pos          ltx.Pos
	pageSize     int
	walEndOffset int64
	salt1        uint32
	salt2        uint32
	f            *os.File
	db           *DB
	closeOnce    sync.Once
}

func (p *snapshotReadPosition) close() {
	p.closeOnce.Do(func() { p.db.chkMu.RUnlock() })
}

type snapshotReadCloser struct {
	*io.PipeReader
	pos        *snapshotReadPosition
	cancel     context.CancelFunc // stops the producing goroutine
	done       <-chan struct{}    // closed when the producing goroutine has exited
	cleanupErr *error
}

// Close stops the producing goroutine and waits for it to exit, so that no
// snapshot state (WAL page map, LTX encoder page index) outlives the reader.
// Cancelling the producer's context interrupts the WAL scan that runs before
// the first pipe write; closing the pipe interrupts any write in progress.
// Store.CompactDB relies on this to keep a failed snapshot's memory from
// overlapping the next maintenance operation.
func (r *snapshotReadCloser) Close() error {
	r.cancel()
	err := r.PipeReader.Close()
	<-r.done
	r.pos.close()
	return errors.Join(err, *r.cleanupErr)
}

// SnapshotReader returns the current position of the database & a reader that contains a full database snapshot.
// Internal checkpoints remain disabled until the reader reaches EOF or is
// closed. Callers must close readers they do not fully consume; abandoning a
// reader blocks checkpoints indefinitely.
func (db *DB) SnapshotReader(ctx context.Context) (ltx.Pos, io.ReadCloser, error) {
	pos, err := db.snapshotPosition(ctx)
	if err != nil {
		return ltx.Pos{}, nil, err
	}

	r, err := db.snapshotReader(ctx, pos)
	if err != nil {
		pos.close()
		return pos.pos, nil, err
	}
	return pos.pos, r, nil
}

type shutdownLocksContextKey struct{}

type shutdownLocksOwner struct {
	db      *DB
	replica *Replica
}

func (db *DB) withShutdownLocks(ctx context.Context) context.Context {
	return context.WithValue(ctx, shutdownLocksContextKey{}, shutdownLocksOwner{
		db:      db,
		replica: db.Replica,
	})
}

func (db *DB) holdsShutdownLocks(ctx context.Context) bool {
	owner, ok := ctx.Value(shutdownLocksContextKey{}).(shutdownLocksOwner)
	return ok && owner.db == db
}

func (r *Replica) holdsShutdownLocks(ctx context.Context) bool {
	owner, ok := ctx.Value(shutdownLocksContextKey{}).(shutdownLocksOwner)
	return ok && owner.replica == r
}

func (db *DB) lockSnapshotGate(ctx context.Context) error {
	if db.snapshotGate.TryAcquire(1) {
		return nil
	}
	db.snapshotGateWaiters.Add(1)
	defer db.snapshotGateWaiters.Add(-1)
	return db.snapshotGate.Acquire(ctx, 1)
}

func (db *DB) snapshotPosition(ctx context.Context) (*snapshotReadPosition, error) {
	if !db.holdsShutdownLocks(ctx) {
		if err := db.lockExec(ctx); err != nil {
			return nil, err
		}
		defer db.execSem.Release(1)
	}

	if err := db.checkStartupReady(); err != nil {
		return nil, err
	}
	if db.rtx == nil {
		return nil, &DBNotReadyError{Reason: "snapshot requires a protecting read transaction"}
	}
	f := db.f
	if err := db.verifyFileIdentity(f); err != nil {
		return nil, err
	}

	pageSize := db.PageSize()
	pos, err := db.Pos()

	if pageSize == 0 {
		db.Logger.Debug("page size not initialized yet", "pageSize", 0)
		return nil, &DBNotReadyError{Reason: "page size not initialized"}
	}
	if err != nil {
		return nil, fmt.Errorf("pos: %w", err)
	}

	walEndOffset, err := db.snapshotWALEndOffset(pos)
	if err != nil {
		return nil, err
	}
	verified, err := db.verifyWithExecutor(ctx, &syncExecutor{pos: pos, state: db.syncState}, nil)
	if err != nil {
		return nil, fmt.Errorf("verify snapshot position: %w", err)
	}
	if verified.snapshotting {
		return nil, &DBNotReadyError{Reason: "WAL reset requires sync before snapshot"}
	}
	if walEndOffset < WALHeaderSize {
		walEndOffset = WALHeaderSize
	}

	// Acquire the checkpoint read lock while the executor semaphore is still
	// held (the deferred release runs after this function returns). Every
	// checkpoint takes chkMu under execSem, so this handoff guarantees no
	// checkpoint can run between capturing pos and locking chkMu — the
	// snapshot always matches the advertised position.
	db.chkMu.RLock()
	return &snapshotReadPosition{
		pos:          pos,
		pageSize:     pageSize,
		walEndOffset: walEndOffset,
		salt1:        verified.salt1,
		salt2:        verified.salt2,
		f:            f,
		db:           db,
	}, nil
}

// snapshotWALEndOffset returns the WAL offset a snapshot may read up to for
// the given position.
func (db *DB) snapshotWALEndOffset(pos ltx.Pos) (int64, error) {
	if pos.TXID == 0 {
		return WALHeaderSize, nil
	}

	f, minTXID, err := db.openLevel0Anchor(pos.TXID)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()

	dec := ltx.NewDecoder(f)
	if err := dec.DecodeHeader(); err != nil {
		ltxPath := db.LTXPath(0, minTXID, pos.TXID)
		return 0, NewLTXError("decode", ltxPath, 0, uint64(minTXID), uint64(pos.TXID), fmt.Errorf("%w: %w", ErrLTXCorrupted, err))
	}

	// Compare WAL headers. If the WAL was restarted since this LTX file was
	// written, its salts no longer match and its recorded extent does not
	// apply to the current WAL.
	hdr, err := readWALHeader(db.WALPath())
	if os.IsNotExist(err) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return WALHeaderSize, nil
	} else if err != nil {
		return 0, fmt.Errorf("cannot read wal header: %w", err)
	}
	salt1 := binary.BigEndian.Uint32(hdr[16:])
	salt2 := binary.BigEndian.Uint32(hdr[20:])
	if salt1 != dec.Header().WALSalt1 || salt2 != dec.Header().WALSalt2 {
		return WALHeaderSize, nil
	}

	return dec.Header().WALOffset + dec.Header().WALSize, nil
}

func (db *DB) snapshotReader(ctx context.Context, pos *snapshotReadPosition) (io.ReadCloser, error) {
	db.Logger.Debug("snapshot", "txid", pos.pos.TXID.String(), "walEndOffset", pos.walEndOffset)

	// TODO(ltx): Read database size from database header.

	fi, err := pos.f.Stat()
	if err != nil {
		return nil, err
	}
	commit := uint32(fi.Size() / int64(pos.pageSize))

	// Execute encoding in a separate goroutine so the caller can initialize before reading.
	pr, pw := io.Pipe()
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	var cleanupErr error
	go func() {
		defer close(done)
		var snapshotErr error
		defer func() { _ = pw.CloseWithError(snapshotErr) }()
		defer pos.close()
		defer cancel() // release the derived context even if the reader is never closed

		walFile, err := os.Open(db.WALPath())
		if err != nil {
			snapshotErr = err
			return
		}
		defer walFile.Close()

		rd, err := NewWALReader(walFile, db.Logger.With(LogKeySubsystem, LogSubsystemWALReader))
		if err != nil {
			snapshotErr = fmt.Errorf("new wal reader: %w", err)
			return
		}
		if rd.salt1 != pos.salt1 || rd.salt2 != pos.salt2 {
			snapshotErr = errors.New("wal changed before snapshot page copy")
			return
		}

		// Map each changed page to the WAL offset of its latest committed version.
		// Only include transactions committed within the snapshot's advertised WAL
		// range, so later writes cannot change the state represented by this snapshot.
		pageMap := make(map[uint32]int64)
		var maxOffset int64
		var walCommit uint32
		if pos.walEndOffset > WALHeaderSize {
			pageMap, maxOffset, walCommit, _, err = rd.pageMap(ctx, 0, pos.walEndOffset)
			if err != nil {
				snapshotErr = fmt.Errorf("page map: %w", err)
				return
			}
		}
		if walCommit > 0 {
			commit = walCommit
		}

		if maxOffset > pos.walEndOffset {
			snapshotErr = fmt.Errorf("snapshot wal read exceeded bound: max offset %d > end offset %d", maxOffset, pos.walEndOffset)
			return
		}
		walOffset, walSize := snapshotHeaderWALRange(maxOffset, int64(WALFrameHeaderSize+pos.pageSize))

		db.Logger.Debug("encode snapshot header",
			"txid", pos.pos.TXID.String(),
			"commit", commit,
			"walOffset", walOffset,
			"walSize", walSize,
			"walEndOffset", pos.walEndOffset,
			"salt1", rd.salt1,
			"salt2", rd.salt2)

		enc, err := db.newEncoder(pw)
		if err != nil {
			snapshotErr = fmt.Errorf("new ltx encoder: %w", err)
			return
		}
		// Very large snapshots spill their page index into the meta
		// directory rather than holding it in memory; Cleanup covers the
		// cancellation paths that never reach enc.Close.
		defer func() {
			if err := enc.Cleanup(); err != nil {
				cleanupErr = fmt.Errorf("cleanup snapshot encoder: %w", err)
				snapshotErr = errors.Join(snapshotErr, cleanupErr)
			}
		}()
		if err := enc.EncodeHeader(ltx.Header{
			Version:   ltx.Version,
			Flags:     ltx.HeaderFlagNoChecksum,
			PageSize:  uint32(pos.pageSize),
			Commit:    commit,
			MinTXID:   1,
			MaxTXID:   pos.pos.TXID,
			Timestamp: time.Now().UnixMilli(),
			WALOffset: walOffset,
			WALSize:   walSize,
			WALSalt1:  rd.salt1,
			WALSalt2:  rd.salt2,
		}); err != nil {
			snapshotErr = fmt.Errorf("encode ltx snapshot header: %w", err)
			return
		}

		if err := db.writeLTXFromDB(ctx, enc, pos.f, walFile, commit, pageMap); err != nil {
			snapshotErr = fmt.Errorf("write snapshot ltx: %w", err)
			return
		}
		hdr, err := readWALHeader(db.WALPath())
		if err != nil {
			snapshotErr = fmt.Errorf("verify wal after snapshot page copy: %w", err)
			return
		}
		if binary.BigEndian.Uint32(hdr[16:]) != pos.salt1 || binary.BigEndian.Uint32(hdr[20:]) != pos.salt2 {
			snapshotErr = errors.New("wal changed during snapshot page copy")
			return
		}
		if err := db.verifyFileIdentity(pos.f); err != nil {
			snapshotErr = err
			return
		}

		if err := enc.Close(); err != nil {
			snapshotErr = fmt.Errorf("close ltx snapshot encoder: %w", err)
			return
		}
	}()

	return &snapshotReadCloser{PipeReader: pr, pos: pos, cancel: cancel, done: done, cleanupErr: &cleanupErr}, nil
}

func snapshotHeaderWALRange(maxOffset, frameSize int64) (offset, size int64) {
	if maxOffset <= WALHeaderSize || frameSize <= 0 {
		return WALHeaderSize, 0
	}
	offset = max(maxOffset-frameSize, WALHeaderSize)
	return offset, maxOffset - offset
}

// Compact compacts LTX files at the previous level into dstLevel.
// Returns metadata for the last published file even if cleanup fails. Returns
// ErrNoCompaction if no new files are available to be compacted.
func (db *DB) Compact(ctx context.Context, dstLevel int) (*ltx.FileInfo, error) {
	if err := db.checkStartupReady(); err != nil {
		return nil, err
	}

	info, err := db.compactor.Compact(ctx, dstLevel)

	// If this is L1, clean up L0 files using the time-based retention policy.
	if info != nil && dstLevel == 1 {
		if retentionErr := db.EnforceL0RetentionByTime(ctx); retentionErr != nil {
			err = errors.Join(err, fmt.Errorf("enforce L0 time retention: %w", retentionErr))
		}
	}

	return info, err
}

// Snapshot writes a snapshot to the replica for the current database position.
// It always writes, even when a snapshot already exists at the current
// position, so operators can force a re-upload (replicate -force-snapshot).
// Callers that want to skip duplicates check first, as Store.CompactDB does.
func (db *DB) Snapshot(ctx context.Context) (info *ltx.FileInfo, err error) {
	if !db.holdsShutdownLocks(ctx) {
		if err := db.lockSnapshotGate(ctx); err != nil {
			return nil, err
		}
		defer db.snapshotGate.Release(1)
	}

	pos, r, err := db.SnapshotReader(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, r.Close()) }()

	info, err = db.Replica.Client.WriteLTXFile(ctx, SnapshotLevel, 1, pos.TXID, r)
	if err != nil {
		return info, err
	}

	db.recordMaxLTXFile(SnapshotLevel, info)

	return info, nil
}

// EnforceSnapshotRetention enforces retention of the snapshot level in the database by timestamp.
func (db *DB) EnforceSnapshotRetention(ctx context.Context, timestamp time.Time) (minSnapshotTXID ltx.TXID, err error) {
	db.Logger.Debug("enforcing snapshot retention", "timestamp", timestamp)

	// Normal operation - use fast timestamps
	itr, err := db.Replica.Client.LTXFiles(ctx, SnapshotLevel, 0, false)
	if err != nil {
		return 0, fmt.Errorf("fetch ltx files: %w", err)
	}
	defer itr.Close()

	var deleted []*ltx.FileInfo
	var snapshots []*ltx.FileInfo
	var lastInfo *ltx.FileInfo
	for itr.Next() {
		info := itr.Item()
		snapshots = append(snapshots, info)
		lastInfo = info

		// If this snapshot is before the retention timestamp, mark it for deletion.
		if info.CreatedAt.Before(timestamp) {
			deleted = append(deleted, info)
			continue
		}
	}

	// If this is the snapshot level, we need to ensure that at least one snapshot exists.
	if len(deleted) > 0 && deleted[len(deleted)-1] == lastInfo {
		deleted = deleted[:len(deleted)-1]
	}

	// Use the last deleted snapshot's MaxTXID, rather than the first retained
	// snapshot's MaxTXID, to preserve lower-level files in an in-flight restore
	// plan. TestStore_EnforceSnapshotRetention_RetainsInFlightRestorePlanFiles
	// guards this conservative floor.
	for i, info := range snapshots {
		if slices.Contains(deleted, info) {
			continue
		}
		if i > 0 {
			minSnapshotTXID = snapshots[i-1].MaxTXID
		}
		break
	}

	// Remove files marked for deletion from remote storage (unless retention disabled).
	if !db.RetentionEnabled {
		db.Logger.Debug("skipping remote deletion (retention disabled)", "ltx_level", SnapshotLevel, "count", len(deleted))
	} else if err := db.Replica.Client.DeleteLTXFiles(ctx, deleted); err != nil {
		return 0, fmt.Errorf("remove ltx files: %w", err)
	}

	// Always clean up local files.
	for _, info := range deleted {
		localPath := db.LTXPath(SnapshotLevel, info.MinTXID, info.MaxTXID)
		db.Logger.Debug("deleting local ltx file", "ltx_level", SnapshotLevel, "minTXID", info.MinTXID, "maxTXID", info.MaxTXID, "path", localPath)

		if err := os.Remove(localPath); err != nil && !os.IsNotExist(err) {
			db.Logger.Error("failed to remove local ltx file", "path", localPath, "error", err)
		}
	}

	return minSnapshotTXID, nil
}

const l0RetentionIdleInterval = 5 * time.Minute

// EnforceL0RetentionByTime retains L0 files until they have been compacted into
// L1 and have existed for at least L0Retention.
func (db *DB) EnforceL0RetentionByTime(ctx context.Context) error {
	return db.enforceL0Retention(ctx, true)
}

func (db *DB) enforceL0Retention(ctx context.Context, force bool) (err error) {
	if err := db.l0Retention.sem.Acquire(ctx, 1); err != nil {
		return err
	}
	defer db.l0Retention.sem.Release(1)

	now := time.Now()
	if !force && now.Before(db.l0Retention.nextCheckAt) {
		return nil
	}

	nextCheckAt := now.Add(l0RetentionIdleInterval)
	defer func() {
		if err != nil {
			db.l0Retention.nextCheckAt = time.Time{}
		} else {
			db.l0Retention.nextCheckAt = nextCheckAt
		}
	}()
	if db.L0Retention <= 0 {
		return nil
	}

	db.Logger.Debug("starting l0 retention enforcement", "retention", db.L0Retention)

	dbName := filepath.Base(db.Path())

	// Determine the highest TXID that has been compacted into L1.
	info, err := db.MaxLTXFileInfo(ctx, 1)
	if err != nil {
		return fmt.Errorf("fetch l1 files: %w", err)
	}
	maxL1TXID := info.MaxTXID
	if maxL1TXID == 0 {
		internal.L0RetentionGaugeVec.WithLabelValues(dbName, "eligible").Set(0)
		internal.L0RetentionGaugeVec.WithLabelValues(dbName, "not_compacted").Set(0)
		internal.L0RetentionGaugeVec.WithLabelValues(dbName, "too_recent").Set(0)
		return nil
	}

	threshold := now.Add(-db.L0Retention)
	itr, err := db.Replica.Client.LTXFiles(ctx, 0, 0, false)
	if err != nil {
		return fmt.Errorf("fetch l0 files: %w", err)
	}
	defer func() {
		if itr != nil {
			err = errors.Join(err, itr.Close())
		}
	}()

	var (
		deleted           []*ltx.FileInfo
		lastInfo          *ltx.FileInfo
		processedAll      = true
		totalFiles        int
		notCompactedCount int
		tooRecentCount    int
	)
	for itr.Next() {
		info := itr.Item()
		lastInfo = info
		totalFiles++

		createdAt := info.CreatedAt
		if createdAt.IsZero() {
			if fi, err := os.Stat(db.LTXPath(0, info.MinTXID, info.MaxTXID)); err == nil {
				createdAt = fi.ModTime().UTC()
			} else if os.IsNotExist(err) {
				createdAt = threshold
			} else {
				return fmt.Errorf("stat local l0 file: %w", err)
			}
		}

		if createdAt.After(threshold) {
			// L0 entries are ordered; once we reach a newer file we stop so we don't
			// create gaps between retained files. VFS expects contiguous coverage.
			processedAll = false
			tooRecentCount++
			if eligibleAt := createdAt.Add(db.L0Retention); eligibleAt.Before(nextCheckAt) {
				nextCheckAt = eligibleAt
			}
			break
		}

		if info.MaxTXID <= maxL1TXID {
			deleted = append(deleted, info)
		} else {
			notCompactedCount++
		}
	}

	// Count remaining files as too_recent if we stopped early
	if !processedAll {
		for itr.Next() {
			tooRecentCount++
		}
	}

	iterErr := errors.Join(itr.Err(), itr.Close())
	itr = nil
	if iterErr != nil {
		return fmt.Errorf("iterate l0 files: %w", iterErr)
	}

	// Ensure we do not delete the newest L0 file only if we processed the entire level.
	if processedAll && len(deleted) > 0 && lastInfo != nil && deleted[len(deleted)-1] == lastInfo {
		deleted = deleted[:len(deleted)-1]
	}

	internal.L0RetentionGaugeVec.WithLabelValues(dbName, "eligible").Set(float64(len(deleted)))
	internal.L0RetentionGaugeVec.WithLabelValues(dbName, "not_compacted").Set(float64(notCompactedCount))
	internal.L0RetentionGaugeVec.WithLabelValues(dbName, "too_recent").Set(float64(tooRecentCount))

	db.Logger.Debug("l0 retention scan complete",
		"total_l0_files", totalFiles,
		"eligible_for_deletion", len(deleted),
		"not_compacted_yet", notCompactedCount,
		"too_recent", tooRecentCount,
		"max_l1_txid", maxL1TXID)

	if len(deleted) == 0 {
		return nil
	}

	for _, info := range deleted {
		if err := db.deleteLocalLTXFile(0, info.MinTXID, info.MaxTXID); err != nil {
			return fmt.Errorf("remove expired local l0 file %s: %w", ltx.FormatFilename(info.MinTXID, info.MaxTXID), err)
		}
	}

	if !db.RetentionEnabled {
		db.Logger.Debug("skipping remote deletion (retention disabled)", "ltx_level", 0, "count", len(deleted))
	} else if err := db.Replica.Client.DeleteLTXFiles(ctx, deleted); err != nil {
		return fmt.Errorf("remove expired l0 files: %w", err)
	}

	db.Logger.Info("l0 retention enforced", "deleted_count", len(deleted), "max_l1_txid", maxL1TXID)

	return nil
}

// EnforceRetentionByTXID enforces retention so that any LTX files below
// the target TXID are deleted. Always keep at least one file.
func (db *DB) EnforceRetentionByTXID(ctx context.Context, level int, txID ltx.TXID) (err error) {
	return db.compactor.EnforceRetentionByTXID(ctx, level, txID)
}

// monitor runs in a separate goroutine and monitors the database & WAL.
//
// Implements exponential backoff on repeated sync errors to prevent disk churn
// when persistent errors (like disk full) occur. See issue #927.
func (db *DB) monitor() {
	ticker := time.NewTicker(db.MonitorInterval)
	defer ticker.Stop()

	// Backoff state for error handling.
	var backoff time.Duration
	var lastLogTime time.Time
	var consecutiveErrs int

	for {
		// Wait for ticker or context close.
		select {
		case <-db.ctx.Done():
			return
		case <-ticker.C:
		}

		// If in backoff mode, wait additional time before retrying.
		if backoff > 0 {
			select {
			case <-db.ctx.Done():
				return
			case <-time.After(backoff):
			}
		}

		// Sync the database to the shadow WAL. Sync() loops over bounded
		// chunks, releasing the executor lock between each so checkpoints
		// and snapshots can interleave, but always catches up to the WAL
		// end so checkpointIfNeeded() runs. A single bounded chunk per
		// tick would cap drain throughput and starve the TruncatePageN
		// emergency checkpoint while behind, growing the WAL unbounded.
		if err := db.Sync(db.ctx); err != nil && !isShutdownError(db.ctx, err) {
			consecutiveErrs++

			// Exponential backoff: MonitorInterval -> 2x -> 4x -> ... -> max
			if backoff == 0 {
				backoff = db.MonitorInterval
			} else {
				backoff *= 2
				if backoff > DefaultSyncBackoffMax {
					backoff = DefaultSyncBackoffMax
				}
			}

			// Log with rate limiting to avoid log spam during persistent errors.
			if time.Since(lastLogTime) >= SyncErrorLogInterval {
				var ltxErr *LTXError
				if errors.Is(err, ErrDiskFull) && errors.As(err, &ltxErr) {
					// Recovery is automatic but can lag up to max_backoff
					// behind space being freed.
					db.Logger.Error("disk full while staging ltx file, replication paused until space is freed",
						"error", err,
						"path", ltxErr.Path,
						"txid", ltx.TXID(ltxErr.MaxTXID).String(),
						"consecutive_errors", consecutiveErrs,
						"backoff", backoff,
						"max_backoff", DefaultSyncBackoffMax)
				} else {
					db.Logger.Error("sync error",
						"error", err,
						"consecutive_errors", consecutiveErrs,
						"backoff", backoff)
				}
				lastLogTime = time.Now()
			}

			// Try to clean up stale temp files after persistent disk errors.
			if isDiskFullError(err) && consecutiveErrs >= 3 {
				db.Logger.Warn("attempting temp file cleanup due to persistent disk errors")
				if cleanupErr := removeTmpFiles(db.metaPath); cleanupErr != nil {
					db.Logger.Error("temp file cleanup failed", "error", cleanupErr)
				}
			}
			continue
		}

		// Success - reset backoff and error counter.
		if consecutiveErrs > 0 {
			db.Logger.Info("sync recovered", "previous_errors", consecutiveErrs)
		}
		backoff = 0
		consecutiveErrs = 0
	}
}

// CRC64 returns a CRC-64 ISO checksum of the database and its current position.
//
// This function obtains a read lock so it prevents syncs from occurring until
// the operation is complete. The database will still be usable but it will be
// unable to checkpoint during this time.
//
// If dst is set, the database file is copied to that location before checksum.
func (db *DB) CRC64(ctx context.Context) (uint64, ltx.Pos, error) {
	if err := db.lockExec(ctx); err != nil {
		return 0, ltx.Pos{}, err
	}
	defer db.execSem.Release(1)

	exec, err := db.newSyncExecutor(ctx)
	if err != nil {
		return 0, ltx.Pos{}, err
	} else if exec == nil {
		return 0, ltx.Pos{}, os.ErrNotExist
	}
	defer db.applySyncExecutor(exec, true)

	// Force a RESTART checkpoint to ensure the database is at the start of the WAL.
	if _, err := db.checkpointWithExecutor(ctx, CheckpointModeRestart, exec); err != nil {
		return 0, ltx.Pos{}, err
	}

	// Seek to the beginning of the db file descriptor and checksum whole file.
	h := crc64.New(crc64.MakeTable(crc64.ISO))
	if _, err := db.f.Seek(0, io.SeekStart); err != nil {
		return 0, exec.pos, err
	} else if _, err := io.Copy(h, db.f); err != nil {
		return 0, exec.pos, err
	}
	return h.Sum64(), exec.pos, nil
}

// recordMaxLTXFile is the single writer for the maxLTXFileInfos cache.
// It enforces two invariants:
//   - Never cache an empty snapshot level (MaxTXID == 0), which would starve
//     leveled compaction before the base snapshot finishes uploading to L9.
//   - Never regress MaxTXID, since db.Snapshot and uploadLTXFile write L9
//     concurrently without mutual serialization (resets clear the map).
//
// The info is copied so callers may reuse their pointer.
func (db *DB) recordMaxLTXFile(level int, info *ltx.FileInfo) {
	if info == nil || (level == SnapshotLevel && info.MaxTXID == 0) {
		return
	}
	db.maxLTXFileInfos.Lock()
	defer db.maxLTXFileInfos.Unlock()
	if cur, ok := db.maxLTXFileInfos.m[level]; ok && info.MaxTXID < cur.MaxTXID {
		return
	}
	cp := *info
	db.maxLTXFileInfos.m[level] = &cp
}

// MaxLTXFileInfo returns the metadata for the last LTX file in a level.
// If cached, it will returned the local copy. Otherwise, it fetches from the replica.
func (db *DB) MaxLTXFileInfo(ctx context.Context, level int) (ltx.FileInfo, error) {
	db.maxLTXFileInfos.Lock()
	info, ok := db.maxLTXFileInfos.m[level]
	db.maxLTXFileInfos.Unlock()
	if ok {
		return *info, nil
	}

	remoteInfo, err := db.Replica.MaxLTXFileInfo(ctx, level)
	if err != nil {
		return ltx.FileInfo{}, fmt.Errorf("cannot determine L%d max ltx file for %q: %w", level, db.Path(), err)
	}

	db.recordMaxLTXFile(level, &remoteInfo)
	return remoteInfo, nil
}

// DefaultRestoreParallelism is the default parallelism when downloading WAL files.
const DefaultRestoreParallelism = 8

// DefaultFollowInterval is the default polling interval for follow mode.
const DefaultFollowInterval = 1 * time.Second

// DefaultFollowLockTimeout is the default maximum duration follow mode waits
// to acquire an exclusive SQLite lock before returning an error.
// Five seconds lets short readers drain while bounding PENDING_BYTE
// starvation to match typical SQLite busy_timeout values.
const DefaultFollowLockTimeout = 5 * time.Second

// IntegrityCheckMode specifies the level of integrity checking after restore.
type IntegrityCheckMode int

const (
	IntegrityCheckNone IntegrityCheckMode = iota
	IntegrityCheckQuick
	IntegrityCheckFull
)

// RestoreOptions represents options for DB.Restore().
type RestoreOptions struct {
	// Target path to restore into.
	// If blank, the original DB path is used.
	OutputPath string

	// Specific transaction to restore to.
	// If zero, TXID is ignored.
	TXID ltx.TXID

	// Point-in-time to restore database.
	// If zero, database restore to most recent state available.
	Timestamp time.Time

	// Specifies how many WAL files are downloaded in parallel during restore.
	Parallelism int

	// Follow enables continuous restore mode, polling for new LTX files
	// and applying them to the restored database. Similar to tail -f.
	Follow bool

	// FollowInterval specifies how often to poll for new LTX files in follow mode.
	FollowInterval time.Duration

	// FollowLockTimeout specifies how long follow mode waits to acquire an
	// exclusive SQLite lock before returning an error.
	// If zero or negative, defaults to DefaultFollowLockTimeout.
	FollowLockTimeout time.Duration

	// IntegrityCheck specifies the level of integrity checking after restore.
	// Zero value (IntegrityCheckNone) skips the check for backward compatibility.
	IntegrityCheck IntegrityCheckMode

	// OnRestored runs once before entering follow mode. It is called for both
	// full restore and crash-recovery resume paths.
	OnRestored func() error
}

// NewRestoreOptions returns a new instance of RestoreOptions with defaults.
func NewRestoreOptions() RestoreOptions {
	return RestoreOptions{
		Parallelism:       DefaultRestoreParallelism,
		FollowInterval:    DefaultFollowInterval,
		FollowLockTimeout: DefaultFollowLockTimeout,
	}
}

// Database metrics.
var (
	dbMetricOwners = struct {
		sync.Mutex
		paths     map[string]int
		basenames map[string]int
	}{
		paths:     make(map[string]int),
		basenames: make(map[string]int),
	}

	dbSizeGaugeVec = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "litestream_db_size",
		Help: "The current size of the real DB",
	}, []string{"db"})

	walSizeGaugeVec = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "litestream_wal_size",
		Help: "The current size of the real WAL",
	}, []string{"db"})

	totalWALBytesCounterVec = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "litestream_total_wal_bytes",
		Help: "Total number of bytes written to shadow WAL",
	}, []string{"db"})

	txIDIndexGaugeVec = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "litestream_txid",
		Help: "The current transaction ID",
	}, []string{"db"})

	syncNCounterVec = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "litestream_sync_count",
		Help: "Number of sync operations performed",
	}, []string{"db"})

	syncErrorNCounterVec = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "litestream_sync_error_count",
		Help: "Number of sync errors that have occurred",
	}, []string{"db"})

	syncSecondsCounterVec = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "litestream_sync_seconds",
		Help: "Time spent syncing shadow WAL, in seconds",
	}, []string{"db"})

	diskFullGaugeVec = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "litestream_disk_full",
		Help: "Whether replication is paused because the local disk is full",
	}, []string{"db"})

	checkpointNCounterVec = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "litestream_checkpoint_count",
		Help: "Number of checkpoint operations performed",
	}, []string{"db", "mode"})

	checkpointErrorNCounterVec = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "litestream_checkpoint_error_count",
		Help: "Number of checkpoint errors that have occurred",
	}, []string{"db", "mode"})

	checkpointSecondsCounterVec = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "litestream_checkpoint_seconds",
		Help: "Time spent checkpointing WAL, in seconds",
	}, []string{"db", "mode"})

	compactionVerifyErrorCounterVec = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "litestream_compaction_verify_error_count",
		Help: "Number of post-compaction verification failures",
	}, []string{"db"})
	// Local LTX file metrics
	localLTXFilesGaugeVec = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "litestream_ltx_files",
		Help: "Total number of LTX files in local metadata directory",
	}, []string{"db"})

	localLTXBytesGaugeVec = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "litestream_ltx_bytes",
		Help: "Total size of LTX files in local metadata directory",
	}, []string{"db"})
)

func (db *DB) newEncoder(w io.Writer) (*ltx.Encoder, error) {
	enc, err := ltx.NewEncoder(w)
	if err != nil {
		return nil, err
	}
	enc.SetSpillDir(db.MetaPath())
	return enc, nil
}
