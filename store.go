package litestream

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/superfly/ltx"
	"golang.org/x/sync/errgroup"
)

var (
	validationChecksCounterVec = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "litestream_validation_checks_total",
		Help: "Number of replica validation checks by result (success, invalid, or error).",
	}, []string{"db", "level", "result"})

	lastValidationSuccessGaugeVec = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "litestream_last_validation_success",
		Help: "Whether the last replica validation check succeeded (1) or failed (0). Zero before the first check completes.",
	}, []string{"db", "level"})

	lastValidationSuccessTimestampGaugeVec = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "litestream_last_validation_success_timestamp_seconds",
		Help: "Unix time of the last successful replica validation check. Zero until a check succeeds.",
	}, []string{"db", "level"})
)

var (
	// ErrNoCompaction is returned when no new files are available from the previous level.
	ErrNoCompaction = errors.New("no compaction")

	// ErrCompactionTooEarly is returned when a compaction is attempted too soon
	// since the last compaction time. This is used to prevent frequent
	// re-compaction when restarting the process.
	ErrCompactionTooEarly = errors.New("compaction too early")

	// ErrMaintenanceBusy is returned when a snapshot or compaction is refused
	// because another maintenance operation for the same database is still in
	// flight. Maintenance is serialized per database so that concurrent
	// operations cannot each hold a database-sized page index in memory at the
	// same time (issue #1477); callers retry on the next monitor interval.
	ErrMaintenanceBusy = errors.New("maintenance busy")

	// ErrTxNotAvailable is returned when a transaction does not exist.
	ErrTxNotAvailable = errors.New("transaction not available")

	// ErrDBNotReady is a sentinel for errors.Is() compatibility.
	ErrDBNotReady = &DBNotReadyError{}

	// ErrShutdownInterrupted is returned when the shutdown sync retry loop
	// is interrupted by a done channel signal (e.g., second Ctrl+C).
	ErrShutdownInterrupted = errors.New("shutdown sync interrupted")

	ErrDatabaseNotFound = errors.New("database not found")
	ErrDatabaseNotOpen  = errors.New("database not open")
)

// DBNotReadyError is returned when an operation is attempted before the
// database has been initialized (e.g., page size not yet known).
type DBNotReadyError struct {
	Reason string
}

func (e *DBNotReadyError) Error() string {
	if e.Reason != "" {
		return "db not ready: " + e.Reason
	}
	return "db not ready"
}

func (e *DBNotReadyError) Is(target error) bool {
	_, ok := target.(*DBNotReadyError)
	return ok
}

// Store defaults
const (
	DefaultSnapshotInterval = 24 * time.Hour

	// DefaultMaintenanceBusyRetryInterval caps how long a level monitor waits
	// before retrying a database whose snapshot or compaction was refused with
	// ErrMaintenanceBusy. Retries start at maintenanceBusyRetryBase and double
	// on each consecutive busy pass up to this cap, so a momentary collision
	// between levels resolves within a second while a long-running snapshot
	// is not polled more than every few seconds.
	DefaultMaintenanceBusyRetryInterval = 10 * time.Second
	maintenanceBusyRetryBase            = time.Second
	DefaultSnapshotRetention            = 24 * time.Hour

	DefaultRetention              = 24 * time.Hour
	DefaultRetentionCheckInterval = 1 * time.Hour

	// DefaultL0Retention is the default time that L0 files are kept around
	// after they have been compacted into L1 files.
	DefaultL0Retention = 5 * time.Minute
	// DefaultL0RetentionCheckInterval controls how frequently L0 retention is
	// enforced. This interval should be more frequent than the L1 compaction
	// interval so that VFS read replicas have time to observe new files.
	DefaultL0RetentionCheckInterval = 15 * time.Second

	// DefaultHeartbeatCheckInterval controls how frequently the heartbeat
	// monitor checks if heartbeat pings should be sent.
	DefaultHeartbeatCheckInterval = 15 * time.Second

	// DefaultDBInitTimeout is the maximum time to wait for a database to be
	// initialized (page size known) before logging a warning.
	DefaultDBInitTimeout = 30 * time.Second
)

// Store represents the top-level container for databases.
//
// It manages async background tasks like compactions so that the system
// is not overloaded by too many concurrent tasks.
type Store struct {
	mu     sync.Mutex
	regMu  sync.Mutex
	dbs    []*DB
	levels CompactionLevels

	wg     sync.WaitGroup
	ctx    context.Context
	cancel func()
	done   <-chan struct{}

	// The frequency of snapshots.
	SnapshotInterval time.Duration

	// MaintenanceBusyRetryInterval bounds the delay before a level monitor
	// retries databases that reported ErrMaintenanceBusy.
	MaintenanceBusyRetryInterval time.Duration
	// The duration of time that snapshots are kept before being deleted.
	SnapshotRetention time.Duration

	// The duration that L0 files are kept after being compacted into L1.
	L0Retention time.Duration
	// How often to check for expired L0 files.
	L0RetentionCheckInterval time.Duration

	// If true, compaction is run in the background according to compaction levels.
	CompactionMonitorEnabled bool

	// If true, verify TXID consistency at destination level after each compaction.
	VerifyCompaction bool

	// RetentionEnabled controls whether Litestream actively deletes old files
	// during retention enforcement. When false, cloud provider lifecycle
	// policies handle retention instead. Local file cleanup still occurs.
	RetentionEnabled bool

	// Shutdown sync retry settings.
	ShutdownSyncTimeout  time.Duration
	ShutdownSyncInterval time.Duration

	// How often to check if heartbeat pings should be sent.
	HeartbeatCheckInterval time.Duration

	// Heartbeat client for health check pings. Sends pings only when
	// all databases have synced successfully within the heartbeat interval.
	Heartbeat *HeartbeatClient

	// heartbeatMonitorRunning tracks whether the heartbeat monitor goroutine is running.
	heartbeatMonitorRunning bool

	// How often to run validation checks. Zero disables periodic validation.
	ValidationInterval time.Duration

	Logger *slog.Logger
}

func NewStore(dbs []*DB, levels CompactionLevels) *Store {
	s := &Store{
		dbs:    dbs,
		levels: levels,

		SnapshotInterval:             DefaultSnapshotInterval,
		MaintenanceBusyRetryInterval: DefaultMaintenanceBusyRetryInterval,
		SnapshotRetention:            DefaultSnapshotRetention,
		L0Retention:                  DefaultL0Retention,
		L0RetentionCheckInterval:     DefaultL0RetentionCheckInterval,
		CompactionMonitorEnabled:     true,
		RetentionEnabled:             true,
		ShutdownSyncTimeout:          DefaultShutdownSyncTimeout,
		ShutdownSyncInterval:         DefaultShutdownSyncInterval,
		HeartbeatCheckInterval:       DefaultHeartbeatCheckInterval,
		Logger:                       slog.Default().With(LogKeySystem, LogSystemStore),
	}

	for _, db := range dbs {
		db.SetLogger(s.Logger.With(LogKeyDB, filepath.Base(db.Path())))
		db.L0Retention = s.L0Retention
		db.ShutdownSyncTimeout = s.ShutdownSyncTimeout
		db.ShutdownSyncInterval = s.ShutdownSyncInterval
		db.VerifyCompaction = s.VerifyCompaction
		db.RetentionEnabled = s.RetentionEnabled
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	return s
}

func (s *Store) Open(ctx context.Context) error {
	if err := s.levels.Validate(); err != nil {
		return err
	}

	for i, db := range s.dbs {
		if err := checkMetaPathCollision(db, s.dbs[:i]); err != nil {
			return err
		}
	}

	initGroup, initCtx := errgroup.WithContext(ctx)
	initGroup.SetLimit(50)
	for _, db := range s.dbs {
		initGroup.Go(func() error {
			select {
			case <-initCtx.Done():
				return initCtx.Err()
			default:
			}

			if db.Replica != nil && db.Replica.Client != nil {
				if err := db.Replica.Client.Init(initCtx); err != nil {
					return fmt.Errorf("initialize replica client for %q: %w", db.Path(), err)
				}
			}
			return nil
		})
	}
	if err := initGroup.Wait(); err != nil {
		return err
	}

	openGroup, openCtx := errgroup.WithContext(ctx)
	openGroup.SetLimit(50)
	for _, db := range s.dbs {
		openGroup.Go(func() error {
			select {
			case <-openCtx.Done():
				return openCtx.Err()
			default:
			}
			return db.Open()
		})
	}
	if err := openGroup.Wait(); err != nil {
		return err
	}

	// Start monitors for compactions & snapshots.
	if s.CompactionMonitorEnabled {
		// Start compaction monitors for all levels except L0.
		for _, lvl := range s.levels {
			if lvl.Level == 0 {
				continue
			}

			s.wg.Go(func() {
				s.monitorCompactionLevel(s.ctx, lvl)
			})
		}

		// Start snapshot monitor for snapshots.
		s.wg.Go(func() {
			s.monitorCompactionLevel(s.ctx, s.SnapshotLevel())
		})
	}

	if s.L0Retention > 0 && s.L0RetentionCheckInterval > 0 {
		s.wg.Go(func() {
			s.monitorL0Retention(s.ctx)
		})
	}

	// Start heartbeat monitor if any database has heartbeat configured.
	s.startHeartbeatMonitorIfNeeded()

	// Start validation monitor if configured.
	if s.ValidationInterval > 0 {
		s.wg.Go(func() {
			s.monitorValidation(s.ctx)
		})
	}

	return nil
}

func (s *Store) Close(ctx context.Context) (err error) {
	// Stop the compaction, snapshot & retention monitors before closing the
	// databases so no snapshot is still reading a database's file handle.
	s.cancel()
	s.wg.Wait()

	s.mu.Lock()
	dbs := slices.Clone(s.dbs)
	s.mu.Unlock()

	for _, db := range dbs {
		if e := db.Close(ctx); e != nil {
			if errors.Is(e, ErrShutdownInterrupted) {
				if err == nil {
					err = e
				}
			} else if err == nil || errors.Is(err, ErrShutdownInterrupted) {
				err = e
			}
		}
	}

	return err
}

func (s *Store) DBs() []*DB {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.dbs)
}

// RunIfUnmanaged executes fn while holding the registration lock if canonicalPath
// is not currently managed by the store. This prevents concurrent RegisterDB calls
// from taking ownership of the database while a destructive local operation runs.
func (s *Store) RunIfUnmanaged(canonicalPath string, resolve func(string) string, fn func() error) error {
	s.regMu.Lock()
	defer s.regMu.Unlock()

	s.mu.Lock()
	for _, existing := range s.dbs {
		if resolve(existing.Path()) == canonicalPath {
			s.mu.Unlock()
			return fmt.Errorf("refusing operation on actively managed database %q while replication is running", existing.Path())
		}
	}
	s.mu.Unlock()

	return fn()
}

// RegisterDB registers a new database with the store and starts monitoring it.
func (s *Store) RegisterDB(db *DB) error {
	if db == nil {
		return fmt.Errorf("db required")
	}

	s.regMu.Lock()
	defer s.regMu.Unlock()

	// First check: see if database already exists
	s.mu.Lock()
	for _, existing := range s.dbs {
		if existing.Path() == db.Path() {
			s.mu.Unlock()
			return nil
		}
	}
	err := checkMetaPathCollision(db, s.dbs)
	s.mu.Unlock()
	if err != nil {
		return err
	}

	// Apply store-wide settings before opening the database.
	db.SetLogger(s.Logger.With(LogKeyDB, filepath.Base(db.Path())))
	db.L0Retention = s.L0Retention
	db.ShutdownSyncTimeout = s.ShutdownSyncTimeout
	db.ShutdownSyncInterval = s.ShutdownSyncInterval
	db.VerifyCompaction = s.VerifyCompaction
	db.RetentionEnabled = s.RetentionEnabled
	db.Done = s.done

	// Open the database without holding the lock to avoid blocking other operations.
	// The double-check pattern below handles the race condition.
	if err := db.Open(); err != nil {
		return fmt.Errorf("open db: %w", err)
	}

	// Second check: verify database wasn't added by another goroutine while we were opening.
	// If it was, close our instance and return without error.
	s.mu.Lock()

	for _, existing := range s.dbs {
		if existing.Path() == db.Path() {
			// Another goroutine added this database while we were opening.
			// Release lock before closing to avoid potential deadlock.
			s.mu.Unlock()
			if err := db.Close(context.Background()); err != nil {
				db.Logger.Error("close duplicate db", "path", db.Path(), "error", err)
			}
			return nil
		}
	}
	if err := checkMetaPathCollision(db, s.dbs); err != nil {
		s.mu.Unlock()
		if closeErr := db.Close(context.Background()); closeErr != nil {
			db.Logger.Error("close rejected db", "path", db.Path(), "error", closeErr)
		}
		return err
	}

	s.dbs = append(s.dbs, db)
	s.mu.Unlock()

	// Start heartbeat monitor if heartbeat is configured and monitor isn't running.
	s.startHeartbeatMonitorIfNeeded()

	return nil
}

// checkMetaPathCollision returns an error if a database in others keeps its local
// state in the same directory as db. Sharing it corrupts both backups.
func checkMetaPathCollision(db *DB, others []*DB) error {
	for _, other := range others {
		if other.Path() != db.Path() && filepath.Clean(other.MetaPath()) == filepath.Clean(db.MetaPath()) {
			return fmt.Errorf("meta-path collision: databases %s and %s would share meta-path %s, causing replication state corruption", other.Path(), db.Path(), db.MetaPath())
		}
	}
	return nil
}

// UnregisterDB stops monitoring the database at the provided path and closes it.
func (s *Store) UnregisterDB(ctx context.Context, path string) error {
	if path == "" {
		return fmt.Errorf("db path required")
	}

	s.mu.Lock()

	idx := -1
	var db *DB
	for i, existing := range s.dbs {
		if existing.Path() == path {
			idx = i
			db = existing
			break
		}
	}

	if db == nil {
		s.mu.Unlock()
		return nil
	}

	s.dbs = slices.Delete(s.dbs, idx, idx+1)
	s.mu.Unlock()

	if err := db.Close(ctx); err != nil {
		return fmt.Errorf("close db: %w", err)
	}

	return nil
}

// EnableDB starts replication for a registered database.
// The context is checked for cancellation before opening.
// Note: db.Open() itself does not support cancellation.
func (s *Store) EnableDB(ctx context.Context, path string) error {
	db := s.FindDB(path)
	if db == nil {
		return fmt.Errorf("database not found: %s", path)
	}

	if db.IsOpen() {
		return fmt.Errorf("database already enabled: %s", path)
	}

	// Check for cancellation before starting open
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("enable database: %w", err)
	}

	if err := db.Open(); err != nil {
		return fmt.Errorf("open database: %w", err)
	}

	return nil
}

// DisableDB stops replication for a database.
func (s *Store) DisableDB(ctx context.Context, path string) error {
	db := s.FindDB(path)
	if db == nil {
		return fmt.Errorf("database not found: %s", path)
	}

	if !db.IsOpen() {
		return fmt.Errorf("database already disabled: %s", path)
	}

	if err := db.Close(ctx); err != nil {
		return fmt.Errorf("close database: %w", err)
	}

	return nil
}

// SyncDBResult holds the result of a sync operation.
type SyncDBResult struct {
	TXID           uint64
	ReplicatedTXID uint64
	Changed        bool
}

// SyncDB forces an immediate sync for a database. If wait is true, blocks
// until both WAL-to-LTX and LTX-to-remote sync complete. If wait is false,
// only performs the WAL-to-LTX sync and lets the replica monitor handle upload.
// The returned TXID is captured before uploading; later WAL captures do not
// advance this call's target while the upload is in progress.
// Lock waits are context-aware: the timeout is honored while waiting for
// the database sync executor and the replica sync lock.
func (s *Store) SyncDB(ctx context.Context, path string, wait bool) (SyncDBResult, error) {
	db := s.FindDB(path)
	if db == nil {
		return SyncDBResult{}, fmt.Errorf("%w: %s", ErrDatabaseNotFound, path)
	}

	if !db.IsOpen() {
		return SyncDBResult{}, fmt.Errorf("%w: %s", ErrDatabaseNotOpen, path)
	}

	_, beforeTXID, err := db.MaxLTX()
	if err != nil {
		return SyncDBResult{}, fmt.Errorf("read position before sync: %w", err)
	}

	if wait && db.Replica == nil {
		return SyncDBResult{}, fmt.Errorf("sync database: no replica configured")
	}
	if err := db.Sync(ctx); err != nil {
		return SyncDBResult{}, fmt.Errorf("sync database: %w", err)
	}

	// Pin the local capture before uploading. WAL monitoring may capture newer
	// transactions during the upload; those are not part of this sync's target.
	// Reading MaxLTX after Replica.Sync can otherwise report an unsynced TXID
	// even though the requested replication completed successfully.
	_, afterTXID, err := db.MaxLTX()
	if err != nil {
		return SyncDBResult{}, fmt.Errorf("read position after sync: %w", err)
	}
	if wait {
		if err := db.Replica.Sync(ctx); err != nil {
			return SyncDBResult{}, fmt.Errorf("sync database: replica sync: %w", err)
		}
	}

	var replicatedTXID uint64
	if db.Replica != nil {
		replicatedTXID = uint64(db.Replica.Pos().TXID)
	}

	return SyncDBResult{
		TXID:           uint64(afterTXID),
		ReplicatedTXID: replicatedTXID,
		Changed:        afterTXID > beforeTXID,
	}, nil
}

// FindDB returns the database with the given path.
func (s *Store) FindDB(path string) *DB {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, db := range s.dbs {
		if db.Path() == path {
			return db
		}
	}
	return nil
}

// SetL0Retention updates the retention window for L0 files and propagates it to
// all managed databases.
func (s *Store) SetL0Retention(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.L0Retention = d
	for _, db := range s.dbs {
		db.L0Retention = d
	}
}

// SetDone sets the done channel used for interrupt handling during shutdown
// and propagates it to all managed databases.
func (s *Store) SetDone(done <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.done = done
	for _, db := range s.dbs {
		db.Done = done
	}
}

// SetShutdownSyncTimeout updates the shutdown sync timeout and propagates it to
// all managed databases.
func (s *Store) SetShutdownSyncTimeout(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ShutdownSyncTimeout = d
	for _, db := range s.dbs {
		db.ShutdownSyncTimeout = d
	}
}

// SetShutdownSyncInterval updates the shutdown sync interval and propagates it to
// all managed databases.
func (s *Store) SetShutdownSyncInterval(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ShutdownSyncInterval = d
	for _, db := range s.dbs {
		db.ShutdownSyncInterval = d
	}
}

// SetVerifyCompaction updates the verify compaction flag and propagates it to
// all managed databases.
func (s *Store) SetVerifyCompaction(v bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.VerifyCompaction = v
	for _, db := range s.dbs {
		db.VerifyCompaction = v
		db.compactor.VerifyCompaction = v
	}
}

func (s *Store) SetRetentionEnabled(v bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.RetentionEnabled = v
	for _, db := range s.dbs {
		db.RetentionEnabled = v
		db.compactor.RetentionEnabled = v
	}
}

// SnapshotLevel returns a pseudo compaction level based on snapshot settings.
func (s *Store) SnapshotLevel() *CompactionLevel {
	return &CompactionLevel{
		Level:    SnapshotLevel,
		Interval: s.SnapshotInterval,
	}
}

func (s *Store) monitorCompactionLevel(ctx context.Context, lvl *CompactionLevel) {
	s.Logger.Info("starting compaction monitor", "ltx_level", lvl.Level, "interval", lvl.Interval)

	retryDeadline := time.Time{}
	timer := time.NewTimer(time.Nanosecond)
	defer timer.Stop()

	// Databases to revisit before the next regular pass: those refused with
	// ErrMaintenanceBusy and those not yet ready. While any exist the monitor
	// wakes early and only revisits them, leaving snapshot retention and the
	// other databases to the regular schedule anchored at nextRegular.
	var nextRegular time.Time
	pending := make(map[*DB]struct{})
	known := make(map[*DB]struct{}) // databases seen on the last regular pass
	busyStreak := 0                 // consecutive passes that saw a busy database

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			// proceed
		}

		now := time.Now()
		earlyPass := len(pending) > 0 && now.Before(nextRegular)
		if !earlyPass {
			nextRegular = lvl.NextCompactionAt(now)
			known = make(map[*DB]struct{}) // rebuilt from this regular pass
		}

		var notReadyDBs []string
		busySet := make(map[*DB]struct{})
		notReadySet := make(map[*DB]struct{})

		for _, db := range s.DBs() {
			if !db.IsOpen() {
				continue // skip disabled DBs
			}
			if earlyPass {
				// Early pass: only revisit busy or not-ready databases, plus
				// any registered since the last regular pass so a new database
				// still gets its initialization retries.
				_, revisit := pending[db]
				_, seen := known[db]
				if !revisit && seen {
					continue
				}
			}
			known[db] = struct{}{}
			_, err := s.CompactDB(ctx, db, lvl)
			switch {
			case errors.Is(err, ErrNoCompaction), errors.Is(err, ErrCompactionTooEarly):
				db.Logger.Debug("no compaction", "ltx_level", lvl.Level, "path", db.Path())
			case errors.Is(err, ErrMaintenanceBusy):
				db.Logger.Debug("maintenance busy, will retry", "ltx_level", lvl.Level, "path", db.Path(), "retry", s.MaintenanceBusyRetryInterval)
				busySet[db] = struct{}{}
			case errors.Is(err, ErrDBNotReady):
				db.Logger.Debug("db not ready, skipping", "ltx_level", lvl.Level, "path", db.Path(), "error", err)
				notReadyDBs = append(notReadyDBs, db.Path())
				notReadySet[db] = struct{}{}
			case err != nil && !isShutdownError(ctx, err):
				db.Logger.Error("compaction failed", "ltx_level", lvl.Level, "error", err)
			}

			if lvl.Level == SnapshotLevel && !earlyPass {
				if err := s.EnforceSnapshotRetention(ctx, db); err != nil && !isShutdownError(ctx, err) {
					db.Logger.Error("retention enforcement failed", "error", err)
				}
			}
		}

		// Computed after the work so a long pass cannot push the regular
		// schedule out by its own runtime.
		nextDelay := time.Until(nextRegular)

		timedOut := !retryDeadline.IsZero() && now.After(retryDeadline)
		if len(notReadyDBs) > 0 && !timedOut {
			if retryDeadline.IsZero() {
				retryDeadline = now.Add(DefaultDBInitTimeout)
			}
			nextDelay = time.Second
			s.Logger.Debug("scheduling retry for unready dbs", "ltx_level", lvl.Level)
		} else {
			if timedOut {
				s.Logger.Warn("timeout waiting for db initialization",
					"ltx_level", lvl.Level,
					"dbs", notReadyDBs,
					"timeout", DefaultDBInitTimeout,
					"hint", "database may have corrupted local state or blocked transactions; try removing -litestream directory and restarting")
			}
			retryDeadline = time.Time{}
			notReadySet = nil // give up early retries; regular passes still cover them
		}

		pending = make(map[*DB]struct{}, len(busySet)+len(notReadySet))
		maps.Copy(pending, busySet)
		maps.Copy(pending, notReadySet)

		if len(busySet) > 0 {
			busyStreak++
		} else {
			busyStreak = 0
		}
		if busyStreak > 0 && s.MaintenanceBusyRetryInterval > 0 {
			retry := min(maintenanceBusyRetryBase, s.MaintenanceBusyRetryInterval)
			for i := 1; i < busyStreak && retry < s.MaintenanceBusyRetryInterval; i++ {
				if retry > s.MaintenanceBusyRetryInterval/2 {
					retry = s.MaintenanceBusyRetryInterval
				} else {
					retry *= 2
				}
			}
			nextDelay = min(nextDelay, retry)
		}
		timer.Reset(max(nextDelay, 0))
	}
}

func (s *Store) monitorL0Retention(ctx context.Context) {
	s.Logger.Info("starting L0 retention monitor", "interval", s.L0RetentionCheckInterval, "retention", s.L0Retention)

	ticker := time.NewTicker(s.L0RetentionCheckInterval)
	defer ticker.Stop()

LOOP:
	for {
		select {
		case <-ctx.Done():
			break LOOP
		case <-ticker.C:
		}

		for _, db := range s.DBs() {
			if !db.IsOpen() {
				continue // skip disabled DBs
			}
			if err := db.enforceL0Retention(ctx, false); err != nil {
				if isShutdownError(ctx, err) {
					continue
				}
				db.Logger.Error("l0 retention enforcement failed", "path", db.Path(), "error", err)
			}
		}
	}
}

// startHeartbeatMonitorIfNeeded starts the heartbeat monitor goroutine if:
// - HeartbeatCheckInterval is configured
// - Heartbeat is configured on the Store
// - The monitor is not already running
func (s *Store) startHeartbeatMonitorIfNeeded() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.heartbeatMonitorRunning {
		return
	}
	if s.HeartbeatCheckInterval <= 0 {
		return
	}
	if !s.hasHeartbeatConfigLocked() {
		return
	}

	s.heartbeatMonitorRunning = true
	s.wg.Go(func() {
		s.monitorHeartbeats(s.ctx)
	})
}

// hasHeartbeatConfigLocked returns true if heartbeat is configured on the Store.
// Must be called with s.mu held.
func (s *Store) hasHeartbeatConfigLocked() bool {
	return s.Heartbeat != nil && s.Heartbeat.URL != ""
}

// monitorHeartbeats periodically checks if heartbeat pings should be sent.
// Heartbeat pings are only sent when ALL databases have synced successfully
// within the heartbeat interval.
func (s *Store) monitorHeartbeats(ctx context.Context) {
	s.Logger.Info("starting heartbeat monitor", "interval", s.HeartbeatCheckInterval)

	ticker := time.NewTicker(s.HeartbeatCheckInterval)
	defer ticker.Stop()

LOOP:
	for {
		select {
		case <-ctx.Done():
			break LOOP
		case <-ticker.C:
		}

		s.sendHeartbeatIfNeeded(ctx)
	}
}

// sendHeartbeatIfNeeded sends a heartbeat ping if:
// - Heartbeat is configured on the Store
// - Enough time has passed since the last ping attempt
// - ALL databases have synced successfully within the heartbeat interval
func (s *Store) sendHeartbeatIfNeeded(ctx context.Context) {
	hb := s.Heartbeat
	if hb == nil || hb.URL == "" {
		return
	}

	if !hb.ShouldPing() {
		return
	}

	// Check if all databases are healthy (synced within the heartbeat interval).
	// A database is healthy if it synced within the heartbeat interval.
	healthySince := time.Now().Add(-hb.Interval)
	if !s.allDatabasesHealthy(healthySince) {
		return
	}

	// Record ping attempt time before making the request to ensure we respect
	// the configured interval even if the ping fails. This prevents rapid
	// retries that could overwhelm the endpoint.
	hb.RecordPing()

	if err := hb.Ping(ctx); err != nil {
		s.Logger.Error("heartbeat ping failed", "url", hb.URL, "error", err)
		return
	}

	s.Logger.Debug("heartbeat ping sent", "url", hb.URL)
}

// allDatabasesHealthy returns true if all databases have synced successfully
// since the given time. Returns false if there are no databases or no enabled databases.
func (s *Store) allDatabasesHealthy(since time.Time) bool {
	dbs := s.DBs()
	if len(dbs) == 0 {
		return false
	}

	enabledCount := 0
	for _, db := range dbs {
		if !db.IsOpen() {
			continue // skip disabled DBs
		}
		enabledCount++
		lastSync := db.LastSuccessfulSyncAt()
		if lastSync.IsZero() || lastSync.Before(since) {
			return false
		}
	}
	return enabledCount > 0
}

// CompactDB performs a compaction or snapshot for a given database on a single destination level.
// This function will only proceed if a compaction has not occurred before the last compaction time.
func (s *Store) CompactDB(ctx context.Context, db *DB, lvl *CompactionLevel) (*ltx.FileInfo, error) {
	if err := db.checkStartupReady(); err != nil {
		return nil, err
	}

	// Skip if database is not yet initialized (page size unknown).
	if db.PageSize() == 0 {
		return nil, &DBNotReadyError{Reason: "page size not initialized"}
	}

	// Serialize maintenance per database: a snapshot and a compaction (or two
	// compaction levels) each retain a database-sized page index, so letting
	// them overlap multiplies peak memory with database size (issue #1477).
	// Refuse instead of waiting so one database's long snapshot cannot stall
	// the level monitor for every other database; the caller's next interval
	// retries.
	if !db.maintenanceMu.TryLock() {
		return nil, ErrMaintenanceBusy
	}
	defer db.maintenanceMu.Unlock()

	dstLevel := lvl.Level

	// Ensure we are not re-compacting before the most recent compaction time.
	prevCompactionAt := lvl.PrevCompactionAt(time.Now())
	dstInfo, err := db.MaxLTXFileInfo(ctx, dstLevel)
	if err != nil {
		return nil, fmt.Errorf("fetch dst level info: %w", err)
	} else if dstInfo.CreatedAt.After(prevCompactionAt) {
		return nil, ErrCompactionTooEarly
	}

	// Shortcut if this is a snapshot since we are not pulling from a previous level.
	if dstLevel == SnapshotLevel {
		pos, err := db.Pos()
		if err != nil {
			return nil, fmt.Errorf("fetch db position: %w", err)
		}
		if pos.TXID == 0 {
			return nil, &DBNotReadyError{Reason: "no transaction synced yet"}
		}
		if pos.TXID == 1 {
			return nil, ErrNoCompaction
		}
		if dstInfo.MaxTXID != 0 && dstInfo.MaxTXID >= pos.TXID {
			return nil, ErrNoCompaction
		}

		info, err := db.Snapshot(ctx)
		if err != nil {
			return info, err
		}
		db.Logger.InfoContext(ctx, "snapshot complete", "txid", info.MaxTXID.String(), "size", info.Size)
		return info, nil
	}

	// Fetch latest LTX files for both the source & destination so we can see if we need to make progress.
	srcLevel := s.levels.PrevLevel(dstLevel)
	srcInfo, err := db.MaxLTXFileInfo(ctx, srcLevel)
	if err != nil {
		return nil, fmt.Errorf("fetch src level info: %w", err)
	}

	// Skip if there are no new files to compact.
	if srcInfo.MaxTXID <= dstInfo.MaxTXID {
		return nil, ErrNoCompaction
	}

	info, err := db.Compact(ctx, dstLevel)
	if err != nil {
		return info, err
	}

	db.Logger.InfoContext(ctx, "compaction complete",
		"ltx_level", dstLevel,
		slog.Group("txid",
			"min", info.MinTXID.String(),
			"max", info.MaxTXID.String(),
		),
		"size", info.Size,
	)

	return info, nil
}

// EnforceSnapshotRetention removes old snapshots by timestamp and then
// cleans up all lower levels based on minimum snapshot TXID.
func (s *Store) EnforceSnapshotRetention(ctx context.Context, db *DB) error {
	// Enforce retention for the snapshot level.
	minSnapshotTXID, err := db.EnforceSnapshotRetention(ctx, time.Now().Add(-s.SnapshotRetention))
	if err != nil {
		return fmt.Errorf("enforce snapshot retention: %w", err)
	}

	// We should also enforce retention for L0 on the same schedule as L1.
	for _, lvl := range s.levels {
		// Skip L0 since it is enforced on a more frequent basis.
		if lvl.Level == 0 {
			continue
		}

		minTXID := minSnapshotTXID
		if nextLevel := s.levels.NextLevel(lvl.Level); nextLevel != SnapshotLevel {
			info, err := db.MaxLTXFileInfo(ctx, nextLevel)
			if err != nil {
				return fmt.Errorf("fetch L%d compaction progress: %w", nextLevel, err)
			}
			if info.MaxTXID < minTXID {
				if clamped := info.MaxTXID + 1; clamped < minTXID {
					minTXID = clamped
					db.Logger.DebugContext(ctx, "intermediate retention cutoff clamped",
						"ltx_level", lvl.Level,
						"next_level", nextLevel,
						"min_snapshot_txid", minSnapshotTXID,
						"next_level_max_txid", info.MaxTXID,
						"min_txid", minTXID,
					)
				}
			}
		}

		if err := db.EnforceRetentionByTXID(ctx, lvl.Level, minTXID); err != nil {
			return fmt.Errorf("enforce L%d retention: %w", lvl.Level, err)
		}
	}

	return nil
}

// ValidationResult holds the result of validating a replica's LTX files.
type ValidationResult struct {
	Valid  bool              // true if no errors found
	Errors []ValidationError // all errors found
}

// Validate checks LTX file consistency across all databases and levels.
// SnapshotLevel (9) is excluded since snapshots are not contiguous.
func (s *Store) Validate(ctx context.Context) (*ValidationResult, error) {
	result := &ValidationResult{Valid: true}

	s.mu.Lock()
	dbs := s.dbs
	levels := s.levels
	s.mu.Unlock()

	for _, db := range dbs {
		if db.Replica == nil {
			continue
		}

		for _, lvl := range levels {
			level := strconv.Itoa(lvl.Level)
			lastSuccess := lastValidationSuccessTimestampGaugeVec.WithLabelValues(db.Path(), level)
			success := lastValidationSuccessGaugeVec.WithLabelValues(db.Path(), level)
			errs, err := db.Replica.ValidateLevel(ctx, lvl.Level)
			if err != nil {
				validationChecksCounterVec.WithLabelValues(db.Path(), level, "error").Inc()
				success.Set(0)
				return nil, fmt.Errorf("validate level %d for %s: %w", lvl.Level, db.Path(), err)
			}
			if len(errs) > 0 {
				validationChecksCounterVec.WithLabelValues(db.Path(), level, "invalid").Inc()
				success.Set(0)
				result.Valid = false
				result.Errors = append(result.Errors, errs...)
			} else {
				validationChecksCounterVec.WithLabelValues(db.Path(), level, "success").Inc()
				success.Set(1)
				lastSuccess.SetToCurrentTime()
			}
		}
	}

	return result, nil
}

// monitorValidation periodically runs validation checks on all databases.
func (s *Store) monitorValidation(ctx context.Context) {
	s.Logger.Info("starting validation monitor", "interval", s.ValidationInterval)

	ticker := time.NewTicker(s.ValidationInterval)
	defer ticker.Stop()

LOOP:
	for {
		select {
		case <-ctx.Done():
			break LOOP
		case <-ticker.C:
		}

		result, err := s.Validate(ctx)
		if err != nil {
			if isShutdownError(ctx, err) {
				continue
			}
			s.Logger.Error("validation check failed", "error", err)
			continue
		}

		if !result.Valid {
			for _, verr := range result.Errors {
				s.Logger.Warn("validation error detected",
					"ltx_level", verr.Level,
					"type", verr.Type,
					"message", verr.Message,
				)
			}
		}
	}
}
