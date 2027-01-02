package litestream

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/superfly/ltx"
	"golang.org/x/sync/semaphore"

	"github.com/benbjohnson/litestream/internal"
)

// Default replica settings.
const (
	DefaultSyncInterval    = 1 * time.Second
	DefaultMaxSyncLTXFiles = 256
)

var errReplicaWaitForData = errors.New("no position, waiting for data")

// Replica connects a database to a replication destination via a ReplicaClient.
// The replica manages periodic synchronization and maintaining the current
// replica position.
type Replica struct {
	db                  *DB
	snapshotTransitions snapshotTransitionLog

	mu               sync.RWMutex
	pos              ltx.Pos // current replicated position
	conflictTXID     ltx.TXID
	conflictErr      error
	verifiedHeadTXID ltx.TXID // last remote head TXID verified equal to local L0

	syncSem       *semaphore.Weighted
	syncWaiters   atomic.Int64   // diagnostic instrumentation: goroutines queued on syncSem
	remoteL0Files []ltx.FileInfo // guarded by syncSem; remote L0 files above a detected gap
	posInvalid    atomic.Bool    // position must be recalculated on next sync

	muf sync.Mutex
	f   *os.File // long-running file descriptor to avoid non-OFD lock issues

	wg     sync.WaitGroup
	cancel func()

	// Client used to connect to the remote replica.
	Client ReplicaClient

	// Time between syncs with the shadow WAL.
	SyncInterval time.Duration

	// Maximum L0 files to upload in a single monitor sync batch.
	// Set to zero to process all pending L0 files in one batch.
	MaxSyncLTXFiles int

	// If true, replica monitors database for changes automatically.
	// Set to false if replica is being used synchronously (such as in tests).
	MonitorEnabled bool

	// If true, automatically reset local state when LTX errors are detected.
	// This allows recovery from corrupted/missing LTX files by resetting
	// the position file and removing local LTX files, forcing a fresh sync.
	// Disabled by default to prevent silent data loss scenarios.
	AutoRecoverEnabled bool

	// AfterSync is called after LTX files are uploaded to the replica during sync
	// (including gap-repair snapshots). Routine compactions and scheduled snapshots
	// do not invoke AfterSync. May be nil.
	AfterSync func(pos ltx.Pos)
}

func NewReplica(db *DB) *Replica {
	r := &Replica{
		db:      db,
		syncSem: semaphore.NewWeighted(1),
		cancel:  func() {},

		SyncInterval:    DefaultSyncInterval,
		MaxSyncLTXFiles: DefaultMaxSyncLTXFiles,
		MonitorEnabled:  true,
	}

	return r
}

func NewReplicaWithClient(db *DB, client ReplicaClient) *Replica {
	r := NewReplica(db)
	r.Client = client
	return r
}

// Logger returns the DB sub-logger for this replica.
func (r *Replica) Logger() *slog.Logger {
	logger := slog.Default()
	if r.db != nil {
		logger = r.db.Logger
	}
	return logger.With("replica", r.Client.Type())
}

// DB returns a reference to the database the replica is attached to, if any.
func (r *Replica) DB() *DB { return r.db }

// Starts replicating in a background goroutine.
func (r *Replica) Start(ctx context.Context) error {
	// Ignore if replica is being used sychronously.
	if !r.MonitorEnabled {
		return nil
	}

	// Stop previous replication.
	r.Stop(false)

	// Wrap context with cancelation.
	ctx, r.cancel = context.WithCancel(ctx)

	// Start goroutine to replicate data.
	r.wg.Go(func() { r.monitor(ctx) })

	return nil
}

// Stop cancels any outstanding replication and blocks until finished.
//
// Performing a hard stop will close the DB file descriptor which could release
// locks on per-process locks. Hard stops should only be performed when
// stopping the entire process.
func (r *Replica) Stop(hard bool) (err error) {
	r.cancel()
	r.wg.Wait()

	r.muf.Lock()
	defer r.muf.Unlock()
	if hard && r.f != nil {
		if e := r.f.Close(); e != nil && err == nil {
			err = e
		}
	}
	return err
}

// Sync copies new WAL frames from the shadow WAL to the replica client.
// Only one Sync can run at a time to prevent concurrent uploads of the same file.
func (r *Replica) Sync(ctx context.Context) (err error) {
	return r.sync(ctx, 0)
}

func (r *Replica) sync(ctx context.Context, maxSyncLTXFiles int) error {
	for {
		result, err := r.syncOnce(ctx, maxSyncLTXFiles)
		if err != nil {
			return err
		} else if !result.limited {
			return nil
		}
	}
}

type replicaSyncResult struct {
	synced  bool
	limited bool
}

func (r *Replica) syncOnce(ctx context.Context, maxSyncLTXFiles int) (result replicaSyncResult, err error) {
	if !r.holdsShutdownLocks(ctx) {
		if err := r.lockSync(ctx); err != nil {
			return result, err
		}
		defer r.syncSem.Release(1)
	}

	// Clear last position if if an error occurs during sync.
	defer func() {
		if err != nil {
			r.mu.Lock()
			r.pos = ltx.Pos{}
			r.mu.Unlock()
			r.remoteL0Files = nil
		}
	}()

	if err := ctx.Err(); err != nil {
		return result, context.Cause(ctx)
	}

	// Do not read or publish local state while a ResetLocalState() is still
	// waiting for the next DB sync to re-stage the replica head.
	if r.db != nil && r.db.isLocalStateReset() {
		return result, errReplicaWaitForData
	}

	if err := r.checkConflict(ctx); err != nil {
		return result, err
	}

	// Calculate current replica position if unknown or externally invalidated
	// (e.g., when compaction detects a TXID gap in remote L0 files).
	resume := r.posInvalid.Swap(false) || r.Pos().IsZero()
	if resume {
		pos, remoteL0Files, err := r.calcPos(ctx)
		if err != nil {
			return result, fmt.Errorf("calc pos: %w", err)
		}
		if err := r.verifyRemoteHead(ctx, pos.TXID); err != nil {
			return result, err
		}
		r.SetPos(pos)
		r.remoteL0Files = remoteL0Files
	}

	// Find current position of database.
	dpos, err := r.db.Pos()
	if err != nil {
		return result, fmt.Errorf("cannot determine current position: %w", err)
	} else if dpos.IsZero() {
		return result, errReplicaWaitForData
	}

	if resume && r == r.db.Replica {
		if err := r.db.reconcileLocalSnapshots(min(dpos.TXID, r.Pos().TXID)); err != nil {
			return result, fmt.Errorf("reconcile local snapshots: %w", err)
		}
	}

	r.Logger().Debug("replica sync",
		slog.Group("txid",
			slog.String("replica", r.Pos().TXID.String()),
			slog.String("db", dpos.TXID.String()),
		))

	// Replicate all L0 LTX files since last replica position.
	for txID, syncedFileN := r.Pos().TXID+1, 0; txID <= dpos.TXID; txID = r.Pos().TXID + 1 {
		if err := ctx.Err(); err != nil {
			return result, context.Cause(ctx)
		}
		if _, found := slices.BinarySearchFunc(r.remoteL0Files, txID, func(info ltx.FileInfo, target ltx.TXID) int {
			if info.MaxTXID < target {
				return -1
			}
			if info.MinTXID > target {
				return 1
			}
			return 0
		}); found {
			r.SetPos(ltx.Pos{TXID: txID})
			continue
		}
		if maxSyncLTXFiles > 0 && syncedFileN >= maxSyncLTXFiles {
			result.limited = true
			// Uploads succeeded, so record sync health; otherwise a
			// sustained backlog reads as unhealthy while progressing.
			r.db.RecordSuccessfulSync()
			r.Logger().Debug("replica sync limited",
				"synced_files", syncedFileN,
				"db_txid", dpos.TXID.String(),
				"replica_txid", r.Pos().TXID.String())
			return result, nil
		}
		prevTXID := r.Pos().TXID
		minTXID, maxTXID, remoteLevel, err := r.db.uploadTarget(txID)
		if err == nil {
			if remoteLevel == SnapshotLevel && !r.db.holdsShutdownLocks(ctx) {
				// Serialize staged L9 publication with DB.Snapshot under
				// syncSem -> snapshotGate while keeping ordinary L0 uploads
				// outside snapshotGate.
				if err = r.db.lockSnapshotGate(ctx); err == nil {
					err = r.uploadLTXFile(ctx, 0, remoteLevel, minTXID, maxTXID)
					r.db.snapshotGate.Release(1)
				}
			} else {
				err = r.uploadLTXFile(ctx, 0, remoteLevel, minTXID, maxTXID)
			}
		}
		if err != nil {
			ltxErr, ok := errors.AsType[*LTXError](err)
			if !ok || ltxErr.Op != "open" ||
				ltxErr.Path != r.db.LTXPath(0, txID, txID) || !errors.Is(ltxErr.Err, fs.ErrNotExist) {
				return result, err
			}
			next, _ := slices.BinarySearchFunc(r.remoteL0Files, txID+1, func(info ltx.FileInfo, target ltx.TXID) int {
				return cmp.Compare(info.MinTXID, target)
			})
			if next == len(r.remoteL0Files) {
				return result, err
			}

			gapMaxTXID := r.remoteL0Files[next].MinTXID - 1
			r.Logger().Warn("local L0 file missing during gap heal, forcing snapshot",
				"gap_min_txid", txID.String(),
				"gap_max_txid", gapMaxTXID.String())
			// syncOnce already holds syncSem; Snapshot takes snapshotGate
			// (unless already held by Close) then execSem, preserving
			// syncSem -> snapshotGate -> execSem.
			info, err := r.db.Snapshot(ctx)
			if err != nil {
				return result, fmt.Errorf("snapshot for missing local L0 gap %s-%s: %w", txID, gapMaxTXID, err)
			}
			r.SetPos(ltx.Pos{TXID: info.MaxTXID})
			result.synced = true
			if r.AfterSync != nil {
				r.AfterSync(r.Pos())
			}
			break
		}
		r.SetPos(ltx.Pos{TXID: maxTXID})
		if remoteLevel == 0 {
			r.setVerifiedHeadTXID(maxTXID)
		}
		result.synced = true
		syncedFileN++

		if r == r.db.Replica {
			r.db.deleteSupersededLocalSnapshot(prevTXID, minTXID, maxTXID)
		}

		// Notify listeners of actual replication
		if r.AfterSync != nil {
			r.AfterSync(r.Pos())
		}
	}
	r.remoteL0Files = nil

	// Record successful sync for heartbeat monitoring.
	r.db.RecordSuccessfulSync()

	return result, nil
}

func (r *Replica) lockSync(ctx context.Context) error {
	if r.syncSem.TryAcquire(1) {
		return nil
	}
	r.syncWaiters.Add(1)
	defer r.syncWaiters.Add(-1)
	if err := r.syncSem.Acquire(ctx, 1); err != nil {
		return fmt.Errorf("wait for replica sync: %w", context.Cause(ctx))
	}
	return nil
}

func (r *Replica) uploadLTXFile(ctx context.Context, localLevel, remoteLevel int, minTXID, maxTXID ltx.TXID) (err error) {
	filename := r.db.LTXPath(localLevel, minTXID, maxTXID)
	f, err := os.Open(filename)
	if err != nil {
		return NewLTXError("open", filename, localLevel, uint64(minTXID), uint64(maxTXID), err)
	}
	defer func() { _ = f.Close() }()

	info, err := r.Client.WriteLTXFile(ctx, remoteLevel, minTXID, maxTXID, f)
	if err != nil {
		if IsLTXExistsError(err) {
			return r.resolveExistingLTXFile(ctx, remoteLevel, minTXID, maxTXID, filename)
		}
		return fmt.Errorf("write ltx file: %w", err)
	}
	r.Logger().Debug("ltx file uploaded",
		"ltx_level", info.Level,
		"minTXID", info.MinTXID,
		"maxTXID", info.MaxTXID,
		"size", info.Size)

	// Snapshot uploads (the base and legacy boundary snapshots, routed to L9) must
	// refresh the DB's cached snapshot-level max, consistent with db.Snapshot.
	if remoteLevel == SnapshotLevel {
		r.db.recordMaxLTXFile(SnapshotLevel, info)
	}

	// Track current position
	//replicaWALIndexGaugeVec.WithLabelValues(r.db.Path(), r.Name()).Set(float64(rd.Pos().Index))
	//replicaWALOffsetGaugeVec.WithLabelValues(r.db.Path(), r.Name()).Set(float64(rd.Pos().Offset))

	return nil
}

const ltxCompareChunkSize = 32 * 1024

func (r *Replica) recordConflict(level int, minTXID, maxTXID ltx.TXID, filename, reason string) error {
	conflictErr := NewLTXError(
		"upload",
		filename,
		level,
		uint64(minTXID),
		uint64(maxTXID),
		fmt.Errorf("%w: level=%d minTXID=%s maxTXID=%s: %s", ErrLTXConflict, level, minTXID, maxTXID, reason),
	)
	if level == 0 {
		r.mu.Lock()
		r.conflictTXID = maxTXID
		r.conflictErr = conflictErr
		r.verifiedHeadTXID = 0
		r.mu.Unlock()
	}
	return conflictErr
}

func (r *Replica) resolveExistingLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, filename string) error {
	remoteRC, err := r.Client.OpenLTXFile(ctx, level, minTXID, maxTXID, 0, 0)
	if err != nil {
		return fmt.Errorf("open remote ltx file for conflict check: %w", err)
	}
	defer func() { _ = remoteRC.Close() }()

	localF, err := os.Open(filename)
	if err != nil {
		return NewLTXError("open", filename, level, uint64(minTXID), uint64(maxTXID), err)
	}
	defer func() { _ = localF.Close() }()

	equal, reason, err := compareLTXStreams(localF, remoteRC)
	if err != nil {
		return err
	}
	if !equal {
		return r.recordConflict(level, minTXID, maxTXID, filename, reason)
	}

	r.Logger().Debug("remote ltx file matches local file, treating as idempotent retry",
		"ltx_level", level,
		"minTXID", minTXID,
		"maxTXID", maxTXID)
	return nil
}

// verifyRemoteHead checks that if a local L0 file exists at remoteTXID, it
// matches the remote L0 file at remoteTXID. This derives Ordering B conflicts
// from durable local and remote L0 state across restarts or when a late upload
// lands before calcPos runs. Once a given remoteTXID has been verified (or
// uploaded by this Replica), subsequent calls for the same TXID are a no-op
// until reset or conflict.
func (r *Replica) verifyRemoteHead(ctx context.Context, remoteTXID ltx.TXID) error {
	if r.db == nil || remoteTXID == 0 {
		return nil
	}

	r.mu.RLock()
	alreadyVerified := r.verifiedHeadTXID == remoteTXID
	r.mu.RUnlock()
	if alreadyVerified {
		return nil
	}

	localPath := r.db.LTXPath(0, remoteTXID, remoteTXID)
	localF, err := os.Open(localPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return NewLTXError("open", localPath, 0, uint64(remoteTXID), uint64(remoteTXID), err)
	}
	defer func() { _ = localF.Close() }()

	remoteRC, err := r.Client.OpenLTXFile(ctx, 0, remoteTXID, remoteTXID, 0, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return fmt.Errorf("open remote ltx file for head verification: %w", err)
	}
	defer func() { _ = remoteRC.Close() }()

	equal, reason, err := compareLTXStreams(localF, remoteRC)
	if err != nil {
		return err
	}
	if !equal {
		return r.recordConflict(0, remoteTXID, remoteTXID, localPath, reason)
	}

	r.setVerifiedHeadTXID(remoteTXID)
	return nil
}

func (r *Replica) setVerifiedHeadTXID(txid ltx.TXID) {
	r.mu.Lock()
	r.verifiedHeadTXID = txid
	r.mu.Unlock()
}

func (r *Replica) checkConflict(ctx context.Context) error {
	r.mu.RLock()
	conflictTXID := r.conflictTXID
	conflictErr := r.conflictErr
	r.mu.RUnlock()
	if conflictErr == nil {
		return nil
	}
	if r.db == nil || conflictTXID == 0 {
		return conflictErr
	}

	localPath := r.db.LTXPath(0, conflictTXID, conflictTXID)
	if _, err := os.Stat(localPath); errors.Is(err, os.ErrNotExist) {
		r.clearConflictIfTXID(conflictTXID)
		return nil
	} else if err != nil {
		return conflictErr
	}

	remoteRC, err := r.Client.OpenLTXFile(ctx, 0, conflictTXID, conflictTXID, 0, 0)
	if err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if errors.Is(err, os.ErrNotExist) {
			r.clearConflictIfTXID(conflictTXID)
			return nil
		}
		return conflictErr
	}
	defer func() { _ = remoteRC.Close() }()

	localF, err := os.Open(localPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			r.clearConflictIfTXID(conflictTXID)
			return nil
		}
		return conflictErr
	}
	defer func() { _ = localF.Close() }()

	equal, _, err := compareLTXStreams(localF, remoteRC)
	if err != nil && ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if err == nil && equal {
		r.clearConflictIfTXID(conflictTXID)
		return nil
	}
	return conflictErr
}

// ConflictErr returns the active LTX content conflict error, if any.
func (r *Replica) ConflictErr() error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.conflictErr
}

func (r *Replica) clearConflict() {
	r.mu.Lock()
	r.conflictTXID = 0
	r.conflictErr = nil
	r.verifiedHeadTXID = 0
	r.mu.Unlock()
}

func (r *Replica) clearConflictIfTXID(txid ltx.TXID) {
	r.mu.Lock()
	if r.conflictTXID == txid {
		r.conflictTXID = 0
		r.conflictErr = nil
	}
	r.mu.Unlock()
}

func compareLTXStreams(local, remote io.Reader) (equal bool, reason string, err error) {
	bufA := make([]byte, ltxCompareChunkSize)
	bufB := make([]byte, ltxCompareChunkSize)
	var offset int64

	for {
		nA, errA := io.ReadFull(local, bufA)
		nB, errB := io.ReadFull(remote, bufB)

		if errA != nil && errA != io.EOF && errA != io.ErrUnexpectedEOF {
			return false, "", fmt.Errorf("read local ltx file: %w", errA)
		}
		if errB != nil && errB != io.EOF && errB != io.ErrUnexpectedEOF {
			return false, "", fmt.Errorf("read remote ltx file: %w", errB)
		}

		common := min(nA, nB)
		if !bytes.Equal(bufA[:common], bufB[:common]) {
			for i := range common {
				if bufA[i] != bufB[i] {
					return false, fmt.Sprintf("byte mismatch at offset %d", offset+int64(i)), nil
				}
			}
		}
		if nA != nB {
			return false, fmt.Sprintf("size mismatch at offset %d (local=%d, remote=%d)", offset, offset+int64(nA), offset+int64(nB)), nil
		}

		offset += int64(nA)
		eofA := errA == io.EOF || errA == io.ErrUnexpectedEOF
		eofB := errB == io.EOF || errB == io.ErrUnexpectedEOF
		if eofA && eofB {
			return true, "", nil
		}
		if eofA != eofB {
			return false, fmt.Sprintf("size mismatch at offset %d", offset), nil
		}
	}
}

// calcPos returns the position replication should resume from for level 0.
// Files already covered by level 1 or a snapshot are ignored. If a TXID gap
// exists in the remaining L0 files, the returned position stops just before
// the gap so the missing files are re-uploaded from disk, and l0Files contains
// the sorted remote L0 files above the gap so sync can skip re-uploading them.
// When no gap exists, l0Files is nil.
func (r *Replica) calcPos(ctx context.Context) (pos ltx.Pos, l0Files []ltx.FileInfo, err error) {
	var l1Info ltx.FileInfo
	if r.db != nil && r.db.Replica == r {
		l1Info, err = r.db.MaxLTXFileInfo(ctx, 1)
	} else {
		l1Info, err = r.MaxLTXFileInfo(ctx, 1)
	}
	if err != nil {
		return pos, nil, fmt.Errorf("max l1 ltx file: %w", err)
	}

	var seekTXID ltx.TXID
	if l1Info.MaxTXID > 0 {
		seekTXID = l1Info.MaxTXID + 1
	}

	itr, err := r.Client.LTXFiles(ctx, 0, seekTXID, false)
	if err != nil {
		return pos, nil, fmt.Errorf("l0 ltx files: %w", err)
	}
	defer func() { _ = itr.Close() }()

	for itr.Next() {
		l0Files = append(l0Files, *itr.Item())
	}
	if err := itr.Close(); err != nil {
		return pos, nil, fmt.Errorf("close l0 iterator: %w", err)
	}
	slices.SortFunc(l0Files, func(a, b ltx.FileInfo) int {
		return cmp.Or(cmp.Compare(a.MinTXID, b.MinTXID), cmp.Compare(a.MaxTXID, b.MaxTXID))
	})

	txID := l1Info.MaxTXID
	var snapshotInfo ltx.FileInfo
	var snapshotLoaded bool
	if txID == 0 && (len(l0Files) == 0 || l0Files[0].MinTXID > 1) {
		snapItr, err := r.Client.LTXFiles(ctx, SnapshotLevel, 0, false)
		if err != nil {
			return pos, nil, fmt.Errorf("max snapshot ltx file: %w", err)
		}
		var hasBaseSnapshot bool
		for snapItr.Next() {
			item := snapItr.Item()
			if item.MinTXID == 1 && item.MaxTXID == 1 {
				hasBaseSnapshot = true
			}
			if item.MaxTXID > snapshotInfo.MaxTXID {
				snapshotInfo = *item
			}
		}
		if err := errors.Join(snapItr.Err(), snapItr.Close()); err != nil {
			return pos, nil, fmt.Errorf("max snapshot ltx file: %w", err)
		}
		snapshotLoaded = true

		if hasBaseSnapshot {
			// The base snapshot [1,1] lives at L9 rather than L0, so its presence
			// establishes TXID 1 as the predecessor without assuming subsequent
			// increments (2..snapshotInfo.MaxTXID) were uploaded.
			txID = 1
		} else if snapshotInfo.MaxTXID >= 1 {
			// A wider snapshot (e.g. periodic [1,k]) exists at L9 without [1,1].
			// If [1,1] is still staged locally, do not skip it -- otherwise pinned
			// restores to TXID 1..k-1 lose their only possible base. If [1,1] is
			// gone locally (e.g. expired history), fall back to TXID 1.
			localBaseExists := false
			if r.db != nil {
				_, err := os.Stat(r.db.LTXPath(0, 1, 1))
				switch {
				case err == nil:
					localBaseExists = true
				case !errors.Is(err, fs.ErrNotExist):
					return pos, nil, fmt.Errorf("stat local base snapshot: %w", err)
				}
			}
			if localBaseExists {
				if len(l0Files) > 0 {
					return ltx.Pos{}, slices.Clone(l0Files), nil
				}
				return ltx.Pos{}, nil, nil
			}
			txID = 1
		}
	}
	for i, info := range l0Files {
		if info.MaxTXID <= txID {
			continue // already covered by L1 or a snapshot
		}
		if txID != 0 && info.MinTXID > txID+1 {
			localUnavailable := true
			if r.db != nil {
				_, err := os.Stat(r.db.LTXPath(0, txID+1, txID+1))
				switch {
				case err == nil:
					localUnavailable = false
				case !errors.Is(err, fs.ErrNotExist):
					return pos, nil, fmt.Errorf("stat local gap file: %w", err)
				}
			}
			if localUnavailable {
				if !snapshotLoaded {
					snapshotInfo, err = r.MaxLTXFileInfo(ctx, SnapshotLevel)
					if err != nil {
						return pos, nil, fmt.Errorf("max snapshot ltx file: %w", err)
					}
					snapshotLoaded = true
				}
				if snapshotInfo.MaxTXID >= info.MinTXID-1 {
					r.snapshotTransitions.warn(ctx, r.Logger(), 0, SnapshotLevel, txID+1, info.MinTXID, snapshotInfo.MaxTXID, txID+1)
					txID = max(snapshotInfo.MaxTXID, info.MaxTXID)
					continue
				}
			}
			r.Logger().Warn("txid gap detected in remote L0 files, resuming replication before gap",
				"ltx_level", 0,
				"expected_min_txid", txID+1,
				"actual_min_txid", info.MinTXID)
			return ltx.Pos{TXID: txID}, slices.Clone(l0Files[i:]), nil
		}
		txID = info.MaxTXID
	}

	if r.db != nil && r.db.Replica == r {
		dpos, err := r.db.Pos()
		if err != nil {
			return pos, nil, fmt.Errorf("db pos: %w", err)
		}
		if dpos.TXID > txID {
			if _, err := os.Stat(r.db.LTXPath(0, txID+1, txID+1)); errors.Is(err, fs.ErrNotExist) {
				if !snapshotLoaded {
					if snapshotInfo, err = r.MaxLTXFileInfo(ctx, SnapshotLevel); err != nil {
						return pos, nil, fmt.Errorf("max snapshot ltx file: %w", err)
					}
				}
				txID = max(txID, snapshotInfo.MaxTXID)
			} else if err != nil {
				return pos, nil, fmt.Errorf("stat local next file: %w", err)
			}
		}
	}
	return ltx.Pos{TXID: txID}, nil, nil
}

// InvalidatePos marks the replica position for recalculation on the next
// sync. Used when a TXID gap is detected in remote L0 files so the next sync
// re-uploads the missing files from disk.
func (r *Replica) InvalidatePos() {
	r.posInvalid.Store(true)
}

// resetSyncStateLocked clears the upload cursor and pending gap listing.
// The zero cursor forces calcPos on the next sync unless checkDatabaseBehindReplica
// seeds a verified remote head first; clearing posInvalid avoids a reset-time
// invalidation overwriting a verified L9 snapshot head back to TXID 1.
// The caller must hold r.syncSem.
func (r *Replica) resetSyncStateLocked() {
	r.SetPos(ltx.Pos{})
	r.remoteL0Files = nil
	r.posInvalid.Store(false)
}

// remoteHeadAndCoverage scans remote L0 and SnapshotLevel (L9), and scans
// L1-L8 when allLevels is set, L0 is empty, or localTXID lags the L0/L9 head.
// Returns the highest-TXID file, its level (ties prefer L0, then L9, then the
// lowest compacted level), and whether a base L9 snapshot plus contiguous
// L0..L8 coverage exists through head.MaxTXID. When L1 is scanned, it populates
// DB's cached L1 max file info so subsequent calcPos/compaction/retention calls
// reuse the listing.
func (r *Replica) remoteHeadAndCoverage(ctx context.Context, localTXID ltx.TXID, allLevels bool) (head ltx.FileInfo, level int, covered bool, err error) {
	var filesByLevel [SnapshotLevel + 1][]ltx.FileInfo

	listLevel := func(lvl int) (ltx.FileInfo, error) {
		itr, err := r.Client.LTXFiles(ctx, lvl, 0, false)
		if err != nil {
			return ltx.FileInfo{}, fmt.Errorf("max l%d ltx file: %w", lvl, err)
		}
		var maxInfo ltx.FileInfo
		for itr.Next() {
			item := *itr.Item()
			filesByLevel[lvl] = append(filesByLevel[lvl], item)
			if item.MaxTXID > maxInfo.MaxTXID {
				maxInfo = item
			}
		}
		if err := errors.Join(itr.Err(), itr.Close()); err != nil {
			return ltx.FileInfo{}, fmt.Errorf("max l%d ltx file: %w", lvl, err)
		}
		return maxInfo, nil
	}

	l0, err := listLevel(0)
	if err != nil {
		return head, 0, false, err
	}
	snap, err := listLevel(SnapshotLevel)
	if err != nil {
		return head, 0, false, err
	}

	head, level = l0, 0
	if snap.MaxTXID > head.MaxTXID {
		head, level = snap, SnapshotLevel
	}

	if !allLevels && l0.MaxTXID > 0 && localTXID >= head.MaxTXID {
		return head, level, true, nil
	}

	for lvl := 1; lvl < SnapshotLevel; lvl++ {
		lvlInfo, err := listLevel(lvl)
		if err != nil {
			return head, 0, false, err
		}
		if lvl == 1 && r.db != nil && r.db.Replica == r {
			r.db.recordMaxLTXFile(1, &lvlInfo)
		}
		if lvlInfo.MaxTXID > head.MaxTXID {
			head, level = lvlInfo, lvl
		}
	}

	if head.MaxTXID == 0 {
		return head, 0, false, nil
	}
	return head, level, hasContiguousCoverage(filesByLevel, head.MaxTXID), nil
}

// hasContiguousCoverage reports whether filesByLevel contains a base L9
// snapshot ([1, S]) and contiguous L0..L8 intervals reaching targetTXID.
func hasContiguousCoverage(filesByLevel [SnapshotLevel + 1][]ltx.FileInfo, targetTXID ltx.TXID) bool {
	var covered ltx.TXID
	for _, info := range filesByLevel[SnapshotLevel] {
		if info.MinTXID == 1 && info.MaxTXID > covered {
			covered = info.MaxTXID
		}
	}
	if covered == 0 {
		return false
	}
	for covered < targetTXID {
		var nextMax ltx.TXID
		for lvl := 0; lvl < SnapshotLevel; lvl++ {
			for _, info := range filesByLevel[lvl] {
				if info.MinTXID <= covered+1 && info.MaxTXID > nextMax {
					nextMax = info.MaxTXID
				}
			}
		}
		if nextMax <= covered {
			return false
		}
		covered = nextMax
	}
	return true
}

// MaxLTXFileInfo returns metadata about the last LTX file for a given level.
// Returns nil if no files exist for the level.
func (r *Replica) MaxLTXFileInfo(ctx context.Context, level int) (info ltx.FileInfo, err error) {
	// Normal operation - use fast timestamps
	itr, err := r.Client.LTXFiles(ctx, level, 0, false)
	if err != nil {
		return info, err
	}

	for itr.Next() {
		item := itr.Item()
		if item.MaxTXID > info.MaxTXID {
			info = *item
		}
	}
	return info, errors.Join(itr.Err(), itr.Close())
}

// Pos returns the current replicated position.
// Returns a zero value if the current position cannot be determined.
func (r *Replica) Pos() ltx.Pos {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.pos
}

// SetPos sets the current replicated position.
func (r *Replica) SetPos(pos ltx.Pos) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pos = pos
}

// EnforceRetention forces a new snapshot once the retention interval has passed.
// Older snapshots and WAL files are then removed.
func (r *Replica) EnforceRetention(ctx context.Context) (err error) {
	panic("TODO(ltx): Re-implement after multi-level compaction")

	/*
		// Obtain list of snapshots that are within the retention period.
		snapshots, err := r.Snapshots(ctx)
		if err != nil {
			return fmt.Errorf("snapshots: %w", err)
		}
		retained := FilterSnapshotsAfter(snapshots, time.Now().Add(-r.Retention))

		// If no retained snapshots exist, create a new snapshot.
		if len(retained) == 0 {
			snapshot, err := r.Snapshot(ctx)
			if err != nil {
				return fmt.Errorf("snapshot: %w", err)
			}
			retained = append(retained, snapshot)
		}

		// Delete unretained snapshots & WAL files.
		snapshot := FindMinSnapshot(retained)

		// Otherwise remove all earlier snapshots & WAL segments.
		if err := r.deleteSnapshotsBeforeIndex(ctx, snapshot.Index); err != nil {
			return fmt.Errorf("delete snapshots before index: %w", err)
		} else if err := r.deleteWALSegmentsBeforeIndex(ctx, snapshot.Index); err != nil {
			return fmt.Errorf("delete wal segments before index: %w", err)
		}

		return nil
	*/
}

/*
func (r *Replica) deleteBeforeTXID(ctx context.Context, level int, txID ltx.TXID) error {
	itr, err := r.Client.LTXFiles(ctx, level)
	if err != nil {
		return fmt.Errorf("fetch ltx files: %w", err)
	}
	defer itr.Close()

	var a []*ltx.FileInfo
	for itr.Next() {
		info := itr.Item()
		if info.MinTXID >= txID {
			continue
		}
		a = append(a, info)
	}
	if err := itr.Close(); err != nil {
		return err
	}

	if len(a) == 0 {
		return nil
	}

	if err := r.Client.DeleteLTXFiles(ctx, a); err != nil {
		return fmt.Errorf("delete wal segments: %w", err)
	}

	r.Logger().Info("ltx files deleted before",
		slog.Int("level", level),
		slog.String("txID", txID.String()),
		slog.Int("n", len(a)))

	return nil
}
*/

// monitor runs in a separate goroutine and continuously replicates the DB.
// Implements exponential backoff on repeated sync errors to prevent log spam
// and reduce load when persistent errors occur. See issue #927.
func (r *Replica) monitor(ctx context.Context) {
	ticker := time.NewTicker(r.SyncInterval)
	defer ticker.Stop()

	notify := r.db.Notify()

	var backoff time.Duration
	var lastLogTime time.Time
	var consecutiveErrs int

	for initial := true; ; initial = false {
		// Enforce a minimum time between synchronization.
		if !initial {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}

		// If in backoff mode, wait additional time before retrying.
		if backoff > 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
		}

		// If the position is unavailable, skip the wait so Sync() surfaces
		// the error to the backoff & auto-recovery handling below.
		if pos, err := r.db.Pos(); err == nil && pos.TXID <= r.Pos().TXID {
			// Wait for new data, but still sync on an interval so idle
			// databases continue recording sync health for heartbeats.
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			case <-notify:
			}
		} else if ctx.Err() != nil {
			return
		}

		// Fetch new notify channel before replicating data.
		notify = r.db.Notify()

		// Synchronize the shadow wal into the replication directory.
		if err := r.sync(ctx, r.MaxSyncLTXFiles); err != nil {
			if errors.Is(err, errReplicaWaitForData) {
				continue
			}

			// Don't log context cancellation errors during shutdown
			if !isShutdownError(ctx, err) {
				consecutiveErrs++

				// Exponential backoff: SyncInterval -> 2x -> 4x -> ... -> max
				if backoff == 0 {
					backoff = r.SyncInterval
				} else {
					backoff *= 2
					if backoff > DefaultSyncBackoffMax {
						backoff = DefaultSyncBackoffMax
					}
				}

				// Check for LTX errors and include recovery hints
				if ltxErr, ok := errors.AsType[*LTXError](err); ok {
					// Log with rate limiting to avoid log spam during persistent errors.
					if time.Since(lastLogTime) >= SyncErrorLogInterval {
						if ltxErr.Hint != "" {
							r.Logger().Error("monitor error",
								"error", err,
								"path", ltxErr.Path,
								"hint", ltxErr.Hint,
								"consecutive_errors", consecutiveErrs,
								"backoff", backoff)
						} else {
							r.Logger().Error("monitor error",
								"error", err,
								"path", ltxErr.Path,
								"consecutive_errors", consecutiveErrs,
								"backoff", backoff)
						}
						lastLogTime = time.Now()
					}

					// Attempt auto-recovery only for missing/corrupt LTX files.
					// Transient OS errors (EMFILE, EIO, EACCES) should retry
					// with backoff rather than destructively resetting state.
					if r.AutoRecoverEnabled && ltxErr.IsAutoRecoverable() {
						r.Logger().Warn("auto-recovery enabled, resetting local state")
						if resetErr := r.db.ResetLocalState(ctx); resetErr != nil {
							r.Logger().Error("auto-recovery failed", "error", resetErr)
						} else {
							r.Logger().Info("auto-recovery complete, resuming replication")
							// Reset backoff after successful recovery
							backoff = 0
							consecutiveErrs = 0
						}
					}
				} else {
					// Log with rate limiting to avoid log spam during persistent errors.
					if time.Since(lastLogTime) >= SyncErrorLogInterval {
						r.Logger().Error("monitor error",
							"error", err,
							"consecutive_errors", consecutiveErrs,
							"backoff", backoff)
						lastLogTime = time.Now()
					}
				}
			}
			continue
		}

		// Success - reset backoff and error counter.
		if consecutiveErrs > 0 {
			r.Logger().Info("replica sync recovered", "previous_errors", consecutiveErrs)
		}
		backoff = 0
		consecutiveErrs = 0
	}
}

// CreatedAt returns the earliest creation time of any LTX file.
// Returns zero time if no LTX files exist.
func (r *Replica) CreatedAt(ctx context.Context) (time.Time, error) {
	var min time.Time

	// Normal operation - use fast timestamps
	itr, err := r.Client.LTXFiles(ctx, 0, 0, false)
	if err != nil {
		return min, err
	}
	defer itr.Close()

	if itr.Next() {
		min = itr.Item().CreatedAt
	}
	return min, itr.Close()
}

// TimeBounds returns the creation time & last updated time.
// Returns zero time if no LTX files exist.
func (r *Replica) TimeBounds(ctx context.Context) (createdAt, updatedAt time.Time, err error) {
	for level := SnapshotLevel; level >= 0; level-- {
		itr, err := r.Client.LTXFiles(ctx, level, 0, false)
		if err != nil {
			return createdAt, updatedAt, err
		}

		for itr.Next() {
			info := itr.Item()
			if createdAt.IsZero() || info.CreatedAt.Before(createdAt) {
				createdAt = info.CreatedAt
			}
			if updatedAt.IsZero() || info.CreatedAt.After(updatedAt) {
				updatedAt = info.CreatedAt
			}
		}
		if err := itr.Close(); err != nil {
			return createdAt, updatedAt, err
		}
	}
	return createdAt, updatedAt, nil
}

// CalcRestoreTarget returns a target time restore from.
func (r *Replica) CalcRestoreTarget(ctx context.Context, opt RestoreOptions) (updatedAt time.Time, err error) {
	// Determine the replicated time bounds from LTX files.
	createdAt, updatedAt, err := r.TimeBounds(ctx)
	if err != nil {
		return time.Time{}, fmt.Errorf("created at: %w", err)
	}

	// Also check v0.3.x time bounds if client supports it.
	if client, ok := r.Client.(ReplicaClientV3); ok {
		v3CreatedAt, v3UpdatedAt, err := r.TimeBoundsV3(ctx, client)
		if err != nil {
			return time.Time{}, fmt.Errorf("v0.3.x time bounds: %w", err)
		}
		// Extend time bounds to include v0.3.x backups.
		if !v3CreatedAt.IsZero() && (createdAt.IsZero() || v3CreatedAt.Before(createdAt)) {
			createdAt = v3CreatedAt
		}
		if !v3UpdatedAt.IsZero() && (updatedAt.IsZero() || v3UpdatedAt.After(updatedAt)) {
			updatedAt = v3UpdatedAt
		}
	}

	// Skip if it does not contain timestamp.
	if !opt.Timestamp.IsZero() {
		if createdAt.IsZero() && updatedAt.IsZero() {
			return time.Time{}, fmt.Errorf("no backups found: %w", ErrTxNotAvailable)
		}
		if opt.Timestamp.Before(createdAt) || opt.Timestamp.After(updatedAt) {
			return time.Time{}, fmt.Errorf("timestamp does not exist")
		}
	}

	return updatedAt, nil
}

// newRestoreDecoder returns an LTX decoder for paths that materialize a
// database file and never read the decoder's page index. Retaining the index
// would build a map with one entry per page, which dominates peak memory when
// restoring large databases (#1486). Close still validates the index either way.
func newRestoreDecoder(r io.Reader) *ltx.Decoder {
	dec := ltx.NewDecoder(r)
	dec.SetRetainPageIndex(false)
	return dec
}

// Replica restores the database from a replica based on the options given.
// This method will restore into opt.OutputPath, if specified, or into the
// DB's original database path. It can optionally restore from a specific
// replica or it will automatically choose the best one. Finally,
// a timestamp can be specified to restore the database to a specific
// point-in-time.
//
// When the replica contains both v0.3.x and LTX format backups, this method
// compares snapshots from both formats and uses whichever has the better backup:
// - With timestamp: uses the format with the most recent snapshot before timestamp
// - Without timestamp: uses the format with the most recent backup overall
func (r *Replica) Restore(ctx context.Context, opt RestoreOptions) error {
	return r.restore(ctx, opt, nil)
}

func (r *Replica) RestoreWithTXID(ctx context.Context, opt RestoreOptions) (ltx.TXID, error) {
	var txid ltx.TXID
	err := r.restore(ctx, opt, &txid)
	return txid, err
}

func (r *Replica) restore(ctx context.Context, opt RestoreOptions, restoredTXID *ltx.TXID) (err error) {
	// Validate options.
	if opt.OutputPath == "" {
		return fmt.Errorf("output path required")
	} else if opt.TXID != 0 && !opt.Timestamp.IsZero() {
		return fmt.Errorf("cannot specify index & timestamp to restore")
	} else if opt.Follow && opt.TXID != 0 {
		return fmt.Errorf("cannot use follow mode with -txid")
	} else if opt.Follow && !opt.Timestamp.IsZero() {
		return fmt.Errorf("cannot use follow mode with -timestamp")
	} else if opt.IntegrityCheck != IntegrityCheckNone && opt.IntegrityCheck != IntegrityCheckQuick && opt.IntegrityCheck != IntegrityCheckFull {
		return fmt.Errorf("unsupported integrity check mode: %d", opt.IntegrityCheck)
	}

	// In follow mode, if the database already exists, attempt crash recovery
	// by reading the last applied TXID from the sidecar file.
	if opt.Follow {
		if _, statErr := os.Stat(opt.OutputPath); statErr == nil {
			txid, readErr := ReadTXIDFile(opt.OutputPath)
			if readErr != nil {
				return fmt.Errorf("read txid file for crash recovery: %w", readErr)
			}
			if txid == 0 {
				return fmt.Errorf("cannot resume follow mode: database exists but no -txid file found; delete the database to re-restore: %s", opt.OutputPath)
			}
			// Validate saved TXID is still reachable. If the earliest snapshot
			// starts after our saved TXID, retention has pruned the history
			// and we can't catch up incrementally.
			snapshotItr, itrErr := r.Client.LTXFiles(ctx, SnapshotLevel, 0, false)
			if itrErr != nil {
				return fmt.Errorf("cannot validate saved TXID for crash recovery: %w", itrErr)
			}

			var latestSnapshot *ltx.FileInfo
			for snapshotItr.Next() {
				latestSnapshot = snapshotItr.Item()
			}
			if err := snapshotItr.Err(); err != nil {
				_ = snapshotItr.Close()
				return fmt.Errorf("iterate snapshots for crash recovery validation: %w", err)
			}
			_ = snapshotItr.Close()

			if latestSnapshot != nil {
				if latestSnapshot.MinTXID > txid {
					return fmt.Errorf("cannot resume follow mode: saved TXID %s is behind the earliest snapshot (min TXID %s); replica history has been pruned -- delete %s and %s-txid to re-restore", txid, latestSnapshot.MinTXID, opt.OutputPath, opt.OutputPath)
				}

				// A follow file legitimately runs ahead of the latest snapshot, so bound the check by the newest TXID across all levels.
				maxTXID := latestSnapshot.MaxTXID
				for level := 0; level < SnapshotLevel; level++ {
					info, infoErr := r.MaxLTXFileInfo(ctx, level)
					if infoErr != nil {
						return fmt.Errorf("cannot validate saved TXID for crash recovery: %w", infoErr)
					}
					if info.MaxTXID > maxTXID {
						maxTXID = info.MaxTXID
					}
				}
				if txid > maxTXID {
					return fmt.Errorf("cannot resume follow mode: saved TXID %s is ahead of the replica's latest TXID %s; delete %s and %s-txid to re-restore", txid, maxTXID, opt.OutputPath, opt.OutputPath)
				}
			} else if _, infoErr := r.MaxLTXFileInfo(ctx, 0); infoErr != nil {
				return fmt.Errorf("cannot validate saved TXID for crash recovery: %w", infoErr)
			}

			r.Logger().Info("resuming follow mode from crash recovery", "txid", txid, "output", opt.OutputPath)
			return r.followWithCallback(ctx, opt.OutputPath, txid, opt.FollowInterval, opt.FollowLockTimeout, opt.OnRestored)
		}
	}

	// Ensure output path does not already exist.
	if _, err := os.Stat(opt.OutputPath); err == nil {
		return fmt.Errorf("cannot restore, output path already exists: %s", opt.OutputPath)
	} else if !os.IsNotExist(err) {
		return err
	}

	// Compare v0.3.x and LTX formats to find the best backup (unless TXID is specified).
	// Skip V3 format when follow mode is enabled (V3 doesn't support incremental following).
	if opt.TXID == 0 && !opt.Follow {
		if client, ok := r.Client.(ReplicaClientV3); ok {
			useV3, err := r.shouldUseV3Restore(ctx, client, opt.Timestamp)
			if err != nil {
				return err
			}
			if useV3 {
				return r.RestoreV3(ctx, opt)
			}
		}
	}

	infos, err := CalcRestorePlan(ctx, r.Client, opt.TXID, opt.Timestamp, r.Logger())
	if err != nil {
		return fmt.Errorf("cannot calc restore plan: %w", err)
	}

	// Create parent directory if it doesn't exist.
	var dirInfo os.FileInfo
	if db := r.DB(); db != nil {
		dirInfo = db.dirInfo
	}
	if err := internal.MkdirAll(filepath.Dir(opt.OutputPath), dirInfo); err != nil {
		return fmt.Errorf("create parent directory: %w", err)
	}

	// Output to temp file & atomically rename.
	tmpOutputPath := opt.OutputPath + ".tmp"
	r.Logger().Debug("compacting into database", "path", tmpOutputPath, "n", len(infos))
	defer func() { _ = os.Remove(tmpOutputPath) }()

	f, err := os.Create(tmpOutputPath)
	if err != nil {
		return fmt.Errorf("create temp database path: %w", err)
	}
	defer func() { _ = f.Close() }()

	targetTXID := infos[len(infos)-1].MaxTXID
	for attempt := 0; ; attempt++ {
		err := r.restorePlan(ctx, f, infos)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if attempt >= 3 {
			return fmt.Errorf("restore plan retries exhausted for txid %s: %w", targetTXID, err)
		}
		r.Logger().Debug("restore file disappeared, recalculating plan", "target", targetTXID, "attempt", attempt+1, "error", err)
		replanTXID := targetTXID
		if opt.TXID == 0 && opt.Timestamp.IsZero() {
			replanTXID = 0
		}
		infos, err = CalcRestorePlan(ctx, r.Client, replanTXID, time.Time{}, r.Logger())
		if err != nil {
			if replanTXID != 0 && errors.Is(err, ErrTxNotAvailable) {
				return fmt.Errorf("restore target txid %s is no longer available: %w", targetTXID, err)
			}
			return fmt.Errorf("cannot recalculate restore plan for txid %s: %w", targetTXID, err)
		}
		targetTXID = infos[len(infos)-1].MaxTXID
		if err := f.Truncate(0); err != nil {
			return err
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return err
		}
	}

	if opt.Follow {
		// Rewrite SQLite header bytes 18-19 to DELETE journal mode (0x01, 0x01)
		// before publishing the follower database so read-only consumers do not
		// open it in WAL mode and retain persistent SHARED locks between queries.
		fi, err := f.Stat()
		if err != nil {
			return fmt.Errorf("stat restored database for follow: %w", err)
		}
		if fi.Size() >= 28 {
			if _, err := f.WriteAt([]byte{0x01, 0x01}, 18); err != nil {
				return fmt.Errorf("set delete journal mode for follow: %w", err)
			}
		}
	}

	if err := f.Sync(); err != nil {
		return err
	} else if err := f.Close(); err != nil {
		return err
	}

	if opt.IntegrityCheck != IntegrityCheckNone {
		if err := checkIntegrity(ctx, tmpOutputPath, opt.IntegrityCheck); err != nil {
			_ = os.Remove(tmpOutputPath + "-shm")
			_ = os.Remove(tmpOutputPath + "-wal")
			return fmt.Errorf("post-restore integrity check: %w", err)
		}
		_ = os.Remove(tmpOutputPath + "-shm")
		_ = os.Remove(tmpOutputPath + "-wal")
		r.Logger().Info("post-restore integrity check passed")
	}

	// Copy file to final location.
	r.Logger().Debug("renaming database from temporary location")
	if err := os.Rename(tmpOutputPath, opt.OutputPath); err != nil {
		return err
	}
	if err := internal.FsyncDir(filepath.Dir(opt.OutputPath)); err != nil {
		return fmt.Errorf("sync restore output dir: %w", err)
	}

	// Enter follow mode if enabled, continuously applying new LTX files.
	if opt.Follow {
		maxTXID := infos[len(infos)-1].MaxTXID
		if err := WriteTXIDFile(opt.OutputPath, maxTXID); err != nil {
			return fmt.Errorf("write initial txid file: %w", err)
		}
		return r.followWithCallback(ctx, opt.OutputPath, maxTXID, opt.FollowInterval, opt.FollowLockTimeout, opt.OnRestored)
	}

	if restoredTXID != nil {
		*restoredTXID = targetTXID
	}

	return nil
}

// restoreOpenConcurrency bounds how many restore-plan files are opened at
// once. The compactor decodes every input's header in plan order before it
// reads a page, so lazily opened inputs cost one object-store round trip each,
// in series.
const restoreOpenConcurrency = 32

// openRestoreFiles opens every file of a restore plan concurrently. A file
// that fails to open has a nil stream; its ResumableReader retries it on
// first read.
func (r *Replica) openRestoreFiles(ctx context.Context, infos []*ltx.FileInfo) ([]*internal.ResumableReader, error) {
	readers := make([]*internal.ResumableReader, 0, len(infos))
	sem := semaphore.NewWeighted(restoreOpenConcurrency)
	var wg sync.WaitGroup
	for _, info := range infos {
		rd := internal.NewResumableReader(ctx, r.Client, info.Level, info.MinTXID, info.MaxTXID, info.Size, nil, r.Logger())
		readers = append(readers, rd)
		if err := sem.Acquire(ctx, 1); err != nil {
			wg.Wait()
			for _, rd := range readers {
				_ = rd.Close()
			}
			return nil, err
		}
		wg.Go(func() {
			defer sem.Release(1)
			r.Logger().Debug("opening ltx file for restore", "ltx_level", info.Level, "min", info.MinTXID, "max", info.MaxTXID)
			if err := rd.Open(); err != nil {
				r.Logger().Debug("open ltx file for restore failed; the reader retries it", "ltx_level", info.Level, "min", info.MinTXID, "max", info.MaxTXID, "error", err)
			}
		})
	}
	wg.Wait()
	return readers, nil
}

func newRestoreCompactor(w io.Writer, rdrs []io.Reader, spillDir string) (*ltx.Compactor, error) {
	if len(rdrs) == 0 {
		return nil, fmt.Errorf("at least one input reader required")
	}

	last := len(rdrs) - 1
	finalHeader, replay, err := ltx.PeekHeader(rdrs[last])
	if err != nil {
		return nil, fmt.Errorf("peek final input header: %w", err)
	}
	if closer, ok := rdrs[last].(io.Closer); ok {
		rdrs[last] = internal.NewReadCloser(replay, closer)
	} else {
		rdrs[last] = replay
	}

	c, err := ltx.NewCompactor(w, rdrs)
	if err != nil {
		return nil, err
	}
	c.SetSpillDir(spillDir)
	if finalHeader.NoChecksum() {
		c.HeaderFlags = ltx.HeaderFlagNoChecksum
	}
	return c, nil
}

const (
	// restorePipeBufferSize is the buffer size for each side of the
	// compactor-to-decoder io.Pipe in restorePlan.
	restorePipeBufferSize = 256 * 1024

	// restoreOutputBufferSize is the buffer size for writes to the temporary
	// database file in restorePlan.
	restoreOutputBufferSize = 256 * 1024

	// restoreInputMaxBufferSize is the maximum per-input read buffer size in
	// restorePlan.
	restoreInputMaxBufferSize = 64 * 1024

	// restoreInputBufferBudget caps the total memory allocated to per-input
	// read buffers across all files in a restore plan.
	restoreInputBufferBudget = 4 * 1024 * 1024
)

// restoreInputBufferSizes computes per-input bufio.Reader sizes for a restore
// plan while capping total allocated input buffer memory to
// restoreInputBufferBudget. Each input is capped at restoreInputMaxBufferSize
// and its file size; when the sum exceeds the budget, sizes are scaled
// proportionally. A returned size of 0 skips extra buffering.
func restoreInputBufferSizes(infos []*ltx.FileInfo) []int {
	sizes := make([]int, len(infos))
	var totalWant int64
	for i, info := range infos {
		want := int(min(info.Size, int64(restoreInputMaxBufferSize)))
		sizes[i] = want
		totalWant += int64(want)
	}

	if totalWant <= restoreInputBufferBudget {
		return sizes
	}

	for i, want := range sizes {
		scaled := int(int64(want) * restoreInputBufferBudget / totalWant)
		if scaled < 16 {
			scaled = 0
		}
		sizes[i] = scaled
	}
	return sizes
}

func (r *Replica) restorePlan(ctx context.Context, f *os.File, infos []*ltx.FileInfo) error {
	return r.restorePlanTo(ctx, f, filepath.Dir(f.Name()), infos)
}

func (r *Replica) restorePlanTo(ctx context.Context, w io.Writer, spillDir string, infos []*ltx.FileInfo) error {
	if len(infos) == 0 {
		return fmt.Errorf("no matching backup files available")
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	r.Logger().Debug("restore plan", "n", len(infos), "txid", infos[len(infos)-1].MaxTXID, "timestamp", infos[len(infos)-1].CreatedAt)

	for _, info := range infos {
		// Validate file size - must be at least header size to be readable
		if info.Size < ltx.HeaderSize {
			return fmt.Errorf("invalid ltx file: level=%d min=%s max=%s has size %d bytes (minimum %d)",
				info.Level, info.MinTXID, info.MaxTXID, info.Size, ltx.HeaderSize)
		}
	}

	readers, err := r.openRestoreFiles(ctx, infos)
	if err != nil {
		return err
	}
	defer func() {
		for _, rd := range readers {
			_ = rd.Close()
		}
	}()

	bufSizes := restoreInputBufferSizes(infos)
	rdrs := make([]io.Reader, len(readers))
	for i, rd := range readers {
		if bufSizes[i] > 0 {
			rdrs[i] = bufio.NewReaderSize(rd, bufSizes[i])
		} else {
			rdrs[i] = rd
		}
	}

	if len(infos) == 1 && infos[0].MinTXID == 1 {
		hdr, replay, err := ltx.PeekHeader(&contextReader{ctx: ctx, r: rdrs[0]})
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			return fmt.Errorf("peek snapshot header: %w", err)
		}
		rdrs[0] = replay
		if isDirectSnapshotRestore(infos[0], hdr) {
			return r.restoreSnapshotDirect(ctx, w, replay)
		}
	}

	if len(rdrs) > 1 {
		out := bufio.NewWriterSize(w, restoreOutputBufferSize)
		if err := restoreMergedDatabaseTo(ctx, out, rdrs); err != nil {
			return fmt.Errorf("decode database: %w", err)
		}
		if err := out.Flush(); err != nil {
			return fmt.Errorf("flush restored database: %w", err)
		}
		return nil
	}

	pr, pw := io.Pipe()
	done := make(chan struct{})
	defer func() {
		cancel()
		_ = pr.Close()
		<-done
	}()
	go func() {
		defer close(done)
		bw := bufio.NewWriterSize(pw, restorePipeBufferSize)
		c, err := newRestoreCompactor(bw, rdrs, spillDir)
		if err != nil {
			_ = pw.CloseWithError(fmt.Errorf("new ltx compactor: %w", err))
			return
		}
		err = c.Compact(ctx)
		if err == nil {
			if flushErr := bw.Flush(); flushErr != nil {
				err = fmt.Errorf("flush compactor output: %w", flushErr)
			}
		}
		if cleanupErr := c.Cleanup(); cleanupErr != nil {
			err = errors.Join(err, fmt.Errorf("cleanup compactor: %w", cleanupErr))
		}
		_ = pw.CloseWithError(err)
	}()

	out := bufio.NewWriterSize(w, restoreOutputBufferSize)
	if err := newRestoreDecoder(bufio.NewReaderSize(pr, restorePipeBufferSize)).DecodeDatabaseTo(out); err != nil {
		return fmt.Errorf("decode database: %w", err)
	}
	if err := out.Flush(); err != nil {
		return fmt.Errorf("flush restored database: %w", err)
	}
	return nil
}

// isDirectSnapshotRestore reports whether a single-file restore plan can bypass
// the LTX compactor and decode directly into the target database file.
func isDirectSnapshotRestore(info *ltx.FileInfo, hdr ltx.Header) bool {
	return hdr.IsSnapshot() &&
		hdr.MinTXID == info.MinTXID &&
		hdr.MaxTXID == info.MaxTXID &&
		hdr.Validate() == nil
}

func (r *Replica) restoreSnapshotDirect(ctx context.Context, w io.Writer, src io.Reader) error {
	r.Logger().Debug("decoding snapshot directly")

	out := bufio.NewWriterSize(w, restoreOutputBufferSize)
	dec := newRestoreDecoder(src)
	if err := dec.DecodeDatabaseTo(out); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return fmt.Errorf("decode database: %w", err)
	}
	trailer := dec.Trailer()
	if err := trailer.Validate(dec.Header()); err != nil {
		return fmt.Errorf("validate trailer: %w", err)
	}
	if err := out.Flush(); err != nil {
		return fmt.Errorf("flush restored database: %w", err)
	}
	return nil
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r *contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

type restoreMergeInput struct {
	dec  *ltx.Decoder
	hdr  ltx.PageHeader
	data []byte
	eof  bool
}

// restoreMergedDatabaseTo merges multiple contiguous LTX inputs directly into
// a SQLite database writer without encoding and decoding an intermediate LTX
// stream. It preserves the compactor's latest-input page selection and all
// header, continuity, lock-page, input, and final post-apply checksum checks.
func restoreMergedDatabaseTo(ctx context.Context, w io.Writer, rdrs []io.Reader) error {
	if len(rdrs) == 0 {
		return fmt.Errorf("at least one input reader required")
	}

	inputs := make([]restoreMergeInput, len(rdrs))
	for i, r := range rdrs {
		inputs[i].dec = newRestoreDecoder(r)
	}

	// Decode headers from all inputs.
	for i := range inputs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := inputs[i].dec.DecodeHeader(); err != nil {
			return fmt.Errorf("decode header for input %d: %w", i, err)
		}
	}

	minHdr := inputs[0].dec.Header()
	if !minHdr.IsSnapshot() {
		return fmt.Errorf("cannot decode non-snapshot LTX file to SQLite database")
	}

	// Validate that input page sizes match and TXIDs are contiguous.
	for i := 1; i < len(inputs); i++ {
		prevHdr := inputs[i-1].dec.Header()
		hdr := inputs[i].dec.Header()

		if prevHdr.PageSize != hdr.PageSize {
			return fmt.Errorf("input files have mismatched page sizes: %d != %d", prevHdr.PageSize, hdr.PageSize)
		}
		if !ltx.IsContiguous(prevHdr.MaxTXID, hdr.MinTXID, hdr.MaxTXID) {
			return fmt.Errorf("non-contiguous transaction ids in input files: (%s,%s) -> (%s,%s)",
				prevHdr.MinTXID.String(), prevHdr.MaxTXID.String(),
				hdr.MinTXID.String(), hdr.MaxTXID.String(),
			)
		}
	}

	maxHdr := inputs[len(inputs)-1].dec.Header()
	pageSize := minHdr.PageSize
	commit := maxHdr.Commit
	lockPgno := ltx.LockPgno(pageSize)
	trackChecksum := !maxHdr.NoChecksum()

	var chksum ltx.Checksum
	if trackChecksum {
		chksum = ltx.ChecksumFlag
	}

	buf := make([]byte, int(pageSize)*len(inputs))
	for i := range inputs {
		inputs[i].data = buf[i*int(pageSize) : (i+1)*int(pageSize)]
	}

	var zeroPage []byte
	if commit >= lockPgno {
		zeroPage = make([]byte, pageSize)
	}

	for expectedPgno := uint32(1); expectedPgno <= commit; expectedPgno++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		if expectedPgno == lockPgno {
			if _, err := w.Write(zeroPage); err != nil {
				return fmt.Errorf("write page %d: %w", expectedPgno, err)
			}
			continue
		}

		var pgno uint32
		var winIdx int
		for i := range inputs {
			in := &inputs[i]
			if in.eof {
				continue
			}
			if in.hdr.IsZero() {
				if err := in.dec.DecodePage(&in.hdr, in.data); err == io.EOF {
					in.eof = true
					continue
				} else if err != nil {
					return fmt.Errorf("read page %d: %w", i, err)
				}
				if in.hdr.Pgno == lockPgno {
					return fmt.Errorf("cannot decode lock page: pgno=%d", in.hdr.Pgno)
				}
			}

			if pgno == 0 || in.hdr.Pgno < pgno {
				pgno = in.hdr.Pgno
				winIdx = i
			} else if in.hdr.Pgno == pgno {
				winIdx = i
			}
		}

		if pgno == 0 {
			return fmt.Errorf("decode page %d: %w", expectedPgno, io.EOF)
		} else if pgno != expectedPgno {
			return fmt.Errorf("unexpected pgno while decoding page: read %d, expected %d", pgno, expectedPgno)
		}

		data := inputs[winIdx].data
		for i := 0; i <= winIdx; i++ {
			if inputs[i].hdr.Pgno == pgno {
				inputs[i].hdr = ltx.PageHeader{}
			}
		}

		if _, err := w.Write(data); err != nil {
			return fmt.Errorf("write page %d: %w", pgno, err)
		}
		if trackChecksum {
			chksum = ltx.ChecksumFlag | (chksum ^ ltx.ChecksumPage(pgno, data))
		}
	}

	// Drain any remaining pages above commit (e.g. from earlier snapshots before
	// truncation) so every input decoder reaches EOF and validates its index and
	// file checksum on Close.
	for i := range inputs {
		in := &inputs[i]
		for !in.eof {
			if err := ctx.Err(); err != nil {
				return err
			}
			if in.hdr.IsZero() {
				if err := in.dec.DecodePage(&in.hdr, in.data); err == io.EOF {
					in.eof = true
					break
				} else if err != nil {
					return fmt.Errorf("read page %d: %w", i, err)
				}
			}
			if in.hdr.Pgno == lockPgno {
				return fmt.Errorf("cannot decode lock page: pgno=%d", in.hdr.Pgno)
			}
			if in.hdr.Pgno <= commit {
				return fmt.Errorf("unexpected page %d after commit %d", in.hdr.Pgno, commit)
			}
			in.hdr = ltx.PageHeader{}
		}
	}

	// Close all input decoders to validate page indices, trailers, file checksums,
	// and snapshot post-apply checksums.
	for i := range inputs {
		if err := inputs[i].dec.Close(); err != nil {
			return fmt.Errorf("close reader %d: %w", i, err)
		}
	}

	// Validate final database post-apply checksum against the last input's trailer.
	postApplyChecksum := inputs[len(inputs)-1].dec.Trailer().PostApplyChecksum
	if trackChecksum {
		if postApplyChecksum == 0 {
			return fmt.Errorf("post-apply checksum required")
		} else if postApplyChecksum&ltx.ChecksumFlag == 0 {
			return fmt.Errorf("invalid post-apply checksum format")
		} else if postApplyChecksum != chksum {
			return fmt.Errorf("post-apply checksum in trailer (%s) does not match calculated checksum (%s)", postApplyChecksum, chksum)
		}
	} else if postApplyChecksum != 0 {
		return fmt.Errorf("post-apply checksum not allowed")
	}

	return nil
}

const followMemorySpoolLimit = 1 << 20

func followSpoolPrefix(outputPath string) string {
	return fmt.Sprintf(".litestream-follow-%x-", sha256.Sum256([]byte(filepath.Base(outputPath))))
}

func sweepFollowSpools(outputPath string) error {
	dir := filepath.Dir(outputPath)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	prefix := followSpoolPrefix(outputPath)
	for _, entry := range entries {
		if !entry.Type().IsRegular() || !strings.HasPrefix(entry.Name(), prefix) || !strings.HasSuffix(entry.Name(), ".ltx") {
			continue
		}
		if err := os.Remove(filepath.Join(dir, entry.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

// follow enters a continuous restore loop, polling for new LTX files and
// applying them to the restored database. It blocks until the context is
// cancelled (e.g. Ctrl+C). Returns nil on clean shutdown.
func (r *Replica) follow(ctx context.Context, outputPath string, lastTXID ltx.TXID, interval, lockTimeout time.Duration) error {
	return r.followWithCallback(ctx, outputPath, lastTXID, interval, lockTimeout, nil)
}

func (r *Replica) followWithCallback(ctx context.Context, outputPath string, lastTXID ltx.TXID, interval, lockTimeout time.Duration, onRestored func() error) error {
	walPath := outputPath + "-wal"
	if info, err := os.Stat(walPath); err == nil {
		if info.Size() > 0 {
			return fmt.Errorf("cannot follow database with non-empty WAL %q: WAL frames may diverge from the saved TXID", walPath)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("stat follower WAL: %w", err)
	}
	if err := sweepFollowSpools(outputPath); err != nil {
		return fmt.Errorf("sweep follower spool files: %w", err)
	}

	f, err := os.OpenFile(outputPath, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("open database for follow: %w", err)
	}
	defer func() {
		_ = f.Sync()
		_ = f.Close()
	}()

	if interval <= 0 {
		interval = DefaultFollowInterval
	}
	if lockTimeout <= 0 {
		lockTimeout = DefaultFollowLockTimeout
	}

	// Read page size (offset 16-17) and journal mode (offset 18-19) from the
	// SQLite header. Normalize older WAL-mode follower databases to DELETE mode
	// before polling so read-only consumers do not retain persistent SHARED locks.
	var hdr [4]byte
	if _, err := f.ReadAt(hdr[:], 16); err != nil {
		return fmt.Errorf("read database header: %w", err)
	}
	pageSize := uint32(hdr[0])<<8 | uint32(hdr[1])
	if pageSize == 1 {
		pageSize = 65536
	}
	if hdr[2] != 0x01 || hdr[3] != 0x01 {
		if err := ensureFollowDeleteJournalMode(ctx, f, lockTimeout); err != nil {
			return err
		}
	}

	if ctx.Err() != nil {
		r.Logger().Info("follow mode stopped")
		return nil
	}

	if onRestored != nil {
		if err := onRestored(); err != nil {
			return fmt.Errorf("on restored: %w", err)
		}
	}

	r.Logger().Info("entering follow mode", "output", outputPath, "txid", lastTXID, "interval", interval, "lock_timeout", lockTimeout)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			r.Logger().Info("follow mode stopped")
			return nil
		case <-ticker.C:
			newTXID, err := r.applyNewLTXFiles(ctx, f, lastTXID, pageSize, lockTimeout)
			if err != nil {
				err = fmt.Errorf("follow: apply updates: %w", err)
			}
			if newTXID > lastTXID {
				if writeErr := WriteTXIDFile(outputPath, newTXID); writeErr != nil {
					return errors.Join(err, fmt.Errorf("write txid file: %w", writeErr))
				}
				r.Logger().Info("follow: applied updates", "from_txid", lastTXID, "to_txid", newTXID)
				lastTXID = newTXID
			}
			if err != nil {
				if ctx.Err() != nil && onlyContextError(err, ctx.Err()) {
					r.Logger().Info("follow mode stopped")
					return nil
				}
				return err
			}
		}
	}
}

func lockFollowFile(ctx context.Context, f *os.File, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = DefaultFollowLockTimeout
	}
	lockCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return internal.LockFileExclusive(lockCtx, f)
}

func ensureFollowDeleteJournalMode(ctx context.Context, f *os.File, lockTimeout time.Duration) (retErr error) {
	if err := lockFollowFile(ctx, f, lockTimeout); err != nil {
		return fmt.Errorf("acquire exclusive lock to set delete journal mode: %w", err)
	}
	defer func() {
		retErr = errors.Join(retErr, internal.UnlockFile(f))
	}()
	if _, err := f.WriteAt([]byte{0x01, 0x01}, 18); err != nil {
		return fmt.Errorf("set delete journal mode for follow: %w", err)
	}
	return f.Sync()
}

// onlyContextError reports whether every leaf in err matches ctxErr. Unlike
// isShutdownError (which uses errors.Is and matches if any leaf in an
// errors.Join tree is a context error), follow mode must not discard a joined
// cleanup or UnlockFile error when ctx is cancelled.
func onlyContextError(err, ctxErr error) bool {
	for err != nil {
		switch wrapped := err.(type) {
		case interface{ Unwrap() []error }:
			causes := wrapped.Unwrap()
			if len(causes) == 0 {
				return false
			}
			for _, cause := range causes {
				if !onlyContextError(cause, ctxErr) {
					return false
				}
			}
			return true
		case interface{ Unwrap() error }:
			err = wrapped.Unwrap()
		default:
			return errors.Is(err, ctxErr)
		}
	}
	return false
}

// applyNewLTXFiles polls for new LTX files and applies them to the database.
// It starts from level 0 and falls back to higher levels if there are gaps
// (e.g., level 0 files were compacted away).
func (r *Replica) applyNewLTXFiles(ctx context.Context, f *os.File, afterTXID ltx.TXID, pageSize uint32, lockTimeout time.Duration) (ltx.TXID, error) {
	currentTXID := afterTXID

	// Poll level 0 for the most recent incremental files. Level 0 files hold
	// a single TXID, so seeking from currentTXID also returns the last applied
	// file while it still exists. Seeing it means level 0 has not been
	// compacted past us, so an idle tick doesn't need to search higher levels.
	itr, err := r.Client.LTXFiles(ctx, 0, currentTXID, false)
	if err != nil {
		return currentTXID, fmt.Errorf("list level 0 ltx files: %w", err)
	}
	closeLevel0 := func(retErr error) (ltx.TXID, error) {
		if closeErr := itr.Close(); closeErr != nil {
			closeErr = fmt.Errorf("close level 0 ltx iterator: %w", closeErr)
			if retErr != nil {
				return currentTXID, errors.Join(retErr, closeErr)
			}
			return currentTXID, closeErr
		}
		return currentTXID, retErr
	}

	var sawLevel0 bool
	for itr.Next() {
		sawLevel0 = true
		info := itr.Item()

		// If there's a gap, try to fill it from higher compaction levels.
		if info.MinTXID > currentTXID+1 {
			currentTXID, err = r.fillFollowGap(ctx, f, currentTXID, info.MinTXID, pageSize, lockTimeout)
			if err != nil {
				return closeLevel0(err)
			}

			// Re-check if this file is still needed after bridging.
			if info.MaxTXID <= currentTXID {
				continue
			}
			if info.MinTXID > currentTXID+1 {
				return closeLevel0(nil)
			}
		}

		// Skip if already covered by a higher-level file.
		if info.MaxTXID <= currentTXID {
			continue
		}

		if err := r.applyLTXFile(ctx, f, info, pageSize, lockTimeout); err != nil {
			return closeLevel0(fmt.Errorf(
				"apply ltx file (level=%d, min=%s, max=%s): %w",
				info.Level, info.MinTXID, info.MaxTXID, err,
			))
		}
		currentTXID = info.MaxTXID
	}

	if iterErr := itr.Err(); iterErr != nil {
		return closeLevel0(fmt.Errorf("iterate level 0 ltx files: %w", iterErr))
	}
	if _, err := closeLevel0(nil); err != nil {
		return currentTXID, err
	}

	if !sawLevel0 {
		return r.fillFollowGap(ctx, f, currentTXID, currentTXID+1, pageSize, lockTimeout)
	}

	return currentTXID, nil
}

// applyLTXFile applies a single LTX file's pages to the database file.
// This follows the same pattern as Hydrator.ApplyLTX (vfs.go:712-747).
//
// To prevent concurrent SQLite readers from seeing partial updates, we acquire
// an exclusive file lock before writing. We also rewrite the SQLite header
// (bytes 18-19) to indicate DELETE journal mode instead of WAL mode, and
// increment the file change counter (bytes 24-27) to invalidate cached
// pages in other connections.
func (r *Replica) applyLTXFile(ctx context.Context, f *os.File, info *ltx.FileInfo, pageSize uint32, lockTimeout time.Duration) (retErr error) {
	rc, err := r.Client.OpenLTXFile(ctx, info.Level, info.MinTXID, info.MaxTXID, 0, 0)
	if err != nil {
		return fmt.Errorf("open ltx file: %w", err)
	}
	rcClosed := false
	defer func() {
		if !rcClosed {
			_ = rc.Close()
		}
	}()

	// Spool and checksum-verify the LTX file locally before acquiring the
	// exclusive database lock so network latency never extends lock hold time
	// and a truncated or corrupt stream cannot leave a partially written DB.
	prefix, err := io.ReadAll(io.LimitReader(rc, followMemorySpoolLimit+1))
	if err != nil {
		return fmt.Errorf("read ltx stream: %w", err)
	}
	var spool io.ReadSeeker = bytes.NewReader(prefix)
	var verifyReader io.Reader = spool
	var bw *bufio.Writer
	if len(prefix) > followMemorySpoolLimit {
		tmpFile, err := os.CreateTemp(filepath.Dir(f.Name()), followSpoolPrefix(f.Name())+"*.ltx")
		if err != nil {
			return fmt.Errorf("create temp ltx file: %w", err)
		}
		defer func() {
			_ = tmpFile.Close()
			_ = os.Remove(tmpFile.Name())
		}()
		bw = bufio.NewWriter(tmpFile)
		verifyReader = io.TeeReader(io.MultiReader(spool, rc), bw)
		spool = tmpFile
	}

	data := make([]byte, pageSize)
	verifyDec := newRestoreDecoder(verifyReader)
	if err := verifyDec.DecodeHeader(); err != nil {
		return fmt.Errorf("decode header: %w", err)
	}
	for {
		var phdr ltx.PageHeader
		if err := verifyDec.DecodePage(&phdr, data); err == io.EOF {
			break
		} else if err != nil {
			return fmt.Errorf("decode page: %w", err)
		}
	}
	if err := verifyDec.Close(); err != nil {
		return fmt.Errorf("close decoder: %w", err)
	}
	rcClosed = true
	if err := rc.Close(); err != nil {
		return fmt.Errorf("close ltx reader: %w", err)
	}
	if bw != nil {
		if err := bw.Flush(); err != nil {
			return fmt.Errorf("flush temp ltx file: %w", err)
		}
	}
	if _, err := spool.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("rewind ltx spool: %w", err)
	}

	dec := newRestoreDecoder(bufio.NewReader(spool))
	if err := dec.DecodeHeader(); err != nil {
		return fmt.Errorf("decode spooled header: %w", err)
	}

	hdr := dec.Header()

	if err := lockFollowFile(ctx, f, lockTimeout); err != nil {
		return fmt.Errorf("acquire exclusive lock: %w", err)
	}
	defer func() {
		retErr = errors.Join(retErr, internal.UnlockFile(f))
	}()

	var counter [4]byte
	if n, err := f.ReadAt(counter[:], 24); err != nil && !(err == io.EOF && n == 0) {
		return fmt.Errorf("read change counter: %w", err)
	}
	binary.BigEndian.PutUint32(counter[:], binary.BigEndian.Uint32(counter[:])+1)

	for {
		var phdr ltx.PageHeader
		if err := dec.DecodePage(&phdr, data); err == io.EOF {
			break
		} else if err != nil {
			return fmt.Errorf("decode page: %w", err)
		}

		if phdr.Pgno == 1 && len(data) >= 28 {
			data[18], data[19] = 0x01, 0x01
		}

		off := int64(phdr.Pgno-1) * int64(pageSize)
		if _, err := f.WriteAt(data, off); err != nil {
			return fmt.Errorf("write page %d: %w", phdr.Pgno, err)
		}
	}

	if hdr.Commit > 0 {
		var size [4]byte
		binary.BigEndian.PutUint32(size[:], hdr.Commit)
		if _, err := f.WriteAt(size[:], 28); err != nil {
			return fmt.Errorf("write database size: %w", err)
		}
		if _, err := f.WriteAt(counter[:], 24); err != nil {
			return fmt.Errorf("write change counter: %w", err)
		}
		if _, err := f.WriteAt(counter[:], 92); err != nil {
			return fmt.Errorf("write version-valid-for: %w", err)
		}

		if err := f.Sync(); err != nil {
			return fmt.Errorf("sync before truncate: %w", err)
		}
		newSize := int64(hdr.Commit) * int64(pageSize)
		if err := f.Truncate(newSize); err != nil {
			return fmt.Errorf("truncate: %w", err)
		}
	}

	if err := dec.Close(); err != nil {
		return fmt.Errorf("close decoder: %w", err)
	}

	return f.Sync()
}

// fillFollowGap attempts to bridge a gap in level 0 files by searching
// higher compaction levels for a file that covers the missing TXID range.
func (r *Replica) fillFollowGap(ctx context.Context, f *os.File, afterTXID ltx.TXID, gapMinTXID ltx.TXID, pageSize uint32, lockTimeout time.Duration) (ltx.TXID, error) {
	currentTXID := afterTXID

	// Track whether data exists past currentTXID so we warn if the follower stalls.
	sawAhead := gapMinTXID > afterTXID+1

	for level := 1; level < SnapshotLevel; level++ {
		itr, err := r.Client.LTXFiles(ctx, level, 0, false)
		if err != nil {
			return currentTXID, fmt.Errorf("list level %d ltx files: %w", level, err)
		}
		closeLevel := func(retErr error) (ltx.TXID, error) {
			if closeErr := itr.Close(); closeErr != nil {
				closeErr = fmt.Errorf("close level %d ltx iterator: %w", level, closeErr)
				if retErr != nil {
					return currentTXID, errors.Join(retErr, closeErr)
				}
				return currentTXID, closeErr
			}
			return currentTXID, retErr
		}

		for itr.Next() {
			info := itr.Item()

			// Skip if there's a gap at this level too.
			if info.MinTXID > currentTXID+1 {
				if info.MaxTXID > currentTXID {
					sawAhead = true
				}
				break
			}

			// Skip if already covered.
			if info.MaxTXID <= currentTXID {
				continue
			}

			if err := r.applyLTXFile(ctx, f, info, pageSize, lockTimeout); err != nil {
				return closeLevel(fmt.Errorf(
					"apply gap-fill ltx file (level=%d, min=%s, max=%s): %w",
					info.Level, info.MinTXID, info.MaxTXID, err,
				))
			}
			currentTXID = info.MaxTXID

			// If we've bridged past the gap, we're done.
			if currentTXID+1 >= gapMinTXID {
				return closeLevel(nil)
			}
		}

		if iterErr := itr.Err(); iterErr != nil {
			return closeLevel(fmt.Errorf("iterate level %d ltx files: %w", level, iterErr))
		}
		if _, err := closeLevel(nil); err != nil {
			return currentTXID, err
		}

		// If we made progress at this level, restart from level 1.
		if currentTXID > afterTXID {
			return currentTXID, nil
		}
	}

	// A snapshot can be the only file past currentTXID when a publisher
	// re-baselines after adopting a compacted head, so check it even when no
	// lower level shows data ahead.
	bridgedTXID, err := r.fillFollowGapFromSnapshot(ctx, f, currentTXID, pageSize, lockTimeout)
	if err != nil {
		return currentTXID, err
	}
	currentTXID = bridgedTXID

	if sawAhead && currentTXID == afterTXID {
		r.Logger().Warn("follow: unable to bridge gap; follower stalled",
			"current_txid", currentTXID, "gap_min_txid", gapMinTXID)
	}

	return currentTXID, nil
}

// fillFollowGapFromSnapshot bridges a follow-mode gap by applying the newest L9
// snapshot past afterTXID (full-DB image write), returning the TXID reached.
func (r *Replica) fillFollowGapFromSnapshot(ctx context.Context, f *os.File, afterTXID ltx.TXID, pageSize uint32, lockTimeout time.Duration) (ltx.TXID, error) {
	snapshot, err := r.MaxLTXFileInfo(ctx, SnapshotLevel)
	if err != nil {
		return afterTXID, fmt.Errorf("max snapshot ltx file: %w", err)
	}
	if snapshot.MaxTXID <= afterTXID {
		return afterTXID, nil
	}

	if err := r.applyLTXFile(ctx, f, &snapshot, pageSize, lockTimeout); err != nil {
		return afterTXID, fmt.Errorf(
			"apply gap-fill snapshot (level=%d, min=%s, max=%s): %w",
			snapshot.Level, snapshot.MinTXID, snapshot.MaxTXID, err,
		)
	}
	return snapshot.MaxTXID, nil
}

// RestoreV3 restores from a v0.3.x format backup.
func (r *Replica) RestoreV3(ctx context.Context, opt RestoreOptions) error {
	client, ok := r.Client.(ReplicaClientV3)
	if !ok {
		return fmt.Errorf("replica client does not support v0.3.x restore")
	}

	// Validate options.
	if opt.OutputPath == "" {
		return fmt.Errorf("output path required")
	} else if opt.IntegrityCheck != IntegrityCheckNone && opt.IntegrityCheck != IntegrityCheckQuick && opt.IntegrityCheck != IntegrityCheckFull {
		return fmt.Errorf("unsupported integrity check mode: %d", opt.IntegrityCheck)
	}

	// Ensure output path does not already exist.
	if _, err := os.Stat(opt.OutputPath); err == nil {
		return fmt.Errorf("cannot restore, output path already exists: %s", opt.OutputPath)
	} else if !os.IsNotExist(err) {
		return err
	}

	// Find all generations.
	generations, err := client.GenerationsV3(ctx)
	if err != nil {
		return fmt.Errorf("list generations: %w", err)
	}
	if len(generations) == 0 {
		return ErrNoSnapshots
	}

	// Collect all snapshots across all generations.
	var allSnapshots []SnapshotInfoV3
	for _, gen := range generations {
		snapshots, err := client.SnapshotsV3(ctx, gen)
		if err != nil {
			return fmt.Errorf("list snapshots for generation %s: %w", gen, err)
		}
		allSnapshots = append(allSnapshots, snapshots...)
	}
	if len(allSnapshots) == 0 {
		return ErrNoSnapshots
	}

	// Sort all snapshots by CreatedAt for timestamp-based selection.
	sortSnapshotsV3ByCreatedAt(allSnapshots)

	// Find best snapshot across all generations (latest, or before timestamp if specified).
	snapshot := findBestSnapshotV3(allSnapshots, opt.Timestamp)
	if snapshot == nil {
		return ErrNoSnapshots
	}

	r.Logger().Debug("selected v0.3.x snapshot",
		"generation", snapshot.Generation,
		"index", snapshot.Index,
		"created_at", snapshot.CreatedAt)

	// Get WAL segments for the snapshot's generation.
	segments, err := client.WALSegmentsV3(ctx, snapshot.Generation)
	if err != nil {
		return fmt.Errorf("list WAL segments: %w", err)
	}
	segments = filterWALSegmentsV3(segments, snapshot.Index, opt.Timestamp)

	r.Logger().Debug("found v0.3.x WAL segments", "n", len(segments))

	// Create parent directory if it doesn't exist.
	var dirInfo os.FileInfo
	if db := r.DB(); db != nil {
		dirInfo = db.DirInfo()
	}
	if err := internal.MkdirAll(filepath.Dir(opt.OutputPath), dirInfo); err != nil {
		return fmt.Errorf("create parent directory: %w", err)
	}

	// Create temp file for restore.
	tmpPath := opt.OutputPath + ".tmp"
	defer func() { _ = os.Remove(tmpPath) }()

	// Download and decompress snapshot.
	if err := r.downloadSnapshotV3(ctx, client, snapshot.Generation, snapshot.Index, tmpPath); err != nil {
		return fmt.Errorf("download snapshot: %w", err)
	}

	// Apply WAL segments.
	if err := r.applyWALSegmentsV3(ctx, client, snapshot.Generation, snapshot.Index, segments, tmpPath); err != nil {
		return fmt.Errorf("apply WAL segments: %w", err)
	}

	if opt.IntegrityCheck != IntegrityCheckNone {
		if err := checkIntegrity(ctx, tmpPath, opt.IntegrityCheck); err != nil {
			_ = os.Remove(tmpPath + "-shm")
			_ = os.Remove(tmpPath + "-wal")
			return fmt.Errorf("post-restore integrity check: %w", err)
		}
		_ = os.Remove(tmpPath + "-shm")
		_ = os.Remove(tmpPath + "-wal")
		r.Logger().Info("post-restore integrity check passed")
	}

	// Rename to final path.
	if err := os.Rename(tmpPath, opt.OutputPath); err != nil {
		return fmt.Errorf("rename to output path: %w", err)
	}
	if err := internal.FsyncDir(filepath.Dir(opt.OutputPath)); err != nil {
		return fmt.Errorf("sync restore output dir: %w", err)
	}

	return nil
}

// sortSnapshotsV3ByCreatedAt sorts snapshots by creation time in ascending order.
func sortSnapshotsV3ByCreatedAt(snapshots []SnapshotInfoV3) {
	for i := 0; i < len(snapshots)-1; i++ {
		for j := i + 1; j < len(snapshots); j++ {
			if snapshots[i].CreatedAt.After(snapshots[j].CreatedAt) {
				snapshots[i], snapshots[j] = snapshots[j], snapshots[i]
			}
		}
	}
}

// findBestSnapshotV3 finds the best snapshot for restore.
// If timestamp is zero, returns the latest snapshot.
// Otherwise, returns the latest snapshot created before or at the timestamp.
func findBestSnapshotV3(snapshots []SnapshotInfoV3, timestamp time.Time) *SnapshotInfoV3 {
	if len(snapshots) == 0 {
		return nil
	}
	if timestamp.IsZero() {
		return &snapshots[len(snapshots)-1]
	}
	for i := len(snapshots) - 1; i >= 0; i-- {
		if !snapshots[i].CreatedAt.After(timestamp) {
			return &snapshots[i]
		}
	}
	return nil
}

// filterWALSegmentsV3 filters WAL segments to those at or after the snapshot index
// and optionally before the timestamp.
func filterWALSegmentsV3(segments []WALSegmentInfoV3, snapshotIndex int, timestamp time.Time) []WALSegmentInfoV3 {
	var result []WALSegmentInfoV3
	for _, seg := range segments {
		if seg.Index < snapshotIndex {
			continue
		}
		if !timestamp.IsZero() && seg.CreatedAt.After(timestamp) {
			continue
		}
		result = append(result, seg)
	}
	return result
}

// downloadSnapshotV3 downloads and decompresses a v0.3.x snapshot to the destination path.
func (r *Replica) downloadSnapshotV3(ctx context.Context, client ReplicaClientV3, generation string, index int, destPath string) error {
	rc, err := client.OpenSnapshotV3(ctx, generation, index)
	if err != nil {
		return err
	}
	defer func() { _ = rc.Close() }()

	f, err := os.Create(destPath)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	if _, err := io.Copy(f, rc); err != nil {
		return err
	}
	return f.Sync()
}

// applyWALSegmentsV3 applies WAL segments to the database file.
func (r *Replica) applyWALSegmentsV3(ctx context.Context, client ReplicaClientV3, generation string, snapshotIndex int, segments []WALSegmentInfoV3, dbPath string) error {
	if len(segments) == 0 {
		return nil
	}

	// Write all WAL segments to the WAL file.
	walPath := dbPath + "-wal"
	var f *os.File
	var err error
	expectedIndex := snapshotIndex
	offset := int64(0)

	defer func() {
		if f != nil {
			_ = f.Close()
		}
	}()

	applyLastWalFile := func() error {
		if f == nil {
			return nil
		} else if err = f.Close(); err != nil {
			return err
		}
		f = nil
		if err = checkpointV3(dbPath); err != nil {
			return err
		}
		r.Logger().Debug("applied WAL index", "generation", generation, "index", expectedIndex-1, "bytes", offset)
		return nil
	}

	// Reconstruct each wal file, appending non-zero offsets, and apply them
	// to the db.
	for _, seg := range segments {
		if seg.Offset == 0 {
			// Apply the last WAL file, if any
			if err = applyLastWalFile(); err != nil {
				return err
			}
			if seg.Index != expectedIndex {
				return fmt.Errorf("missing WAL index: expected %d/0, got %d/%d", expectedIndex, seg.Index, seg.Offset)
			}
			offset = 0
			// Open a new WAL file
			if f, err = os.OpenFile(walPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644); err != nil {
				return err
			}
			expectedIndex++
		} else if seg.Offset != offset {
			return fmt.Errorf("missing WAL segment: expected %d/%d, got %d/%d", seg.Index, offset, seg.Index, seg.Offset)
		}
		if n, err := r.appendWALSegmentV3(ctx, client, generation, seg, f); err != nil {
			return fmt.Errorf("write WAL segment %d/%d: %w", seg.Index, seg.Offset, err)
		} else {
			offset += n
			r.Logger().Debug("wrote WAL segment", "generation", generation, "index", seg.Index, "offset", seg.Offset, "bytes", n)
		}
	}

	return applyLastWalFile()
}

// appendWALSegmentV3 appends the specified segment to an open WAL file f.
func (r *Replica) appendWALSegmentV3(ctx context.Context, client ReplicaClientV3, generation string, seg WALSegmentInfoV3, f *os.File) (int64, error) {
	// Download WAL segment.
	rc, err := client.OpenWALSegmentV3(ctx, generation, seg.Index, seg.Offset)
	if err != nil {
		return 0, err
	}
	defer func() { _ = rc.Close() }()

	return io.Copy(f, rc)
}

// checkpointV3 checkpoints the WAL file into the database.
func checkpointV3(dbPath string) error {
	db, err := sql.Open("sqlite", sqliteFileURI(dbPath))
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()

	_, err = db.Exec("PRAGMA wal_checkpoint(TRUNCATE)")
	return err
}

// checkIntegrity runs a SQLite integrity check on the database at dbPath.
func checkIntegrity(ctx context.Context, dbPath string, mode IntegrityCheckMode) error {
	if mode == IntegrityCheckNone {
		return nil
	}

	db, err := sql.Open("sqlite", sqliteFileURI(dbPath))
	if err != nil {
		return fmt.Errorf("open database for integrity check: %w", err)
	}
	defer func() { _ = db.Close() }()

	var pragma string
	switch mode {
	case IntegrityCheckQuick:
		pragma = "quick_check"
	case IntegrityCheckFull:
		pragma = "integrity_check"
	default:
		return fmt.Errorf("unsupported integrity check mode: %d", mode)
	}

	var result string
	if err := db.QueryRowContext(ctx, "PRAGMA "+pragma).Scan(&result); err != nil {
		return fmt.Errorf("integrity check: %w", err)
	}
	if result != "ok" {
		return fmt.Errorf("integrity check failed: %s", result)
	}

	// Clean up -shm and -wal files that SQLite may create during the PRAGMA.
	_ = os.Remove(dbPath + "-shm")
	_ = os.Remove(dbPath + "-wal")

	return nil
}

// findBestV3SnapshotForTimestamp returns the best v0.3.x snapshot for the given timestamp.
// Returns nil if no suitable snapshot exists.
func (r *Replica) findBestV3SnapshotForTimestamp(ctx context.Context, client ReplicaClientV3, timestamp time.Time) (*SnapshotInfoV3, error) {
	generations, err := client.GenerationsV3(ctx)
	if err != nil {
		return nil, fmt.Errorf("list v0.3.x generations: %w", err)
	}
	if len(generations) == 0 {
		return nil, nil
	}

	var allSnapshots []SnapshotInfoV3
	for _, gen := range generations {
		snapshots, err := client.SnapshotsV3(ctx, gen)
		if err != nil {
			return nil, fmt.Errorf("list v0.3.x snapshots for generation %s: %w", gen, err)
		}
		allSnapshots = append(allSnapshots, snapshots...)
	}

	if len(allSnapshots) == 0 {
		return nil, nil
	}

	// Sort by CreatedAt for timestamp-based selection.
	sortSnapshotsV3ByCreatedAt(allSnapshots)

	return findBestSnapshotV3(allSnapshots, timestamp), nil
}

// shouldUseV3Restore determines whether to use v0.3.x restore instead of LTX.
// Returns true if v0.3.x has a better backup for the given options.
func (r *Replica) shouldUseV3Restore(ctx context.Context, client ReplicaClientV3, timestamp time.Time) (bool, error) {
	// Get v0.3.x time bounds.
	_, v3UpdatedAt, err := r.TimeBoundsV3(ctx, client)
	if err != nil {
		return false, fmt.Errorf("get v0.3.x time bounds: %w", err)
	}

	// If no v0.3.x backups exist, use LTX without scanning all LTX levels.
	if v3UpdatedAt.IsZero() {
		return false, nil
	}

	// Get LTX time bounds.
	_, ltxUpdatedAt, err := r.TimeBounds(ctx)
	if err != nil {
		return false, fmt.Errorf("get LTX time bounds: %w", err)
	}

	// If no LTX backups exist, use v0.3.x.
	if ltxUpdatedAt.IsZero() {
		r.Logger().Debug("using v0.3.x restore (no LTX backups)")
		return true, nil
	}

	// Both formats have backups - compare based on timestamp or latest.
	if !timestamp.IsZero() {
		// With timestamp: use format with best snapshot before timestamp.
		v3Snapshot, err := r.findBestV3SnapshotForTimestamp(ctx, client, timestamp)
		if err != nil {
			return false, fmt.Errorf("find v0.3.x snapshot: %w", err)
		}

		ltxSnapshot, err := r.findBestLTXSnapshotForTimestamp(ctx, timestamp)
		if err != nil {
			return false, fmt.Errorf("find LTX snapshot: %w", err)
		}

		if v3Snapshot != nil && (ltxSnapshot == nil || v3Snapshot.CreatedAt.After(ltxSnapshot.CreatedAt)) {
			r.Logger().Debug("using v0.3.x restore (better snapshot for timestamp)",
				"v3_snapshot", v3Snapshot.CreatedAt,
				"ltx_snapshot", ltxSnapshot)
			return true, nil
		}
	} else {
		// Without timestamp: use format with most recent backup.
		if v3UpdatedAt.After(ltxUpdatedAt) {
			r.Logger().Debug("using v0.3.x restore (more recent backup)",
				"v3_updated_at", v3UpdatedAt,
				"ltx_updated_at", ltxUpdatedAt)
			return true, nil
		}
	}

	return false, nil
}

// TimeBoundsV3 returns the time bounds of v0.3.x backups.
// Returns zero times if no v0.3.x backups exist.
func (r *Replica) TimeBoundsV3(ctx context.Context, client ReplicaClientV3) (createdAt, updatedAt time.Time, err error) {
	generations, err := client.GenerationsV3(ctx)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}

	for _, gen := range generations {
		snapshots, err := client.SnapshotsV3(ctx, gen)
		if err != nil {
			return time.Time{}, time.Time{}, err
		}
		for _, snap := range snapshots {
			if createdAt.IsZero() || snap.CreatedAt.Before(createdAt) {
				createdAt = snap.CreatedAt
			}
			if updatedAt.IsZero() || snap.CreatedAt.After(updatedAt) {
				updatedAt = snap.CreatedAt
			}
		}

		segments, err := client.WALSegmentsV3(ctx, gen)
		if err != nil {
			return time.Time{}, time.Time{}, err
		}
		for _, seg := range segments {
			if createdAt.IsZero() || seg.CreatedAt.Before(createdAt) {
				createdAt = seg.CreatedAt
			}
			if updatedAt.IsZero() || seg.CreatedAt.After(updatedAt) {
				updatedAt = seg.CreatedAt
			}
		}
	}

	return createdAt, updatedAt, nil
}

// findBestLTXSnapshotForTimestamp returns the best LTX snapshot for the given timestamp.
// Returns nil if no suitable snapshot exists.
func (r *Replica) findBestLTXSnapshotForTimestamp(ctx context.Context, timestamp time.Time) (*ltx.FileInfo, error) {
	// Find snapshots at the snapshot level that are before the timestamp.
	snapshots, err := FindLTXFiles(ctx, r.Client, SnapshotLevel, true, func(info *ltx.FileInfo) (bool, error) {
		return info.CreatedAt.Before(timestamp), nil
	})
	if err != nil {
		return nil, fmt.Errorf("find LTX snapshots: %w", err)
	}
	if len(snapshots) == 0 {
		return nil, nil
	}

	// Return the latest snapshot before the timestamp (last in the sorted list).
	return snapshots[len(snapshots)-1], nil
}

// CalcRestorePlan returns a list of storage paths to restore a snapshot at the given TXID.
func CalcRestorePlan(ctx context.Context, client ReplicaClient, txID ltx.TXID, timestamp time.Time, logger *slog.Logger) ([]*ltx.FileInfo, error) {
	if txID != 0 && !timestamp.IsZero() {
		return nil, fmt.Errorf("cannot specify both TXID & timestamp to restore")
	}

	var infos ltx.FileInfoSlice
	logger = logger.With("target", txID)

	// Start with latest snapshot before target TXID or timestamp.
	// Pass useMetadata flag to enable accurate timestamp fetching for timestamp-based restore.
	var snapshot *ltx.FileInfo
	var nearestAfter ltx.TXID
	snapshotItr, err := client.LTXFiles(ctx, SnapshotLevel, 0, !timestamp.IsZero())
	if err != nil {
		return nil, err
	}
	for snapshotItr.Next() {
		info := snapshotItr.Item()
		logger.Debug("finding snapshot before target TXID or timestamp", "snapshot", info.MaxTXID)
		if txID != 0 && info.MaxTXID > txID {
			if nearestAfter == 0 || info.MaxTXID < nearestAfter {
				nearestAfter = info.MaxTXID
			}
			continue
		}
		if !timestamp.IsZero() && !info.CreatedAt.Before(timestamp) {
			continue
		}
		snapshot = info
	}
	if err := snapshotItr.Close(); err != nil {
		return nil, err
	}
	if snapshot != nil {
		logger.Debug("found snapshot before target TXID or timestamp", "snapshot", snapshot.MaxTXID)
		infos = append(infos, snapshot)
	}

	// Collect candidates across all compaction levels and pick the next file
	// from any level that extends the longest contiguous TXID range.
	const maxLevel = SnapshotLevel - 1
	startTXID := infos.MaxTXID()
	currentMax := startTXID
	if txID != 0 && currentMax >= txID {
		return infos, nil
	}

	cursors := make([]*restoreLevelCursor, 0, maxLevel+1)
	for level := maxLevel; level >= 0; level-- {
		logger.Debug("finding ltx files for level", "ltx_level", level)
		itr, err := client.LTXFiles(ctx, level, 0, !timestamp.IsZero())
		if err != nil {
			return nil, err
		}
		cursors = append(cursors, &restoreLevelCursor{
			itr: itr,
		})
	}
	defer func() {
		for _, cursor := range cursors {
			if cursor != nil {
				_ = cursor.itr.Close()
			}
		}
	}()

	for {
		var next *restoreLevelCursor
		for _, cursor := range cursors {
			if err := cursor.refresh(currentMax, txID, timestamp); err != nil {
				return nil, err
			}
			if cursor.candidate == nil {
				continue
			}
			if next == nil || restoreCandidateBetter(next.candidate, cursor.candidate) {
				next = cursor
			}
		}

		if next == nil || next.candidate == nil {
			break
		}

		if next.candidate.MaxTXID <= currentMax {
			next.candidate = nil
			continue
		}

		logger.Debug("matching LTX file for restore",
			"filename", ltx.FormatFilename(next.candidate.MinTXID, next.candidate.MaxTXID),
			"ltx_level", next.candidate.Level)
		infos = append(infos, next.candidate)
		currentMax = next.candidate.MaxTXID
		next.candidate = nil

		if txID != 0 && currentMax >= txID {
			break
		}
	}

	if len(infos) > 0 && txID == 0 {
		if err := checkRestoreContiguity(ctx, client, cursors, currentMax, timestamp); err != nil {
			return nil, err
		}
	}

	if txID != 0 && currentMax < txID {
		for _, cursor := range cursors {
			if cursor.nearestAfter != 0 && (nearestAfter == 0 || cursor.nearestAfter < nearestAfter) {
				nearestAfter = cursor.nearestAfter
			}
		}
		before, after := "none", "none"
		if currentMax != 0 {
			before = currentMax.String()
		}
		if nearestAfter != 0 {
			after = nearestAfter.String()
		}
		return nil, fmt.Errorf("txid %s unavailable (nearest covered TXIDs: before=%s, after=%s): %w", txID, before, after, ErrTxNotAvailable)
	}
	if len(infos) == 0 {
		return nil, ErrTxNotAvailable
	}

	return infos, nil
}

// checkRestoreContiguity verifies that no missing-TXID gap exists in the replica
// up to the restore target. For latest restores (timestamp.IsZero()), any remaining
// file starting past currentMax+1 is a gap. For timestamp restores, physical coverage
// is tracked separately from the selected plan (via coveredMax) so compacted files
// excluded because CreatedAt >= timestamp still bridge retained lower-level files,
// while real gaps at or before timestamp still fail.
func checkRestoreContiguity(ctx context.Context, client ReplicaClient, cursors []*restoreLevelCursor, currentMax ltx.TXID, timestamp time.Time) error {
	if timestamp.IsZero() {
		var nextGapTXID ltx.TXID
		for _, cursor := range cursors {
			if err := cursor.ensureCurrent(); err != nil {
				return err
			}
			if cursor.current == nil || cursor.current.MinTXID <= currentMax+1 {
				continue
			}
			if nextGapTXID == 0 || cursor.current.MinTXID < nextGapTXID {
				nextGapTXID = cursor.current.MinTXID
			}
		}
		if nextGapTXID != 0 {
			return fmt.Errorf("non-contiguous ltx files: have up to %s but next file starts at %s", currentMax, nextGapTXID)
		}
		return nil
	}

	var lookahead [SnapshotLevel]*restoreLevelCursor
	coveredMax := currentMax
	for _, cursor := range cursors {
		coveredMax = max(coveredMax, cursor.skippedAfterTimestampMax)
	}

	for {
		// Extend physical coverage across any contiguous or overlapping files at or
		// before timestamp. Stop each cursor as soon as CreatedAt > timestamp
		// to avoid draining future storage pages.
		for {
			advanced := false
			for _, cursor := range cursors {
				if err := cursor.ensureCurrent(); err != nil {
					return err
				}
				for cursor.current != nil &&
					cursor.current.MinTXID <= coveredMax+1 &&
					!cursor.current.CreatedAt.After(timestamp) {
					coveredMax = max(coveredMax, cursor.current.MaxTXID)
					cursor.current = nil
					advanced = true
					if err := cursor.ensureCurrent(); err != nil {
						return err
					}
				}
			}
			if !advanced {
				break
			}
		}

		canBridge := slices.ContainsFunc(cursors, func(c *restoreLevelCursor) bool {
			return c.current != nil && c.current.MinTXID <= coveredMax+1
		})
		var nextGapTXID ltx.TXID
		for _, cursor := range cursors {
			if cursor.current == nil || cursor.current.MinTXID <= coveredMax+1 {
				continue
			}
			scan := cursor
			if canBridge && cursor.current.CreatedAt.After(timestamp) {
				level := cursor.current.Level
				if lookahead[level] == nil {
					itr, err := client.LTXFiles(ctx, level, cursor.current.MinTXID, true)
					if err != nil {
						return err
					}
					defer itr.Close()
					lookahead[level] = &restoreLevelCursor{itr: itr}
				}
				scan = lookahead[level]
			}
			for {
				if err := scan.ensureCurrent(); err != nil {
					return err
				}
				if scan.current == nil || (nextGapTXID != 0 && scan.current.MinTXID >= nextGapTXID) {
					break
				}
				if scan.current.MinTXID > coveredMax+1 && !scan.current.CreatedAt.After(timestamp) {
					nextGapTXID = scan.current.MinTXID
					break
				}
				scan.current = nil
			}
		}
		if nextGapTXID == 0 {
			return nil
		}

		// Before reporting a gap at nextGapTXID, check whether future-dated
		// higher-level files (CreatedAt > timestamp, whose timestamp reflects
		// MaxTXID) bridge coveredMax+1 toward nextGapTXID.
		bridged := false
		for coveredMax+1 < nextGapTXID {
			extended := false
			for _, cursor := range cursors {
				for cursor.current != nil &&
					cursor.current.MinTXID <= coveredMax+1 &&
					coveredMax+1 < nextGapTXID {
					coveredMax = max(coveredMax, cursor.current.MaxTXID)
					cursor.current = nil
					extended = true
					bridged = true
					if err := cursor.ensureCurrent(); err != nil {
						return err
					}
				}
			}
			if !extended {
				break
			}
		}
		if !bridged {
			return fmt.Errorf("non-contiguous ltx files: have up to %s but next file starts at %s", coveredMax, nextGapTXID)
		}
	}
}

type restoreLevelCursor struct {
	nearestAfter ltx.TXID
	// skippedAfterTimestampMax tracks the highest MaxTXID among contiguous files
	// skipped solely because their CreatedAt was not before the target timestamp.
	skippedAfterTimestampMax ltx.TXID
	// itr streams LTX file infos for a single level in filename order.
	itr ltx.FileIterator
	// current holds the last item read from itr but not yet evaluated.
	current *ltx.FileInfo
	// candidate is the best eligible file at this level for the currentMax.
	candidate *ltx.FileInfo
	// done indicates the iterator has been exhausted or errored.
	done bool
}

func (c *restoreLevelCursor) refresh(currentMax, txID ltx.TXID, timestamp time.Time) error {
	// Advance the iterator until we've evaluated all files that could be
	// contiguous with currentMax. Keep the best eligible candidate.
	if c.done {
		return nil
	}
	if c.candidate != nil && c.candidate.MaxTXID <= currentMax {
		c.candidate = nil
	}

	for {
		if err := c.ensureCurrent(); err != nil {
			return err
		}
		if c.done {
			return nil
		}

		info := c.current
		if info.MinTXID > currentMax+1 {
			return nil
		}
		c.current = nil

		if info.MaxTXID <= currentMax {
			continue
		}
		if txID != 0 && info.MaxTXID > txID {
			if c.nearestAfter == 0 || info.MaxTXID < c.nearestAfter {
				c.nearestAfter = info.MaxTXID
			}
			continue
		}
		if !timestamp.IsZero() && !info.CreatedAt.Before(timestamp) {
			c.skippedAfterTimestampMax = max(c.skippedAfterTimestampMax, info.MaxTXID)
			continue
		}

		if c.candidate == nil || restoreCandidateBetter(c.candidate, info) {
			c.candidate = info
		}
	}
}

func (c *restoreLevelCursor) ensureCurrent() error {
	// Ensure current is populated with the next iterator item, or mark done.
	if c.done || c.current != nil {
		return nil
	}
	if !c.itr.Next() {
		if err := c.itr.Err(); err != nil {
			return err
		}
		c.done = true
		return nil
	}
	c.current = c.itr.Item()
	return nil
}

func restoreCandidateBetter(curr, next *ltx.FileInfo) bool {
	if next.MaxTXID != curr.MaxTXID {
		return next.MaxTXID > curr.MaxTXID
	}
	if next.MinTXID != curr.MinTXID {
		return next.MinTXID < curr.MinTXID
	}
	if next.Level != curr.Level {
		return next.Level > curr.Level
	}
	return next.CreatedAt.Before(curr.CreatedAt)
}

// TXIDPath returns the path to the TXID sidecar file for the given database path.
// Uses -txid suffix to match SQLite's naming convention for associated files (-wal, -shm).
func TXIDPath(outputPath string) string {
	return outputPath + "-txid"
}

// WriteTXIDFile atomically writes a TXID to a sidecar file at <outputPath>-txid.
// Uses temp-file + fsync + rename for crash safety.
func WriteTXIDFile(outputPath string, txid ltx.TXID) error {
	txidPath := TXIDPath(outputPath)
	tmpPath := txidPath + ".tmp"

	f, err := os.Create(tmpPath)
	if err != nil {
		return fmt.Errorf("create txid temp file: %w", err)
	}
	defer f.Close()
	defer os.Remove(tmpPath)

	if _, err := fmt.Fprintln(f, txid); err != nil {
		return fmt.Errorf("write txid: %w", err)
	}

	if err := f.Sync(); err != nil {
		return fmt.Errorf("sync txid file: %w", err)
	}

	if err := f.Close(); err != nil {
		return fmt.Errorf("close txid file: %w", err)
	}

	if err := os.Rename(tmpPath, txidPath); err != nil {
		return fmt.Errorf("rename txid file: %w", err)
	}

	if err := internal.FsyncDir(filepath.Dir(txidPath)); err != nil {
		return fmt.Errorf("sync txid dir: %w", err)
	}
	return nil
}

// ReadTXIDFile reads the TXID from a sidecar file at <outputPath>-txid.
// Returns 0, nil if the file does not exist (first run).
func ReadTXIDFile(outputPath string) (ltx.TXID, error) {
	txidPath := TXIDPath(outputPath)

	data, err := os.ReadFile(txidPath)
	if os.IsNotExist(err) {
		return 0, nil
	} else if err != nil {
		return 0, fmt.Errorf("read txid file: %w", err)
	}

	txid, err := ltx.ParseTXID(strings.TrimSpace(string(data)))
	if err != nil {
		return 0, fmt.Errorf("parse txid file: %w", err)
	}

	return txid, nil
}

// ValidationError represents a single validation issue.
type ValidationError struct {
	Level    int           // compaction level
	Type     string        // "gap", "overlap", or "unsorted"
	Message  string        // human-readable description
	PrevFile *ltx.FileInfo // previous file
	CurrFile *ltx.FileInfo // current file that caused error
}

// ValidateLevel checks LTX files at the given level are sorted and contiguous.
// Returns a slice of validation errors (empty if valid).
func (r *Replica) ValidateLevel(ctx context.Context, level int) ([]ValidationError, error) {
	itr, err := r.Client.LTXFiles(ctx, level, 0, false)
	if err != nil {
		return nil, fmt.Errorf("fetch ltx files: %w", err)
	}
	defer itr.Close()

	var errors []ValidationError
	var prevInfo *ltx.FileInfo
	var snapshot ltx.FileInfo
	var snapshotLoaded bool

	for itr.Next() {
		info := itr.Item()

		// Skip first file - nothing to compare against
		if prevInfo == nil {
			prevInfo = info
			continue
		}

		// Check for sort order: curr.MinTXID should be >= prev.MinTXID
		if info.MinTXID < prevInfo.MinTXID {
			errors = append(errors, ValidationError{
				Level:    level,
				Type:     "unsorted",
				Message:  fmt.Sprintf("files out of order: curr.MinTXID=%s < prev.MinTXID=%s", info.MinTXID, prevInfo.MinTXID),
				PrevFile: prevInfo,
				CurrFile: info,
			})
			prevInfo = info
			continue
		}

		// Check for TXID contiguity: prev.MaxTXID + 1 should equal curr.MinTXID
		expectedMinTXID := prevInfo.MaxTXID + 1
		if info.MinTXID != expectedMinTXID {
			if info.MinTXID > expectedMinTXID {
				if !snapshotLoaded {
					snapshot, err = r.MaxLTXFileInfo(ctx, SnapshotLevel)
					if err != nil {
						return nil, fmt.Errorf("snapshot baseline: %w", err)
					}
					snapshotLoaded = true
				}
				if snapshot.MaxTXID >= info.MinTXID-1 {
					prevInfo = info
					continue
				}
				errors = append(errors, ValidationError{
					Level:    level,
					Type:     "gap",
					Message:  fmt.Sprintf("TXID gap: prev.MaxTXID=%s, curr.MinTXID=%s (expected %s)", prevInfo.MaxTXID, info.MinTXID, expectedMinTXID),
					PrevFile: prevInfo,
					CurrFile: info,
				})
			} else {
				errors = append(errors, ValidationError{
					Level:    level,
					Type:     "overlap",
					Message:  fmt.Sprintf("TXID overlap: prev.MaxTXID=%s, curr.MinTXID=%s", prevInfo.MaxTXID, info.MinTXID),
					PrevFile: prevInfo,
					CurrFile: info,
				})
			}
		}

		prevInfo = info
	}

	if err := itr.Close(); err != nil {
		return nil, fmt.Errorf("close iterator: %w", err)
	}

	return errors, nil
}
