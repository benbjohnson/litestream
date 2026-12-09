package litestream

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream/internal"
)

// ErrRecoveryRequired is returned when local replication state is missing,
// rolled back, or reset and continuing to write to the existing replica
// destination could collide with an in-flight upload from a prior writer.
// Operators must recover by publishing a verified full baseline to a newly
// allocated, exclusive destination while leaving the old destination read-only
// for restores.
var ErrRecoveryRequired = errors.New("replica recovery required")

// RecoveryRequiredError provides structured details when publication to a
// replica destination is fenced closed due to ambiguous local metadata.
type RecoveryRequiredError struct {
	Reason      string
	Destination string
	LocalTXID   ltx.TXID
	RemoteTXID  ltx.TXID
	Hint        string
}

func (e *RecoveryRequiredError) Error() string {
	var b strings.Builder
	b.WriteString(ErrRecoveryRequired.Error())
	if e.Reason != "" {
		b.WriteString(": ")
		b.WriteString(e.Reason)
	}
	if e.Destination != "" {
		b.WriteString(" (destination=")
		b.WriteString(e.Destination)
		if e.LocalTXID > 0 || e.RemoteTXID > 0 {
			fmt.Fprintf(&b, ", local_txid=%s, remote_txid=%s", e.LocalTXID, e.RemoteTXID)
		}
		b.WriteString(")")
	} else if e.LocalTXID > 0 || e.RemoteTXID > 0 {
		fmt.Fprintf(&b, " (local_txid=%s, remote_txid=%s)", e.LocalTXID, e.RemoteTXID)
	}
	return b.String()
}

func (e *RecoveryRequiredError) Unwrap() error { return ErrRecoveryRequired }

const (
	replicaBindingVersion             = 1
	replicaBindingFilename            = "replica-binding.json"
	replicaBindingStatePendingInit    = "pending_init"
	replicaBindingStatePendingCutover = "pending_cutover"
	replicaBindingStateActive         = "active"
	replicaBindingStateRecovery       = "recovery_required"

	// SQLite _litestream_seq row ID used to persist the highest L0 TXID whose
	// upload returned an ambiguous error. Because this lives inside the SQLite
	// database rather than metaPath, it survives local metadata rollback.
	litestreamSeqFailedUploadRowID = 2

	// SQLite _litestream_seq row ID marking that this database has been
	// activated under v0.5.x LTX replication. Once set, a leftover v0.3.x
	// generations/ directory can never re-trigger legacy upgrade admission.
	litestreamSeqV5ActivatedRowID = 3

	defaultRecoveryHint = "Local replication metadata is ambiguous for this destination. " +
		"Keep the old destination read-only for restores and recover by publishing a verified " +
		"baseline to a newly allocated, exclusive destination."
)

// replicaTarget is an immutable snapshot of an opened DB's replica publication
// target. Once created at DB.Open() or RecoverToNewDestination(), its fields
// are never mutated; runtime reads use atomic.Pointer[replicaTarget] so
// external writes to config-time exported fields cannot race with or redirect
// an active writer.
type replicaTarget struct {
	client        ReplicaClient
	destinationID string
	bindingID     string
}

type replicaBinding struct {
	Version              int      `json:"version"`
	BindingID            string   `json:"binding_id"`
	Destination          string   `json:"destination"`
	PreviousDestinations []string `json:"previous_destinations,omitempty"`
	State                string   `json:"state"`
	HasLocalLTX          bool     `json:"has_local_ltx,omitempty"`
	Reason               string   `json:"reason,omitempty"`
}

// RecoveryCutoverOptions configures recovery to a newly allocated, exclusive
// replica destination.
type RecoveryCutoverOptions struct {
	// Client is the ReplicaClient for the newly allocated, exclusive destination.
	// It must target a distinct, non-overlapping destination from the fenced replica.
	Client ReplicaClient

	// DestinationID optionally overrides the destination identifier recorded
	// in the local replica binding when Client does not expose a physical path.
	DestinationID string
}

// RecoveryCutoverResult reports the verified baseline published to the new destination.
type RecoveryCutoverResult struct {
	Destination string
	BindingID   string
	BaselinePos ltx.Pos
	L0FileInfo  *ltx.FileInfo
}

// remoteOpGate drains in-flight remote operations (sync, compaction, snapshot,
// retention) before a recovery cutover swaps replica clients or clears local
// state, preventing an old operation from deleting or mutating the new target.
type remoteOpGate struct {
	mu       sync.Mutex
	cond     *sync.Cond
	active   int
	draining bool
	epoch    uint64
}

type opGateCtxKey struct{}

func withOpGateHeld(ctx context.Context) context.Context {
	return context.WithValue(ctx, opGateCtxKey{}, true)
}

func isOpGateHeld(ctx context.Context) bool {
	v, _ := ctx.Value(opGateCtxKey{}).(bool)
	return v
}

func (g *remoteOpGate) initLocked() {
	if g.cond == nil {
		g.cond = sync.NewCond(&g.mu)
	}
}

// acquire enters a remote operation on the current epoch. If a cutover is
// draining, it returns ErrRecoveryRequired so callers fail closed instead of
// mutating across a destination transition. Re-entrant calls (marked via
// withOpGateHeld) succeed without double-counting.
func (g *remoteOpGate) acquire(ctx context.Context) (epoch uint64, release func(), err error) {
	if isOpGateHeld(ctx) {
		g.mu.Lock()
		epoch = g.epoch
		g.mu.Unlock()
		return epoch, func() {}, nil
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	if g.draining {
		return 0, nil, &RecoveryRequiredError{
			Reason: "recovery cutover in progress",
			Hint:   defaultRecoveryHint,
		}
	}
	g.active++
	epoch = g.epoch
	released := false
	return epoch, func() {
		g.mu.Lock()
		if !released {
			released = true
			g.active--
			if g.active == 0 && g.cond != nil {
				g.cond.Broadcast()
			}
		}
		g.mu.Unlock()
	}, nil
}

// beginDrain blocks new remote operations, bumps the epoch, and waits until all
// active operations on the previous epoch have finished or ctx is cancelled.
func (g *remoteOpGate) beginDrain(ctx context.Context) (func(), error) {
	g.mu.Lock()
	g.initLocked()
	if g.draining {
		g.mu.Unlock()
		return nil, &RecoveryRequiredError{
			Reason: "recovery cutover or reset already draining",
			Hint:   defaultRecoveryHint,
		}
	}
	g.draining = true
	g.epoch++

	stopWake := context.AfterFunc(ctx, func() {
		g.mu.Lock()
		if g.cond != nil {
			g.cond.Broadcast()
		}
		g.mu.Unlock()
	})

	for g.active > 0 && ctx.Err() == nil {
		g.cond.Wait()
	}
	aborted := g.active > 0 && ctx.Err() != nil
	if aborted {
		g.draining = false
		if g.cond != nil {
			g.cond.Broadcast()
		}
		g.mu.Unlock()
		stopWake()
		return nil, context.Cause(ctx)
	}
	g.mu.Unlock()
	stopWake()

	done := false
	return func() {
		g.mu.Lock()
		if !done {
			done = true
			g.draining = false
			if g.cond != nil {
				g.cond.Broadcast()
			}
		}
		g.mu.Unlock()
	}, nil
}

func newBindingID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate binding id: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// replicaDestinationID derives a canonical, credential-free destination
// identifier. Physical filesystem paths (Path() string) take precedence over
// caller-supplied labels so overlap checks cannot be bypassed with an alias.
func replicaDestinationID(explicit string, client ReplicaClient) string {
	if client != nil {
		if p, ok := client.(interface{ Path() string }); ok {
			if pth := p.Path(); pth != "" {
				return client.Type() + ":" + normalizeFileDestinationPath(pth)
			}
		}
		if di, ok := client.(interface{ DestinationID() string }); ok {
			if id := di.DestinationID(); id != "" {
				return sanitizeDestinationID(id)
			}
		}
	}
	if explicit != "" {
		return sanitizeDestinationID(explicit)
	}
	if client == nil {
		return ""
	}
	return client.Type()
}

func sanitizeDestinationID(raw string) string {
	if strings.HasPrefix(raw, "file:") {
		return "file:" + normalizeFileDestinationPath(strings.TrimPrefix(raw, "file:"))
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" {
		return raw
	}
	u.User = nil // Never persist or log credentials.
	u.RawQuery = ""
	u.Fragment = ""
	u.Scheme = strings.ToLower(u.Scheme)
	u.Host = strings.ToLower(u.Host)
	if u.Path != "" {
		u.Path = path.Clean("/" + strings.TrimPrefix(u.Path, "/"))
		if u.Path == "/" {
			u.Path = ""
		}
	}
	return u.String()
}

func destinationsOverlap(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	a = sanitizeDestinationID(a)
	b = sanitizeDestinationID(b)
	if a == b {
		return true
	}

	if strings.HasPrefix(a, "file:") && strings.HasPrefix(b, "file:") {
		pa := normalizeFileDestinationPath(strings.TrimPrefix(a, "file:"))
		pb := normalizeFileDestinationPath(strings.TrimPrefix(b, "file:"))
		return filePathsOverlap(pa, pb)
	}

	ua, errA := url.Parse(a)
	ub, errB := url.Parse(b)
	if errA == nil && errB == nil && ua.Scheme != "" && ua.Scheme == ub.Scheme && strings.EqualFold(ua.Host, ub.Host) {
		pa := path.Clean("/" + strings.TrimPrefix(ua.Path, "/"))
		pb := path.Clean("/" + strings.TrimPrefix(ub.Path, "/"))
		return urlPathsOverlap(pa, pb)
	}

	return false
}

func normalizeFileDestinationPath(p string) string {
	cleaned := filepath.Clean(p)
	if abs, err := filepath.Abs(cleaned); err == nil {
		cleaned = abs
	}
	// Resolve symlinks on the longest existing ancestor so non-existent child
	// paths (e.g. /var/... vs /private/var/... on macOS) normalize identically.
	cur := cleaned
	var tail []string
	for {
		if eval, err := filepath.EvalSymlinks(cur); err == nil {
			for i := len(tail) - 1; i >= 0; i-- {
				eval = filepath.Join(eval, tail[i])
			}
			return filepath.Clean(eval)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return cleaned
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

func filePathsOverlap(a, b string) bool {
	if a == b {
		return true
	}
	if rel, err := filepath.Rel(a, b); err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return true
	}
	if rel, err := filepath.Rel(b, a); err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return true
	}
	return false
}

func urlPathsOverlap(a, b string) bool {
	if a == b || a == "/" || b == "/" {
		return true
	}
	return strings.HasPrefix(b, a+"/") || strings.HasPrefix(a, b+"/")
}

func appendUniqueDest(dst []string, v string) []string {
	if v == "" || slices.Contains(dst, v) {
		return dst
	}
	return append(dst, v)
}

func (db *DB) replicaBindingPath() string {
	return filepath.Join(db.metaPath, replicaBindingFilename)
}

// isLegacyV3UpgradeDir reports whether db.metaPath contains v0.3.x generations/
// metadata and no v0.5.x ltx/ directory yet.
func (db *DB) isLegacyV3UpgradeDir() bool {
	genInfo, err := os.Stat(filepath.Join(db.metaPath, "generations"))
	if err != nil || !genInfo.IsDir() {
		return false
	}
	if _, err := os.Stat(db.LTXDir()); !os.IsNotExist(err) {
		return false
	}
	return true
}

func (db *DB) initActiveTarget() {
	if db.Replica == nil || db.Replica.Client == nil {
		return
	}
	client := db.Replica.Client
	dest := replicaDestinationID(db.Replica.DestinationID(), client)
	db.activeTarget.Store(&replicaTarget{
		client:        client,
		destinationID: dest,
	})
	db.Replica.setActiveClient(client)
	db.compactor.setClient(client)
}

func (db *DB) currentTarget() *replicaTarget {
	if t := db.activeTarget.Load(); t != nil {
		return t
	}
	if db.Replica == nil {
		return nil
	}
	client := db.Replica.client()
	if client == nil {
		return nil
	}
	return &replicaTarget{
		client:        client,
		destinationID: replicaDestinationID(db.Replica.DestinationID(), client),
	}
}

func (db *DB) currentDestinationID() string {
	if t := db.currentTarget(); t != nil {
		return t.destinationID
	}
	return ""
}

var errCorruptReplicaBinding = errors.New("corrupt replica binding")

func readReplicaBinding(p string) (*replicaBinding, error) {
	data, err := os.ReadFile(p)
	if err != nil {
		return nil, err
	}
	var b replicaBinding
	if err := json.Unmarshal(data, &b); err != nil {
		return nil, fmt.Errorf("%w: decode replica binding: %w", errCorruptReplicaBinding, err)
	}
	if b.Version != replicaBindingVersion {
		return nil, fmt.Errorf("%w: unsupported replica binding version: %d", errCorruptReplicaBinding, b.Version)
	}
	return &b, nil
}

func writeReplicaBindingAtomic(p string, b *replicaBinding, dirInfo os.FileInfo) error {
	_, err := writeReplicaBindingAtomicStatus(p, b, dirInfo)
	return err
}

// writeReplicaBindingAtomicStatus writes b atomically and reports whether the
// rename step succeeded (so callers can distinguish a clean pre-rename abort
// from an ambiguous post-rename directory-sync failure).
func writeReplicaBindingAtomicStatus(p string, b *replicaBinding, dirInfo os.FileInfo) (renamed bool, err error) {
	dir := filepath.Dir(p)
	if err := internal.MkdirAll(dir, dirInfo); err != nil {
		return false, fmt.Errorf("create binding directory: %w", err)
	}

	data, err := json.MarshalIndent(b, "", "  ")
	if err != nil {
		return false, fmt.Errorf("marshal replica binding: %w", err)
	}
	data = append(data, '\n')

	tmpFile, err := os.CreateTemp(dir, "."+replicaBindingFilename+".tmp-*")
	if err != nil {
		return false, fmt.Errorf("create temp binding file: %w", err)
	}
	tmpPath := tmpFile.Name()
	defer func() {
		if tmpFile != nil {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmpFile.Write(data); err != nil {
		return false, fmt.Errorf("write temp binding file: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		return false, fmt.Errorf("sync temp binding file: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return false, fmt.Errorf("close temp binding file: %w", err)
	}
	tmpFile = nil

	if err := os.Rename(tmpPath, p); err != nil {
		_ = os.Remove(tmpPath)
		return false, fmt.Errorf("rename binding file: %w", err)
	}

	if err := syncDirIfSupported(dir); err != nil {
		return true, fmt.Errorf("sync binding directory: %w", err)
	}
	return true, nil
}

func syncDirIfSupported(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil && !errors.Is(syncErr, syscall.EINVAL) && !errors.Is(syncErr, syscall.EBADF) && !errors.Is(syncErr, syscall.EROFS) {
		return syncErr
	}
	return closeErr
}

// RecoveryRequired returns the active RecoveryRequiredError if publication to
// the configured replica destination has been fenced closed, or nil otherwise.
func (db *DB) RecoveryRequired() *RecoveryRequiredError {
	db.bindingMu.Lock()
	defer db.bindingMu.Unlock()
	if db.recoveryErr == nil {
		return nil
	}
	cp := *db.recoveryErr
	return &cp
}

func (db *DB) newRecoveryRequiredError(reason, dest string, localTXID, remoteTXID ltx.TXID) *RecoveryRequiredError {
	return &RecoveryRequiredError{
		Reason:      reason,
		Destination: dest,
		LocalTXID:   localTXID,
		RemoteTXID:  remoteTXID,
		Hint:        defaultRecoveryHint,
	}
}

// fenceRecoveryWithReason acquires db.bindingMu and fences the DB closed.
func (db *DB) fenceRecoveryWithReason(reason string, localTXID, remoteTXID ltx.TXID) error {
	db.bindingMu.Lock()
	defer db.bindingMu.Unlock()
	dest := db.currentDestinationID()
	if dest == "" && db.binding != nil {
		dest = db.binding.Destination
	}
	return db.fenceRecoveryLocked(db.newRecoveryRequiredError(reason, dest, localTXID, remoteTXID))
}

// fenceRecoveryLocked marks the DB as requiring recovery and persists the
// fenced state to replica-binding.json. Preserves the original bound
// destination and any previous destinations so overlap checks remain intact.
// Caller must hold db.bindingMu and must never acquire db.mu.
func (db *DB) fenceRecoveryLocked(err *RecoveryRequiredError) error {
	db.recoveryErr = err
	db.bindingVerified = true
	db.startupVerified.Store(false)

	var (
		bindingID   string
		dest        string
		prevDests   []string
		hasLocalLTX bool
	)
	if db.binding != nil {
		bindingID = db.binding.BindingID
		dest = db.binding.Destination
		prevDests = slices.Clone(db.binding.PreviousDestinations)
		hasLocalLTX = db.binding.HasLocalLTX
	}
	if dest == "" {
		dest = err.Destination
	}
	if dest == "" {
		dest = db.currentDestinationID()
	}
	if err.Destination != "" && err.Destination != dest {
		prevDests = appendUniqueDest(prevDests, err.Destination)
	}

	b := &replicaBinding{
		Version:              replicaBindingVersion,
		BindingID:            bindingID,
		Destination:          dest,
		PreviousDestinations: prevDests,
		State:                replicaBindingStateRecovery,
		HasLocalLTX:          hasLocalLTX,
		Reason:               err.Reason,
	}
	db.binding = b

	if db.metaPath != "" {
		if writeErr := writeReplicaBindingAtomic(db.replicaBindingPath(), b, db.dirInfo); writeErr != nil {
			return writeErr
		}
	}
	return nil
}

// recordFailedUploadTXID persists the TXID of an ambiguous/failed L0 upload in
// SQLite's _litestream_seq table (row id=2) so that rolling back local metaPath
// to an earlier TXID while that upload is still in flight is detected on restart.
func (db *DB) recordFailedUploadTXID(ctx context.Context, txID ltx.TXID) error {
	sqlDB := db.sqlDBPtr.Load()
	if sqlDB == nil || txID == 0 {
		return nil
	}
	_, err := sqlDB.ExecContext(context.WithoutCancel(ctx),
		`INSERT INTO _litestream_seq (id, seq) VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET seq = MAX(seq, excluded.seq)`,
		litestreamSeqFailedUploadRowID, uint64(txID))
	return err
}

func (db *DB) readFailedUploadTXID(ctx context.Context) (ltx.TXID, error) {
	sqlDB := db.sqlDBPtr.Load()
	if sqlDB == nil {
		return 0, nil
	}
	var seq uint64
	err := sqlDB.QueryRowContext(ctx,
		`SELECT COALESCE((SELECT seq FROM _litestream_seq WHERE id = ?), 0)`,
		litestreamSeqFailedUploadRowID).Scan(&seq)
	if err != nil {
		return 0, err
	}
	return ltx.TXID(seq), nil
}

func (db *DB) clearFailedUploadTXID(ctx context.Context) error {
	sqlDB := db.sqlDBPtr.Load()
	if sqlDB == nil {
		return nil
	}
	_, err := sqlDB.ExecContext(ctx, `DELETE FROM _litestream_seq WHERE id = ?`, litestreamSeqFailedUploadRowID)
	return err
}

func (db *DB) recordV5Activated(ctx context.Context) error {
	sqlDB := db.sqlDBPtr.Load()
	if sqlDB == nil {
		return nil
	}
	_, err := sqlDB.ExecContext(context.WithoutCancel(ctx),
		`INSERT INTO _litestream_seq (id, seq) VALUES (?, 1) ON CONFLICT (id) DO UPDATE SET seq = 1`,
		litestreamSeqV5ActivatedRowID)
	return err
}

func (db *DB) hasV5Activated(ctx context.Context) (bool, error) {
	sqlDB := db.sqlDBPtr.Load()
	if sqlDB == nil {
		return false, nil
	}
	var count int
	err := sqlDB.QueryRowContext(ctx,
		`SELECT COUNT(1) FROM _litestream_seq WHERE id = ?`,
		litestreamSeqV5ActivatedRowID).Scan(&count)
	if err != nil {
		return false, err
	}
	return count > 0, nil
}

// evaluateLocalBinding inspects local SQLite initialization history and the
// persisted replica-binding.json during initLocal(), before _litestream_seq is
// created and before any background workers can mutate remote storage.
func (db *DB) evaluateLocalBinding(ctx context.Context, hasLitestreamSeq bool) error {
	db.bindingMu.Lock()
	defer db.bindingMu.Unlock()

	currentDest := db.currentDestinationID()
	_, maxLocalTXID, err := db.MaxLTX()
	if err != nil {
		return fmt.Errorf("read local LTX files: %w", err)
	}

	b, err := readReplicaBinding(db.replicaBindingPath())
	if err != nil {
		if errors.Is(err, errCorruptReplicaBinding) {
			_ = db.fenceRecoveryLocked(db.newRecoveryRequiredError(
				fmt.Sprintf("replica binding metadata unreadable: %v", err),
				currentDest,
				maxLocalTXID,
				0,
			))
			return nil
		}
		if !os.IsNotExist(err) {
			return fmt.Errorf("read replica binding: %w", err)
		}

		// No binding file exists on disk.
		// Allow an in-place v0.3.x -> v0.5.x upgrade ONLY when local v0.3.x
		// generations/ metadata exists, no local ltx/ directory exists, AND
		// SQLite has never been marked as v0.5.x-activated (row id=3).
		allowV3Upgrade := false
		if hasLitestreamSeq && db.isLegacyV3UpgradeDir() {
			v5Activated, checkErr := db.hasV5Activated(ctx)
			if checkErr != nil {
				return fmt.Errorf("check v5 activation marker: %w", checkErr)
			}
			allowV3Upgrade = !v5Activated
		}
		if hasLitestreamSeq && !allowV3Upgrade {
			_ = db.fenceRecoveryLocked(db.newRecoveryRequiredError(
				"local metadata missing for previously initialized database",
				currentDest,
				maxLocalTXID,
				0,
			))
			return nil
		}
		if maxLocalTXID > 0 {
			_ = db.fenceRecoveryLocked(db.newRecoveryRequiredError(
				"local LTX files present without replica binding",
				currentDest,
				maxLocalTXID,
				0,
			))
			return nil
		}

		// Brand-new database with no prior Litestream metadata: create a
		// pending_init binding BEFORE _litestream_seq is created so a crash
		// between them cleanly resumes pending_init rather than false-fencing.
		id, err := newBindingID()
		if err != nil {
			return err
		}
		next := &replicaBinding{
			Version:     replicaBindingVersion,
			BindingID:   id,
			Destination: currentDest,
			State:       replicaBindingStatePendingInit,
		}
		if err := writeReplicaBindingAtomic(db.replicaBindingPath(), next, db.dirInfo); err != nil {
			return fmt.Errorf("persist initial replica binding: %w", err)
		}
		db.binding = next
		db.recoveryErr = nil
		db.bindingVerified = false
		return nil
	}

	// Binding file exists on disk.
	db.binding = b
	switch b.State {
	case replicaBindingStateRecovery:
		reason := b.Reason
		if reason == "" {
			reason = "local replication state was previously invalidated"
		}
		dest := b.Destination
		if dest == "" {
			dest = currentDest
		}
		_ = db.fenceRecoveryLocked(db.newRecoveryRequiredError(reason, dest, maxLocalTXID, 0))
		return nil

	case replicaBindingStatePendingCutover:
		dest := b.Destination
		if dest == "" {
			dest = currentDest
		}
		_ = db.fenceRecoveryLocked(db.newRecoveryRequiredError(
			"interrupted recovery cutover; allocate a new exclusive destination",
			dest,
			maxLocalTXID,
			0,
		))
		return nil

	case replicaBindingStateActive:
		if b.Destination != "" && currentDest != "" && b.Destination != currentDest {
			_ = db.fenceRecoveryLocked(db.newRecoveryRequiredError(
				fmt.Sprintf("replica destination %q does not match bound destination %q", currentDest, b.Destination),
				currentDest,
				maxLocalTXID,
				0,
			))
			return nil
		}
		if b.HasLocalLTX && maxLocalTXID == 0 {
			_ = db.fenceRecoveryLocked(db.newRecoveryRequiredError(
				"local LTX files missing for active replica binding",
				currentDest,
				0,
				0,
			))
			return nil
		}
		db.recoveryErr = nil
		db.bindingVerified = false
		return nil

	case replicaBindingStatePendingInit:
		if maxLocalTXID > 0 {
			_ = db.fenceRecoveryLocked(db.newRecoveryRequiredError(
				"local LTX files present before replica binding activation",
				currentDest,
				maxLocalTXID,
				0,
			))
			return nil
		}
		db.recoveryErr = nil
		db.bindingVerified = false
		return nil

	default:
		_ = db.fenceRecoveryLocked(db.newRecoveryRequiredError(
			fmt.Sprintf("unknown replica binding state %q", b.State),
			currentDest,
			maxLocalTXID,
			0,
		))
		return nil
	}
}

// ensurePublicationAllowed verifies that this DB is authorized to mutate its
// configured replica destination. It is called by all mutating paths (sync,
// upload, compaction, snapshot, retention, status) before touching remote state.
func (db *DB) ensurePublicationAllowed(ctx context.Context) error {
	_, err := db.admitPublicationClient(ctx)
	return err
}

// admitPublicationClient atomically loads the immutable active replica target,
// verifies it against the active destination binding, and returns that exact
// ReplicaClient instance so callers perform I/O on the exact client that passed
// admission (preventing TOCTOU client swaps and external field-mutation races).
func (db *DB) admitPublicationClient(ctx context.Context) (ReplicaClient, error) {
	db.bindingMu.Lock()
	defer db.bindingMu.Unlock()

	if db.recoveryErr != nil {
		return nil, db.recoveryErr
	}
	target := db.currentTarget()
	if target == nil || target.client == nil {
		return nil, nil
	}

	if db.bindingVerified {
		if db.binding != nil && db.binding.Destination != "" && target.destinationID != "" && target.destinationID != db.binding.Destination {
			_ = db.fenceRecoveryLocked(db.newRecoveryRequiredError(
				fmt.Sprintf("replica destination %q changed underneath active binding %q", target.destinationID, db.binding.Destination),
				target.destinationID,
				0,
				0,
			))
			return nil, db.recoveryErr
		}
		return target.client, nil
	}

	if err := db.verifyReplicaBindingLocked(ctx, target); err != nil {
		return nil, err
	}
	return target.client, nil
}

func (db *DB) verifyReplicaBindingLocked(ctx context.Context, target *replicaTarget) error {
	currentDest := target.destinationID
	client := target.client

	// Never grant publication/deletion authority before local SQLite
	// initialization has attached to the database (so watermark checks in
	// _litestream_seq cannot be bypassed by a nil handle).
	if db.sqlDBPtr.Load() == nil {
		return &DBNotReadyError{Reason: "database not initialized"}
	}

	// If initLocal has not yet loaded a binding (e.g., method was called before
	// Open), inspect on-disk binding state.
	if db.binding == nil {
		b, err := readReplicaBinding(db.replicaBindingPath())
		if err == nil {
			db.binding = b
			if b.State == replicaBindingStateRecovery || b.State == replicaBindingStatePendingCutover {
				reason := b.Reason
				if reason == "" {
					reason = "local replication state was previously invalidated"
				}
				_ = db.fenceRecoveryLocked(db.newRecoveryRequiredError(reason, currentDest, 0, 0))
				return db.recoveryErr
			}
		} else if errors.Is(err, errCorruptReplicaBinding) {
			_ = db.fenceRecoveryLocked(db.newRecoveryRequiredError(
				fmt.Sprintf("replica binding metadata unreadable: %v", err),
				currentDest,
				0,
				0,
			))
			return db.recoveryErr
		} else if !os.IsNotExist(err) {
			return fmt.Errorf("read replica binding: %w", err)
		} else {
			// Never grant publication/deletion authority before local DB
			// initialization has established a binding.
			return &DBNotReadyError{Reason: "database not initialized"}
		}
	}

	if db.binding.State == replicaBindingStateRecovery || db.binding.State == replicaBindingStatePendingCutover {
		reason := db.binding.Reason
		if reason == "" {
			reason = "local replication state was previously invalidated"
		}
		_ = db.fenceRecoveryLocked(db.newRecoveryRequiredError(reason, currentDest, 0, 0))
		return db.recoveryErr
	}

	if db.binding.State == replicaBindingStateActive && db.binding.Destination != "" && currentDest != "" && db.binding.Destination != currentDest {
		_ = db.fenceRecoveryLocked(db.newRecoveryRequiredError(
			fmt.Sprintf("replica destination %q does not match bound destination %q", currentDest, db.binding.Destination),
			currentDest,
			0,
			0,
		))
		return db.recoveryErr
	}

	dbPos, err := db.Pos()
	if err != nil {
		return fmt.Errorf("get database position: %w", err)
	}

	if db.binding.HasLocalLTX && dbPos.TXID == 0 {
		_ = db.fenceRecoveryLocked(db.newRecoveryRequiredError(
			"local LTX files missing for active replica binding",
			currentDest,
			0,
			0,
		))
		return db.recoveryErr
	}

	// Check whether a previously attempted/failed upload recorded in SQLite
	// exceeds local metadata (detects metaPath rollback even when the timed-out
	// upload has not yet landed on the remote destination).
	if failedTXID, err := db.readFailedUploadTXID(ctx); err != nil {
		return fmt.Errorf("read failed upload watermark: %w", err)
	} else if failedTXID > dbPos.TXID {
		_ = db.fenceRecoveryLocked(db.newRecoveryRequiredError(
			fmt.Sprintf("local metadata rolled back below previously attempted upload txid %s", failedTXID),
			currentDest,
			dbPos.TXID,
			failedTXID,
		))
		return db.recoveryErr
	}

	remoteMaxTXID, err := db.remoteMaxTXIDAcrossLevels(ctx, client)
	if err != nil {
		return fmt.Errorf("inspect remote replica position: %w", err)
	}

	switch db.binding.State {
	case replicaBindingStatePendingInit:
		if remoteMaxTXID > 0 {
			_ = db.fenceRecoveryLocked(db.newRecoveryRequiredError(
				"replica destination already contains backup data for uninitialized database",
				currentDest,
				dbPos.TXID,
				remoteMaxTXID,
			))
			return db.recoveryErr
		}
		// If this activation upgraded a v0.3.x generations/ directory, record
		// the one-way v0.5.x marker in SQLite so a leftover generations/ dir
		// can never re-admit the DB after later meta loss or cutover.
		if db.isLegacyV3UpgradeDir() {
			if err := db.recordV5Activated(ctx); err != nil {
				return fmt.Errorf("record v5 upgrade activation marker: %w", err)
			}
		}
		next := *db.binding
		next.State = replicaBindingStateActive
		if currentDest != "" {
			next.Destination = currentDest
		}
		if err := writeReplicaBindingAtomic(db.replicaBindingPath(), &next, db.dirInfo); err != nil {
			return fmt.Errorf("activate replica binding: %w", err)
		}
		db.binding = &next
		db.bindingVerified = true
		return nil

	case replicaBindingStateActive:
		if remoteMaxTXID > dbPos.TXID {
			_ = db.fenceRecoveryLocked(db.newRecoveryRequiredError(
				"local metadata is behind replica destination",
				currentDest,
				dbPos.TXID,
				remoteMaxTXID,
			))
			return db.recoveryErr
		}
		db.bindingVerified = true
		return nil

	default:
		_ = db.fenceRecoveryLocked(db.newRecoveryRequiredError(
			fmt.Sprintf("unknown replica binding state %q", db.binding.State),
			currentDest,
			dbPos.TXID,
			remoteMaxTXID,
		))
		return db.recoveryErr
	}
}

// markLocalLTXCreated records in replica-binding.json that this DB has created
// local LTX files for the active destination. Persisted atomically before the
// in-memory binding is updated so persistence errors are never skipped on retry.
func (db *DB) markLocalLTXCreated() error {
	db.bindingMu.Lock()
	defer db.bindingMu.Unlock()

	if db.binding == nil || db.binding.HasLocalLTX {
		return nil
	}
	if db.binding.State != replicaBindingStateActive {
		return nil
	}

	next := *db.binding
	next.HasLocalLTX = true
	if err := writeReplicaBindingAtomic(db.replicaBindingPath(), &next, db.dirInfo); err != nil {
		return fmt.Errorf("persist local LTX marker in replica binding: %w", err)
	}
	db.binding = &next
	return nil
}

func (db *DB) remoteMaxTXIDAcrossLevels(ctx context.Context, client ReplicaClient) (ltx.TXID, error) {
	var maxTXID ltx.TXID
	for level := 0; level <= SnapshotLevel; level++ {
		var info ltx.FileInfo
		var err error
		if level == 1 {
			info, err = db.MaxLTXFileInfo(withOpGateHeld(ctx), 1)
		} else {
			itr, listErr := client.LTXFiles(ctx, level, 0, false)
			if listErr != nil {
				return 0, fmt.Errorf("list L%d files: %w", level, listErr)
			}
			for itr.Next() {
				if item := itr.Item(); item.MaxTXID > info.MaxTXID {
					info = *item
				}
			}
			err = errors.Join(itr.Err(), itr.Close())
		}
		if err != nil {
			return 0, fmt.Errorf("list L%d files: %w", level, err)
		}
		if info.MaxTXID > maxTXID {
			maxTXID = info.MaxTXID
		}
	}
	return maxTXID, nil
}

func remoteMaxTXIDAcrossLevels(ctx context.Context, client ReplicaClient) (ltx.TXID, error) {
	var maxTXID ltx.TXID
	for level := 0; level <= SnapshotLevel; level++ {
		itr, err := client.LTXFiles(ctx, level, 0, false)
		if err != nil {
			return 0, fmt.Errorf("list L%d files: %w", level, err)
		}
		for itr.Next() {
			if info := itr.Item(); info.MaxTXID > maxTXID {
				maxTXID = info.MaxTXID
			}
		}
		if err := errors.Join(itr.Err(), itr.Close()); err != nil {
			return 0, fmt.Errorf("iterate L%d files: %w", level, err)
		}
	}
	return maxTXID, nil
}

// RecoverToNewDestination publishes a verified full baseline of the authoritative
// local SQLite database to a newly allocated, exclusive replica destination,
// leaving the previous destination intact and untouched for restores.
func (db *DB) RecoverToNewDestination(ctx context.Context, opt RecoveryCutoverOptions) (*RecoveryCutoverResult, error) {
	if opt.Client == nil {
		return nil, fmt.Errorf("recovery destination client required")
	}

	// Serialize competing cutovers.
	db.cutoverMu.Lock()
	defer db.cutoverMu.Unlock()

	newDest := replicaDestinationID(opt.DestinationID, opt.Client)
	if newDest == "" {
		return nil, fmt.Errorf("recovery destination identifier required")
	}

	// Validate new destination against all known prior/current destinations.
	// Load any persisted binding from disk first if this handle has not yet
	// run initLocal, so historical destination ancestry is never dropped.
	db.bindingMu.Lock()
	if db.binding == nil {
		if b, err := readReplicaBinding(db.replicaBindingPath()); err == nil {
			db.binding = b
		}
	}
	oldDest := db.currentDestinationID()
	var prevDests []string
	if db.binding != nil {
		if db.binding.Destination != "" {
			if destinationsOverlap(db.binding.Destination, newDest) {
				db.bindingMu.Unlock()
				return nil, fmt.Errorf("recovery destination %q must be distinct and non-overlapping with fenced destination %q", newDest, db.binding.Destination)
			}
			prevDests = appendUniqueDest(prevDests, db.binding.Destination)
		}
		for _, prev := range db.binding.PreviousDestinations {
			if destinationsOverlap(prev, newDest) {
				db.bindingMu.Unlock()
				return nil, fmt.Errorf("recovery destination %q must be distinct and non-overlapping with previous destination %q", newDest, prev)
			}
			prevDests = appendUniqueDest(prevDests, prev)
		}
	}
	if oldDest != "" {
		if destinationsOverlap(oldDest, newDest) {
			db.bindingMu.Unlock()
			return nil, fmt.Errorf("recovery destination %q must be distinct and non-overlapping with current destination %q", newDest, oldDest)
		}
		prevDests = appendUniqueDest(prevDests, oldDest)
	}
	db.bindingMu.Unlock()

	// Verify the newly allocated destination has no existing LTX files across all levels.
	if remoteMax, err := remoteMaxTXIDAcrossLevels(ctx, opt.Client); err != nil {
		return nil, fmt.Errorf("inspect new recovery destination: %w", err)
	} else if remoteMax > 0 {
		return nil, fmt.Errorf("recovery destination %q is not empty (max_txid=%s)", newDest, remoteMax)
	}

	// Stop background replica monitor first, then drain all active direct
	// remote operations (Replica.Sync, Compact, Snapshot, Retention) BEFORE
	// acquiring execSem or mutating client pointers. This prevents both
	// cross-destination deletion and execSem<->syncSem lock-order cycles.
	var restartMonitor bool
	if db.Replica != nil {
		restartMonitor = db.Replica.MonitorEnabled
		if err := db.Replica.Stop(false); err != nil {
			return nil, fmt.Errorf("stop replica monitor: %w", err)
		}
	}
	restoreMonitorOnAbort := true
	defer func() {
		if restoreMonitorOnAbort && restartMonitor && db.opened && db.RecoveryRequired() == nil {
			_ = db.Replica.Start(db.ctx)
		}
	}()

	endDrain, err := db.opGate.beginDrain(ctx)
	if err != nil {
		return nil, err
	}
	defer endDrain()

	if err := db.lockExec(ctx); err != nil {
		return nil, err
	}
	defer db.execSem.Release(1)

	if err := db.l0Retention.sem.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	defer db.l0Retention.sem.Release(1)

	// Ensure local database handle is initialized.
	db.mu.Lock()
	err = db.initLocal(ctx)
	db.mu.Unlock()
	if err != nil {
		return nil, fmt.Errorf("initialize local database: %w", err)
	}
	if db.db == nil {
		return nil, fmt.Errorf("database file does not exist: %s", db.path)
	}

	// Re-check persisted ancestry after initLocal in case initLocal loaded a
	// binding that was not present before.
	db.bindingMu.Lock()
	if db.binding != nil {
		if db.binding.Destination != "" {
			if destinationsOverlap(db.binding.Destination, newDest) {
				db.bindingMu.Unlock()
				return nil, fmt.Errorf("recovery destination %q must be distinct and non-overlapping with fenced destination %q", newDest, db.binding.Destination)
			}
			prevDests = appendUniqueDest(prevDests, db.binding.Destination)
		}
		for _, prev := range db.binding.PreviousDestinations {
			if destinationsOverlap(prev, newDest) {
				db.bindingMu.Unlock()
				return nil, fmt.Errorf("recovery destination %q must be distinct and non-overlapping with previous destination %q", newDest, prev)
			}
			prevDests = appendUniqueDest(prevDests, prev)
		}
	}
	db.bindingMu.Unlock()

	newID, err := newBindingID()
	if err != nil {
		return nil, err
	}

	// Persist pending_cutover BEFORE clearing local LTX files or publishing to
	// newDest, while keeping the in-memory recovery fence active until the
	// remote baseline readback has been verified bit-for-bit.
	pendingBinding := &replicaBinding{
		Version:              replicaBindingVersion,
		BindingID:            newID,
		Destination:          newDest,
		PreviousDestinations: prevDests,
		State:                replicaBindingStatePendingCutover,
		HasLocalLTX:          true,
		Reason:               "recovery cutover in progress",
	}
	renamed, writeErr := writeReplicaBindingAtomicStatus(db.replicaBindingPath(), pendingBinding, db.dirInfo)
	if writeErr != nil {
		if renamed {
			// Rename succeeded before directory sync failed: pending_cutover may
			// be durable on disk, so fence the live writer and do not restart
			// the old monitor.
			restoreMonitorOnAbort = false
			db.bindingMu.Lock()
			db.binding = pendingBinding
			db.recoveryErr = db.newRecoveryRequiredError(
				fmt.Sprintf("ambiguous pending cutover persistence: %v", writeErr),
				newDest,
				0,
				0,
			)
			db.bindingVerified = true
			db.bindingMu.Unlock()
			db.startupVerified.Store(false)
		}
		return nil, fmt.Errorf("persist pending cutover binding: %w", writeErr)
	}

	// Past this point pending_cutover is durable on disk; do not auto-restart
	// the old monitor on error.
	restoreMonitorOnAbort = false

	db.bindingMu.Lock()
	db.binding = pendingBinding
	db.recoveryErr = db.newRecoveryRequiredError("recovery cutover in progress", newDest, 0, 0)
	db.bindingVerified = true
	db.bindingMu.Unlock()
	db.startupVerified.Store(false)

	// Clear old local LTX state and caches before establishing the new baseline.
	if err := os.RemoveAll(db.LTXDir()); err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("remove local ltx directory: %w", err)
	}
	db.maxLTXFileInfos.Lock()
	db.maxLTXFileInfos.m = make(map[int]*ltx.FileInfo)
	db.maxLTXFileInfos.Unlock()
	db.invalidatePosCache()
	db.l0Retention.nextCheckAt = time.Time{}

	if err := db.clearFailedUploadTXID(ctx); err != nil {
		return nil, fmt.Errorf("clear failed upload watermark: %w", err)
	}
	if err := db.recordV5Activated(ctx); err != nil {
		return nil, fmt.Errorf("record v5 activation marker: %w", err)
	}

	db.mu.Lock()
	db.lastLTXPage = nil
	db.syncState = syncState{}
	db.replicaInitialized = false
	db.mu.Unlock()

	// Publish a brand-new immutable replicaTarget via copy-on-write atomic
	// pointer swap (safe now because opGate has drained all active remote
	// operations and monitor is stopped). Never mutate the exported
	// Replica.Client field in place while readers may exist.
	newTarget := &replicaTarget{
		client:        opt.Client,
		destinationID: newDest,
		bindingID:     newID,
	}
	if db.Replica == nil {
		db.Replica = NewReplicaWithClient(db, opt.Client)
		db.Replica.MonitorEnabled = false
	} else {
		db.Replica.mu.Lock()
		db.Replica.destinationID = newDest
		db.Replica.pos = ltx.Pos{}
		db.Replica.remoteL0Files = nil
		db.Replica.posInvalid.Store(true)
		db.Replica.mu.Unlock()
	}
	db.Replica.setActiveClient(opt.Client)
	db.compactor.setClient(opt.Client)
	db.activeTarget.Store(newTarget)

	// Clear cached remote file infos AFTER swapping clients while opGate is
	// drained so no stale L1 info from the old destination can remain cached.
	db.maxLTXFileInfos.Lock()
	db.maxLTXFileInfos.m = make(map[int]*ltx.FileInfo)
	db.maxLTXFileInfos.Unlock()

	fenceCutover := func(reason string, localTXID ltx.TXID) {
		db.bindingMu.Lock()
		_ = db.fenceRecoveryLocked(db.newRecoveryRequiredError(reason, newDest, localTXID, 0))
		db.bindingMu.Unlock()
	}

	// Capture a complete baseline at a committed WAL boundary (TXID 1) without
	// releasing the publication fence yet.
	if _, err := db.syncLockedForCutover(ctx); err != nil {
		fenceCutover(fmt.Sprintf("baseline capture failed during cutover: %v", err), 0)
		return nil, fmt.Errorf("capture baseline: %w", err)
	}

	baselinePos, err := db.Pos()
	if err != nil {
		fenceCutover(fmt.Sprintf("read baseline position failed during cutover: %v", err), 0)
		return nil, fmt.Errorf("read baseline position: %w", err)
	}
	if baselinePos.TXID == 0 {
		fenceCutover("baseline capture produced zero TXID", 0)
		return nil, fmt.Errorf("baseline capture produced zero TXID")
	}

	// Upload every captured baseline L0 file directly to opt.Client and verify
	// exact byte-for-byte SHA-256 readback before activating the binding.
	var lastInfo *ltx.FileInfo
	for txID := ltx.TXID(1); txID <= baselinePos.TXID; txID++ {
		localPath := db.LTXPath(0, txID, txID)
		localDigest, localSize, err := hashLocalFile(localPath)
		if err != nil {
			fenceCutover(fmt.Sprintf("hash baseline L0 %s failed: %v", txID, err), baselinePos.TXID)
			return nil, fmt.Errorf("hash local baseline L0 %s: %w", txID, err)
		}

		f, err := os.Open(localPath)
		if err != nil {
			fenceCutover(fmt.Sprintf("open baseline L0 %s failed: %v", txID, err), baselinePos.TXID)
			return nil, fmt.Errorf("open local baseline L0 %s: %w", txID, err)
		}
		_, uploadErr := opt.Client.WriteLTXFile(ctx, 0, txID, txID, f)
		_ = f.Close()
		if uploadErr != nil {
			fenceCutover(fmt.Sprintf("baseline upload failed during cutover: %v", uploadErr), baselinePos.TXID)
			return nil, fmt.Errorf("upload baseline L0 %s: %w", txID, uploadErr)
		}

		var wantPos *ltx.Pos
		if txID == baselinePos.TXID {
			wantPos = &baselinePos
		}
		info, err := verifyPublishedBaselineFile(ctx, opt.Client, txID, localDigest, localSize, wantPos)
		if err != nil {
			fenceCutover(fmt.Sprintf("baseline verification failed during cutover: %v", err), baselinePos.TXID)
			return nil, fmt.Errorf("verify published baseline L0 %s: %w", txID, err)
		}
		lastInfo = info
	}

	// Activate the new binding durably ONLY AFTER byte-verified readback.
	activeBinding := &replicaBinding{
		Version:              replicaBindingVersion,
		BindingID:            newID,
		Destination:          newDest,
		PreviousDestinations: prevDests,
		State:                replicaBindingStateActive,
		HasLocalLTX:          true,
	}
	if err := writeReplicaBindingAtomic(db.replicaBindingPath(), activeBinding, db.dirInfo); err != nil {
		fenceCutover(fmt.Sprintf("activate binding failed during cutover: %v", err), baselinePos.TXID)
		return nil, fmt.Errorf("persist active replica binding: %w", err)
	}

	db.Replica.SetPos(baselinePos)
	db.Replica.posInvalid.Store(false)
	db.RecordSuccessfulSync()

	db.bindingMu.Lock()
	db.binding = activeBinding
	db.recoveryErr = nil
	db.bindingVerified = true
	db.bindingMu.Unlock()

	db.mu.Lock()
	db.replicaInitialized = true
	db.mu.Unlock()
	db.startupVerified.Store(true)

	// Release opGate before restarting background monitor so monitor syncs are admitted.
	endDrain()

	if restartMonitor && db.opened {
		if err := db.Replica.Start(db.ctx); err != nil {
			return nil, fmt.Errorf("restart replica monitor: %w", err)
		}
	}

	return &RecoveryCutoverResult{
		Destination: newDest,
		BindingID:   newID,
		BaselinePos: baselinePos,
		L0FileInfo:  lastInfo,
	}, nil
}

func hashLocalFile(p string) ([sha256.Size]byte, int64, error) {
	var zero [sha256.Size]byte
	f, err := os.Open(p)
	if err != nil {
		return zero, 0, err
	}
	defer func() { _ = f.Close() }()

	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return zero, 0, err
	}
	var sum [sha256.Size]byte
	copy(sum[:], h.Sum(nil))
	return sum, n, nil
}

func verifyPublishedBaselineFile(ctx context.Context, client ReplicaClient, txID ltx.TXID, wantDigest [sha256.Size]byte, wantSize int64, wantPos *ltx.Pos) (*ltx.FileInfo, error) {
	rc, err := client.OpenLTXFile(ctx, 0, txID, txID, 0, 0)
	if err != nil {
		return nil, fmt.Errorf("open remote baseline L0 txid %s: %w", txID, err)
	}
	defer func() { _ = rc.Close() }()

	h := sha256.New()
	var n int64
	tee := io.TeeReader(rc, io.MultiWriter(h, &byteCounter{n: &n}))

	dec := ltx.NewDecoder(tee)
	if err := dec.Verify(); err != nil {
		return nil, fmt.Errorf("verify remote baseline L0 txid %s: %w", txID, err)
	}
	if _, err := io.Copy(io.Discard, tee); err != nil {
		return nil, fmt.Errorf("drain remote baseline reader: %w", err)
	}

	var gotDigest [sha256.Size]byte
	copy(gotDigest[:], h.Sum(nil))
	if n != wantSize || gotDigest != wantDigest {
		return nil, fmt.Errorf("remote baseline L0 txid %s content mismatch (got size=%d sha256=%x, want size=%d sha256=%x)",
			txID, n, gotDigest, wantSize, wantDigest)
	}
	if wantPos != nil {
		if got := dec.PostApplyPos(); got != *wantPos {
			return nil, fmt.Errorf("remote baseline post-apply pos mismatch: got %s, want %s", got, *wantPos)
		}
	}

	itr, err := client.LTXFiles(ctx, 0, txID, false)
	if err != nil {
		return nil, fmt.Errorf("list remote baseline L0: %w", err)
	}
	defer func() { _ = itr.Close() }()

	for itr.Next() {
		info := itr.Item()
		if info.MinTXID == txID && info.MaxTXID == txID {
			cp := *info
			return &cp, itr.Close()
		}
	}
	if err := itr.Err(); err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("remote baseline L0 txid %s not found in listing", txID)
}

type byteCounter struct {
	n *int64
}

func (c *byteCounter) Write(p []byte) (int, error) {
	*c.n += int64(len(p))
	return len(p), nil
}
