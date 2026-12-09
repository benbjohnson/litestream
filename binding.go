package litestream

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/superfly/ltx"
)

// ErrRecoveryRequired is returned when local Litestream metadata or upload
// continuity is ambiguous and mutating the previously configured replica
// destination could collide with an in-flight upload from an earlier writer.
var ErrRecoveryRequired = errors.New("replica recovery required")

// RecoveryRequiredError describes why replication to the current destination
// has been fenced and how to recover safely to a new, exclusive destination.
type RecoveryRequiredError struct {
	Reason      string
	Destination string
	Hint        string
}

func (e *RecoveryRequiredError) Error() string {
	if e == nil {
		return ErrRecoveryRequired.Error()
	}
	if e.Destination != "" {
		return fmt.Sprintf("%s: %s (destination=%s)", ErrRecoveryRequired.Error(), e.Reason, e.Destination)
	}
	return fmt.Sprintf("%s: %s", ErrRecoveryRequired.Error(), e.Reason)
}

func (e *RecoveryRequiredError) Unwrap() error {
	return ErrRecoveryRequired
}

const (
	replicaBindingFilename = "replica-binding.json"
	replicaBindingVersion  = 1

	bindingStateActive           = "active"
	bindingStateBootstrapPending = "bootstrap_pending"
	bindingStateRecoveryRequired = "recovery_required"

	// seqRowHistoryID is the reserved row ID in _litestream_seq that carries
	// the active v0.5.x replication history ID. Row id=1 is reserved for the
	// existing Litestream sequence/heartbeat counter.
	seqRowHistoryID = 2

	defaultRecoveryHint = "keep the old replica destination read-only for restores; close the database and call RecoverToNewDestination to publish a verified baseline to a newly allocated, exclusive destination"
)

type replicaBinding struct {
	Version              int      `json:"version"`
	HistoryID            int64    `json:"history_id"`
	Destination          string   `json:"destination"`
	ExcludedDestinations []string `json:"excluded_destinations,omitempty"`
	State                string   `json:"state"`
	HighestAttemptedTXID ltx.TXID `json:"highest_attempted_txid,omitempty"`
	HighestAttemptedHash string   `json:"highest_attempted_hash,omitempty"`
	HighestAttemptedSize int64    `json:"highest_attempted_size,omitempty"`
	HighestAckedTXID     ltx.TXID `json:"highest_acked_txid,omitempty"`
	Reason               string   `json:"reason,omitempty"`
}

// RecoveryOptions configures standalone offline recovery to a new, exclusive
// replica destination via RecoverToNewDestination.
type RecoveryOptions struct {
	// Client is the ReplicaClient for the newly allocated, exclusive destination.
	Client ReplicaClient

	// DestinationID optionally provides the canonical, credential-free locator
	// for Client. If empty, it is derived from Client.
	DestinationID string

	// MetaPath optionally overrides the local Litestream metadata directory.
	// If empty, defaults to NewDB(dbPath).MetaPath().
	MetaPath string

	// AllowCorruptPreviousBinding permits offline recovery to proceed even when
	// an existing replica-binding.json is corrupt and non-overlap with the
	// previous destination cannot be verified locally.
	AllowCorruptPreviousBinding bool
}

var errCorruptReplicaBinding = errors.New("corrupt replica binding")

func readReplicaBinding(metaPath string) (*replicaBinding, error) {
	data, err := os.ReadFile(filepath.Join(metaPath, replicaBindingFilename))
	if os.IsNotExist(err) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	var b replicaBinding
	if err := json.Unmarshal(data, &b); err != nil {
		return nil, fmt.Errorf("%w: %v", errCorruptReplicaBinding, err)
	}
	if b.Version != replicaBindingVersion || b.Destination == "" || b.HistoryID <= 0 {
		return nil, fmt.Errorf("%w: invalid fields", errCorruptReplicaBinding)
	}
	switch b.State {
	case bindingStateActive, bindingStateBootstrapPending, bindingStateRecoveryRequired:
	default:
		return nil, fmt.Errorf("%w: unknown state %q", errCorruptReplicaBinding, b.State)
	}
	if b.HighestAckedTXID > b.HighestAttemptedTXID {
		return nil, fmt.Errorf("%w: highest_acked_txid exceeds highest_attempted_txid", errCorruptReplicaBinding)
	}
	if b.HighestAttemptedTXID > 0 && (b.HighestAttemptedHash == "" || b.HighestAttemptedSize <= 0) {
		return nil, fmt.Errorf("%w: missing digest or size for highest_attempted_txid", errCorruptReplicaBinding)
	}
	return &b, nil
}

func writeReplicaBinding(metaPath string, b *replicaBinding) error {
	if err := os.MkdirAll(metaPath, 0o700); err != nil {
		return fmt.Errorf("create meta directory for binding: %w", err)
	}
	data, err := json.MarshalIndent(b, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal replica binding: %w", err)
	}
	data = append(data, '\n')
	return writeFileAtomic(filepath.Join(metaPath, replicaBindingFilename), data, 0o600)
}

func writeFileAtomic(filename string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(filename)
	tmp, err := os.CreateTemp(dir, ".replica-binding-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp binding file: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
		}
	}()

	if err := tmp.Chmod(perm); err != nil {
		return fmt.Errorf("chmod temp binding file: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		return fmt.Errorf("write temp binding file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("sync temp binding file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp binding file: %w", err)
	}
	if err := os.Rename(tmpName, filename); err != nil {
		return fmt.Errorf("rename binding file: %w", err)
	}
	cleanup = false

	// Sync parent directory for rename durability; propagate errors so a
	// pre-PUT attempt record cannot silently vanish across a crash.
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("open binding directory for sync: %w", err)
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return fmt.Errorf("sync binding directory: %w", syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close binding directory: %w", closeErr)
	}
	return nil
}

func newHistoryID() (int64, error) {
	var buf [8]byte
	for {
		if _, err := io.ReadFull(rand.Reader, buf[:]); err != nil {
			return 0, fmt.Errorf("generate history id: %w", err)
		}
		// Keep strictly positive int64.
		id := int64(binary.BigEndian.Uint64(buf[:]) & 0x7fffffffffffffff)
		if id > 0 {
			return id, nil
		}
	}
}

func readSQLiteHistoryID(ctx context.Context, sqlDB *sql.DB) (int64, error) {
	if sqlDB == nil {
		return 0, nil
	}
	var seq int64
	err := sqlDB.QueryRowContext(ctx, `SELECT seq FROM _litestream_seq WHERE id = ?`, seqRowHistoryID).Scan(&seq)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		if strings.Contains(err.Error(), "no such table") {
			return 0, nil
		}
		return 0, fmt.Errorf("read history marker: %w", err)
	}
	return seq, nil
}

func writeSQLiteHistoryID(ctx context.Context, sqlDB *sql.DB, historyID int64) error {
	if sqlDB == nil {
		return fmt.Errorf("cannot write history marker: database not initialized")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS _litestream_seq (id INTEGER PRIMARY KEY, seq INTEGER);`); err != nil {
		return fmt.Errorf("create _litestream_seq table: %w", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO _litestream_seq (id, seq) VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET seq = excluded.seq`, seqRowHistoryID, historyID); err != nil {
		return fmt.Errorf("write history marker: %w", err)
	}
	return nil
}

func hasLocalLTXFiles(ltxDir string) (bool, error) {
	l0Dir := filepath.Join(ltxDir, "0")
	entries, err := os.ReadDir(l0Dir)
	if os.IsNotExist(err) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".ltx") {
			return true, nil
		}
	}
	return false, nil
}

// isLegacyV3UpgradeDir reports whether metaPath looks like a v0.3.x metadata
// directory (contains generations/ with no v0.5.x ltx/ directory).
func isLegacyV3UpgradeDir(metaPath string) bool {
	genInfo, err := os.Stat(filepath.Join(metaPath, "generations"))
	if err != nil || !genInfo.IsDir() {
		return false
	}
	if _, err := os.Stat(filepath.Join(metaPath, "ltx")); err == nil {
		return false
	}
	return true
}

func hashFileSHA256(filename string) (string, int64, error) {
	f, err := os.Open(filename)
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

func hashAndRewindFile(f *os.File) (string, int64, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return "", 0, err
	}
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

func remoteMaxTXIDAcrossLevels(ctx context.Context, client ReplicaClient) (ltx.TXID, error) {
	var maxTXID ltx.TXID
	for level := 0; level <= SnapshotLevel; level++ {
		itr, err := client.LTXFiles(ctx, level, 0, false)
		if err != nil {
			return 0, fmt.Errorf("list remote level %d ltx files: %w", level, err)
		}
		for itr.Next() {
			if info := itr.Item(); info.MaxTXID > maxTXID {
				maxTXID = info.MaxTXID
			}
		}
		itrErr := itr.Err()
		closeErr := itr.Close()
		if itrErr != nil {
			return 0, fmt.Errorf("iterate remote level %d ltx files: %w", level, itrErr)
		}
		if closeErr != nil {
			return 0, fmt.Errorf("close remote level %d iterator: %w", level, closeErr)
		}
	}
	return maxTXID, nil
}

// CanonicalDestinationURL normalizes a replica URL into a credential-free
// destination identifier suitable for destination binding comparisons.
func CanonicalDestinationURL(rawURL string) string {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return ""
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme == "" {
		return "file:" + normalizeFileDestinationPath(rawURL)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme == "file" {
		p := u.Path
		if u.Host != "" {
			p = "/" + u.Host + p
		}
		return "file:" + normalizeFileDestinationPath(p)
	}
	u.User = nil
	endpoint := ""
	if scheme == "s3" {
		endpoint = strings.TrimSpace(u.Query().Get("endpoint"))
	}
	u.RawQuery = ""
	u.Fragment = ""
	u.Scheme = scheme
	u.Host = strings.ToLower(u.Host)
	cleanPath := path.Clean("/" + strings.TrimPrefix(u.Path, "/"))
	if cleanPath == "/" {
		u.Path = ""
	} else {
		u.Path = cleanPath
	}
	if endpoint == "" && scheme == "s3" {
		if envEP := strings.TrimSpace(os.Getenv("LITESTREAM_S3_ENDPOINT")); envEP != "" {
			endpoint = envEP
		}
	}
	if endpoint != "" {
		q := url.Values{}
		q.Set("endpoint", CanonicalDestinationURL(endpoint))
		u.RawQuery = q.Encode()
	}
	return u.String()
}

type pathProvider interface {
	Path() string
}

func replicaDestinationID(explicit string, client ReplicaClient) string {
	if explicit != "" {
		if strings.Contains(explicit, "://") || strings.HasPrefix(explicit, "file:") {
			return CanonicalDestinationURL(explicit)
		}
		return explicit
	}
	if client == nil {
		return ""
	}
	if p, ok := client.(pathProvider); ok {
		if raw := strings.TrimSpace(p.Path()); raw != "" {
			if client.Type() == "file" {
				return "file:" + normalizeFileDestinationPath(raw)
			}
			return client.Type() + ":" + strings.TrimPrefix(path.Clean("/"+raw), "/")
		}
	}
	return client.Type() + ":default"
}

func normalizeFileDestinationPath(raw string) string {
	abs, err := filepath.Abs(raw)
	if err != nil {
		abs = filepath.Clean(raw)
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return filepath.Clean(resolved)
	}
	// Resolve symlinks on the longest existing ancestor (e.g. /var -> /private/var on macOS).
	cur := abs
	var tail []string
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return filepath.Clean(abs)
		}
		tail = append([]string{filepath.Base(cur)}, tail...)
		cur = parent
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			parts := append([]string{resolved}, tail...)
			return filepath.Clean(filepath.Join(parts...))
		}
	}
}

func destinationsOverlap(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	if a == b {
		return true
	}
	if strings.HasPrefix(a, "file:") && strings.HasPrefix(b, "file:") {
		pa := normalizeFileDestinationPath(strings.TrimPrefix(a, "file:"))
		pb := normalizeFileDestinationPath(strings.TrimPrefix(b, "file:"))
		return filePathsOverlap(pa, pb)
	}
	ua, erra := url.Parse(a)
	ub, errb := url.Parse(b)
	if erra == nil && errb == nil && ua.Scheme != "" && ub.Scheme != "" && ua.Scheme == ub.Scheme && ua.Host == ub.Host && ua.RawQuery == ub.RawQuery {
		pa := strings.Trim(path.Clean("/"+ua.Path), "/")
		pb := strings.Trim(path.Clean("/"+ub.Path), "/")
		return prefixPathsOverlap(pa, pb)
	}
	return false
}

func filePathsOverlap(a, b string) bool {
	if a == b {
		return true
	}
	relAB, err := filepath.Rel(a, b)
	if err == nil && relAB != ".." && !strings.HasPrefix(relAB, ".."+string(os.PathSeparator)) {
		return true
	}
	relBA, err := filepath.Rel(b, a)
	if err == nil && relBA != ".." && !strings.HasPrefix(relBA, ".."+string(os.PathSeparator)) {
		return true
	}
	return false
}

func prefixPathsOverlap(a, b string) bool {
	if a == b || a == "" || b == "" {
		return true
	}
	return strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

func (db *DB) newRecoveryRequiredError(reason string) *RecoveryRequiredError {
	return &RecoveryRequiredError{
		Reason:      reason,
		Destination: db.currentDestinationID(),
		Hint:        defaultRecoveryHint,
	}
}

func (db *DB) activeReplica() *Replica {
	if db.boundReplica != nil {
		return db.boundReplica
	}
	return db.Replica
}

func (db *DB) currentClient() ReplicaClient {
	if db.replicaClient != nil {
		return db.replicaClient
	}
	if r := db.activeReplica(); r != nil {
		return r.client()
	}
	return nil
}

func (db *DB) currentDestinationID() string {
	if db.destinationID != "" {
		return db.destinationID
	}
	if r := db.activeReplica(); r != nil {
		return replicaDestinationID(r.DestinationID(), r.client())
	}
	return ""
}

func (db *DB) isFenced() bool {
	db.bindingMu.Lock()
	defer db.bindingMu.Unlock()
	return db.recoveryErr != nil
}

func (db *DB) fenceRecoveryLocked(recErr *RecoveryRequiredError) error {
	_ = db.persistFenceLocked(recErr)
	return recErr
}

func (db *DB) persistFenceLocked(recErr *RecoveryRequiredError) error {
	db.recoveryErr = recErr
	db.bindingVerified = false
	dest := db.currentDestinationID()
	if db.binding == nil {
		existing, err := readReplicaBinding(db.metaPath)
		if err != nil && !errors.Is(err, errCorruptReplicaBinding) {
			return fmt.Errorf("read replica binding before fencing: %w", err)
		}
		if existing != nil {
			db.binding = existing
		}
	}
	if db.binding != nil && db.binding.Destination != "" {
		dest = db.binding.Destination
	}
	if dest == "" {
		dest = "unknown"
	}
	var historyID int64 = 1
	var excluded []string
	var highestAttempted ltx.TXID
	var highestHash string
	var highestSize int64
	var highestAcked ltx.TXID
	if db.binding != nil {
		if db.binding.HistoryID > 0 {
			historyID = db.binding.HistoryID
		}
		excluded = append(excluded, db.binding.ExcludedDestinations...)
		highestAttempted = db.binding.HighestAttemptedTXID
		highestHash = db.binding.HighestAttemptedHash
		highestSize = db.binding.HighestAttemptedSize
		highestAcked = db.binding.HighestAckedTXID
	}
	b := &replicaBinding{
		Version:              replicaBindingVersion,
		HistoryID:            historyID,
		Destination:          dest,
		ExcludedDestinations: excluded,
		State:                bindingStateRecoveryRequired,
		HighestAttemptedTXID: highestAttempted,
		HighestAttemptedHash: highestHash,
		HighestAttemptedSize: highestSize,
		HighestAckedTXID:     highestAcked,
		Reason:               recErr.Reason,
	}
	db.binding = b
	return writeReplicaBinding(db.metaPath, b)
}

func (db *DB) fenceRecovery(reason string) error {
	db.bindingMu.Lock()
	defer db.bindingMu.Unlock()
	return db.persistFenceLocked(db.newRecoveryRequiredError(reason))
}

// ensurePublicationAllowed verifies that this DB is admitted to mutate its
// bound replica destination. Safe to call without holding db.mu.
func (db *DB) ensurePublicationAllowed(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Fast path: already fenced or already verified.
	db.bindingMu.Lock()
	if db.recoveryErr != nil {
		err := db.recoveryErr
		db.bindingMu.Unlock()
		return err
	}
	if db.bindingVerified {
		db.bindingMu.Unlock()
		return nil
	}
	db.bindingMu.Unlock()

	db.mu.RLock()
	sqlDB := db.db
	db.mu.RUnlock()
	return db.verifyReplicaBinding(ctx, sqlDB)
}

// verifyReplicaBinding verifies or establishes the durable destination binding
// using the caller-provided sqlDB handle (avoiding any lock inversion with db.mu).
func (db *DB) verifyReplicaBinding(ctx context.Context, sqlDB *sql.DB) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	db.bindingMu.Lock()
	defer db.bindingMu.Unlock()

	if db.recoveryErr != nil {
		return db.recoveryErr
	}
	client := db.currentClient()
	if client == nil {
		return nil
	}
	if db.bindingVerified {
		return nil
	}
	if sqlDB == nil {
		return &DBNotReadyError{Reason: "database not initialized"}
	}

	dest := db.currentDestinationID()

	b, err := readReplicaBinding(db.metaPath)
	if err != nil {
		if errors.Is(err, errCorruptReplicaBinding) {
			return db.fenceRecoveryLocked(db.newRecoveryRequiredError("local replica binding is corrupt"))
		}
		return fmt.Errorf("read replica binding: %w", err)
	}

	historyID, err := readSQLiteHistoryID(ctx, sqlDB)
	if err != nil {
		return err
	}

	if b != nil {
		db.binding = b
		if b.State == bindingStateRecoveryRequired || b.State == bindingStateBootstrapPending {
			reason := b.Reason
			if reason == "" {
				if b.State == bindingStateBootstrapPending {
					reason = "previous recovery bootstrap did not complete verification"
				} else {
					reason = "destination is marked recovery_required"
				}
			}
			db.recoveryErr = &RecoveryRequiredError{
				Reason:      reason,
				Destination: b.Destination,
				Hint:        defaultRecoveryHint,
			}
			return db.recoveryErr
		}
		if b.Destination != dest {
			return db.fenceRecoveryLocked(db.newRecoveryRequiredError(
				fmt.Sprintf("configured replica destination %q does not match bound destination %q", dest, b.Destination)))
		}
		if historyID != 0 && b.HistoryID != historyID {
			return db.fenceRecoveryLocked(db.newRecoveryRequiredError(
				"database replication history marker does not match local replica binding"))
		}
		// Verify local tip L0 integrity whenever recorded:
		// - If unacknowledged (HighestAttemptedTXID > HighestAckedTXID), the exact
		//   local L0 file MUST exist and match so we only ever retry identical bytes.
		// - Even after acknowledgement, if the local L0 file for HighestAttemptedTXID
		//   is still present on disk, verify its digest/size so a silently replaced
		//   local L0 file at the tip cannot slip past equal-TXID checks.
		if b.HighestAttemptedTXID > 0 {
			l0Path := db.LTXPath(0, b.HighestAttemptedTXID, b.HighestAttemptedTXID)
			digest, size, err := hashFileSHA256(l0Path)
			if err != nil {
				if b.HighestAttemptedTXID > b.HighestAckedTXID || !os.IsNotExist(err) {
					return db.fenceRecoveryLocked(db.newRecoveryRequiredError(
						fmt.Sprintf("attempted L0 file %s is missing or unreadable locally", b.HighestAttemptedTXID)))
				}
			} else if digest != b.HighestAttemptedHash || size != b.HighestAttemptedSize {
				return db.fenceRecoveryLocked(db.newRecoveryRequiredError(
					fmt.Sprintf("local L0 file %s content does not match previously attempted upload", b.HighestAttemptedTXID)))
			}
		}
		if historyID == 0 {
			// Only allow a markerless SQLite file at a monitored path (e.g.
			// DirectoryMonitor recreated DB) to inherit b.HistoryID when all
			// attempted uploads were acknowledged and the exact retained tip
			// L0 file is still present locally.
			if b.HighestAttemptedTXID > b.HighestAckedTXID {
				return db.fenceRecoveryLocked(db.newRecoveryRequiredError(
					"markerless database cannot resume while an unacknowledged L0 upload exists"))
			}
			if b.HighestAttemptedTXID > 0 {
				if _, err := os.Stat(db.LTXPath(0, b.HighestAttemptedTXID, b.HighestAttemptedTXID)); err != nil {
					return db.fenceRecoveryLocked(db.newRecoveryRequiredError(
						fmt.Sprintf("markerless database missing retained tip L0 file %s for bound destination", b.HighestAttemptedTXID)))
				}
			}
			if err := writeSQLiteHistoryID(ctx, sqlDB, b.HistoryID); err != nil {
				return err
			}
		}
		db.bindingVerified = true
		return nil
	}

	// No replica-binding.json exists.
	// If SQLite already carries a v0.5.x history marker, local metadata was
	// lost, wiped, or reset: fail closed regardless of remote listing state
	// (even an empty listing cannot rule out an in-flight TXID 1 PUT).
	if historyID != 0 {
		return db.fenceRecoveryLocked(db.newRecoveryRequiredError(
			"local metadata missing for previously initialized database"))
	}

	// Check whether remote already has LTX files.
	remoteMax, err := remoteMaxTXIDAcrossLevels(ctx, client)
	if err != nil {
		return err
	}
	hasLocal, err := hasLocalLTXFiles(db.LTXDir())
	if err != nil {
		return fmt.Errorf("inspect local ltx files: %w", err)
	}

	if remoteMax > 0 {
		// Remote already has LTX files, yet we have no binding. Whether local
		// LTX is missing or unprovable legacy v0.5 state, fail closed so we
		// never collide with an in-flight upload on the old destination.
		return db.fenceRecoveryLocked(db.newRecoveryRequiredError(
			"replica destination already contains LTX files without a matching local binding"))
	}

	// Remote has no LTX files and SQLite has no v0.5.x history marker.
	// If local LTX files exist without a binding and without v0.3 generations/,
	// this is an unprovable partial local state: fail closed.
	if hasLocal && !isLegacyV3UpgradeDir(db.metaPath) {
		return db.fenceRecoveryLocked(db.newRecoveryRequiredError(
			"local LTX files exist without a replica binding"))
	}

	// First-time v0.5.x activation (brand-new DB or clean v0.3->v0.5 upgrade
	// targeting an empty LTX namespace): commit the SQLite history marker and
	// persist the active binding atomically before any remote write.
	newID, err := newHistoryID()
	if err != nil {
		return err
	}
	if err := writeSQLiteHistoryID(ctx, sqlDB, newID); err != nil {
		return err
	}
	b = &replicaBinding{
		Version:     replicaBindingVersion,
		HistoryID:   newID,
		Destination: dest,
		State:       bindingStateActive,
	}
	if err := writeReplicaBinding(db.metaPath, b); err != nil {
		return err
	}
	db.binding = b
	db.bindingVerified = true
	return nil
}

// prepareL0Upload records an attempted L0 upload (TXID, SHA-256, size) durably
// in replica-binding.json before calling WriteLTXFile. If txID was already
// attempted with different bytes, it fences the DB with ErrRecoveryRequired.
func (db *DB) prepareL0Upload(ctx context.Context, txID ltx.TXID, digest string, size int64) error {
	if err := db.ensurePublicationAllowed(ctx); err != nil {
		return err
	}
	db.bindingMu.Lock()
	defer db.bindingMu.Unlock()

	if db.recoveryErr != nil {
		return db.recoveryErr
	}
	if db.binding == nil {
		return nil
	}

	if txID == db.binding.HighestAttemptedTXID && db.binding.HighestAttemptedHash != "" {
		if digest != db.binding.HighestAttemptedHash || size != db.binding.HighestAttemptedSize {
			return db.fenceRecoveryLocked(db.newRecoveryRequiredError(
				fmt.Sprintf("local L0 file %s content differs from previously attempted upload", txID)))
		}
		return nil
	}

	if txID > db.binding.HighestAttemptedTXID {
		updated := *db.binding
		updated.HighestAttemptedTXID = txID
		updated.HighestAttemptedHash = digest
		updated.HighestAttemptedSize = size
		if err := writeReplicaBinding(db.metaPath, &updated); err != nil {
			return err
		}
		db.binding = &updated
	}
	return nil
}

// recordL0Uploaded records that txID was acknowledged by the remote store.
func (db *DB) recordL0Uploaded(txID ltx.TXID) error {
	db.bindingMu.Lock()
	defer db.bindingMu.Unlock()

	if db.recoveryErr != nil || db.binding == nil {
		return nil
	}
	if txID <= db.binding.HighestAckedTXID {
		return nil
	}
	updated := *db.binding
	updated.HighestAckedTXID = txID
	if err := writeReplicaBinding(db.metaPath, &updated); err != nil {
		return err
	}
	db.binding = &updated
	return nil
}

// RecoverToNewDestination performs standalone offline recovery for a closed
// SQLite database by clearing stale local Litestream metadata, binding the
// database to a newly allocated, non-overlapping, empty replica destination,
// and publishing + verifying a complete baseline from the authoritative SQLite
// database (including any committed WAL frames).
//
// The previous destination is never modified and remains available read-only
// for restores.
func RecoverToNewDestination(ctx context.Context, dbPath string, opt RecoveryOptions) (*ltx.FileInfo, error) {
	if opt.Client == nil {
		return nil, fmt.Errorf("recovery destination client is required")
	}
	if _, err := os.Stat(dbPath); err != nil {
		return nil, fmt.Errorf("stat database %q: %w", dbPath, err)
	}

	newDest := replicaDestinationID(opt.DestinationID, opt.Client)
	if newDest == "" {
		return nil, fmt.Errorf("recovery destination identifier is required")
	}

	metaPath := opt.MetaPath
	if metaPath == "" {
		metaPath = NewDB(dbPath).MetaPath()
	}

	// Acquire an exclusive cross-process maintenance lock so recovery cannot
	// run concurrently with a live daemon or another open DB handle.
	maintLock, err := acquireExclusiveMaintLock(metaPath)
	if err != nil {
		return nil, err
	}
	defer releaseMaintLock(maintLock)

	// Reject overlapping destinations against any prior binding. If the prior
	// binding is corrupt, fail closed unless the caller explicitly allows it.
	prevBinding, err := readReplicaBinding(metaPath)
	if err != nil {
		if errors.Is(err, errCorruptReplicaBinding) && !opt.AllowCorruptPreviousBinding {
			return nil, fmt.Errorf("previous replica binding is corrupt and non-overlap cannot be verified: %w", err)
		}
		if !errors.Is(err, errCorruptReplicaBinding) {
			return nil, fmt.Errorf("read previous replica binding: %w", err)
		}
	}
	var excluded []string
	if prevBinding != nil {
		candidates := make([]string, 0, 1+len(prevBinding.ExcludedDestinations))
		if prevBinding.Destination != "" && prevBinding.Destination != "unknown" {
			candidates = append(candidates, prevBinding.Destination)
		}
		candidates = append(candidates, prevBinding.ExcludedDestinations...)
		seen := make(map[string]struct{}, len(candidates))
		for _, prev := range candidates {
			if prev == "" || prev == "unknown" {
				continue
			}
			if destinationsOverlap(prev, newDest) {
				return nil, fmt.Errorf("recovery destination %q overlaps previous destination %q", newDest, prev)
			}
			if _, ok := seen[prev]; !ok {
				seen[prev] = struct{}{}
				excluded = append(excluded, prev)
			}
		}
	}

	// Require the new destination to be completely empty across all levels.
	remoteMax, err := remoteMaxTXIDAcrossLevels(ctx, opt.Client)
	if err != nil {
		return nil, fmt.Errorf("verify new destination is empty: %w", err)
	}
	if remoteMax > 0 {
		return nil, fmt.Errorf("recovery destination %q is not empty (max txid=%s)", newDest, remoteMax)
	}

	newID, err := newHistoryID()
	if err != nil {
		return nil, err
	}

	// Atomically record bootstrap_pending (preserving full exclusion history)
	// BEFORE removing old local LTX files so interrupted transitions never lose
	// any earlier destination locator.
	b := &replicaBinding{
		Version:              replicaBindingVersion,
		HistoryID:            newID,
		Destination:          newDest,
		ExcludedDestinations: excluded,
		State:                bindingStateBootstrapPending,
	}
	if err := writeReplicaBinding(metaPath, b); err != nil {
		return nil, err
	}

	// Clear old local LTX files so the new DB captures a clean baseline.
	if err := os.RemoveAll(filepath.Join(metaPath, "ltx")); err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("remove old local ltx directory: %w", err)
	}

	// Open a fresh, strictly single-destination DB bound to opt.Client while
	// keeping our exclusive maintenance lock held.
	db := NewDB(dbPath)
	db.metaPath = metaPath
	db.skipMaintLock = true
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	r := NewReplicaWithClient(db, opt.Client)
	r.SetDestinationID(newDest)
	r.MonitorEnabled = false
	db.Replica = r

	if err := db.Open(); err != nil {
		return nil, fmt.Errorf("open recovery database: %w", err)
	}
	bootstrapSucceeded := false
	defer func() {
		if !bootstrapSucceeded {
			// Suppress final shutdown publication on failed bootstrap while
			// preserving the bootstrap_pending state on disk.
			db.bindingMu.Lock()
			db.recoveryErr = db.newRecoveryRequiredError("recovery bootstrap did not complete")
			db.bindingVerified = false
			db.bindingMu.Unlock()
		}
		_ = db.Close(context.WithoutCancel(ctx))
	}()

	// Establish the brand-new history ID in SQLite before publishing baseline.
	db.mu.Lock()
	if err := db.initLocal(ctx); err != nil {
		db.mu.Unlock()
		return nil, fmt.Errorf("initialize recovery database: %w", err)
	}
	sqlDB := db.db
	db.mu.Unlock()

	if err := writeSQLiteHistoryID(ctx, sqlDB, newID); err != nil {
		return nil, err
	}
	db.bindingMu.Lock()
	db.binding = b
	db.bindingVerified = true
	db.bindingMu.Unlock()

	// Capture local baseline (including committed WAL) and upload to new destination.
	if err := db.Sync(ctx); err != nil {
		return nil, fmt.Errorf("capture recovery baseline: %w", err)
	}
	if err := db.Replica.Sync(ctx); err != nil {
		return nil, fmt.Errorf("upload recovery baseline: %w", err)
	}

	pos, err := db.Pos()
	if err != nil {
		return nil, fmt.Errorf("read recovery baseline position: %w", err)
	}
	if pos.TXID == 0 {
		return nil, fmt.Errorf("recovery baseline produced empty position")
	}

	// Verify every uploaded baseline L0 file by reading it back from opt.Client
	// and checking exact SHA-256, byte length, and LTX integrity.
	var lastInfo *ltx.FileInfo
	for txID := ltx.TXID(1); txID <= pos.TXID; txID++ {
		localPath := db.LTXPath(0, txID, txID)
		localHash, localSize, err := hashFileSHA256(localPath)
		if err != nil {
			return nil, fmt.Errorf("hash local baseline ltx %s: %w", txID, err)
		}
		info, err := verifyRemoteLTXFile(ctx, opt.Client, 0, txID, txID, localHash, localSize)
		if err != nil {
			return nil, fmt.Errorf("verify uploaded baseline ltx %s: %w", txID, err)
		}
		lastInfo = info
	}

	// Baseline is verified on the new destination: atomically activate it.
	db.bindingMu.Lock()
	activeBinding := *db.binding
	activeBinding.State = bindingStateActive
	if err := writeReplicaBinding(metaPath, &activeBinding); err != nil {
		db.bindingMu.Unlock()
		return nil, fmt.Errorf("activate recovery binding: %w", err)
	}
	db.binding = &activeBinding
	db.bindingMu.Unlock()
	bootstrapSucceeded = true

	return lastInfo, nil
}

func verifyRemoteLTXFile(ctx context.Context, client ReplicaClient, level int, minTXID, maxTXID ltx.TXID, wantHash string, wantSize int64) (*ltx.FileInfo, error) {
	rc, err := client.OpenLTXFile(ctx, level, minTXID, maxTXID, 0, 0)
	if err != nil {
		return nil, fmt.Errorf("open remote ltx file: %w", err)
	}
	defer func() { _ = rc.Close() }()

	h := sha256.New()
	var n int64
	tr := io.TeeReader(rc, io.MultiWriter(h, countWriter{n: &n}))
	dec := ltx.NewDecoder(tr)
	if err := dec.Verify(); err != nil {
		return nil, fmt.Errorf("verify remote ltx file: %w", err)
	}
	// Drain any remaining bytes if present.
	if _, err := io.Copy(io.Discard, tr); err != nil {
		return nil, fmt.Errorf("drain remote ltx file: %w", err)
	}
	gotHash := hex.EncodeToString(h.Sum(nil))
	if gotHash != wantHash || n != wantSize {
		return nil, fmt.Errorf("remote ltx digest/size mismatch: got %s (%d bytes), want %s (%d bytes)", gotHash, n, wantHash, wantSize)
	}
	return &ltx.FileInfo{
		Level:   level,
		MinTXID: minTXID,
		MaxTXID: maxTXID,
		Size:    n,
	}, nil
}

type countWriter struct {
	n *int64
}

func (w countWriter) Write(p []byte) (int, error) {
	*w.n += int64(len(p))
	return len(p), nil
}
