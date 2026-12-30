package benchmark

import (
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

// Compressibility controls the entropy of generated fixture rows.
type Compressibility string

const (
	CompressibilityCompressible   Compressibility = "compressible"
	CompressibilityMixed          Compressibility = "mixed"
	CompressibilityIncompressible Compressibility = "incompressible"
)

// CheckpointState controls whether committed pages are checkpointed into the main DB
// or retained in the WAL file before replication begins.
type CheckpointState string

const (
	CheckpointCheckpointed CheckpointState = "checkpointed"
	CheckpointCommittedWAL CheckpointState = "committed_wal"
)

const (
	DefaultSeed     int64 = 7
	DefaultPageSize int   = 4096
	defaultBlobSize int   = 400
)

// FixtureConfig configures deterministic benchmark database generation.
type FixtureConfig struct {
	Seed            int64
	Rows            int
	PageSize        int
	Compressibility Compressibility
	CheckpointState CheckpointState
	// WALUpdateRows is the number of rows updated in a final transaction before
	// checkpointing (for CheckpointCheckpointed) or leaving in the WAL (for
	// CheckpointCommittedWAL). If 0 and CheckpointState == CheckpointCommittedWAL,
	// defaults to max(1, Rows/3).
	WALUpdateRows int
}

func (c FixtureConfig) withDefaults() FixtureConfig {
	if c.Seed == 0 {
		c.Seed = DefaultSeed
	}
	if c.PageSize == 0 {
		c.PageSize = DefaultPageSize
	}
	if c.Compressibility == "" {
		c.Compressibility = CompressibilityMixed
	}
	if c.CheckpointState == "" {
		c.CheckpointState = CheckpointCheckpointed
	}
	if c.WALUpdateRows <= 0 && c.Rows > 0 {
		c.WALUpdateRows = max(1, c.Rows/3)
	}
	return c
}

// Fixture represents a generated benchmark database on disk.
type Fixture struct {
	DBPath       string
	RowCount     int
	LogicalHash  string
	DBSizeBytes  int64
	WALSizeBytes int64

	// db holds an open SQLite connection when CheckpointCommittedWAL is used so
	// SQLite does not auto-checkpoint and delete the WAL on final close.
	db *sql.DB
}

// Close releases any open database handle held by the fixture.
func (f *Fixture) Close() error {
	if f == nil || f.db == nil {
		return nil
	}
	err := f.db.Close()
	f.db = nil
	return err
}

var repeatedWords = []string{
	"alpha", "bravo", "charlie", "delta", "echo", "foxtrot",
	"golf", "hotel", "india", "juliet", "kilo", "lima",
	"litestream", "sqlite", "replication", "snapshot", "restore", "benchmark",
}

// CreateFixture generates a deterministic SQLite database in dir according to cfg.
// The caller must call Fixture.Close() when done.
func CreateFixture(dir string, cfg FixtureConfig) (*Fixture, error) {
	cfg = cfg.withDefaults()
	if cfg.Rows < 0 {
		return nil, fmt.Errorf("rows must be non-negative: %d", cfg.Rows)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir fixture dir: %w", err)
	}

	dbPath := filepath.Join(dir, "bench.db")
	db, err := openSQLite(dbPath)
	if err != nil {
		return nil, err
	}
	keepOpen := false
	defer func() {
		if !keepOpen && db != nil {
			_ = db.Close()
		}
	}()

	if _, err := db.Exec(fmt.Sprintf("PRAGMA page_size = %d", cfg.PageSize)); err != nil {
		return nil, fmt.Errorf("set page_size: %w", err)
	}
	var journalMode string
	if err := db.QueryRow("PRAGMA journal_mode = WAL").Scan(&journalMode); err != nil {
		return nil, fmt.Errorf("set journal_mode=WAL: %w", err)
	}
	if !strings.EqualFold(journalMode, "wal") {
		return nil, fmt.Errorf("expected journal_mode=wal, got %q", journalMode)
	}
	if _, err := db.Exec("PRAGMA synchronous = NORMAL"); err != nil {
		return nil, fmt.Errorf("set synchronous=NORMAL: %w", err)
	}
	if _, err := db.Exec("PRAGMA wal_autocheckpoint = 0"); err != nil {
		return nil, fmt.Errorf("disable wal_autocheckpoint: %w", err)
	}

	if _, err := db.Exec(`
		CREATE TABLE bench_items (
			id INTEGER PRIMARY KEY,
			body TEXT NOT NULL,
			payload BLOB NOT NULL
		);
		CREATE TABLE bench_commits (
			seq INTEGER PRIMARY KEY,
			committed_at_ns INTEGER NOT NULL
		);
	`); err != nil {
		return nil, fmt.Errorf("create schema: %w", err)
	}

	rng := rand.New(rand.NewPCG(uint64(cfg.Seed), 0x9e3779b97f4a7c15))

	tx, err := db.Begin()
	if err != nil {
		return nil, fmt.Errorf("begin insert tx: %w", err)
	}
	stmt, err := tx.Prepare(`INSERT INTO bench_items (id, body, payload) VALUES (?, ?, ?)`)
	if err != nil {
		_ = tx.Rollback()
		return nil, fmt.Errorf("prepare insert: %w", err)
	}

	payload := make([]byte, defaultBlobSize)
	for id := 1; id <= cfg.Rows; id++ {
		body := makeRowBody(rng, cfg.Compressibility, id)
		fillPayload(rng, cfg.Compressibility, payload)
		if _, err := stmt.Exec(id, body, payload); err != nil {
			_ = stmt.Close()
			_ = tx.Rollback()
			return nil, fmt.Errorf("insert row %d: %w", id, err)
		}
	}
	if err := stmt.Close(); err != nil {
		_ = tx.Rollback()
		return nil, fmt.Errorf("close insert stmt: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit insert tx: %w", err)
	}

	// Checkpoint initial load so WAL only reflects the WALUpdateRows stage.
	if err := checkpointTruncate(db); err != nil {
		return nil, fmt.Errorf("initial checkpoint: %w", err)
	}

	// Apply deterministic post-checkpoint updates when requested (shared between
	// checkpointed and committed_wal pairs so logical contents match).
	if cfg.WALUpdateRows > 0 && cfg.Rows > 0 {
		updateCount := min(cfg.WALUpdateRows, cfg.Rows)
		utx, err := db.Begin()
		if err != nil {
			return nil, fmt.Errorf("begin wal update tx: %w", err)
		}
		ustmt, err := utx.Prepare(`UPDATE bench_items SET payload = ? WHERE id = ?`)
		if err != nil {
			_ = utx.Rollback()
			return nil, fmt.Errorf("prepare wal update: %w", err)
		}
		updatePayload := make([]byte, defaultBlobSize)
		for id := 1; id <= updateCount; id++ {
			fillPayload(rng, cfg.Compressibility, updatePayload)
			if _, err := ustmt.Exec(updatePayload, id); err != nil {
				_ = ustmt.Close()
				_ = utx.Rollback()
				return nil, fmt.Errorf("wal update row %d: %w", id, err)
			}
		}
		if err := ustmt.Close(); err != nil {
			_ = utx.Rollback()
			return nil, fmt.Errorf("close wal update stmt: %w", err)
		}
		if err := utx.Commit(); err != nil {
			return nil, fmt.Errorf("commit wal update tx: %w", err)
		}
	}

	if cfg.CheckpointState == CheckpointCheckpointed {
		if err := checkpointTruncate(db); err != nil {
			return nil, fmt.Errorf("final checkpoint: %w", err)
		}
	}

	rowCount, hash, err := ComputeLogicalHash(db)
	if err != nil {
		return nil, fmt.Errorf("compute logical hash: %w", err)
	}

	if cfg.CheckpointState == CheckpointCheckpointed {
		if err := db.Close(); err != nil {
			return nil, fmt.Errorf("close fixture db: %w", err)
		}
		db = nil
	} else {
		keepOpen = true
	}

	dbSize, walSize := fileSizes(dbPath)
	return &Fixture{
		DBPath:       dbPath,
		RowCount:     rowCount,
		LogicalHash:  hash,
		DBSizeBytes:  dbSize,
		WALSizeBytes: walSize,
		db:           db,
	}, nil
}

// ApplyUpdates executes txns deterministic update transactions of rowsPerTxn
// random row updates each, optionally pausing between transactions. It returns
// the resulting row count and logical hash.
func ApplyUpdates(dbPath string, seed int64, totalRows, txns, rowsPerTxn int, pause time.Duration) (int, string, error) {
	if totalRows <= 0 || txns <= 0 || rowsPerTxn <= 0 {
		db, err := openSQLite(dbPath)
		if err != nil {
			return 0, "", err
		}
		defer db.Close()
		return ComputeLogicalHash(db)
	}

	db, err := openSQLite(dbPath)
	if err != nil {
		return 0, "", err
	}
	defer db.Close()

	rng := rand.New(rand.NewPCG(uint64(seed)^0x517cc1b727220a95, 0x2545f4914f6cdd1d))
	buf := make([]byte, defaultBlobSize)

	for t := 0; t < txns; t++ {
		tx, err := db.Begin()
		if err != nil {
			return 0, "", fmt.Errorf("begin update tx %d: %w", t+1, err)
		}
		stmt, err := tx.Prepare(`UPDATE bench_items SET body = ?, payload = ? WHERE id = ?`)
		if err != nil {
			_ = tx.Rollback()
			return 0, "", fmt.Errorf("prepare update tx %d: %w", t+1, err)
		}
		for i := 0; i < rowsPerTxn; i++ {
			id := rng.IntN(totalRows) + 1
			body := fmt.Sprintf("updated-tx-%d-row-%d-%s", t+1, id, repeatedWords[rng.IntN(len(repeatedWords))])
			fillRandomBytes(rng, buf)
			if _, err := stmt.Exec(body, buf, id); err != nil {
				_ = stmt.Close()
				_ = tx.Rollback()
				return 0, "", fmt.Errorf("update tx %d row %d: %w", t+1, id, err)
			}
		}
		if err := stmt.Close(); err != nil {
			_ = tx.Rollback()
			return 0, "", fmt.Errorf("close update stmt %d: %w", t+1, err)
		}
		if err := tx.Commit(); err != nil {
			return 0, "", fmt.Errorf("commit update tx %d: %w", t+1, err)
		}
		if pause > 0 && t+1 < txns {
			time.Sleep(pause)
		}
	}

	return ComputeLogicalHash(db)
}

// ValidateDatabase verifies SQLite integrity, expected row count, and deterministic
// logical hash for the database at path. Call outside timed benchmark regions.
func ValidateDatabase(path string, expectedRows int, expectedHash string) error {
	if _, err := os.Stat(path); err != nil {
		return fmt.Errorf("stat database %s: %w", path, err)
	}

	db, err := openSQLite(path)
	if err != nil {
		return err
	}
	defer db.Close()

	var integrity string
	if err := db.QueryRow("PRAGMA integrity_check").Scan(&integrity); err != nil {
		return fmt.Errorf("integrity_check query: %w", err)
	}
	if integrity != "ok" {
		return fmt.Errorf("integrity_check failed: %s", integrity)
	}

	rowCount, hash, err := ComputeLogicalHash(db)
	if err != nil {
		return fmt.Errorf("compute logical hash: %w", err)
	}
	if rowCount != expectedRows {
		return fmt.Errorf("row count = %d, want %d", rowCount, expectedRows)
	}
	if expectedHash != "" && hash != expectedHash {
		return fmt.Errorf("logical hash = %s, want %s", hash, expectedHash)
	}
	return nil
}

// QueryMaxCommit returns the highest committed sequence number in bench_commits,
// or 0 if no commits exist.
func QueryMaxCommit(path string) (int, error) {
	db, err := openSQLite(path)
	if err != nil {
		return 0, err
	}
	defer db.Close()

	var integrity string
	if err := db.QueryRow("PRAGMA integrity_check").Scan(&integrity); err != nil {
		return 0, fmt.Errorf("integrity_check: %w", err)
	}
	if integrity != "ok" {
		return 0, fmt.Errorf("integrity_check failed: %s", integrity)
	}

	var maxSeq sql.NullInt64
	if err := db.QueryRow("SELECT MAX(seq) FROM bench_commits").Scan(&maxSeq); err != nil {
		return 0, fmt.Errorf("query max commit: %w", err)
	}
	if !maxSeq.Valid {
		return 0, nil
	}
	return int(maxSeq.Int64), nil
}

// ComputeLogicalHash computes a deterministic SHA-256 hash over bench_items ordered
// by id, encoding each row as 8-byte big-endian id, 4-byte body length, body bytes,
// 4-byte payload length, and payload bytes.
func ComputeLogicalHash(db *sql.DB) (int, string, error) {
	rows, err := db.Query(`SELECT id, body, payload FROM bench_items ORDER BY id`)
	if err != nil {
		return 0, "", fmt.Errorf("query bench_items: %w", err)
	}
	defer rows.Close()

	h := sha256.New()
	var (
		count  int
		idBuf  [8]byte
		lenBuf [4]byte
	)
	for rows.Next() {
		var (
			id      int64
			body    string
			payload []byte
		)
		if err := rows.Scan(&id, &body, &payload); err != nil {
			return 0, "", fmt.Errorf("scan row: %w", err)
		}
		binary.BigEndian.PutUint64(idBuf[:], uint64(id))
		h.Write(idBuf[:])
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(body)))
		h.Write(lenBuf[:])
		h.Write([]byte(body))
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(payload)))
		h.Write(lenBuf[:])
		h.Write(payload)
		count++
	}
	if err := rows.Err(); err != nil {
		return 0, "", fmt.Errorf("iterate rows: %w", err)
	}

	return count, hex.EncodeToString(h.Sum(nil)), nil
}

func checkpointTruncate(db *sql.DB) error {
	var busy, logFrames, checkpointed int
	if err := db.QueryRow("PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &logFrames, &checkpointed); err != nil {
		return err
	}
	if busy != 0 {
		return fmt.Errorf("wal_checkpoint(TRUNCATE) busy=%d (log=%d checkpointed=%d)", busy, logFrames, checkpointed)
	}
	return nil
}

func openSQLite(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %s: %w", path, err)
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("PRAGMA busy_timeout = 5000"); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("set busy_timeout: %w", err)
	}
	return db, nil
}

func makeRowBody(rng *rand.Rand, comp Compressibility, id int) string {
	switch comp {
	case CompressibilityIncompressible:
		var raw [48]byte
		fillRandomBytes(rng, raw[:])
		return hex.EncodeToString(raw[:])
	case CompressibilityCompressible:
		w := repeatedWords[id%len(repeatedWords)]
		return strings.Repeat(w+" ", 12)
	default: // CompressibilityMixed
		var sb strings.Builder
		sb.Grow(96)
		for i := 0; i < 12; i++ {
			if i > 0 {
				sb.WriteByte(' ')
			}
			sb.WriteString(repeatedWords[rng.IntN(len(repeatedWords))])
		}
		return sb.String()
	}
}

func fillPayload(rng *rand.Rand, comp Compressibility, dst []byte) {
	switch comp {
	case CompressibilityCompressible:
		clear(dst)
	default: // Mixed and Incompressible use pseudo-random blobs
		fillRandomBytes(rng, dst)
	}
}

func fillRandomBytes(rng *rand.Rand, dst []byte) {
	for i := 0; i < len(dst); i += 8 {
		v := rng.Uint64()
		n := min(8, len(dst)-i)
		for j := 0; j < n; j++ {
			dst[i+j] = byte(v >> (8 * j))
		}
	}
}

func fileSizes(dbPath string) (dbSize, walSize int64) {
	if fi, err := os.Stat(dbPath); err == nil {
		dbSize = fi.Size()
	}
	if fi, err := os.Stat(dbPath + "-wal"); err == nil {
		walSize = fi.Size()
	}
	return dbSize, walSize
}
