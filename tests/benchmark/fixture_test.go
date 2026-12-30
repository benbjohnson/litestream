package benchmark_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	_ "modernc.org/sqlite"

	"github.com/benbjohnson/litestream/tests/benchmark"
)

func TestCreateFixture_DeterministicAndCompressibility(t *testing.T) {
	t.Parallel()

	profiles := []benchmark.Compressibility{
		benchmark.CompressibilityCompressible,
		benchmark.CompressibilityMixed,
		benchmark.CompressibilityIncompressible,
	}

	hashes := make(map[benchmark.Compressibility]string, len(profiles))
	for _, profile := range profiles {
		cfg := benchmark.FixtureConfig{
			Seed:            7,
			Rows:            200,
			PageSize:        4096,
			Compressibility: profile,
			CheckpointState: benchmark.CheckpointCheckpointed,
		}

		f1, err := benchmark.CreateFixture(t.TempDir(), cfg)
		if err != nil {
			t.Fatalf("CreateFixture(%s) run 1: %v", profile, err)
		}
		defer f1.Close()

		f2, err := benchmark.CreateFixture(t.TempDir(), cfg)
		if err != nil {
			t.Fatalf("CreateFixture(%s) run 2: %v", profile, err)
		}
		defer f2.Close()

		if f1.RowCount != cfg.Rows {
			t.Fatalf("profile %s: RowCount = %d, want %d", profile, f1.RowCount, cfg.Rows)
		}
		if f1.LogicalHash == "" {
			t.Fatalf("profile %s: empty LogicalHash", profile)
		}
		if f1.LogicalHash != f2.LogicalHash {
			t.Fatalf("profile %s: non-deterministic hash: %s != %s", profile, f1.LogicalHash, f2.LogicalHash)
		}
		if f1.WALSizeBytes != 0 {
			t.Fatalf("profile %s checkpointed: WALSizeBytes = %d, want 0", profile, f1.WALSizeBytes)
		}
		if err := benchmark.ValidateDatabase(f1.DBPath, f1.RowCount, f1.LogicalHash); err != nil {
			t.Fatalf("ValidateDatabase(%s): %v", profile, err)
		}

		hashes[profile] = f1.LogicalHash
	}

	if hashes[benchmark.CompressibilityCompressible] == hashes[benchmark.CompressibilityMixed] ||
		hashes[benchmark.CompressibilityMixed] == hashes[benchmark.CompressibilityIncompressible] {
		t.Fatalf("expected distinct hashes across compressibility profiles, got %v", hashes)
	}
}

func TestCreateFixture_CommittedWALState(t *testing.T) {
	t.Parallel()

	baseCfg := benchmark.FixtureConfig{
		Seed:            7,
		Rows:            300,
		PageSize:        4096,
		Compressibility: benchmark.CompressibilityMixed,
		WALUpdateRows:   100,
	}

	ckptCfg := baseCfg
	ckptCfg.CheckpointState = benchmark.CheckpointCheckpointed
	ckptFix, err := benchmark.CreateFixture(t.TempDir(), ckptCfg)
	if err != nil {
		t.Fatalf("CreateFixture(checkpointed): %v", err)
	}
	defer ckptFix.Close()

	walCfg := baseCfg
	walCfg.CheckpointState = benchmark.CheckpointCommittedWAL
	walFix, err := benchmark.CreateFixture(t.TempDir(), walCfg)
	if err != nil {
		t.Fatalf("CreateFixture(committed_wal): %v", err)
	}
	defer walFix.Close()

	if ckptFix.WALSizeBytes != 0 {
		t.Fatalf("checkpointed WALSizeBytes = %d, want 0", ckptFix.WALSizeBytes)
	}
	if walFix.WALSizeBytes <= 0 {
		t.Fatalf("committed_wal WALSizeBytes = %d, want > 0", walFix.WALSizeBytes)
	}
	if ckptFix.LogicalHash != walFix.LogicalHash {
		t.Fatalf("checkpointed vs committed_wal logical hash mismatch: %s != %s", ckptFix.LogicalHash, walFix.LogicalHash)
	}
}

func TestValidateDatabase_DetectsMismatches(t *testing.T) {
	t.Parallel()

	fix, err := benchmark.CreateFixture(t.TempDir(), benchmark.FixtureConfig{
		Seed:            7,
		Rows:            50,
		PageSize:        4096,
		Compressibility: benchmark.CompressibilityCompressible,
		CheckpointState: benchmark.CheckpointCheckpointed,
	})
	if err != nil {
		t.Fatalf("CreateFixture: %v", err)
	}
	defer fix.Close()

	if err := benchmark.ValidateDatabase(fix.DBPath, fix.RowCount+1, fix.LogicalHash); err == nil {
		t.Fatal("expected error for wrong row count")
	}
	if err := benchmark.ValidateDatabase(fix.DBPath, fix.RowCount, "0000deadbeef"); err == nil {
		t.Fatal("expected error for wrong logical hash")
	}

	// Corrupt a copy and verify integrity check fails.
	corruptPath := filepath.Join(t.TempDir(), "corrupt.db")
	data, err := os.ReadFile(fix.DBPath)
	if err != nil {
		t.Fatalf("read fixture db: %v", err)
	}
	for i := 100; i < 200 && i < len(data); i++ {
		data[i] ^= 0xff
	}
	if err := os.WriteFile(corruptPath, data, 0o600); err != nil {
		t.Fatalf("write corrupt db: %v", err)
	}
	if err := benchmark.ValidateDatabase(corruptPath, fix.RowCount, fix.LogicalHash); err == nil {
		t.Fatal("expected error for corrupted database")
	}

	// Mutate one row and verify hash mismatch is caught.
	db, err := sql.Open("sqlite", fix.DBPath)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`UPDATE bench_items SET body = 'mutated' WHERE id = 1`); err != nil {
		t.Fatalf("update row: %v", err)
	}
	if err := benchmark.ValidateDatabase(fix.DBPath, fix.RowCount, fix.LogicalHash); err == nil {
		t.Fatal("expected error after row mutation")
	}
}
