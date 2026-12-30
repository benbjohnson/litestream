//go:build benchmark

package benchmark_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/benbjohnson/litestream/tests/benchmark"
)

var (
	buildBinaryOnce sync.Once
	builtBinaryDir  string
	builtBinaryPath string
	buildBinaryErr  error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if builtBinaryDir != "" {
		_ = os.RemoveAll(builtBinaryDir)
	}
	os.Exit(code)
}

// litestreamBinary returns the litestream CLI binary to benchmark. If
// LITESTREAM_BENCH_BIN is set, that explicit path is used; otherwise the binary
// is always built fresh from the current checkout once per test run.
func litestreamBinary(t *testing.T) string {
	t.Helper()

	if explicit := os.Getenv("LITESTREAM_BENCH_BIN"); explicit != "" {
		if _, err := os.Stat(explicit); err != nil {
			t.Fatalf("LITESTREAM_BENCH_BIN=%q: %v", explicit, err)
		}
		return explicit
	}

	buildBinaryOnce.Do(func() {
		dir, err := os.MkdirTemp("", "litestream-bench-bin-*")
		if err != nil {
			buildBinaryErr = err
			return
		}
		out := filepath.Join(dir, "litestream")
		if runtime.GOOS == "windows" {
			out += ".exe"
		}
		cmd := exec.Command("go", "build", "-o", out, "../../cmd/litestream")
		if outBytes, err := cmd.CombinedOutput(); err != nil {
			buildBinaryErr = fmt.Errorf("go build ./cmd/litestream: %w\n%s", err, string(outBytes))
			return
		}
		builtBinaryDir = dir
		builtBinaryPath = out
	})
	if buildBinaryErr != nil {
		t.Fatalf("build litestream binary: %v", buildBinaryErr)
	}
	return builtBinaryPath
}

func TestHarness_LocalEndToEndScenarios(t *testing.T) {
	bin := litestreamBinary(t)

	h, err := benchmark.NewHarness(benchmark.HarnessConfig{
		BinaryPath: bin,
		WorkDir:    t.TempDir(),
		Rounds:     1,
		Fixture: benchmark.FixtureConfig{
			Seed:            7,
			Rows:            200,
			PageSize:        4096,
			Compressibility: benchmark.CompressibilityMixed,
			CheckpointState: benchmark.CheckpointCheckpointed,
		},
		UpdateTxns:       3,
		UpdateRowsPerTxn: 10,
		UpdatePause:      50 * time.Millisecond,
		PacedCommits:     25,
		PacedInterval:    4 * time.Millisecond,
		CutoffDelay:      1500 * time.Millisecond,
		SyncInterval:     200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}

	rep := h.RunSuite(t.Context())
	t.Log("\n" + rep.FormatSummary())

	if rep.Provenance.LitestreamVersion == "" {
		t.Error("expected non-empty Provenance.LitestreamVersion")
	}
	if len(rep.Results) != 4 {
		t.Fatalf("Results len = %d, want 4", len(rep.Results))
	}
	for _, res := range rep.Results {
		if res.Status != benchmark.StatusOK {
			t.Errorf("scenario %s status = %q (err=%q), want ok", res.Scenario, res.Status, res.Error)
		}
		if !res.Validated {
			t.Errorf("scenario %s Validated = false, want true", res.Scenario)
		}
		if res.Elapsed <= 0 {
			t.Errorf("scenario %s Elapsed = %v, want > 0", res.Scenario, res.Elapsed)
		}
		if runtime.GOOS == "darwin" || runtime.GOOS == "linux" {
			if res.PeakRSSBytes <= 0 {
				t.Errorf("scenario %s PeakRSSBytes = %d, want > 0", res.Scenario, res.PeakRSSBytes)
			}
		}
		if res.Scenario == benchmark.ScenarioRestoreWithUpdates && res.ReplicaLTXFiles < 2 {
			t.Errorf("restore_with_updates ReplicaLTXFiles = %d, want >= 2", res.ReplicaLTXFiles)
		}
		if res.Scenario == benchmark.ScenarioPacedWriter {
			if res.WriterCommits != 25 {
				t.Errorf("paced_writer WriterCommits = %d, want 25", res.WriterCommits)
			}
			if res.LastRecoverableCommit != 25 {
				t.Errorf("paced_writer LastRecoverableCommit = %d, want 25", res.LastRecoverableCommit)
			}
			if res.WriterThroughput <= 0 || res.TargetThroughput <= 0 {
				t.Errorf("paced_writer throughput=%f target=%f, want > 0", res.WriterThroughput, res.TargetThroughput)
			}
			if !res.VisibilityLagMeasured {
				t.Error("paced_writer expected VisibilityLagMeasured=true")
			}
		}
	}
}

func TestHarness_FirstCopyVariants(t *testing.T) {
	bin := litestreamBinary(t)

	cases := []struct {
		name string
		comp benchmark.Compressibility
		ckpt benchmark.CheckpointState
	}{
		{"compressible_checkpointed", benchmark.CompressibilityCompressible, benchmark.CheckpointCheckpointed},
		{"incompressible_checkpointed", benchmark.CompressibilityIncompressible, benchmark.CheckpointCheckpointed},
		{"mixed_committed_wal", benchmark.CompressibilityMixed, benchmark.CheckpointCommittedWAL},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, err := benchmark.NewHarness(benchmark.HarnessConfig{
				BinaryPath: bin,
				WorkDir:    t.TempDir(),
				Fixture: benchmark.FixtureConfig{
					Seed:            7,
					Rows:            150,
					PageSize:        4096,
					Compressibility: tc.comp,
					CheckpointState: tc.ckpt,
				},
			})
			if err != nil {
				t.Fatalf("NewHarness: %v", err)
			}

			res := h.RunFirstCopy(t.Context(), 1)
			if res.Status != benchmark.StatusOK {
				t.Fatalf("RunFirstCopy(%s) status=%q err=%q", tc.name, res.Status, res.Error)
			}
			if !res.Validated {
				t.Fatalf("RunFirstCopy(%s) Validated=false", tc.name)
			}
			if tc.ckpt == benchmark.CheckpointCommittedWAL && res.WALSizeBytes <= 0 {
				t.Fatalf("expected non-empty WAL for committed_wal, got %d", res.WALSizeBytes)
			}
		})
	}
}

func TestHarness_PacedWriterInterruptedCutoffRetained(t *testing.T) {
	bin := litestreamBinary(t)

	h, err := benchmark.NewHarness(benchmark.HarnessConfig{
		BinaryPath: bin,
		WorkDir:    t.TempDir(),
		Fixture: benchmark.FixtureConfig{
			Seed:            7,
			Rows:            100,
			PageSize:        4096,
			Compressibility: benchmark.CompressibilityMixed,
			CheckpointState: benchmark.CheckpointCheckpointed,
		},
		PacedCommits:    20,
		PacedInterval:   4 * time.Millisecond,
		CutoffDelay:     50 * time.Millisecond,
		InterruptCutoff: true,
		SyncInterval:    1 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}

	res := h.RunPacedWriter(t.Context(), 1)
	if res.Status != benchmark.StatusInterrupted {
		t.Fatalf("status = %q, want %q (err=%q)", res.Status, benchmark.StatusInterrupted, res.Error)
	}
	if !res.Validated {
		t.Fatal("expected cutoff restore validation to run and succeed on interrupted round")
	}
	if res.WriterCommits != 20 {
		t.Fatalf("WriterCommits = %d, want 20", res.WriterCommits)
	}
	if res.LastRecoverableCommit < 0 || res.LastRecoverableCommit > 20 {
		t.Fatalf("LastRecoverableCommit = %d, want in [0, 20]", res.LastRecoverableCommit)
	}
	if res.LastRecoverableCommit < 20 && res.RestartRecoverableCommit != 20 {
		t.Fatalf("RestartRecoverableCommit = %d, want 20 after restart recovery", res.RestartRecoverableCommit)
	}
}

// TestE2EBenchmark runs the configurable end-to-end CLI benchmark suite when
// LITESTREAM_BENCH_RUN=1 is set. It never enforces fixed wall-clock pass
// criteria; it validates correctness outside timers and emits per-run metrics.
//
// Environment variables:
//   - LITESTREAM_BENCH_RUN=1          Required to execute the full suite
//   - LITESTREAM_BENCH_BIN=/path      Optional explicit litestream binary path
//   - LITESTREAM_BENCH_ROWS=5000      Row count for fixtures (default 5000)
//   - LITESTREAM_BENCH_ROUNDS=3       Rounds per scenario (default 3)
//   - LITESTREAM_BENCH_S3_URL=s3://.. Optional opt-in S3 base URL
//   - LITESTREAM_BENCH_OUT=/path      Optional output prefix for .csv and .json
func TestE2EBenchmark(t *testing.T) {
	if os.Getenv("LITESTREAM_BENCH_RUN") == "" {
		t.Skip("set LITESTREAM_BENCH_RUN=1 to run the full end-to-end CLI benchmark suite")
	}

	bin := litestreamBinary(t)
	rows := envInt("LITESTREAM_BENCH_ROWS", 5000)
	rounds := envInt("LITESTREAM_BENCH_ROUNDS", 3)
	s3URL := os.Getenv("LITESTREAM_BENCH_S3_URL")
	outPrefix := os.Getenv("LITESTREAM_BENCH_OUT")

	variants := []struct {
		comp benchmark.Compressibility
		ckpt benchmark.CheckpointState
	}{
		{benchmark.CompressibilityMixed, benchmark.CheckpointCheckpointed},
		{benchmark.CompressibilityMixed, benchmark.CheckpointCommittedWAL},
		{benchmark.CompressibilityCompressible, benchmark.CheckpointCheckpointed},
		{benchmark.CompressibilityIncompressible, benchmark.CheckpointCheckpointed},
	}

	rep := benchmark.NewReport()
	ctx := context.Background()

	for _, v := range variants {
		h, err := benchmark.NewHarness(benchmark.HarnessConfig{
			BinaryPath: bin,
			WorkDir:    t.TempDir(),
			S3URL:      s3URL,
			Rounds:     rounds,
			Fixture: benchmark.FixtureConfig{
				Seed:            7,
				Rows:            rows,
				PageSize:        4096,
				Compressibility: v.comp,
				CheckpointState: v.ckpt,
			},
			UpdateTxns:       10,
			UpdateRowsPerTxn: 50,
			UpdatePause:      100 * time.Millisecond,
			PacedCommits:     100,
			PacedInterval:    4 * time.Millisecond,
			CutoffDelay:      2500 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewHarness(%s/%s): %v", v.comp, v.ckpt, err)
		}
		if rep.Provenance.LitestreamVersion == "" {
			rep.Provenance = h.Provenance()
		}

		// Run first_copy for every compressibility/checkpoint combination.
		for r := 1; r <= rounds; r++ {
			rep.AddResult(h.RunFirstCopy(ctx, r))
		}

		// Run restore and paced-writer scenarios on the primary mixed/checkpointed fixture.
		if v.comp == benchmark.CompressibilityMixed && v.ckpt == benchmark.CheckpointCheckpointed {
			for r := 1; r <= rounds; r++ {
				rep.AddResult(h.RunSnapshotRestore(ctx, r))
				rep.AddResult(h.RunRestoreWithUpdates(ctx, r))
				rep.AddResult(h.RunPacedWriter(ctx, r))
			}
			if s3URL != "" {
				rep.AddRequestProbe(h.ProbeS3Requests(ctx, benchmark.ScenarioFirstCopy))
				rep.AddRequestProbe(h.ProbeS3Requests(ctx, benchmark.ScenarioSnapshotRestore))
			}
		}
	}

	t.Log("\n" + rep.FormatSummary())

	if outPrefix != "" {
		csvFile, err := os.Create(outPrefix + ".csv")
		if err != nil {
			t.Fatalf("create CSV output: %v", err)
		}
		if err := rep.WriteCSV(csvFile); err != nil {
			_ = csvFile.Close()
			t.Fatalf("write CSV: %v", err)
		}
		if err := csvFile.Close(); err != nil {
			t.Fatalf("close CSV: %v", err)
		}

		jsonFile, err := os.Create(outPrefix + ".json")
		if err != nil {
			t.Fatalf("create JSON output: %v", err)
		}
		if err := rep.WriteJSON(jsonFile); err != nil {
			_ = jsonFile.Close()
			t.Fatalf("write JSON: %v", err)
		}
		if err := jsonFile.Close(); err != nil {
			t.Fatalf("close JSON: %v", err)
		}
		t.Logf("wrote benchmark results to %s.csv and %s.json", outPrefix, outPrefix)
	}
}

func envInt(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}
