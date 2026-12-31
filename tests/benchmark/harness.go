package benchmark

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// HarnessConfig controls end-to-end CLI benchmark execution.
type HarnessConfig struct {
	// BinaryPath is the path to the litestream CLI binary.
	BinaryPath string
	// WorkDir is the root directory for temporary fixtures, replicas, and restores.
	WorkDir string
	// S3URL is an opt-in S3 replica base URL (e.g. "s3://bucket/prefix").
	// When empty, all benchmarks run against local file:// replicas.
	S3URL string

	Rounds  int
	Fixture FixtureConfig

	// Update workload settings for restore_with_updates.
	UpdateTxns       int
	UpdateRowsPerTxn int
	UpdatePause      time.Duration

	// Paced writer settings for paced_writer.
	PacedCommits    int
	PacedInterval   time.Duration
	CutoffDelay     time.Duration
	InterruptCutoff bool

	// SyncInterval optionally overrides Litestream's sync-interval in generated
	// config files. Zero uses Litestream's default (1s).
	SyncInterval time.Duration
}

func (c HarnessConfig) withDefaults() HarnessConfig {
	if c.Rounds <= 0 {
		c.Rounds = 1
	}
	c.Fixture = c.Fixture.withDefaults()
	if c.Fixture.Rows == 0 {
		c.Fixture.Rows = 1000
	}
	if c.UpdateTxns <= 0 {
		c.UpdateTxns = 5
	}
	if c.UpdateRowsPerTxn <= 0 {
		c.UpdateRowsPerTxn = 20
	}
	if c.PacedCommits <= 0 {
		c.PacedCommits = 50
	}
	if c.PacedInterval <= 0 {
		c.PacedInterval = 4 * time.Millisecond
	}
	if c.CutoffDelay <= 0 {
		c.CutoffDelay = 2500 * time.Millisecond
	}
	return c
}

func (c HarnessConfig) backendName() string {
	if c.S3URL != "" {
		return "s3"
	}
	return "local"
}

// Harness orchestrates repeatable end-to-end CLI benchmarks for Litestream.
type Harness struct {
	cfg               HarnessConfig
	litestreamVersion string
}

// NewHarness creates a benchmark harness from cfg.
func NewHarness(cfg HarnessConfig) (*Harness, error) {
	cfg = cfg.withDefaults()
	if cfg.BinaryPath == "" {
		return nil, errors.New("BinaryPath is required")
	}
	if _, err := os.Stat(cfg.BinaryPath); err != nil {
		return nil, fmt.Errorf("stat litestream binary %s: %w", cfg.BinaryPath, err)
	}
	if cfg.WorkDir == "" {
		return nil, errors.New("WorkDir is required")
	}
	if err := os.MkdirAll(cfg.WorkDir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir workdir: %w", err)
	}
	h := &Harness{cfg: cfg}
	if _, _, _, out, err := h.runLitestream(context.Background(), nil, "version"); err == nil {
		h.litestreamVersion = strings.TrimSpace(out)
	}
	return h, nil
}

// Provenance returns report provenance populated with binary version and harness config.
func (h *Harness) Provenance() Provenance {
	return Provenance{
		LitestreamVersion: h.litestreamVersion,
		GoVersion:         runtime.Version(),
		GOOS:              runtime.GOOS,
		GOARCH:            runtime.GOARCH,
		Timestamp:         time.Now().UTC().Format(time.RFC3339),
		Rows:              h.cfg.Fixture.Rows,
		PageSize:          h.cfg.Fixture.PageSize,
		Seed:              h.cfg.Fixture.Seed,
		Rounds:            h.cfg.Rounds,
		SyncInterval:      h.cfg.SyncInterval,
		CutoffDelay:       h.cfg.CutoffDelay,
		PacedCommits:      h.cfg.PacedCommits,
		PacedInterval:     h.cfg.PacedInterval,
	}
}

// RunFirstCopy benchmarks `litestream replicate -once` on a fresh deterministic
// fixture and validates the resulting backup outside the timer.
func (h *Harness) RunFirstCopy(ctx context.Context, round int) RunResult {
	res := h.newResult(round, ScenarioFirstCopy, h.cfg.Fixture.CheckpointState)
	roundDir, err := h.makeRoundDir(ScenarioFirstCopy, round)
	if err != nil {
		return failResult(res, err)
	}

	fix, err := CreateFixture(filepath.Join(roundDir, "src"), h.cfg.Fixture)
	if err != nil {
		return failResult(res, fmt.Errorf("create fixture: %w", err))
	}
	defer fix.Close()

	res.DBSizeBytes = fix.DBSizeBytes
	res.WALSizeBytes = fix.WALSizeBytes

	replicaURL, replicaDir := h.replicaLocation(roundDir, ScenarioFirstCopy, round)
	args, err := h.replicateArgs(roundDir, fix.DBPath, replicaURL, true)
	if err != nil {
		return failResult(res, err)
	}

	elapsed, cpuTime, peakRSS, output, runErr := h.runLitestream(ctx, nil, args...)
	res.Elapsed = elapsed
	res.CPUTime = cpuTime
	res.PeakRSSBytes = peakRSS

	// Release WAL writer connection before post-run validation.
	_ = fix.Close()

	if replicaDir != "" {
		res.ReplicaLTXFiles, res.ReplicaLTXBytes = replicaLTXStats(replicaDir)
	}

	if runErr != nil {
		return commandErrorResult(ctx, res, runErr, output)
	}

	// Validate outside the timer: restore and verify integrity + logical hash.
	restoredPath := filepath.Join(roundDir, "restored.db")
	if _, _, _, out, err := h.runLitestream(ctx, nil, "restore", "-o", restoredPath, replicaURL); err != nil {
		return failResult(res, fmt.Errorf("post-copy restore validation failed: %w (%s)", err, trimLog(out)))
	}
	if err := ValidateDatabase(restoredPath, fix.RowCount, fix.LogicalHash); err != nil {
		return failResult(res, fmt.Errorf("post-copy db validation failed: %w", err))
	}

	res.Validated = true
	res.Status = StatusOK
	return res
}

// RunSnapshotRestore benchmarks `litestream restore` from a snapshot-only replica
// and validates integrity and logical contents outside the timer.
func (h *Harness) RunSnapshotRestore(ctx context.Context, round int) RunResult {
	res := h.newResult(round, ScenarioSnapshotRestore, h.cfg.Fixture.CheckpointState)
	roundDir, err := h.makeRoundDir(ScenarioSnapshotRestore, round)
	if err != nil {
		return failResult(res, err)
	}

	fix, err := CreateFixture(filepath.Join(roundDir, "src"), h.cfg.Fixture)
	if err != nil {
		return failResult(res, fmt.Errorf("create fixture: %w", err))
	}
	defer fix.Close()

	res.DBSizeBytes = fix.DBSizeBytes
	res.WALSizeBytes = fix.WALSizeBytes

	replicaURL, replicaDir := h.replicaLocation(roundDir, ScenarioSnapshotRestore, round)
	repArgs, err := h.replicateArgs(roundDir, fix.DBPath, replicaURL, true)
	if err != nil {
		return failResult(res, err)
	}
	if _, _, _, out, err := h.runLitestream(ctx, nil, repArgs...); err != nil {
		return failResult(res, fmt.Errorf("setup snapshot replicate failed: %w (%s)", err, trimLog(out)))
	}
	_ = fix.Close()

	if replicaDir != "" {
		res.ReplicaLTXFiles, res.ReplicaLTXBytes = replicaLTXStats(replicaDir)
	}

	restoredPath := filepath.Join(roundDir, "restored.db")
	elapsed, cpuTime, peakRSS, output, runErr := h.runLitestream(ctx, nil, "restore", "-o", restoredPath, replicaURL)
	res.Elapsed = elapsed
	res.CPUTime = cpuTime
	res.PeakRSSBytes = peakRSS

	if runErr != nil {
		return commandErrorResult(ctx, res, runErr, output)
	}

	if err := ValidateDatabase(restoredPath, fix.RowCount, fix.LogicalHash); err != nil {
		return failResult(res, fmt.Errorf("restore validation failed: %w", err))
	}

	res.Validated = true
	res.Status = StatusOK
	return res
}

// RunRestoreWithUpdates benchmarks `litestream restore` across a snapshot plus
// incremental LTX updates and validates the restored database outside the timer.
func (h *Harness) RunRestoreWithUpdates(ctx context.Context, round int) RunResult {
	res := h.newResult(round, ScenarioRestoreWithUpdates, CheckpointCheckpointed)
	roundDir, err := h.makeRoundDir(ScenarioRestoreWithUpdates, round)
	if err != nil {
		return failResult(res, err)
	}

	setupCfg := h.cfg.Fixture
	setupCfg.CheckpointState = CheckpointCheckpointed
	fix, err := CreateFixture(filepath.Join(roundDir, "src"), setupCfg)
	if err != nil {
		return failResult(res, fmt.Errorf("create fixture: %w", err))
	}
	defer fix.Close()

	replicaURL, replicaDir := h.replicaLocation(roundDir, ScenarioRestoreWithUpdates, round)
	repArgs, err := h.replicateArgs(roundDir, fix.DBPath, replicaURL, false)
	if err != nil {
		return failResult(res, err)
	}

	proc, err := h.startLitestream(ctx, nil, repArgs...)
	if err != nil {
		return failResult(res, fmt.Errorf("start replicate for setup: %w", err))
	}
	defer proc.ensureReaped()

	if err := waitForInitialLTX(ctx, replicaDir, 15*time.Second); err != nil {
		return failResult(res, fmt.Errorf("wait for initial snapshot: %w", err))
	}

	// Use fixed seed so all rounds apply identical deterministic updates.
	finalRows, finalHash, err := ApplyUpdates(
		fix.DBPath,
		h.cfg.Fixture.Seed,
		fix.RowCount,
		h.cfg.UpdateTxns,
		h.cfg.UpdateRowsPerTxn,
		h.cfg.UpdatePause,
	)
	if err != nil {
		return failResult(res, fmt.Errorf("apply updates: %w", err))
	}

	if _, _, _, out, err := proc.stopGraceful(15 * time.Second); err != nil {
		return failResult(res, fmt.Errorf("stop setup replicate: %w (%s)", err, trimLog(out)))
	}

	res.DBSizeBytes, res.WALSizeBytes = fileSizes(fix.DBPath)
	if replicaDir != "" {
		res.ReplicaLTXFiles, res.ReplicaLTXBytes = replicaLTXStats(replicaDir)
	}

	restoredPath := filepath.Join(roundDir, "restored.db")
	elapsed, cpuTime, peakRSS, output, runErr := h.runLitestream(ctx, nil, "restore", "-o", restoredPath, replicaURL)
	res.Elapsed = elapsed
	res.CPUTime = cpuTime
	res.PeakRSSBytes = peakRSS

	if runErr != nil {
		return commandErrorResult(ctx, res, runErr, output)
	}

	if err := ValidateDatabase(restoredPath, finalRows, finalHash); err != nil {
		return failResult(res, fmt.Errorf("restore-with-updates validation failed: %w", err))
	}

	res.Validated = true
	res.Status = StatusOK
	return res
}

// RunPacedWriter benchmarks continuous replication under a ticker-paced writer,
// recording achieved vs target writer throughput, L0-TXID-attributed visibility
// lag, and the last recoverable commit observed at the fixed cutoff BEFORE
// graceful shutdown sync. Failed and interrupted rounds are retained.
func (h *Harness) RunPacedWriter(ctx context.Context, round int) RunResult {
	res := h.newResult(round, ScenarioPacedWriter, CheckpointCheckpointed)
	res.ExpectedCommits = h.cfg.PacedCommits
	if h.cfg.PacedInterval > 0 {
		res.TargetThroughput = 1.0 / h.cfg.PacedInterval.Seconds()
	}

	roundDir, err := h.makeRoundDir(ScenarioPacedWriter, round)
	if err != nil {
		return failResult(res, err)
	}

	setupCfg := h.cfg.Fixture
	setupCfg.CheckpointState = CheckpointCheckpointed
	fix, err := CreateFixture(filepath.Join(roundDir, "src"), setupCfg)
	if err != nil {
		return failResult(res, fmt.Errorf("create fixture: %w", err))
	}
	defer fix.Close()

	res.DBSizeBytes = fix.DBSizeBytes
	res.WALSizeBytes = fix.WALSizeBytes

	replicaURL, replicaDir := h.replicaLocation(roundDir, ScenarioPacedWriter, round)
	res.SourceDBPath = fix.DBPath
	res.ReplicaURL = replicaURL
	repArgs, err := h.replicateArgs(roundDir, fix.DBPath, replicaURL, false)
	if err != nil {
		return failResult(res, err)
	}

	proc, err := h.startLitestream(ctx, nil, repArgs...)
	if err != nil {
		return failResult(res, fmt.Errorf("start replicate: %w", err))
	}
	defer proc.ensureReaped()

	if err := waitForInitialLTX(ctx, replicaDir, 15*time.Second); err != nil {
		return failResult(res, fmt.Errorf("wait for initial snapshot: %w", err))
	}

	// Observe level-0 LTX files only so visibility lag can be attributed to the
	// exact commit sequence contained in each L0 transaction file.
	observer := startL0Observer(replicaDir)

	writerDB, err := openSQLite(fix.DBPath)
	if err != nil {
		observer.stop()
		return failResult(res, fmt.Errorf("open writer db: %w", err))
	}
	defer writerDB.Close()

	commitTimes := make([]time.Time, 0, h.cfg.PacedCommits)
	writerStart := time.Now()
	interrupted := false
	var writerErr error

	ticker := time.NewTicker(h.cfg.PacedInterval)
	defer ticker.Stop()

	for seq := 1; seq <= h.cfg.PacedCommits; seq++ {
		if seq > 1 {
			select {
			case <-ctx.Done():
				interrupted = true
			case <-ticker.C:
			}
			if interrupted {
				break
			}
		} else if ctx.Err() != nil {
			interrupted = true
			break
		}

		now := time.Now()
		tx, err := writerDB.Begin()
		if err != nil {
			writerErr = fmt.Errorf("begin commit %d: %w", seq, err)
			break
		}
		if _, err := tx.Exec(`INSERT INTO bench_commits (seq, committed_at_ns) VALUES (?, ?)`, seq, now.UnixNano()); err != nil {
			_ = tx.Rollback()
			writerErr = fmt.Errorf("insert commit %d: %w", seq, err)
			break
		}
		if fix.RowCount > 0 {
			targetID := ((seq - 1) % fix.RowCount) + 1
			if _, err := tx.Exec(`UPDATE bench_items SET body = ? WHERE id = ?`, fmt.Sprintf("paced-commit-%d", seq), targetID); err != nil {
				_ = tx.Rollback()
				writerErr = fmt.Errorf("update item for commit %d: %w", seq, err)
				break
			}
		}
		if err := tx.Commit(); err != nil {
			writerErr = fmt.Errorf("commit %d: %w", seq, err)
			break
		}
		commitTimes = append(commitTimes, time.Now())
	}

	writerElapsed := time.Since(writerStart)
	res.WriterCommits = len(commitTimes)
	if writerElapsed > 0 && len(commitTimes) > 0 {
		res.WriterThroughput = float64(len(commitTimes)) / writerElapsed.Seconds()
	}

	// Fixed cutoff delay after writer stops.
	if !interrupted && writerErr == nil && h.cfg.CutoffDelay > 0 {
		if !sleepContext(ctx, h.cfg.CutoffDelay) {
			interrupted = true
		}
	}

	// Snapshot the cutoff replica state BEFORE graceful shutdown sync so
	// LastRecoverableCommit reflects what was actually published at the cutoff.
	// If InterruptCutoff is set, SIGKILL Litestream at the cutoff first.
	valCtx := context.WithoutCancel(ctx)
	var (
		elapsed, cpuTime time.Duration
		peakRSS          int64
		procOut          string
		stopErr          error
		l0Files          []observedL0File
	)

	if h.cfg.InterruptCutoff || interrupted || ctx.Err() != nil {
		interrupted = true
		elapsed, cpuTime, peakRSS, procOut, stopErr = proc.stopKill()
		l0Files = observer.stop()
	}

	cutoffRestoredPath := filepath.Join(roundDir, "restored-cutoff.db")
	_, _, _, cutoffRestoreOut, cutoffRestoreErr := h.runLitestream(valCtx, nil, "restore", "-o", cutoffRestoredPath, replicaURL)

	if !interrupted {
		l0Files = observer.stop()
		elapsed, cpuTime, peakRSS, procOut, stopErr = proc.stopGraceful(15 * time.Second)
	}
	_ = writerDB.Close()

	res.Elapsed = elapsed
	res.CPUTime = cpuTime
	res.PeakRSSBytes = peakRSS
	if replicaDir != "" {
		res.ReplicaLTXFiles, res.ReplicaLTXBytes = replicaLTXStats(replicaDir)
	}

	if cutoffRestoreErr != nil {
		if writerErr != nil {
			return failResult(res, fmt.Errorf("writer error: %v; cutoff restore failed: %w (%s)", writerErr, cutoffRestoreErr, trimLog(cutoffRestoreOut)))
		}
		return failResult(res, fmt.Errorf("cutoff restore failed: %w (%s)", cutoffRestoreErr, trimLog(cutoffRestoreOut)))
	}

	lastCommit, err := QueryMaxCommit(cutoffRestoredPath)
	if err != nil {
		return failResult(res, fmt.Errorf("query cutoff max commit: %w", err))
	}
	res.LastRecoverableCommit = lastCommit
	res.Validated = true

	// Compute exact commit-to-L0-file visibility lag outside the timer by
	// resolving the max commit seq covered by each observed L0 TXID.
	var probeErr error
	if replicaDir != "" && len(l0Files) > 0 && len(commitTimes) > 0 {
		coveredFiles, err := h.resolveL0CommitCoverage(valCtx, roundDir, replicaURL, l0Files)
		if err != nil {
			probeErr = fmt.Errorf("resolve visibility lag: %w", err)
		} else {
			medLag, p95Lag, maxLag, uncovered, measured := computeCommitVisibilityLag(commitTimes, coveredFiles)
			res.VisibilityLagMeasured = measured
			res.VisibilityLagMedian = medLag
			res.VisibilityLagP95 = p95Lag
			res.VisibilityLagMax = maxLag
			res.UncoveredCommits = uncovered
		}
	} else if len(commitTimes) > 0 && replicaDir != "" {
		res.UncoveredCommits = len(commitTimes)
	}

	// If not all commits were published at the cutoff, record whether restarting
	// Litestream with the source DB and WAL available recovers the remainder.
	var restartErr error
	if lastCommit < res.WriterCommits {
		restartDir := filepath.Join(roundDir, "restart-recovery")
		if err := os.MkdirAll(restartDir, 0o755); err != nil {
			restartErr = fmt.Errorf("mkdir restart-recovery: %w", err)
		} else if rec, err := h.VerifyRestartRecovery(valCtx, fix.DBPath, replicaURL, restartDir); err != nil {
			restartErr = fmt.Errorf("verify restart recovery: %w", err)
		} else {
			res.RestartRecoverableCommit = rec
		}
	}

	if writerErr != nil {
		res.Status = StatusFailed
		res.Error = writerErr.Error()
		return res
	}
	if interrupted {
		res.Status = StatusInterrupted
		res.Error = fmt.Sprintf("interrupted at cutoff: recovered %d/%d commits", lastCommit, res.ExpectedCommits)
		if restartErr != nil {
			res.Error += "; " + restartErr.Error()
		}
		if probeErr != nil {
			res.Error += "; " + probeErr.Error()
		}
		return res
	}
	if stopErr != nil {
		res.Status = StatusFailed
		res.Error = fmt.Sprintf("litestream stop error: %v (%s)", stopErr, trimLog(procOut))
		return res
	}
	if lastCommit < res.ExpectedCommits {
		res.Status = StatusInterrupted
		res.Error = fmt.Sprintf("cutoff reached before full catch-up: recovered %d/%d commits", lastCommit, res.ExpectedCommits)
		if restartErr != nil {
			res.Error += "; " + restartErr.Error()
		}
		if probeErr != nil {
			res.Error += "; " + probeErr.Error()
		}
		return res
	}
	if probeErr != nil {
		res.Status = StatusFailed
		res.Error = probeErr.Error()
		return res
	}

	res.Status = StatusOK
	return res
}

// VerifyRestartRecovery restarts Litestream once with the source database and WAL
// still available, restores from the replica, and returns the highest recovered
// commit sequence number.
func (h *Harness) VerifyRestartRecovery(ctx context.Context, dbPath, replicaURL, workDir string) (int, error) {
	repArgs, err := h.replicateArgs(workDir, dbPath, replicaURL, true)
	if err != nil {
		return 0, err
	}
	if _, _, _, out, err := h.runLitestream(ctx, nil, repArgs...); err != nil {
		return 0, fmt.Errorf("restart replicate -once failed: %w (%s)", err, trimLog(out))
	}
	restoredPath := filepath.Join(workDir, "restored-after-restart.db")
	if _, _, _, out, err := h.runLitestream(ctx, nil, "restore", "-o", restoredPath, replicaURL); err != nil {
		return 0, fmt.Errorf("post-restart restore failed: %w (%s)", err, trimLog(out))
	}
	return QueryMaxCommit(restoredPath)
}

// ProbeS3Requests runs a dedicated un-timed pass with LITESTREAM_S3_DEBUG=request
// to record S3 HTTP request counts separately from timed network runs.
func (h *Harness) ProbeS3Requests(ctx context.Context, scenario Scenario) RequestProbeResult {
	probe := RequestProbeResult{
		Scenario:        scenario,
		Backend:         h.cfg.backendName(),
		Compressibility: h.cfg.Fixture.Compressibility,
		CheckpointState: h.cfg.Fixture.CheckpointState,
	}
	if h.cfg.S3URL == "" {
		probe.Status = StatusFailed
		probe.Error = "S3URL not configured"
		return probe
	}

	probeDir, err := h.makeRoundDir(scenario, 0)
	if err != nil {
		probe.Status = StatusFailed
		probe.Error = err.Error()
		return probe
	}

	fix, err := CreateFixture(filepath.Join(probeDir, "src"), h.cfg.Fixture)
	if err != nil {
		probe.Status = StatusFailed
		probe.Error = fmt.Sprintf("create fixture: %v", err)
		return probe
	}
	defer fix.Close()

	replicaURL, _ := h.replicaLocation(probeDir, scenario, 0)
	debugEnv := []string{"LITESTREAM_S3_DEBUG=request"}

	switch scenario {
	case ScenarioFirstCopy:
		args, err := h.replicateArgs(probeDir, fix.DBPath, replicaURL, true)
		if err != nil {
			probe.Status = StatusFailed
			probe.Error = err.Error()
			return probe
		}
		_, _, _, out, err := h.runLitestream(ctx, debugEnv, args...)
		probe.Requests = ParseS3RequestCounts(out)
		if err != nil {
			probe.Status = StatusFailed
			probe.Error = fmt.Sprintf("probe replicate: %v", err)
			return probe
		}
	case ScenarioSnapshotRestore:
		repArgs, err := h.replicateArgs(probeDir, fix.DBPath, replicaURL, true)
		if err != nil {
			probe.Status = StatusFailed
			probe.Error = err.Error()
			return probe
		}
		if _, _, _, out, err := h.runLitestream(ctx, nil, repArgs...); err != nil {
			probe.Status = StatusFailed
			probe.Error = fmt.Sprintf("probe setup replicate: %v (%s)", err, trimLog(out))
			return probe
		}
		restoredPath := filepath.Join(probeDir, "restored.db")
		_, _, _, out, err := h.runLitestream(ctx, debugEnv, "restore", "-o", restoredPath, replicaURL)
		probe.Requests = ParseS3RequestCounts(out)
		if err != nil {
			probe.Status = StatusFailed
			probe.Error = fmt.Sprintf("probe restore: %v", err)
			return probe
		}
	default:
		probe.Status = StatusFailed
		probe.Error = fmt.Sprintf("unsupported request probe scenario: %s", scenario)
		return probe
	}

	probe.Status = StatusOK
	return probe
}

// RunSuite executes all four scenarios for cfg.Rounds rounds each, retaining
// failed and interrupted rounds in the returned Report. When S3URL is set, it
// also runs separate S3 request-count probes outside the timed runs.
func (h *Harness) RunSuite(ctx context.Context) *Report {
	rep := NewReport()
	rep.Provenance = h.Provenance()
	for r := 1; r <= h.cfg.Rounds; r++ {
		rep.AddResult(h.RunFirstCopy(ctx, r))
		rep.AddResult(h.RunSnapshotRestore(ctx, r))
		rep.AddResult(h.RunRestoreWithUpdates(ctx, r))
		rep.AddResult(h.RunPacedWriter(ctx, r))
	}
	if h.cfg.S3URL != "" {
		rep.AddRequestProbe(h.ProbeS3Requests(ctx, ScenarioFirstCopy))
		rep.AddRequestProbe(h.ProbeS3Requests(ctx, ScenarioSnapshotRestore))
	}
	return rep
}

func (h *Harness) newResult(round int, scenario Scenario, ckpt CheckpointState) RunResult {
	return RunResult{
		Round:           round,
		Scenario:        scenario,
		Backend:         h.cfg.backendName(),
		Compressibility: h.cfg.Fixture.Compressibility,
		CheckpointState: ckpt,
	}
}

func (h *Harness) makeRoundDir(scenario Scenario, round int) (string, error) {
	name := fmt.Sprintf("%s-%s-%s-r%d-%d",
		scenario, h.cfg.Fixture.Compressibility, h.cfg.Fixture.CheckpointState, round, time.Now().UnixNano())
	dir := filepath.Join(h.cfg.WorkDir, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("mkdir round dir: %w", err)
	}
	return dir, nil
}

func (h *Harness) replicaLocation(roundDir string, scenario Scenario, round int) (replicaURL, localDir string) {
	if h.cfg.S3URL != "" {
		base := strings.TrimRight(h.cfg.S3URL, "/")
		sub := fmt.Sprintf("%s-%s-%s-r%d-%d",
			scenario, h.cfg.Fixture.Compressibility, h.cfg.Fixture.CheckpointState, round, time.Now().UnixNano())
		return base + "/" + sub, ""
	}
	localDir = filepath.Join(roundDir, "replica")
	return "file://" + filepath.ToSlash(localDir), localDir
}

func (h *Harness) replicateArgs(roundDir, dbPath, replicaURL string, once bool) ([]string, error) {
	if h.cfg.SyncInterval <= 0 {
		args := []string{"replicate"}
		if once {
			args = append(args, "-once")
		}
		args = append(args, dbPath, replicaURL)
		return args, nil
	}

	cfgPath := filepath.Join(roundDir, "litestream.yml")
	cfgYAML := fmt.Sprintf("dbs:\n  - path: %q\n    replica:\n      url: %q\n      sync-interval: %s\n",
		dbPath, replicaURL, h.cfg.SyncInterval.String())
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		return nil, fmt.Errorf("write litestream config: %w", err)
	}
	args := []string{"replicate", "-config", cfgPath}
	if once {
		args = append(args, "-once")
	}
	return args, nil
}

func (h *Harness) runLitestream(ctx context.Context, extraEnv []string, args ...string) (elapsed, cpuTime time.Duration, peakRSS int64, output string, err error) {
	cmd := exec.CommandContext(ctx, h.cfg.BinaryPath, args...)
	if len(extraEnv) > 0 {
		cmd.Env = append(os.Environ(), extraEnv...)
	}
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf

	start := time.Now()
	err = cmd.Run()
	elapsed = time.Since(start)
	if ps := cmd.ProcessState; ps != nil {
		cpuTime = ps.UserTime() + ps.SystemTime()
		peakRSS = PeakRSSBytes(ps)
	}
	return elapsed, cpuTime, peakRSS, buf.String(), err
}

type bgProcess struct {
	cmd    *exec.Cmd
	start  time.Time
	buf    *bytes.Buffer
	done   chan error
	reaped bool
}

func (h *Harness) startLitestream(ctx context.Context, extraEnv []string, args ...string) (*bgProcess, error) {
	cmd := exec.CommandContext(ctx, h.cfg.BinaryPath, args...)
	if len(extraEnv) > 0 {
		cmd.Env = append(os.Environ(), extraEnv...)
	}
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf

	start := time.Now()
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	p := &bgProcess{
		cmd:   cmd,
		start: start,
		buf:   &buf,
		done:  make(chan error, 1),
	}
	go func() {
		p.done <- cmd.Wait()
	}()
	return p, nil
}

func (p *bgProcess) stopGraceful(timeout time.Duration) (elapsed, cpuTime time.Duration, peakRSS int64, output string, err error) {
	if p.reaped {
		return p.collect(nil)
	}
	_ = p.cmd.Process.Signal(os.Interrupt)
	select {
	case err = <-p.done:
	case <-time.After(timeout):
		_ = p.cmd.Process.Kill()
		err = <-p.done
	}
	p.reaped = true
	return p.collect(err)
}

func (p *bgProcess) stopKill() (elapsed, cpuTime time.Duration, peakRSS int64, output string, err error) {
	if p.reaped {
		return p.collect(nil)
	}
	_ = p.cmd.Process.Kill()
	err = <-p.done
	p.reaped = true
	return p.collect(err)
}

func (p *bgProcess) ensureReaped() {
	if p == nil || p.reaped || p.cmd == nil || p.cmd.Process == nil {
		return
	}
	_ = p.cmd.Process.Kill()
	<-p.done
	p.reaped = true
}

func (p *bgProcess) collect(waitErr error) (elapsed, cpuTime time.Duration, peakRSS int64, output string, err error) {
	elapsed = time.Since(p.start)
	if ps := p.cmd.ProcessState; ps != nil {
		cpuTime = ps.UserTime() + ps.SystemTime()
		peakRSS = PeakRSSBytes(ps)
	}
	return elapsed, cpuTime, peakRSS, p.buf.String(), waitErr
}

func failResult(res RunResult, err error) RunResult {
	res.Status = StatusFailed
	res.Error = err.Error()
	return res
}

func commandErrorResult(ctx context.Context, res RunResult, err error, output string) RunResult {
	if ctx.Err() != nil {
		res.Status = StatusInterrupted
		res.Error = fmt.Sprintf("interrupted: %v", ctx.Err())
		return res
	}
	res.Status = StatusFailed
	res.Error = fmt.Sprintf("%v (%s)", err, trimLog(output))
	return res
}

func trimLog(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 240 {
		return s[len(s)-240:]
	}
	return s
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func waitForInitialLTX(ctx context.Context, localReplicaDir string, timeout time.Duration) error {
	if localReplicaDir == "" {
		// Remote replica: allow brief startup settle window.
		if !sleepContext(ctx, 1500*time.Millisecond) {
			return ctx.Err()
		}
		return nil
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if count, _ := replicaLTXStats(localReplicaDir); count > 0 {
			return nil
		}
		if !sleepContext(ctx, 20*time.Millisecond) {
			return ctx.Err()
		}
	}
	return fmt.Errorf("timed out waiting for initial LTX file in %s", localReplicaDir)
}

func replicaLTXStats(replicaDir string) (count int, totalBytes int64) {
	ltxRoot := filepath.Join(replicaDir, "ltx")
	_ = filepath.WalkDir(ltxRoot, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(d.Name(), ".ltx") {
			return nil
		}
		if info, err := d.Info(); err == nil {
			count++
			totalBytes += info.Size()
		}
		return nil
	})
	return count, totalBytes
}

type observedL0File struct {
	MaxTXID   uint64
	FirstSeen time.Time
}

type coveredL0File struct {
	MaxCommit int
	FirstSeen time.Time
}

func listL0Files(replicaDir string) map[string]uint64 {
	found := make(map[string]uint64)
	l0Dir := filepath.Join(replicaDir, "ltx", "0")
	entries, err := os.ReadDir(l0Dir)
	if err != nil {
		return found
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".ltx") {
			continue
		}
		if maxTXID, ok := parseLTXMaxTXID(entry.Name()); ok {
			found[entry.Name()] = maxTXID
		}
	}
	return found
}

// parseLTXMaxTXID parses the max TXID from an LTX filename ("<min>-<max>.ltx").
func parseLTXMaxTXID(name string) (uint64, bool) {
	base, ok := strings.CutSuffix(name, ".ltx")
	if !ok {
		return 0, false
	}
	_, maxHex, ok := strings.Cut(base, "-")
	if !ok || maxHex == "" {
		return 0, false
	}
	v, err := strconv.ParseUint(maxHex, 16, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

type l0Observer struct {
	stopCh chan struct{}
	doneCh chan struct{}

	mu    sync.Mutex
	files []observedL0File
}

func startL0Observer(localReplicaDir string) *l0Observer {
	obs := &l0Observer{
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
	if localReplicaDir == "" {
		close(obs.doneCh)
		return obs
	}

	seen := listL0Files(localReplicaDir)
	go func() {
		defer close(obs.doneCh)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-obs.stopCh:
				return
			case <-ticker.C:
				now := time.Now()
				current := listL0Files(localReplicaDir)
				for name, maxTXID := range current {
					if _, exists := seen[name]; !exists {
						seen[name] = maxTXID
						obs.mu.Lock()
						obs.files = append(obs.files, observedL0File{MaxTXID: maxTXID, FirstSeen: now})
						obs.mu.Unlock()
					}
				}
			}
		}
	}()
	return obs
}

func (o *l0Observer) stop() []observedL0File {
	close(o.stopCh)
	<-o.doneCh
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.files)
}

// resolveL0CommitCoverage restores each observed L0 TXID (outside timers) to
// determine the exact highest bench_commits.seq covered by that L0 file.
func (h *Harness) resolveL0CommitCoverage(ctx context.Context, roundDir, replicaURL string, files []observedL0File) ([]coveredL0File, error) {
	sorted := slices.Clone(files)
	slices.SortFunc(sorted, func(a, b observedL0File) int {
		if a.MaxTXID < b.MaxTXID {
			return -1
		}
		if a.MaxTXID > b.MaxTXID {
			return 1
		}
		return a.FirstSeen.Compare(b.FirstSeen)
	})

	probeDir := filepath.Join(roundDir, "vis-probe")
	if err := os.MkdirAll(probeDir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir vis-probe: %w", err)
	}
	defer os.RemoveAll(probeDir)

	covered := make([]coveredL0File, 0, len(sorted))
	for _, f := range sorted {
		txidHex := fmt.Sprintf("%016x", f.MaxTXID)
		outPath := filepath.Join(probeDir, txidHex+".db")
		if _, _, _, out, err := h.runLitestream(ctx, nil, "restore", "-txid", txidHex, "-o", outPath, replicaURL); err != nil {
			return nil, fmt.Errorf("restore txid %s: %w (%s)", txidHex, err, trimLog(out))
		}
		maxSeq, err := QueryMaxCommit(outPath)
		_ = os.Remove(outPath)
		if err != nil {
			return nil, fmt.Errorf("query max commit for txid %s: %w", txidHex, err)
		}
		if maxSeq <= 0 {
			continue
		}
		covered = append(covered, coveredL0File{
			MaxCommit: maxSeq,
			FirstSeen: f.FirstSeen,
		})
	}
	return covered, nil
}

// computeCommitVisibilityLag maps each commit seq (1-based) to the earliest
// observed L0 file whose MaxCommit >= seq. Commits not covered by any observed
// L0 file are counted in uncovered rather than silently dropped.
func computeCommitVisibilityLag(commitTimes []time.Time, covered []coveredL0File) (med, p95, maxLag time.Duration, uncovered int, measured bool) {
	if len(commitTimes) == 0 || len(covered) == 0 {
		return 0, 0, 0, len(commitTimes), false
	}

	sorted := slices.Clone(covered)
	slices.SortFunc(sorted, func(a, b coveredL0File) int {
		if a.MaxCommit != b.MaxCommit {
			if a.MaxCommit < b.MaxCommit {
				return -1
			}
			return 1
		}
		return a.FirstSeen.Compare(b.FirstSeen)
	})

	lags := make([]time.Duration, 0, len(commitTimes))
	idx := 0
	for i, ct := range commitTimes {
		seq := i + 1
		for idx < len(sorted) && sorted[idx].MaxCommit < seq {
			idx++
		}
		if idx >= len(sorted) {
			uncovered++
			continue
		}
		lag := sorted[idx].FirstSeen.Sub(ct)
		if lag < 0 {
			lag = 0
		}
		lags = append(lags, lag)
	}
	if len(lags) == 0 {
		return 0, 0, 0, uncovered, false
	}
	slices.Sort(lags)
	return median(lags), percentileSorted(lags, 0.95), lags[len(lags)-1], uncovered, true
}
