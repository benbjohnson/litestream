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
	"slices"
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
	PacedPause      time.Duration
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
	if c.PacedPause <= 0 {
		c.PacedPause = 4 * time.Millisecond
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
	cfg HarnessConfig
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
	return &Harness{cfg: cfg}, nil
}

// RunFirstCopy benchmarks `litestream replicate -once` on a fresh deterministic
// fixture and validates the resulting backup outside the timer.
func (h *Harness) RunFirstCopy(ctx context.Context, round int) RunResult {
	res := h.newResult(round, ScenarioFirstCopy)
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

	replicaURL, _ := h.replicaLocation(roundDir, ScenarioFirstCopy, round)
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
	res := h.newResult(round, ScenarioSnapshotRestore)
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

	replicaURL, _ := h.replicaLocation(roundDir, ScenarioSnapshotRestore, round)
	repArgs, err := h.replicateArgs(roundDir, fix.DBPath, replicaURL, true)
	if err != nil {
		return failResult(res, err)
	}
	if _, _, _, out, err := h.runLitestream(ctx, nil, repArgs...); err != nil {
		return failResult(res, fmt.Errorf("setup snapshot replicate failed: %w (%s)", err, trimLog(out)))
	}
	_ = fix.Close()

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
	res := h.newResult(round, ScenarioRestoreWithUpdates)
	roundDir, err := h.makeRoundDir(ScenarioRestoreWithUpdates, round)
	if err != nil {
		return failResult(res, err)
	}

	// Setup: start from a checkpointed fixture, replicate initial snapshot, apply
	// deterministic update transactions while Litestream replicates them, then stop cleanly.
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

	if err := waitForInitialLTX(ctx, replicaDir, 15*time.Second); err != nil {
		_ = proc.kill()
		return failResult(res, fmt.Errorf("wait for initial snapshot: %w", err))
	}

	finalRows, finalHash, err := ApplyUpdates(
		fix.DBPath,
		h.cfg.Fixture.Seed+int64(round),
		fix.RowCount,
		h.cfg.UpdateTxns,
		h.cfg.UpdateRowsPerTxn,
		h.cfg.UpdatePause,
	)
	if err != nil {
		_ = proc.kill()
		return failResult(res, fmt.Errorf("apply updates: %w", err))
	}

	// Allow Litestream to capture final updates and exit cleanly.
	if _, _, _, out, err := proc.stopGraceful(15 * time.Second); err != nil {
		return failResult(res, fmt.Errorf("stop setup replicate: %w (%s)", err, trimLog(out)))
	}

	res.DBSizeBytes, res.WALSizeBytes = fileSizes(fix.DBPath)

	// Timed region: restore across snapshot + incremental updates.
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

// RunPacedWriter benchmarks continuous replication under a paced writer,
// recording writer throughput, visibility lag, and the last recoverable commit
// at a fixed cutoff. Failed and interrupted rounds are retained with partial data.
func (h *Harness) RunPacedWriter(ctx context.Context, round int) RunResult {
	res := h.newResult(round, ScenarioPacedWriter)
	res.ExpectedCommits = h.cfg.PacedCommits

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

	if err := waitForInitialLTX(ctx, replicaDir, 15*time.Second); err != nil {
		_ = proc.kill()
		return failResult(res, fmt.Errorf("wait for initial snapshot: %w", err))
	}

	// Start observing replica LTX files for commit-to-replica visibility lag.
	observer := startReplicaObserver(replicaDir)

	writerDB, err := openSQLite(fix.DBPath)
	if err != nil {
		observer.stop()
		_ = proc.kill()
		return failResult(res, fmt.Errorf("open writer db: %w", err))
	}

	commitTimes := make([]time.Time, 0, h.cfg.PacedCommits)
	writerStart := time.Now()
	interrupted := false
	var writerErr error

	for seq := 1; seq <= h.cfg.PacedCommits; seq++ {
		if ctx.Err() != nil {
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

		if h.cfg.PacedPause > 0 && seq < h.cfg.PacedCommits {
			if !sleepContext(ctx, h.cfg.PacedPause) {
				interrupted = true
				break
			}
		}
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

	var (
		elapsed, cpuTime time.Duration
		peakRSS          int64
		procOut          string
		stopErr          error
	)
	if h.cfg.InterruptCutoff || interrupted || ctx.Err() != nil {
		interrupted = true
		elapsed, cpuTime, peakRSS, procOut, stopErr = proc.stopKill()
	} else {
		elapsed, cpuTime, peakRSS, procOut, stopErr = proc.stopGraceful(15 * time.Second)
	}

	fileTimes := observer.stop()
	_ = writerDB.Close()

	res.Elapsed = elapsed
	res.CPUTime = cpuTime
	res.PeakRSSBytes = peakRSS

	// Restore from the published replica outside the timer to determine the last
	// recoverable commit at the fixed cutoff.
	restoredPath := filepath.Join(roundDir, "restored-cutoff.db")
	valCtx := context.WithoutCancel(ctx)
	if _, _, _, out, err := h.runLitestream(valCtx, nil, "restore", "-o", restoredPath, replicaURL); err != nil {
		if writerErr != nil {
			return failResult(res, fmt.Errorf("writer error: %v; cutoff restore failed: %w (%s)", writerErr, err, trimLog(out)))
		}
		return failResult(res, fmt.Errorf("cutoff restore failed: %w (%s)", err, trimLog(out)))
	}

	lastCommit, err := QueryMaxCommit(restoredPath)
	if err != nil {
		return failResult(res, fmt.Errorf("query cutoff max commit: %w", err))
	}
	res.LastRecoverableCommit = lastCommit
	res.Validated = true

	medLag, p95Lag, maxLag := computeVisibilityLag(commitTimes, fileTimes, lastCommit)
	res.VisibilityLagMedian = medLag
	res.VisibilityLagP95 = p95Lag
	res.VisibilityLagMax = maxLag

	if writerErr != nil {
		res.Status = StatusFailed
		res.Error = writerErr.Error()
		return res
	}
	if interrupted {
		res.Status = StatusInterrupted
		res.Error = fmt.Sprintf("interrupted at cutoff: recovered %d/%d commits", lastCommit, res.ExpectedCommits)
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
		return res
	}

	res.Status = StatusOK
	return res
}

// VerifyRestartRecovery restarts Litestream once with the source database and WAL
// still available, restores from the replica, and returns the highest recovered
// commit sequence number. This validates recovery after an interrupted cutoff.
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

func (h *Harness) newResult(round int, scenario Scenario) RunResult {
	return RunResult{
		Round:           round,
		Scenario:        scenario,
		Backend:         h.cfg.backendName(),
		Compressibility: h.cfg.Fixture.Compressibility,
		CheckpointState: h.cfg.Fixture.CheckpointState,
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
	cmd   *exec.Cmd
	start time.Time
	buf   *bytes.Buffer
	done  chan error
}

func (h *Harness) startLitestream(ctx context.Context, extraEnv []string, args ...string) (*bgProcess, error) {
	cmd := exec.Command(h.cfg.BinaryPath, args...)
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
	_ = p.cmd.Process.Signal(os.Interrupt)
	select {
	case err = <-p.done:
	case <-time.After(timeout):
		_ = p.cmd.Process.Kill()
		err = <-p.done
	}
	return p.collect(err)
}

func (p *bgProcess) stopKill() (elapsed, cpuTime time.Duration, peakRSS int64, output string, err error) {
	_ = p.cmd.Process.Kill()
	err = <-p.done
	return p.collect(err)
}

func (p *bgProcess) kill() error {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return nil
	}
	_ = p.cmd.Process.Kill()
	return <-p.done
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
		if len(listLocalLTXFiles(localReplicaDir)) > 0 {
			return nil
		}
		if !sleepContext(ctx, 20*time.Millisecond) {
			return ctx.Err()
		}
	}
	return fmt.Errorf("timed out waiting for initial LTX file in %s", localReplicaDir)
}

func listLocalLTXFiles(replicaDir string) map[string]time.Time {
	found := make(map[string]time.Time)
	ltxRoot := filepath.Join(replicaDir, "ltx")
	_ = filepath.WalkDir(ltxRoot, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if strings.HasSuffix(d.Name(), ".ltx") {
			if info, err := d.Info(); err == nil {
				found[path] = info.ModTime()
			}
		}
		return nil
	})
	return found
}

type replicaObserver struct {
	stopCh chan struct{}
	doneCh chan struct{}

	mu    sync.Mutex
	times []time.Time
}

func startReplicaObserver(localReplicaDir string) *replicaObserver {
	obs := &replicaObserver{
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
	if localReplicaDir == "" {
		close(obs.doneCh)
		return obs
	}

	seen := listLocalLTXFiles(localReplicaDir)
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
				current := listLocalLTXFiles(localReplicaDir)
				for path := range current {
					if _, exists := seen[path]; !exists {
						seen[path] = now
						obs.mu.Lock()
						obs.times = append(obs.times, now)
						obs.mu.Unlock()
					}
				}
			}
		}
	}()
	return obs
}

func (o *replicaObserver) stop() []time.Time {
	close(o.stopCh)
	<-o.doneCh
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.times)
}

// computeVisibilityLag computes median, p95, and max commit-to-replica lag
// for the recovered commits (up to lastRecoverable) against observed LTX file
// appearance timestamps.
func computeVisibilityLag(commitTimes, fileTimes []time.Time, lastRecoverable int) (median, p95, maxLag time.Duration) {
	if len(commitTimes) == 0 || len(fileTimes) == 0 || lastRecoverable <= 0 {
		return 0, 0, 0
	}
	n := min(len(commitTimes), lastRecoverable)
	sortedFiles := slices.Clone(fileTimes)
	slices.SortFunc(sortedFiles, func(a, b time.Time) int {
		return a.Compare(b)
	})

	lags := make([]time.Duration, 0, n)
	fileIdx := 0
	for i := 0; i < n; i++ {
		ct := commitTimes[i]
		for fileIdx < len(sortedFiles) && sortedFiles[fileIdx].Before(ct) {
			fileIdx++
		}
		if fileIdx >= len(sortedFiles) {
			break
		}
		lag := sortedFiles[fileIdx].Sub(ct)
		if lag < 0 {
			lag = 0
		}
		lags = append(lags, lag)
	}
	if len(lags) == 0 {
		return 0, 0, 0
	}
	slices.Sort(lags)
	return medianDuration(lags), percentileDuration(lags, 0.95), lags[len(lags)-1]
}
