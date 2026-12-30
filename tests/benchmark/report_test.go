package benchmark_test

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/benbjohnson/litestream/tests/benchmark"
)

func TestReport_RetainsFailedAndInterruptedRounds(t *testing.T) {
	t.Parallel()

	rep := benchmark.NewReport()
	rep.Provenance.LitestreamVersion = "v0.5.22-test"
	rep.AddResult(benchmark.RunResult{
		Round:           1,
		Scenario:        benchmark.ScenarioFirstCopy,
		Backend:         "local",
		Compressibility: benchmark.CompressibilityMixed,
		CheckpointState: benchmark.CheckpointCheckpointed,
		Status:          benchmark.StatusOK,
		Elapsed:         120 * time.Millisecond,
		CPUTime:         90 * time.Millisecond,
		PeakRSSBytes:    48 * 1024 * 1024,
		Validated:       true,
	})
	rep.AddResult(benchmark.RunResult{
		Round:           2,
		Scenario:        benchmark.ScenarioFirstCopy,
		Backend:         "local",
		Compressibility: benchmark.CompressibilityMixed,
		CheckpointState: benchmark.CheckpointCheckpointed,
		Status:          benchmark.StatusFailed,
		Error:           "exit status 1",
		Elapsed:         0,
		CPUTime:         0,
		PeakRSSBytes:    0,
		Validated:       false,
	})
	rep.AddResult(benchmark.RunResult{
		Round:                    1,
		Scenario:                 benchmark.ScenarioPacedWriter,
		Backend:                  "local",
		Compressibility:          benchmark.CompressibilityMixed,
		CheckpointState:          benchmark.CheckpointCheckpointed,
		Status:                   benchmark.StatusInterrupted,
		Error:                    "cutoff reached before all commits replicated",
		Elapsed:                  3 * time.Second,
		CPUTime:                  150 * time.Millisecond,
		PeakRSSBytes:             50 * 1024 * 1024,
		WriterCommits:            600,
		ExpectedCommits:          600,
		TargetThroughput:         250.0,
		WriterThroughput:         150.5,
		VisibilityLagMeasured:    true,
		VisibilityLagMedian:      510 * time.Millisecond,
		VisibilityLagP95:         980 * time.Millisecond,
		VisibilityLagMax:         1100 * time.Millisecond,
		UncoveredCommits:         33,
		LastRecoverableCommit:    567,
		RestartRecoverableCommit: 600,
		Validated:                true,
	})
	rep.AddRequestProbe(benchmark.RequestProbeResult{
		Scenario:        benchmark.ScenarioSnapshotRestore,
		Backend:         "s3",
		Compressibility: benchmark.CompressibilityMixed,
		CheckpointState: benchmark.CheckpointCheckpointed,
		Status:          benchmark.StatusOK,
		Requests: benchmark.S3RequestCounts{
			Total: 13,
			List:  12,
			Get:   1,
		},
	})

	// Verify CSV retains all 3 rounds (header + 3 rows) and writes empty cells for unmeasured lag.
	var csvBuf bytes.Buffer
	if err := rep.WriteCSV(&csvBuf); err != nil {
		t.Fatalf("WriteCSV: %v", err)
	}
	records, err := csv.NewReader(&csvBuf).ReadAll()
	if err != nil {
		t.Fatalf("read CSV: %v", err)
	}
	if len(records) != 4 {
		t.Fatalf("CSV row count = %d, want 4 (header + 3 rounds)", len(records))
	}
	// Column index 18 is visibility_lag_median_ms; unmeasured on first_copy must be "".
	if records[1][18] != "" {
		t.Fatalf("unmeasured visibility_lag_median_ms = %q, want empty", records[1][18])
	}
	if records[3][18] == "" {
		t.Fatal("measured visibility_lag_median_ms should be populated")
	}

	// Verify JSON retains provenance, all results, and separate request probes.
	var jsonBuf bytes.Buffer
	if err := rep.WriteJSON(&jsonBuf); err != nil {
		t.Fatalf("WriteJSON: %v", err)
	}
	var decoded benchmark.Report
	if err := json.Unmarshal(jsonBuf.Bytes(), &decoded); err != nil {
		t.Fatalf("unmarshal JSON: %v", err)
	}
	if decoded.Provenance.LitestreamVersion != "v0.5.22-test" {
		t.Fatalf("Provenance.LitestreamVersion = %q, want v0.5.22-test", decoded.Provenance.LitestreamVersion)
	}
	if len(decoded.Results) != 3 {
		t.Fatalf("JSON Results len = %d, want 3", len(decoded.Results))
	}
	if decoded.Results[1].Status != benchmark.StatusFailed {
		t.Fatalf("round 2 status = %q, want %q", decoded.Results[1].Status, benchmark.StatusFailed)
	}
	if decoded.Results[2].Status != benchmark.StatusInterrupted ||
		decoded.Results[2].LastRecoverableCommit != 567 ||
		decoded.Results[2].RestartRecoverableCommit != 600 {
		t.Fatalf("interrupted round = %+v", decoded.Results[2])
	}
	if len(decoded.RequestProbes) != 1 || decoded.RequestProbes[0].Requests.List != 12 {
		t.Fatalf("RequestProbes = %+v, want 1 probe with List=12", decoded.RequestProbes)
	}

	// Verify summary computes medians over StatusOK rounds only (120ms, NOT averaged with failed 0ms).
	summary := rep.FormatSummary()
	for _, want := range []string{
		"provenance: litestream=v0.5.22-test",
		"first_copy",
		"median_elapsed=120ms",
		"paced_writer",
		"ok=1 failed=1 interrupted=0",
		"ok=0 failed=0 interrupted=1",
		"567/600(restart:600)",
		"list=12",
	} {
		if !strings.Contains(summary, want) {
			t.Errorf("summary missing %q:\n%s", want, summary)
		}
	}
}
