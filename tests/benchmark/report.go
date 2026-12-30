package benchmark

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Scenario identifies an end-to-end benchmark workload.
type Scenario string

const (
	ScenarioFirstCopy          Scenario = "first_copy"
	ScenarioSnapshotRestore    Scenario = "snapshot_restore"
	ScenarioRestoreWithUpdates Scenario = "restore_with_updates"
	ScenarioPacedWriter        Scenario = "paced_writer"
)

// RunStatus records whether a round succeeded, failed, or was interrupted.
type RunStatus string

const (
	StatusOK          RunStatus = "ok"
	StatusFailed      RunStatus = "failed"
	StatusInterrupted RunStatus = "interrupted"
)

// RunResult stores per-run measurements for a single benchmark round.
// Failed and interrupted rounds are retained alongside completed rounds.
type RunResult struct {
	Round           int             `json:"round"`
	Scenario        Scenario        `json:"scenario"`
	Backend         string          `json:"backend"`
	Compressibility Compressibility `json:"compressibility"`
	CheckpointState CheckpointState `json:"checkpoint_state"`
	Status          RunStatus       `json:"status"`
	Error           string          `json:"error,omitempty"`

	Elapsed      time.Duration `json:"elapsed_ns"`
	CPUTime      time.Duration `json:"cpu_time_ns"`
	PeakRSSBytes int64         `json:"peak_rss_bytes"`

	DBSizeBytes  int64 `json:"db_size_bytes"`
	WALSizeBytes int64 `json:"wal_size_bytes"`

	WriterCommits         int           `json:"writer_commits,omitempty"`
	ExpectedCommits       int           `json:"expected_commits,omitempty"`
	WriterThroughput      float64       `json:"writer_throughput_cps,omitempty"`
	VisibilityLagMedian   time.Duration `json:"visibility_lag_median_ns,omitempty"`
	VisibilityLagP95      time.Duration `json:"visibility_lag_p95_ns,omitempty"`
	VisibilityLagMax      time.Duration `json:"visibility_lag_max_ns,omitempty"`
	LastRecoverableCommit int           `json:"last_recoverable_commit,omitempty"`

	Validated bool `json:"validated"`

	// SourceDBPath and ReplicaURL are populated for local follow-up checks
	// (such as restart recovery) and omitted from serialized reports.
	SourceDBPath string `json:"-"`
	ReplicaURL   string `json:"-"`
}

// RequestProbeResult records S3 request counts from a dedicated probe run
// separate from timed network runs.
type RequestProbeResult struct {
	Scenario        Scenario        `json:"scenario"`
	Backend         string          `json:"backend"`
	Compressibility Compressibility `json:"compressibility"`
	CheckpointState CheckpointState `json:"checkpoint_state"`
	Status          RunStatus       `json:"status"`
	Error           string          `json:"error,omitempty"`
	Requests        S3RequestCounts `json:"requests"`
}

// Report collects all timed run results (including failed and interrupted rounds)
// and separate S3 request-count probes.
type Report struct {
	Results       []RunResult          `json:"results"`
	RequestProbes []RequestProbeResult `json:"request_probes,omitempty"`
}

// NewReport creates an empty benchmark report.
func NewReport() *Report {
	return &Report{}
}

// AddResult appends a round result to the report.
func (r *Report) AddResult(res RunResult) {
	r.Results = append(r.Results, res)
}

// AddRequestProbe appends a separate S3 request-count probe result to the report.
func (r *Report) AddRequestProbe(probe RequestProbeResult) {
	r.RequestProbes = append(r.RequestProbes, probe)
}

var csvHeader = []string{
	"round",
	"scenario",
	"backend",
	"compressibility",
	"checkpoint_state",
	"status",
	"error",
	"elapsed_ms",
	"cpu_ms",
	"peak_rss_mib",
	"db_size_bytes",
	"wal_size_bytes",
	"writer_commits",
	"expected_commits",
	"writer_throughput_cps",
	"visibility_lag_median_ms",
	"visibility_lag_p95_ms",
	"visibility_lag_max_ms",
	"last_recoverable_commit",
	"validated",
}

// WriteCSV writes every recorded round (including failed and interrupted rounds)
// to w in CSV format.
func (r *Report) WriteCSV(w io.Writer) error {
	cw := csv.NewWriter(w)
	if err := cw.Write(csvHeader); err != nil {
		return err
	}
	for _, res := range r.Results {
		row := []string{
			strconv.Itoa(res.Round),
			string(res.Scenario),
			res.Backend,
			string(res.Compressibility),
			string(res.CheckpointState),
			string(res.Status),
			res.Error,
			formatMillis(res.Elapsed),
			formatMillis(res.CPUTime),
			formatMiB(res.PeakRSSBytes),
			strconv.FormatInt(res.DBSizeBytes, 10),
			strconv.FormatInt(res.WALSizeBytes, 10),
			strconv.Itoa(res.WriterCommits),
			strconv.Itoa(res.ExpectedCommits),
			strconv.FormatFloat(res.WriterThroughput, 'f', 2, 64),
			formatMillis(res.VisibilityLagMedian),
			formatMillis(res.VisibilityLagP95),
			formatMillis(res.VisibilityLagMax),
			strconv.Itoa(res.LastRecoverableCommit),
			strconv.FormatBool(res.Validated),
		}
		if err := cw.Write(row); err != nil {
			return err
		}
	}
	cw.Flush()
	return cw.Error()
}

// WriteJSON writes the full report (results + separate request probes) as JSON.
func (r *Report) WriteJSON(w io.Writer) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(r)
}

// FormatSummary renders a human-readable summary grouped by scenario, backend,
// compressibility, and checkpoint state, retaining ok/failed/interrupted counts.
func (r *Report) FormatSummary() string {
	type groupKey struct {
		scenario Scenario
		backend  string
		comp     Compressibility
		ckpt     CheckpointState
	}

	var order []groupKey
	groups := make(map[groupKey][]RunResult)
	for _, res := range r.Results {
		k := groupKey{
			scenario: res.Scenario,
			backend:  res.Backend,
			comp:     res.Compressibility,
			ckpt:     res.CheckpointState,
		}
		if _, exists := groups[k]; !exists {
			order = append(order, k)
		}
		groups[k] = append(groups[k], res)
	}

	var sb strings.Builder
	for _, k := range order {
		runs := groups[k]
		var (
			okCount, failCount, intCount int
			elapsedVals, cpuVals         []time.Duration
			rssVals                      []int64
			throughputVals               []float64
			lagVals                      []time.Duration
			lastRecoverable              []string
		)
		for _, res := range runs {
			switch res.Status {
			case StatusOK:
				okCount++
			case StatusInterrupted:
				intCount++
			default:
				failCount++
			}
			elapsedVals = append(elapsedVals, res.Elapsed)
			cpuVals = append(cpuVals, res.CPUTime)
			rssVals = append(rssVals, res.PeakRSSBytes)
			if res.WriterThroughput > 0 {
				throughputVals = append(throughputVals, res.WriterThroughput)
			}
			if res.VisibilityLagMedian > 0 {
				lagVals = append(lagVals, res.VisibilityLagMedian)
			}
			if res.ExpectedCommits > 0 {
				lastRecoverable = append(lastRecoverable, fmt.Sprintf("%d/%d", res.LastRecoverableCommit, res.ExpectedCommits))
			}
		}

		fmt.Fprintf(&sb, "%s [%s/%s/%s]: rounds=%d (ok=%d failed=%d interrupted=%d) median_elapsed=%s median_cpu=%s median_rss=%.2fMiB",
			k.scenario, k.backend, k.comp, k.ckpt,
			len(runs), okCount, failCount, intCount,
			medianDuration(elapsedVals).Round(time.Millisecond),
			medianDuration(cpuVals).Round(time.Millisecond),
			float64(medianInt64(rssVals))/(1024*1024),
		)
		if len(throughputVals) > 0 {
			fmt.Fprintf(&sb, " median_throughput=%.1fcps", medianFloat64(throughputVals))
		}
		if len(lagVals) > 0 {
			fmt.Fprintf(&sb, " median_vis_lag=%s", medianDuration(lagVals).Round(time.Millisecond))
		}
		if len(lastRecoverable) > 0 {
			fmt.Fprintf(&sb, " recoverable=[%s]", strings.Join(lastRecoverable, ","))
		}
		sb.WriteByte('\n')
	}

	if len(r.RequestProbes) > 0 {
		sb.WriteString("S3 request probes (separate from timed runs):\n")
		for _, p := range r.RequestProbes {
			fmt.Fprintf(&sb, "  %s [%s/%s/%s] status=%s total=%d list=%d get=%d put=%d head=%d post=%d delete=%d\n",
				p.Scenario, p.Backend, p.Compressibility, p.CheckpointState, p.Status,
				p.Requests.Total, p.Requests.List, p.Requests.Get, p.Requests.Put,
				p.Requests.Head, p.Requests.Post, p.Requests.Delete,
			)
		}
	}

	return sb.String()
}

func formatMillis(d time.Duration) string {
	return strconv.FormatFloat(float64(d)/float64(time.Millisecond), 'f', 3, 64)
}

func formatMiB(b int64) string {
	return strconv.FormatFloat(float64(b)/(1024*1024), 'f', 2, 64)
}

func medianDuration(vals []time.Duration) time.Duration {
	if len(vals) == 0 {
		return 0
	}
	cp := slices.Clone(vals)
	slices.Sort(cp)
	mid := len(cp) / 2
	if len(cp)%2 == 1 {
		return cp[mid]
	}
	return (cp[mid-1] + cp[mid]) / 2
}

func percentileDuration(vals []time.Duration, p float64) time.Duration {
	if len(vals) == 0 {
		return 0
	}
	cp := slices.Clone(vals)
	slices.Sort(cp)
	idx := int(float64(len(cp)-1) * p)
	idx = max(0, min(len(cp)-1, idx))
	return cp[idx]
}

func medianInt64(vals []int64) int64 {
	if len(vals) == 0 {
		return 0
	}
	cp := slices.Clone(vals)
	slices.Sort(cp)
	mid := len(cp) / 2
	if len(cp)%2 == 1 {
		return cp[mid]
	}
	return (cp[mid-1] + cp[mid]) / 2
}

func medianFloat64(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := slices.Clone(vals)
	slices.Sort(cp)
	mid := len(cp) / 2
	if len(cp)%2 == 1 {
		return cp[mid]
	}
	return (cp[mid-1] + cp[mid]) / 2
}
