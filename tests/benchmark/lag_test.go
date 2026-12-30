package benchmark

import (
	"testing"
	"time"
)

func TestParseLTXMaxTXID(t *testing.T) {
	t.Parallel()

	txid, ok := parseLTXMaxTXID("0000000000000001-000000000000000a.ltx")
	if !ok || txid != 10 {
		t.Fatalf("parseLTXMaxTXID valid = (%d, %v), want (10, true)", txid, ok)
	}
	for _, bad := range []string{"0001-0002.ltx.tmp", "not-an-ltx", "0001.ltx", "0001-zzzz.ltx"} {
		if _, ok := parseLTXMaxTXID(bad); ok {
			t.Errorf("parseLTXMaxTXID(%q) = true, want false", bad)
		}
	}
}

func TestComputeCommitVisibilityLag_AttributesExactCoverage(t *testing.T) {
	t.Parallel()

	t0 := time.Unix(1700000000, 0)
	commitTimes := []time.Time{
		t0,
		t0.Add(10 * time.Millisecond),
		t0.Add(20 * time.Millisecond),
	}
	// First L0 file appears at t0+15ms (after commit 2!) but only covers commit 1.
	// Second L0 file appears at t0+100ms and covers commits 1..2.
	// Commit 3 is never covered.
	covered := []coveredL0File{
		{MaxCommit: 1, FirstSeen: t0.Add(15 * time.Millisecond)},
		{MaxCommit: 2, FirstSeen: t0.Add(100 * time.Millisecond)},
	}

	med, p95, maxLag, uncovered, measured := computeCommitVisibilityLag(commitTimes, covered)
	if !measured {
		t.Fatal("expected measured=true")
	}
	if uncovered != 1 {
		t.Fatalf("uncovered = %d, want 1", uncovered)
	}
	// Commit 1 lag = 15ms; Commit 2 lag = 90ms (NOT 5ms from the first file!).
	if maxLag != 90*time.Millisecond {
		t.Fatalf("maxLag = %v, want 90ms", maxLag)
	}
	if med != (15*time.Millisecond+90*time.Millisecond)/2 {
		t.Fatalf("median = %v, want 52.5ms", med)
	}
	if p95 < 15*time.Millisecond || p95 > 90*time.Millisecond {
		t.Fatalf("p95 = %v, want in [15ms, 90ms]", p95)
	}
}
