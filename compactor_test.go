package litestream_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/mock"
)

func TestCompactor_SnapshotBaselineWarnsOnce(t *testing.T) {
	client := file.NewReplicaClient(t.TempDir())
	var logs bytes.Buffer
	c := litestream.NewCompactor(client, slog.New(slog.NewTextHandler(&logs, nil)).With("db", "test.db"))
	createTestLTXFile(t, client, 0, 1, 1)
	createTestLTXFile(t, client, 0, 3, 3)
	createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 5)
	// First pass preserves the contiguous prefix before the gap.
	info, err := c.Compact(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if info.MinTXID != 1 || info.MaxTXID != 1 {
		t.Fatalf("prefix range=%#v, want 1-1", info)
	}
	for range 3 {
		if _, err := c.Compact(t.Context(), 1); !errors.Is(err, litestream.ErrNoCompaction) {
			t.Fatal(err)
		}
	}
	if n := strings.Count(logs.String(), "historical continuity abandoned"); n != 1 {
		t.Fatalf("warning count=%d: %s", n, logs.String())
	}
	for _, field := range []string{"level=WARN", "db=test.db", "src_level=0", "dst_level=1", "expected_txid=0000000000000002", "actual_txid=0000000000000003", "snapshot_max_txid=0000000000000005", "retired_min_txid=0000000000000002", "retired_max_txid=0000000000000005", "local healing unavailable"} {
		if !strings.Contains(logs.String(), field) {
			t.Fatalf("missing %q: %s", field, logs.String())
		}
	}
}

func TestCompactor_SnapshotBaselineStraddler(t *testing.T) {
	for _, skipped := range []bool{false, true} {
		t.Run(fmt.Sprintf("skipped=%v", skipped), func(t *testing.T) {
			client := file.NewReplicaClient(t.TempDir())
			c := litestream.NewCompactor(client, slog.Default())
			createTestLTXFile(t, client, 1, 1, 3)
			if skipped {
				createTestLTXFile(t, client, 1, 5, 90)
			}
			createTestLTXFile(t, client, 1, 95, 110)
			createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 100)

			// Compaction preserves contiguous prefixes before gaps rather than discarding them.
			var info *ltx.FileInfo
			var err error
			passes := 2
			if skipped {
				passes = 3
			}
			for range passes {
				info, err = c.Compact(t.Context(), 2)
				if err != nil {
					t.Fatal(err)
				}
			}
			if info.MinTXID != 95 || info.MaxTXID != 110 {
				t.Fatalf("straddler relabeled: %#v", info)
			}
		})
	}
}

type gapProbeReader struct {
	io.Reader
	closed bool
}

func (r *gapProbeReader) Close() error {
	r.closed = true
	return nil
}

func TestCompactor_SnapshotBaselineLocalProbe(t *testing.T) {
	for _, probeErr := range []error{nil, fmt.Errorf("wrapped: %w", os.ErrNotExist), os.ErrPermission} {
		t.Run(fmt.Sprint(probeErr), func(t *testing.T) {
			client := file.NewReplicaClient(t.TempDir())
			c := litestream.NewCompactor(client, slog.Default())
			createTestLTXFile(t, client, 1, 1, 2)
			createTestLTXFile(t, client, 0, 6, 6)
			createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 5)
			gapCalls := 0
			c.SourceGapHandler = func(level int, expected, actual ltx.TXID) {
				gapCalls++
				if level != 0 || expected != 3 || actual != 6 {
					t.Fatalf("gap handler: level=%d expected=%s actual=%s", level, expected, actual)
				}
			}
			probes := 0
			probe := &gapProbeReader{Reader: bytes.NewReader(nil)}
			c.LocalFileOpener = func(level int, minTXID, maxTXID ltx.TXID) (io.ReadCloser, error) {
				if minTXID != 3 {
					return nil, os.ErrNotExist
				}
				probes++
				if probeErr != nil {
					return nil, probeErr
				}
				return probe, nil
			}
			_, err := c.Compact(t.Context(), 1)
			if probes != 1 {
				t.Fatalf("probe count=%d", probes)
			}
			wantGapCalls := 0
			if probeErr == nil {
				wantGapCalls = 1
			}
			if gapCalls != wantGapCalls {
				t.Fatalf("gap handler calls=%d, want %d", gapCalls, wantGapCalls)
			}
			switch {
			case probeErr == nil:
				if !probe.closed {
					t.Fatal("local probe reader not closed")
				}
				if !errors.Is(err, litestream.ErrNoCompaction) {
					t.Fatalf("available local file skipped: %v", err)
				}
			case errors.Is(probeErr, os.ErrNotExist):
				if err != nil {
					t.Fatal(err)
				}
			default:
				if !errors.Is(err, probeErr) {
					t.Fatalf("probe error lost: %v", err)
				}
			}
		})
	}
}

func TestCompactor_CompactSnapshotBaselineWithoutDestination(t *testing.T) {
	client := file.NewReplicaClient(t.TempDir())
	compactor := litestream.NewCompactor(client, slog.Default())
	for _, txid := range []ltx.TXID{1, 2, 5, 6, 7} {
		createTestLTXFile(t, client, 0, txid, txid)
	}
	createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 5)

	// First pass preserves the contiguous historical prefix before the gap.
	prefix, err := compactor.Compact(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if prefix.MinTXID != 1 || prefix.MaxTXID != 2 {
		t.Fatalf("unexpected prefix range: %#v", prefix)
	}

	// Second pass adopts the covering snapshot baseline and compacts after it.
	suffix, err := compactor.Compact(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if suffix.MinTXID != 6 || suffix.MaxTXID != 7 {
		t.Fatalf("unexpected suffix range: %#v", suffix)
	}
	if err := compactor.VerifyLevelConsistency(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
}

type countingLTXClient struct {
	litestream.ReplicaClient
	listCalls map[int]int
}

func (c *countingLTXClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	c.listCalls[level]++
	return c.ReplicaClient.LTXFiles(ctx, level, seek, useMetadata)
}

func TestCompactor_VerifyLevelConsistency_MultipleGapsCachesSnapshot(t *testing.T) {
	base := file.NewReplicaClient(t.TempDir())
	client := &countingLTXClient{ReplicaClient: base, listCalls: make(map[int]int)}
	compactor := litestream.NewCompactor(client, slog.Default())

	// Three retired gaps at L1, all covered by a single snapshot at TXID 10.
	createTestLTXFile(t, base, 1, 1, 2)
	createTestLTXFile(t, base, 1, 5, 6)
	createTestLTXFile(t, base, 1, 9, 10)
	createTestLTXFile(t, base, 1, 11, 12)
	createTestLTXFile(t, base, litestream.SnapshotLevel, 1, 10)

	if err := compactor.VerifyLevelConsistency(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	if got := client.listCalls[litestream.SnapshotLevel]; got != 1 {
		t.Fatalf("VerifyLevelConsistency snapshot lists=%d, want 1", got)
	}

	client.listCalls[litestream.SnapshotLevel] = 0
	replica := litestream.NewReplica(nil)
	replica.Client = client
	errs, err := replica.ValidateLevel(t.Context(), 1)
	if err != nil || len(errs) != 0 {
		t.Fatalf("ValidateLevel errs=%v err=%v", errs, err)
	}
	if got := client.listCalls[litestream.SnapshotLevel]; got != 1 {
		t.Fatalf("ValidateLevel snapshot lists=%d, want 1", got)
	}
}

func TestCompactor_CompactSnapshotBaseline(t *testing.T) {
	for _, snapshotTXID := range []ltx.TXID{0, 2, 3, 4, 6} {
		t.Run(snapshotTXID.String(), func(t *testing.T) {
			client := file.NewReplicaClient(t.TempDir())
			compactor := litestream.NewCompactor(client, slog.Default())
			createTestLTXFile(t, client, 1, 1, 2)
			for txid := ltx.TXID(4); txid <= 6; txid++ {
				createTestLTXFile(t, client, 0, txid, txid)
			}
			if snapshotTXID != 0 {
				createTestLTXFile(t, client, litestream.SnapshotLevel, 1, snapshotTXID)
			}
			info, err := compactor.Compact(t.Context(), 1)
			if snapshotTXID < 3 || snapshotTXID == 6 {
				if !errors.Is(err, litestream.ErrNoCompaction) {
					t.Fatalf("info=%v err=%v, want no compaction", info, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if info.MinTXID != snapshotTXID+1 || info.MaxTXID != 6 {
				t.Fatalf("unexpected range: %#v", info)
			}
			if err := compactor.VerifyLevelConsistency(t.Context(), 1); err != nil {
				t.Fatal(err)
			}
			replica := litestream.NewReplica(nil)
			replica.Client = client
			validation, err := replica.ValidateLevel(t.Context(), 1)
			if err != nil || len(validation) != 0 {
				t.Fatalf("validation=%v err=%v", validation, err)
			}
			if err := client.DeleteLTXFiles(t.Context(), []*ltx.FileInfo{{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: snapshotTXID}}); err != nil {
				t.Fatal(err)
			}
			if err := compactor.VerifyLevelConsistency(t.Context(), 1); err == nil {
				t.Fatal("deleted snapshot still covers gap")
			}
			validation, err = replica.ValidateLevel(t.Context(), 1)
			if err != nil || len(validation) != 1 {
				t.Fatalf("validation after snapshot deletion=%v err=%v", validation, err)
			}
		})
	}
}

func TestCompactor_Compact(t *testing.T) {
	t.Run("L0ToL1", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		// The base is captured in the snapshot at TXID 1; L0 holds increments
		// from TXID 2 onward. Compaction into the empty L1 skips the snapshot.
		createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 1)
		createTestLTXFile(t, client, 0, 2, 2)
		createTestLTXFile(t, client, 0, 3, 3)

		info, err := compactor.Compact(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if info.Level != 1 {
			t.Errorf("Level=%d, want 1", info.Level)
		}
		if info.MinTXID != 2 || info.MaxTXID != 3 {
			t.Errorf("TXID range=%d-%d, want 2-3", info.MinTXID, info.MaxTXID)
		}
	})

	t.Run("NoFiles", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		_, err := compactor.Compact(context.Background(), 1)
		if err != litestream.ErrNoCompaction {
			t.Errorf("err=%v, want ErrNoCompaction", err)
		}
	})

	t.Run("L0GapStopsAtGap", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		var gapLevel int
		var gapExpected, gapActual ltx.TXID
		compactor.SourceGapHandler = func(srcLevel int, expectedMinTXID, actualMinTXID ltx.TXID) {
			gapLevel, gapExpected, gapActual = srcLevel, expectedMinTXID, actualMinTXID
		}

		createTestLTXFile(t, client, 0, 1, 1)
		createTestLTXFile(t, client, 0, 2, 2)
		createTestLTXFile(t, client, 0, 3, 3)
		// gap: TXID 4 missing
		createTestLTXFile(t, client, 0, 5, 5)
		createTestLTXFile(t, client, 0, 6, 6)

		info, err := compactor.Compact(t.Context(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if info.MinTXID != 1 || info.MaxTXID != 3 {
			t.Errorf("TXID range=%d-%d, want 1-3", info.MinTXID, info.MaxTXID)
		}
		if gapLevel != 0 || gapExpected != 4 || gapActual != 5 {
			t.Errorf("gap handler: level=%d expected=%s actual=%s, want level=0 expected=4 actual=5", gapLevel, gapExpected, gapActual)
		}

		// Fill the gap and re-compact
		createTestLTXFile(t, client, 0, 4, 4)

		info, err = compactor.Compact(t.Context(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if info.MinTXID != 4 || info.MaxTXID != 6 {
			t.Errorf("TXID range=%d-%d, want 4-6", info.MinTXID, info.MaxTXID)
		}
	})

	t.Run("L0GapAtStart", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		// Files 3,4,5 with gap at start (1,2 missing).
		// The file client filters by minTXID >= seekTXID, so with no L1
		// files these are all returned. The compactor should compact
		// whatever contiguous set is available.
		createTestLTXFile(t, client, 0, 3, 3)
		createTestLTXFile(t, client, 0, 4, 4)
		createTestLTXFile(t, client, 0, 5, 5)

		info, err := compactor.Compact(t.Context(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if info.MinTXID != 3 || info.MaxTXID != 5 {
			t.Errorf("TXID range=%d-%d, want 3-5", info.MinTXID, info.MaxTXID)
		}
	})

	t.Run("L0GapAtSeek", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		var gapLevel int
		var gapExpected, gapActual ltx.TXID
		compactor.SourceGapHandler = func(srcLevel int, expectedMinTXID, actualMinTXID ltx.TXID) {
			gapLevel, gapExpected, gapActual = srcLevel, expectedMinTXID, actualMinTXID
		}

		// L1 already covers 1-2, so compaction seeks L0 from TXID 3.
		createTestLTXFile(t, client, 1, 1, 2)
		createTestLTXFile(t, client, 0, 1, 1)
		createTestLTXFile(t, client, 0, 2, 2)
		// gap: TXID 3 missing
		createTestLTXFile(t, client, 0, 4, 4)
		createTestLTXFile(t, client, 0, 5, 5)

		// Compacting 4-5 would leave L1 non-contiguous, so nothing is
		// compacted until the gap is healed.
		if _, err := compactor.Compact(t.Context(), 1); !errors.Is(err, litestream.ErrNoCompaction) {
			t.Fatalf("err=%v, want ErrNoCompaction", err)
		}
		if gapLevel != 0 || gapExpected != 3 || gapActual != 4 {
			t.Errorf("gap handler: level=%d expected=%s actual=%s, want level=0 expected=3 actual=4", gapLevel, gapExpected, gapActual)
		}

		// Fill the gap and verify compaction resumes with the full range.
		createTestLTXFile(t, client, 0, 3, 3)

		info, err := compactor.Compact(t.Context(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if info.MinTXID != 3 || info.MaxTXID != 5 {
			t.Errorf("TXID range=%d-%d, want 3-5", info.MinTXID, info.MaxTXID)
		}
	})

	t.Run("L1SeekGapStillCompacts", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		var gapCalled bool
		compactor.SourceGapHandler = func(srcLevel int, expectedMinTXID, actualMinTXID ltx.TXID) {
			gapCalled = true
		}

		// Snapshot retention can legitimately delete L1 files above a
		// lagging L2 max (TXIDs 3-4 here), so a gap at the seek position
		// is valid above L0 and must not block compaction: the snapshot
		// covers the missing range.
		createTestLTXFile(t, client, 2, 1, 2)
		createTestLTXFile(t, client, 1, 5, 5)
		createTestLTXFile(t, client, 1, 6, 6)

		info, err := compactor.Compact(t.Context(), 2)
		if err != nil {
			t.Fatal(err)
		}
		if info.MinTXID != 5 || info.MaxTXID != 6 {
			t.Errorf("TXID range=%d-%d, want 5-6", info.MinTXID, info.MaxTXID)
		}
		if gapCalled {
			t.Error("gap handler must not fire above L0")
		}
	})

	t.Run("L0OverlapReturnsError", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		createTestLTXFile(t, client, 0, 1, 3)
		createTestLTXFile(t, client, 0, 2, 4) // overlap: MinTXID 2 < expected 4

		_, err := compactor.Compact(t.Context(), 1)
		if err == nil {
			t.Fatal("expected error for overlapping files, got nil")
		}
		if !strings.Contains(err.Error(), "overlapping") {
			t.Errorf("expected overlapping error, got: %v", err)
		}
	})

	t.Run("L1ToL2", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		// Base in the snapshot at TXID 1; L0 increments from TXID 2.
		createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 1)
		createTestLTXFile(t, client, 0, 2, 2)
		createTestLTXFile(t, client, 0, 3, 3)

		// Compact to L1 (starts at TXID 2, after the snapshot)
		_, err := compactor.Compact(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}

		// Create more L0 files
		createTestLTXFile(t, client, 0, 4, 4)

		// Compact to L1 again (should only include TXID 4)
		info, err := compactor.Compact(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if info.MinTXID != 4 || info.MaxTXID != 4 {
			t.Errorf("TXID range=%d-%d, want 4-4", info.MinTXID, info.MaxTXID)
		}

		// Now compact L1 to L2 (empty L2 pulls all L1, which follows the snapshot)
		info, err = compactor.Compact(context.Background(), 2)
		if err != nil {
			t.Fatal(err)
		}
		if info.Level != 2 {
			t.Errorf("Level=%d, want 2", info.Level)
		}
		if info.MinTXID != 2 || info.MaxTXID != 4 {
			t.Errorf("TXID range=%d-%d, want 2-4", info.MinTXID, info.MaxTXID)
		}
	})
}

func TestCompactor_Compact_PreservesSnapshotCoveredHistory(t *testing.T) {
	t.Run("EmptyDestinationPreservesSnapshottedRange", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 5)

		createTestLTXFile(t, client, 0, 1, 5)
		createTestLTXFile(t, client, 0, 6, 6)
		createTestLTXFile(t, client, 0, 7, 7)

		info, err := compactor.Compact(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if info.MinTXID != 1 || info.MaxTXID != 7 {
			t.Errorf("TXID range=%d-%d, want 1-7", info.MinTXID, info.MaxTXID)
		}
	})

	t.Run("NoSnapshotCompactsLegacyBase", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		createTestLTXFile(t, client, 0, 1, 1)
		createTestLTXFile(t, client, 0, 2, 2)

		info, err := compactor.Compact(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if info.MinTXID != 1 || info.MaxTXID != 2 {
			t.Errorf("TXID range=%d-%d, want 1-2", info.MinTXID, info.MaxTXID)
		}
	})

	t.Run("DefersThenProceedsOnceSnapshotLands", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		if _, err := compactor.Compact(t.Context(), 1); !errors.Is(err, litestream.ErrNoCompaction) {
			t.Fatalf("err=%v, want ErrNoCompaction before snapshot exists", err)
		}

		createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 1)
		createTestLTXFile(t, client, 0, 2, 2)
		info, err := compactor.Compact(t.Context(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if info.MinTXID != 2 || info.MaxTXID != 2 {
			t.Errorf("TXID range=%d-%d, want 2-2", info.MinTXID, info.MaxTXID)
		}
	})

	t.Run("NonEmptyDestinationPreservesLeapfroggedRange", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 1)

		createTestLTXFile(t, client, 0, 1, 1)
		createTestLTXFile(t, client, 0, 2, 2)
		createTestLTXFile(t, client, 0, 3, 3)
		if _, err := compactor.Compact(context.Background(), 1); err != nil {
			t.Fatal(err)
		}

		createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 10)

		for txID := ltx.TXID(4); txID <= 10; txID++ {
			createTestLTXFile(t, client, 0, txID, txID)
		}
		createTestLTXFile(t, client, 0, 11, 11)

		info, err := compactor.Compact(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if info.MinTXID != 4 || info.MaxTXID != 11 {
			t.Errorf("TXID range=%d-%d, want 4-11 (snapshot-covered increments preserved)", info.MinTXID, info.MaxTXID)
		}

		if err := compactor.VerifyLevelConsistency(context.Background(), 1); err != nil {
			t.Errorf("verify level consistency: %v", err)
		}
	})

	t.Run("LaggingDestinationDoesNotStraddleSnapshotHole", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 1)

		createTestLTXFile(t, client, 0, 1, 1)
		createTestLTXFile(t, client, 0, 2, 2)
		createTestLTXFile(t, client, 0, 3, 3)
		if info, err := compactor.Compact(context.Background(), 1); err != nil {
			t.Fatal(err)
		} else if info.MinTXID != 1 || info.MaxTXID != 3 {
			t.Fatalf("L1 head=%d-%d, want 1-3", info.MinTXID, info.MaxTXID)
		}

		createTestLTXFile(t, client, 0, 4, 4)
		createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 5)
		createTestLTXFile(t, client, 0, 6, 6)
		createTestLTXFile(t, client, 0, 7, 7)

		info, err := compactor.Compact(context.Background(), 1)
		if err != nil {
			t.Fatalf("compact before the boundary snapshot: %v", err)
		}
		if info.MinTXID != 4 || info.MaxTXID != 4 {
			t.Errorf("TXID range=%d-%d, want 4-4 (preserve increment before the boundary snapshot)", info.MinTXID, info.MaxTXID)
		}

		info, err = compactor.Compact(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if info.MinTXID != 6 || info.MaxTXID != 7 {
			t.Fatalf("TXID range=%d-%d, want 6-7", info.MinTXID, info.MaxTXID)
		}

		if err := compactor.VerifyLevelConsistency(context.Background(), 1); err != nil {
			t.Errorf("verify level consistency: %v", err)
		}
	})

	t.Run("NonEmptyDestinationCarriesStraddler", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 1)
		createTestLTXFile(t, client, 1, 2, 3)
		createTestLTXFile(t, client, 2, 2, 3)

		createTestLTXFile(t, client, 1, 4, 7)
		createTestLTXFile(t, client, 1, 8, 9)
		createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 5)

		info, err := compactor.Compact(context.Background(), 2)
		if err != nil {
			t.Fatal(err)
		}
		if info.MinTXID != 4 || info.MaxTXID != 9 {
			t.Errorf("TXID range=%d-%d, want 4-9 (straddler carried up)", info.MinTXID, info.MaxTXID)
		}

		if err := compactor.VerifyLevelConsistency(context.Background(), 2); err != nil {
			t.Errorf("expected contiguous L2, got: %v", err)
		}
	})

	t.Run("EmptyDestinationCarriesStraddler", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 5)
		createTestLTXFile(t, client, 1, 4, 7)
		createTestLTXFile(t, client, 1, 8, 9)

		info, err := compactor.Compact(context.Background(), 2)
		if err != nil {
			t.Fatal(err)
		}
		if info.MinTXID != 4 || info.MaxTXID != 9 {
			t.Errorf("TXID range=%d-%d, want 4-9 (straddler carried up)", info.MinTXID, info.MaxTXID)
		}
	})

	t.Run("PreservesWhollyCoveredSourceFiles", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 5)
		createTestLTXFile(t, client, 1, 2, 3)
		createTestLTXFile(t, client, 1, 4, 5)
		createTestLTXFile(t, client, 1, 6, 7)

		info, err := compactor.Compact(context.Background(), 2)
		if err != nil {
			t.Fatal(err)
		}
		if info.MinTXID != 2 || info.MaxTXID != 7 {
			t.Errorf("TXID range=%d-%d, want 2-7 (snapshot-covered increments preserved)", info.MinTXID, info.MaxTXID)
		}
	})

	t.Run("L1Gap", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())
		createTestLTXFile(t, client, 1, 1, 2)
		createTestLTXFile(t, client, 1, 3, 4)
		createTestLTXFile(t, client, 1, 7, 8)

		for _, want := range []struct{ min, max ltx.TXID }{{1, 4}, {7, 8}} {
			info, err := compactor.Compact(t.Context(), 2)
			if err != nil {
				t.Fatal(err)
			}
			if info.MinTXID != want.min || info.MaxTXID != want.max {
				t.Fatalf("TXID range=%d-%d, want %d-%d", info.MinTXID, info.MaxTXID, want.min, want.max)
			}
		}
	})

	t.Run("L1Overlap", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())
		createTestLTXFile(t, client, 1, 1, 5)
		createTestLTXFile(t, client, 1, 3, 7)
		createTestLTXFile(t, client, 1, 8, 9)

		info, err := compactor.Compact(t.Context(), 2)
		if err != nil {
			t.Fatal(err)
		}
		if info.MinTXID != 1 || info.MaxTXID != 9 {
			t.Fatalf("TXID range=%d-%d, want 1-9", info.MinTXID, info.MaxTXID)
		}
	})
}

// A backlog larger than the replica's handle limit must drain in one Compact call (#1467).
func TestCompactor_Compact_MaxSourceFiles(t *testing.T) {
	for _, tt := range []struct {
		name       string
		sourceMax  int
		skipTXID   int
		maxSources *int
		local      bool
		growEach   int // sources added after each destination write, up to TXID 100
		wantRanges [][2]int
		wantPeak   int
		sources    [][2]int // explicit source ranges; overrides sourceMax
	}{
		{name: "Default", sourceMax: 300, wantRanges: [][2]int{{1, 128}, {129, 256}, {257, 300}}, wantPeak: 128},
		{name: "ExactlyCap", sourceMax: 4, maxSources: new(4), wantRanges: [][2]int{{1, 4}}, wantPeak: 4},
		{name: "OneOverCap", sourceMax: 5, maxSources: new(4), wantRanges: [][2]int{{1, 4}, {5, 5}}, wantPeak: 4},
		{name: "NoLimit", sourceMax: 10, maxSources: new(0), wantRanges: [][2]int{{1, 10}}, wantPeak: 10},
		{name: "LocalOpener", sourceMax: 10, maxSources: new(4), local: true, wantRanges: [][2]int{{1, 4}, {5, 8}, {9, 10}}, wantPeak: 4},
		{name: "GapAfterCap", sourceMax: 8, skipTXID: 6, maxSources: new(4), wantRanges: [][2]int{{1, 4}, {5, 5}}, wantPeak: 4},
		{name: "OverlapAtCap", sources: [][2]int{{1, 5}, {3, 7}, {8, 9}}, maxSources: new(1), wantRanges: [][2]int{{1, 7}, {8, 9}}, wantPeak: 2},
		{name: "GapAtCap", sources: [][2]int{{1, 1}, {2, 2}, {4, 4}}, maxSources: new(2), wantRanges: [][2]int{{1, 2}}, wantPeak: 2},
		{name: "SourcesArriveDuringCompact", sourceMax: 10, maxSources: new(4), growEach: 5, wantRanges: [][2]int{{1, 4}, {5, 8}, {9, 12}, {13, 16}}, wantPeak: 4},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			client := &handleLimitedClient{ReplicaClient: file.NewReplicaClient(t.TempDir()), limit: 200}
			c := litestream.NewCompactor(client, slog.Default())
			dstLevel := 2
			if tt.local {
				dstLevel = 1
				c = litestream.NewCompactor(client.ReplicaClient, slog.Default())
				c.LocalFileOpener = func(level int, minTXID, maxTXID ltx.TXID) (io.ReadCloser, error) {
					return client.OpenLTXFile(ctx, level, minTXID, maxTXID, 0, 0)
				}
			}
			if tt.maxSources != nil {
				c.MaxSourceFiles = *tt.maxSources
			}
			for _, r := range tt.sources {
				createTestLTXFile(t, client, dstLevel-1, ltx.TXID(r[0]), ltx.TXID(r[1]))
			}
			for i := 1; i <= tt.sourceMax; i++ {
				if i == tt.skipTXID {
					continue
				}
				createTestLTXFile(t, client, dstLevel-1, ltx.TXID(i), ltx.TXID(i))
			}

			if tt.growEach > 0 {
				next := ltx.TXID(tt.sourceMax + 1)
				client.onWrite = func() {
					for i := 0; i < tt.growEach && next <= 100; i++ {
						createTestLTXFile(t, client.ReplicaClient, dstLevel-1, next, next)
						next++
					}
				}
			}

			info, err := c.Compact(ctx, dstLevel)
			if err != nil {
				t.Fatal(err)
			}
			itr, err := client.LTXFiles(ctx, dstLevel, 0, false)
			if err != nil {
				t.Fatal(err)
			}
			var ranges [][2]int
			for itr.Next() {
				item := itr.Item()
				ranges = append(ranges, [2]int{int(item.MinTXID), int(item.MaxTXID)})
			}
			if err := itr.Close(); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(ranges, tt.wantRanges) {
				t.Fatalf("L%d ranges = %v, want %v", dstLevel, ranges, tt.wantRanges)
			}
			if want := tt.wantRanges[len(tt.wantRanges)-1]; info == nil || info.Level != dstLevel || int(info.MinTXID) != want[0] || int(info.MaxTXID) != want[1] {
				t.Errorf("returned file = %+v, want L%d %v", info, dstLevel, want)
			}
			if client.peak != tt.wantPeak || client.open != 0 {
				t.Errorf("peak = %d, open after Compact = %d, want %d and 0", client.peak, client.open, tt.wantPeak)
			}
		})
	}
}

type handleLimitedClient struct {
	litestream.ReplicaClient
	limit   int
	open    int
	peak    int
	onWrite func()
}

func (c *handleLimitedClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	if c.open >= c.limit {
		return nil, fmt.Errorf("open handle limit of %d reached", c.limit)
	}
	r, err := c.ReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
	if err != nil {
		return nil, err
	}
	c.open++
	c.peak = max(c.peak, c.open)
	return &countedLTXReader{ReadCloser: r, client: c}, nil
}

func (c *handleLimitedClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	info, err := c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
	if err == nil && c.onWrite != nil {
		c.onWrite()
	}
	return info, err
}

type countedLTXReader struct {
	io.ReadCloser
	client *handleLimitedClient
}

func (r *countedLTXReader) Close() error {
	r.client.open--
	return r.ReadCloser.Close()
}

func TestCompactor_Compact_MaxSourceFiles_PartialFailure(t *testing.T) {
	openErr := errors.New("injected second-batch open failure")
	writeErr := errors.New("injected second-batch write failure")
	closeErr := errors.New("injected input close failure")

	for _, tt := range []struct {
		name       string
		failOpenAt ltx.TXID
		failWrite  ltx.TXID
		failClose  ltx.TXID
		wantErr    error
		wantInfo   [2]int
		wantRanges [][2]int
	}{
		{
			name:       "SecondBatchOpenError",
			failOpenAt: 5,
			wantErr:    openErr,
			wantInfo:   [2]int{1, 4},
			wantRanges: [][2]int{{1, 4}},
		},
		{
			name:       "SecondBatchWriteError",
			failWrite:  5,
			wantErr:    writeErr,
			wantInfo:   [2]int{1, 4},
			wantRanges: [][2]int{{1, 4}},
		},
		{
			name:       "FirstBatchCloseError",
			failClose:  4,
			wantErr:    closeErr,
			wantInfo:   [2]int{1, 4},
			wantRanges: [][2]int{{1, 4}},
		},
		{
			name:       "SecondBatchCloseError",
			failClose:  8,
			wantErr:    closeErr,
			wantInfo:   [2]int{5, 8},
			wantRanges: [][2]int{{1, 4}, {5, 8}},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			base := file.NewReplicaClient(t.TempDir())
			for i := ltx.TXID(1); i <= 10; i++ {
				createTestLTXFile(t, base, 0, i, i)
			}

			client := &mock.ReplicaClient{
				LTXFilesFunc: base.LTXFiles,
				OpenLTXFileFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
					if tt.failOpenAt != 0 && level == 0 && minTXID == tt.failOpenAt {
						return nil, openErr
					}
					r, err := base.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
					if err != nil {
						return nil, err
					}
					if tt.failClose != 0 && level == 0 && minTXID == tt.failClose {
						return &failingCloseReader{ReadCloser: r, err: closeErr}, nil
					}
					return r, nil
				},
				WriteLTXFileFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
					if tt.failWrite != 0 && level == 1 && minTXID == tt.failWrite {
						return nil, writeErr
					}
					return base.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
				},
			}

			c := litestream.NewCompactor(client, slog.Default())
			c.MaxSourceFiles = 4

			info, err := c.Compact(ctx, 1)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Compact() error = %v, want %v", err, tt.wantErr)
			}
			if info == nil || info.Level != 1 || int(info.MinTXID) != tt.wantInfo[0] || int(info.MaxTXID) != tt.wantInfo[1] {
				t.Fatalf("Compact() info = %+v, want L1 %v", info, tt.wantInfo)
			}

			itr, err := base.LTXFiles(ctx, 1, 0, false)
			if err != nil {
				t.Fatal(err)
			}
			var ranges [][2]int
			for itr.Next() {
				item := itr.Item()
				ranges = append(ranges, [2]int{int(item.MinTXID), int(item.MaxTXID)})
			}
			if err := itr.Close(); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(ranges, tt.wantRanges) {
				t.Fatalf("L1 ranges = %v, want %v", ranges, tt.wantRanges)
			}
		})
	}
}

type failingCloseReader struct {
	io.ReadCloser
	err error
}

func (r *failingCloseReader) Close() error {
	_ = r.ReadCloser.Close()
	return r.err
}

func TestCompactor_CompactChecksumModes(t *testing.T) {
	const pageSize = 512
	for _, tc := range []struct {
		name        string
		first       ltx.TXID
		tracked     []bool
		wantTracked bool
	}{
		{"TrackedSnapshot", 1, []bool{true, true}, true},
		{"TrackedIncremental", 2, []bool{true, true}, true},
		{"NoChecksum", 2, []bool{false, false}, false},
		{"NoChecksumThenTracked", 2, []bool{false, true}, false},
		{"TrackedThenNoChecksum", 2, []bool{true, false}, false},
		{"TrackedSnapshotThenNoChecksum", 1, []bool{true, false}, false},
		{"NoChecksumSnapshotThenTracked", 1, []bool{false, true}, false},
		{"NoChecksumInMiddle", 2, []bool{true, false, true}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := file.NewReplicaClient(t.TempDir())
			page := func(txid ltx.TXID) []byte { return bytes.Repeat([]byte{byte(txid)}, pageSize) }
			checksum := func(txid ltx.TXID) ltx.Checksum { return ltx.ChecksumPage(1, page(txid)) }
			write := func(level int, min, max ltx.TXID, tracked bool) {
				hdr := ltx.Header{Version: ltx.Version, PageSize: pageSize, Commit: 1, MinTXID: min, MaxTXID: max, Timestamp: int64(max) * 1000}
				var post ltx.Checksum
				if tracked {
					if min > 1 {
						hdr.PreApplyChecksum = checksum(min - 1)
					}
					post = checksum(max)
				} else {
					hdr.Flags = ltx.HeaderFlagNoChecksum
				}
				writeRestoreLTXFile(t, client, level, hdr, []uint32{1}, [][]byte{page(max)}, post)
			}
			for i, tracked := range tc.tracked {
				txid := tc.first + ltx.TXID(i)
				write(0, txid, txid, tracked)
			}
			if _, err := litestream.NewCompactor(client, slog.Default()).Compact(t.Context(), 1); err != nil {
				t.Fatal(err)
			}
			last := tc.first + ltx.TXID(len(tc.tracked)) - 1
			write(2, tc.first, last, tc.wantTracked)
			read := func(level int) []byte {
				data, err := os.ReadFile(client.LTXFilePath(level, tc.first, last))
				if err != nil {
					t.Fatal(err)
				}
				return data
			}
			if !bytes.Equal(read(1), read(2)) {
				t.Fatal("compacted LTX differs from expected file")
			}
		})
	}
}

func TestCompactor_CompactCorruptMixedInput(t *testing.T) {
	client := file.NewReplicaClient(t.TempDir())
	createTestLTXFile(t, client, 0, 1, 1)
	page := make([]byte, 4096)
	hdr := ltx.Header{Version: ltx.Version, PageSize: 4096, Commit: 1, MinTXID: 2, MaxTXID: 2, PreApplyChecksum: ltx.ChecksumFlag}
	writeRestoreLTXFile(t, client, 0, hdr, []uint32{1}, [][]byte{page}, ltx.ChecksumPage(1, page))

	path := client.LTXFilePath(0, 2, 2)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 1
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}

	if _, err := litestream.NewCompactor(client, slog.Default()).Compact(t.Context(), 1); !errors.Is(err, ltx.ErrChecksumMismatch) {
		t.Fatalf("expected input checksum mismatch, got %v", err)
	}
	if _, err := os.Stat(client.LTXFilePath(1, 1, 2)); !os.IsNotExist(err) {
		t.Fatalf("expected no compacted file, got %v", err)
	}
}

func TestCompactor_CompactClosesPipeOnWriteError(t *testing.T) {
	client := newEarlyReturnCompactionClient(t.TempDir())
	compactor := litestream.NewCompactor(client, slog.Default())

	createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 1)
	createTestLTXFile(t, client, 0, 2, 2)
	createTestLTXFile(t, client, 0, 3, 3)
	client.failWrites = true

	before := countCompactorPipeWriters()
	if _, err := compactor.Compact(context.Background(), 1); err == nil {
		t.Fatal("expected error")
	} else if !strings.Contains(err.Error(), "write ltx file: early write failure") {
		t.Fatalf("unexpected error: %v", err)
	}

	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if got := countCompactorPipeWriters(); got <= before {
			break
		}
		select {
		case <-deadline.C:
			t.Fatalf("compactor goroutine leaked: got %d, want <= %d", countCompactorPipeWriters(), before)
		case <-ticker.C:
		}
	}
}

// TestCompactor_CompactDoesNotReopenSourcesAfterClose verifies that no source
// stream is left open once Compact and its compaction goroutine have finished,
// even when the destination write fails while the goroutine is still reading.
//
// Compact does not wait for the compaction goroutine before returning. When
// WriteLTXFile fails first, Compact returns and closes every source stream
// while the goroutine may still be reading them. Each subsequent read then
// fails, which the resumable reader treats as a transient connection failure:
// it reopens the source from the current offset and keeps going until the
// goroutine finally hits the closed pipe. Nothing ever closes those reopened
// streams. Against an S3 replica each one pins an HTTP response body, so a
// wedged compaction leaks one connection per source file on every attempt.
func TestCompactor_CompactDoesNotReopenSourcesAfterClose(t *testing.T) {
	client := newLeakCheckCompactionClient(t.TempDir())
	compactor := litestream.NewCompactor(client, slog.Default())

	createTestLTXFile(t, client, 0, 1, 1)
	createTestLTXFile(t, client, 0, 2, 2)
	createTestLTXFile(t, client, 0, 3, 3)
	client.failWrites = true

	if _, err := compactor.Compact(context.Background(), 1); err == nil {
		t.Fatal("expected error")
	}

	// Compact has returned and closed the streams it opened. Wait for the
	// detached compaction goroutine to finish before checking for leaks.
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for countCompactorPipeWriters() > 0 {
		select {
		case <-deadline.C:
			t.Fatal("compactor goroutine did not exit")
		case <-ticker.C:
		}
	}

	if total, open, labels := client.streamStats(); open > 0 {
		t.Fatalf("%d of %d source streams still open after Compact: %v", open, total, labels)
	}
}

func TestCompactor_CompactResumesRemoteSourceAfterDisconnect(t *testing.T) {
	client := newDisconnectingCompactionClient(t.TempDir(), 16)
	compactor := litestream.NewCompactor(client, slog.Default())

	createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 1)
	createTestLTXFile(t, client, 0, 2, 2)

	info, err := compactor.Compact(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if info.Level != 1 {
		t.Errorf("Level=%d, want 1", info.Level)
	}
	if info.MinTXID != 2 || info.MaxTXID != 2 {
		t.Errorf("TXID range=%d-%d, want 2-2", info.MinTXID, info.MaxTXID)
	}

	var resumed bool
	for _, offset := range client.openOffsets[1:] {
		if offset > 0 {
			resumed = true
			break
		}
	}
	if !resumed {
		t.Fatalf("OpenLTXFile offsets=%v, want reopen at non-zero offset", client.openOffsets)
	}
}

func TestCompactor_MaxLTXFileInfo(t *testing.T) {
	t.Run("WithFiles", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		createTestLTXFile(t, client, 0, 1, 1)
		createTestLTXFile(t, client, 0, 2, 2)
		createTestLTXFile(t, client, 0, 3, 5)

		info, err := compactor.MaxLTXFileInfo(context.Background(), 0)
		if err != nil {
			t.Fatal(err)
		}
		if info.MaxTXID != 5 {
			t.Errorf("MaxTXID=%d, want 5", info.MaxTXID)
		}
	})

	t.Run("NoFiles", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		info, err := compactor.MaxLTXFileInfo(context.Background(), 0)
		if err != nil {
			t.Fatal(err)
		}
		if info.MaxTXID != 0 {
			t.Errorf("MaxTXID=%d, want 0", info.MaxTXID)
		}
	})

	t.Run("WithCache", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		// Use callbacks for caching
		cache := make(map[int]*ltx.FileInfo)
		compactor.CacheGetter = func(level int) (*ltx.FileInfo, bool) {
			info, ok := cache[level]
			return info, ok
		}
		compactor.CacheSetter = func(level int, info *ltx.FileInfo) {
			cache[level] = info
		}

		createTestLTXFile(t, client, 0, 1, 3)

		// First call should populate cache
		info, err := compactor.MaxLTXFileInfo(context.Background(), 0)
		if err != nil {
			t.Fatal(err)
		}
		if info.MaxTXID != 3 {
			t.Errorf("MaxTXID=%d, want 3", info.MaxTXID)
		}

		// Second call should use cache
		info, err = compactor.MaxLTXFileInfo(context.Background(), 0)
		if err != nil {
			t.Fatal(err)
		}
		if info.MaxTXID != 3 {
			t.Errorf("MaxTXID=%d, want 3 (from cache)", info.MaxTXID)
		}
	})
}

func TestCompactor_EnforceRetentionByTXID(t *testing.T) {
	t.Run("DeletesOldFiles", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		// Create files at L1
		createTestLTXFile(t, client, 1, 1, 2)
		createTestLTXFile(t, client, 1, 3, 5)
		createTestLTXFile(t, client, 1, 6, 10)

		// Enforce retention - delete files below TXID 5
		err := compactor.EnforceRetentionByTXID(context.Background(), 1, 5)
		if err != nil {
			t.Fatal(err)
		}

		// Verify only the first file was deleted
		info, err := compactor.MaxLTXFileInfo(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if info.MaxTXID != 10 {
			t.Errorf("MaxTXID=%d, want 10", info.MaxTXID)
		}

		// Check that files starting from TXID 3 are still present
		itr, err := client.LTXFiles(context.Background(), 1, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		defer itr.Close()

		var count int
		for itr.Next() {
			count++
		}
		if count != 2 {
			t.Errorf("file count=%d, want 2", count)
		}
	})

	t.Run("KeepsLastFile", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		// Create single file
		createTestLTXFile(t, client, 1, 1, 2)

		// Try to delete it - should keep at least one
		err := compactor.EnforceRetentionByTXID(context.Background(), 1, 100)
		if err != nil {
			t.Fatal(err)
		}

		// Verify file still exists
		info, err := compactor.MaxLTXFileInfo(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if info.MaxTXID != 2 {
			t.Errorf("MaxTXID=%d, want 2 (last file should be kept)", info.MaxTXID)
		}
	})
}

func TestCompactor_EnforceL0Retention(t *testing.T) {
	t.Run("DeletesCompactedFiles", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		// Base in the snapshot at TXID 1; L0 increments from TXID 2.
		createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 1)
		createTestLTXFile(t, client, 0, 2, 2)
		createTestLTXFile(t, client, 0, 3, 3)
		createTestLTXFile(t, client, 0, 4, 4)

		// Compact to L1
		_, err := compactor.Compact(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}

		// Enforce L0 retention with 0 duration (delete immediately)
		err = compactor.EnforceL0Retention(context.Background(), 0)
		if err != nil {
			t.Fatal(err)
		}

		// L0 files compacted into L1 should be deleted (except last)
		itr, err := client.LTXFiles(context.Background(), 0, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		defer itr.Close()

		var count int
		for itr.Next() {
			count++
		}
		// At least one file should remain
		if count < 1 {
			t.Errorf("file count=%d, want at least 1", count)
		}
	})

	t.Run("SkipsIfNoL1", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		// Create L0 files without compacting to L1
		createTestLTXFile(t, client, 0, 1, 1)
		createTestLTXFile(t, client, 0, 2, 2)

		// Enforce L0 retention - should do nothing since no L1 exists
		err := compactor.EnforceL0Retention(context.Background(), 0)
		if err != nil {
			t.Fatal(err)
		}

		// All L0 files should still exist
		itr, err := client.LTXFiles(context.Background(), 0, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		defer itr.Close()

		var count int
		for itr.Next() {
			count++
		}
		if count != 2 {
			t.Errorf("file count=%d, want 2", count)
		}
	})
}

func TestCompactor_EnforceSnapshotRetention(t *testing.T) {
	t.Run("DeletesOldSnapshots", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		// Create snapshot files with different timestamps
		createTestLTXFileWithTimestamp(t, client, litestream.SnapshotLevel, 1, 5, time.Now().Add(-2*time.Hour))
		createTestLTXFileWithTimestamp(t, client, litestream.SnapshotLevel, 1, 10, time.Now().Add(-30*time.Minute))
		createTestLTXFileWithTimestamp(t, client, litestream.SnapshotLevel, 1, 15, time.Now().Add(-5*time.Minute))

		// Enforce retention - keep snapshots from last hour
		_, err := compactor.EnforceSnapshotRetention(context.Background(), time.Hour)
		if err != nil {
			t.Fatal(err)
		}

		// Count remaining snapshots
		itr, err := client.LTXFiles(context.Background(), litestream.SnapshotLevel, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		defer itr.Close()

		var count int
		for itr.Next() {
			count++
		}
		// Should have 2 snapshots (the 30min and 5min old ones)
		if count != 2 {
			t.Errorf("snapshot count=%d, want 2", count)
		}
	})
}

func TestCompactor_EnforceSnapshotRetention_RetentionDisabled(t *testing.T) {
	client := file.NewReplicaClient(t.TempDir())
	compactor := litestream.NewCompactor(client, slog.Default())
	compactor.RetentionEnabled = false

	var localDeleted []ltx.TXID
	compactor.LocalFileDeleter = func(level int, minTXID, maxTXID ltx.TXID) error {
		localDeleted = append(localDeleted, maxTXID)
		return nil
	}

	createTestLTXFileWithTimestamp(t, client, litestream.SnapshotLevel, 1, 5, time.Now().Add(-2*time.Hour))
	createTestLTXFileWithTimestamp(t, client, litestream.SnapshotLevel, 1, 10, time.Now().Add(-30*time.Minute))
	createTestLTXFileWithTimestamp(t, client, litestream.SnapshotLevel, 1, 15, time.Now().Add(-5*time.Minute))

	_, err := compactor.EnforceSnapshotRetention(context.Background(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	// Remote files should all still exist (skip remote deletion).
	itr, err := client.LTXFiles(context.Background(), litestream.SnapshotLevel, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	defer itr.Close()

	var count int
	for itr.Next() {
		count++
	}
	if count != 3 {
		t.Errorf("remote file count=%d, want 3 (no remote deletion)", count)
	}

	// Local file deleter should still have been called.
	if len(localDeleted) != 1 {
		t.Errorf("local deleted count=%d, want 1", len(localDeleted))
	}
}

func TestCompactor_EnforceRetentionByTXID_RetentionDisabled(t *testing.T) {
	client := file.NewReplicaClient(t.TempDir())
	compactor := litestream.NewCompactor(client, slog.Default())
	compactor.RetentionEnabled = false

	var localDeleted []ltx.TXID
	compactor.LocalFileDeleter = func(level int, minTXID, maxTXID ltx.TXID) error {
		localDeleted = append(localDeleted, maxTXID)
		return nil
	}

	createTestLTXFile(t, client, 1, 1, 2)
	createTestLTXFile(t, client, 1, 3, 5)
	createTestLTXFile(t, client, 1, 6, 10)

	err := compactor.EnforceRetentionByTXID(context.Background(), 1, 5)
	if err != nil {
		t.Fatal(err)
	}

	// Remote files should all still exist.
	itr, err := client.LTXFiles(context.Background(), 1, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	defer itr.Close()

	var count int
	for itr.Next() {
		count++
	}
	if count != 3 {
		t.Errorf("remote file count=%d, want 3 (no remote deletion)", count)
	}

	// Local file deleter should still have been called for the file below TXID 5.
	if len(localDeleted) != 1 {
		t.Errorf("local deleted count=%d, want 1", len(localDeleted))
	}
}

func TestCompactor_EnforceL0Retention_RetentionDisabled(t *testing.T) {
	client := file.NewReplicaClient(t.TempDir())
	compactor := litestream.NewCompactor(client, slog.Default())
	compactor.RetentionEnabled = false

	var localDeleted []ltx.TXID
	compactor.LocalFileDeleter = func(level int, minTXID, maxTXID ltx.TXID) error {
		localDeleted = append(localDeleted, maxTXID)
		return nil
	}

	// Base in the snapshot at TXID 1; L0 increments (old timestamps so they're
	// eligible for deletion) from TXID 2.
	createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 1)
	oldTime := time.Now().Add(-1 * time.Hour)
	createTestLTXFileWithTimestamp(t, client, 0, 2, 2, oldTime)
	createTestLTXFileWithTimestamp(t, client, 0, 3, 3, oldTime)
	createTestLTXFileWithTimestamp(t, client, 0, 4, 4, oldTime)

	// Compact to L1 first.
	_, err := compactor.Compact(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}

	// Use a real retention duration so the check doesn't return early.
	err = compactor.EnforceL0Retention(context.Background(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	// Remote L0 files should all still exist.
	itr, err := client.LTXFiles(context.Background(), 0, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	defer itr.Close()

	var count int
	for itr.Next() {
		count++
	}
	if count != 3 {
		t.Errorf("remote file count=%d, want 3 (no remote deletion)", count)
	}

	// Local file deleter should still have been called for compacted files.
	if len(localDeleted) < 1 {
		t.Errorf("local deleted count=%d, want at least 1", len(localDeleted))
	}
}

func TestCompactor_VerifyLevelConsistency(t *testing.T) {
	t.Run("ContiguousFiles", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		// Create contiguous files
		createTestLTXFile(t, client, 1, 1, 2)
		createTestLTXFile(t, client, 1, 3, 5)
		createTestLTXFile(t, client, 1, 6, 10)

		// Should pass verification
		err := compactor.VerifyLevelConsistency(context.Background(), 1)
		if err != nil {
			t.Errorf("expected nil error for contiguous files, got: %v", err)
		}
	})

	t.Run("GapDetected", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		// Create files with a gap (missing TXID 3-4)
		createTestLTXFile(t, client, 1, 1, 2)
		createTestLTXFile(t, client, 1, 5, 7) // gap: expected MinTXID=3, got 5

		err := compactor.VerifyLevelConsistency(context.Background(), 1)
		if err == nil {
			t.Error("expected error for gap in files, got nil")
		}
		if err != nil && !containsString(err.Error(), "gap") {
			t.Errorf("expected gap error, got: %v", err)
		}
	})

	t.Run("OverlapDetected", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		// Create overlapping files
		createTestLTXFile(t, client, 1, 1, 5)
		createTestLTXFile(t, client, 1, 3, 7) // overlap: expected MinTXID=6, got 3

		err := compactor.VerifyLevelConsistency(context.Background(), 1)
		if err == nil {
			t.Error("expected error for overlapping files, got nil")
		}
		if err != nil && !containsString(err.Error(), "overlap") {
			t.Errorf("expected overlap error, got: %v", err)
		}
	})

	t.Run("SingleFile", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		// Create single file - should pass
		createTestLTXFile(t, client, 1, 1, 5)

		err := compactor.VerifyLevelConsistency(context.Background(), 1)
		if err != nil {
			t.Errorf("expected nil error for single file, got: %v", err)
		}
	})

	t.Run("EmptyLevel", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())

		// Empty level - should pass
		err := compactor.VerifyLevelConsistency(context.Background(), 1)
		if err != nil {
			t.Errorf("expected nil error for empty level, got: %v", err)
		}
	})
}

func TestCompactor_CompactWithVerification(t *testing.T) {
	t.Run("VerificationEnabled", func(t *testing.T) {
		client := file.NewReplicaClient(t.TempDir())
		compactor := litestream.NewCompactor(client, slog.Default())
		compactor.VerifyCompaction = true

		// Base in the snapshot at TXID 1; contiguous L0 increments from TXID 2.
		createTestLTXFile(t, client, litestream.SnapshotLevel, 1, 1)
		createTestLTXFile(t, client, 0, 2, 2)
		createTestLTXFile(t, client, 0, 3, 3)
		createTestLTXFile(t, client, 0, 4, 4)

		// Compact to L1 - should succeed with verification
		info, err := compactor.Compact(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if info.Level != 1 {
			t.Errorf("Level=%d, want 1", info.Level)
		}
		if info.MinTXID != 2 || info.MaxTXID != 4 {
			t.Errorf("TXID range=%d-%d, want 2-4", info.MinTXID, info.MaxTXID)
		}
	})
}

// containsString checks if s contains substr.
func containsString(s, substr string) bool {
	return bytes.Contains([]byte(s), []byte(substr))
}

// createTestLTXFile creates a minimal LTX file for testing.
func createTestLTXFile(t testing.TB, client litestream.ReplicaClient, level int, minTXID, maxTXID ltx.TXID) {
	t.Helper()
	createTestLTXFileWithTimestamp(t, client, level, minTXID, maxTXID, time.Now())
}

// createTestLTXFileWithTimestamp creates a minimal LTX file with a specific timestamp.
func createTestLTXFileWithTimestamp(t testing.TB, client litestream.ReplicaClient, level int, minTXID, maxTXID ltx.TXID, ts time.Time) {
	t.Helper()

	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		t.Fatal(err)
	}

	if err := enc.EncodeHeader(ltx.Header{
		Version:   ltx.Version,
		Flags:     ltx.HeaderFlagNoChecksum,
		PageSize:  4096,
		Commit:    1,
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Timestamp: ts.UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}

	// Write a dummy page
	if err := enc.EncodePage(ltx.PageHeader{Pgno: 1}, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}

	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := client.WriteLTXFile(context.Background(), level, minTXID, maxTXID, io.NopCloser(&buf)); err != nil {
		t.Fatal(err)
	}
}

type earlyReturnCompactionClient struct {
	litestream.ReplicaClient
	failWrites bool
}

func newEarlyReturnCompactionClient(path string) *earlyReturnCompactionClient {
	return &earlyReturnCompactionClient{ReplicaClient: file.NewReplicaClient(path)}
}

func (c *earlyReturnCompactionClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if c.failWrites {
		return nil, fmt.Errorf("early write failure")
	}
	return c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
}

type disconnectingCompactionClient struct {
	litestream.ReplicaClient
	dropAfter   int64
	dropped     bool
	openOffsets []int64
}

func newDisconnectingCompactionClient(path string, dropAfter int64) *disconnectingCompactionClient {
	return &disconnectingCompactionClient{
		ReplicaClient: file.NewReplicaClient(path),
		dropAfter:     dropAfter,
	}
}

func (c *disconnectingCompactionClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	c.openOffsets = append(c.openOffsets, offset)

	rc, err := c.ReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
	if err != nil {
		return nil, err
	}
	if !c.dropped && offset == 0 {
		c.dropped = true
		return &disconnectingReadCloser{ReadCloser: rc, remaining: c.dropAfter}, nil
	}
	return rc, nil
}

type disconnectingReadCloser struct {
	io.ReadCloser
	remaining int64
}

func (r *disconnectingReadCloser) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > r.remaining {
		p = p[:int(r.remaining)]
	}

	n, err := r.ReadCloser.Read(p)
	r.remaining -= int64(n)
	if err != nil {
		return n, err
	}
	if r.remaining <= 0 {
		return n, io.EOF
	}
	return n, nil
}

// leakCheckCompactionClient tracks every stream opened via OpenLTXFile and
// whether it was closed. The first read of the first source stream parks until
// that stream is closed, holding the compaction goroutine inside a source read
// while WriteLTXFile fails. This pins down the ordering seen in production
// when an upload to a remote replica fails mid-compaction.
type leakCheckCompactionClient struct {
	litestream.ReplicaClient
	failWrites bool
	parked     chan struct{} // closed once a source read is parked

	mu      sync.Mutex
	gated   bool // whether the parking stream has been handed out
	streams []*leakCheckStream
}

func newLeakCheckCompactionClient(path string) *leakCheckCompactionClient {
	return &leakCheckCompactionClient{
		ReplicaClient: file.NewReplicaClient(path),
		parked:        make(chan struct{}),
	}
}

func (c *leakCheckCompactionClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	rc, err := c.ReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	s := &leakCheckStream{
		rc:    rc,
		label: fmt.Sprintf("level=%d txid=%s-%s offset=%d", level, minTXID, maxTXID, offset),
		done:  make(chan struct{}),
	}
	if !c.gated {
		c.gated = true
		s.parked = c.parked
	}
	c.streams = append(c.streams, s)
	return s, nil
}

func (c *leakCheckCompactionClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if !c.failWrites {
		return c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
	}

	// Fail the upload only once the compaction goroutine is inside a read of
	// its first source stream.
	select {
	case <-c.parked:
	case <-time.After(5 * time.Second):
		return nil, fmt.Errorf("timeout waiting for compaction goroutine to park")
	}
	return nil, fmt.Errorf("simulated upload failure")
}

func (c *leakCheckCompactionClient) streamStats() (total, open int, labels []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, s := range c.streams {
		total++
		if !s.isClosed() {
			open++
			labels = append(labels, s.label)
		}
	}
	return total, open, labels
}

type leakCheckStream struct {
	rc     io.ReadCloser
	label  string
	parked chan struct{} // if non-nil, the first read parks until close
	once   sync.Once
	done   chan struct{} // closed when the stream is closed

	mu     sync.Mutex
	closed bool
}

func (s *leakCheckStream) Read(p []byte) (int, error) {
	if s.parked != nil {
		s.once.Do(func() { close(s.parked) })
		<-s.done
	}

	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return 0, os.ErrClosed
	}
	return s.rc.Read(p)
}

func (s *leakCheckStream) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	close(s.done)
	return s.rc.Close()
}

func (s *leakCheckStream) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

func countCompactorPipeWriters() int {
	buf := make([]byte, 2<<20)
	n := runtime.Stack(buf, true)
	return strings.Count(string(buf[:n]), "github.com/benbjohnson/litestream.(*Compactor).compactBatch.func")
}

func TestCompactor_CompactJoinsProducerOnWriteError(t *testing.T) {
	started, closed, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	releaseRead := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseRead)
	closeErr := errors.New("injected input close failure")
	reader := &joiningCompactionReader{started: started, closed: closed, release: release, err: closeErr}
	client := &mock.ReplicaClient{
		LTXFilesFunc: func(_ context.Context, level int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
			if level == 1 {
				return ltx.NewFileInfoSliceIterator(nil), nil
			}
			return ltx.NewFileInfoSliceIterator([]*ltx.FileInfo{{Level: 0, MinTXID: 1, MaxTXID: 1}}), nil
		},
		WriteLTXFileFunc: func(ctx context.Context, _ int, _, _ ltx.TXID, _ io.Reader) (*ltx.FileInfo, error) {
			select {
			case <-started:
				return nil, fmt.Errorf("injected upload failure")
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	}
	compactor := litestream.NewCompactor(client, nil)
	compactor.LocalFileOpener = func(int, ltx.TXID, ltx.TXID) (io.ReadCloser, error) { return reader, nil }
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { _, err := compactor.Compact(ctx, 1); result <- err }()
	select {
	case <-closed:
	case <-ctx.Done():
		t.Fatal("source was not closed")
	}
	select {
	case err := <-result:
		t.Fatalf("compaction returned before producer exited: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	releaseRead()
	select {
	case err := <-result:
		if !errors.Is(err, closeErr) || !strings.Contains(err.Error(), "injected upload failure") {
			t.Fatalf("unexpected error: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("compaction did not join producer")
	}
}

type joiningCompactionReader struct {
	started chan struct{}
	closed  chan struct{}
	release chan struct{}
	once    sync.Once
	err     error
}

func (r *joiningCompactionReader) Read([]byte) (int, error) {
	close(r.started)
	<-r.release
	return 0, io.EOF
}

func (r *joiningCompactionReader) Close() error {
	r.once.Do(func() { close(r.closed) })
	return r.err
}

func TestCompactor_VerifyLevelConsistency_SnapshotEndpoints(t *testing.T) {
	for _, tt := range []struct {
		name      string
		endpoints []ltx.TXID
		wantErr   bool
	}{
		{"BeforeGapEnd", []ltx.TXID{4}, true},
		{"AtGapEnd", []ltx.TXID{5}, false},
		{"EveryEndpoint", []ltx.TXID{4, 5}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client := file.NewReplicaClient(t.TempDir())
			for _, txid := range tt.endpoints {
				createTestLTXFile(t, client, litestream.SnapshotLevel, 1, txid)
			}
			createTestLTXFile(t, client, 1, 2, 3)
			createTestLTXFile(t, client, 1, 6, 7)
			err := litestream.NewCompactor(client, slog.Default()).VerifyLevelConsistency(t.Context(), 1)
			if (err != nil) != tt.wantErr {
				t.Fatalf("VerifyLevelConsistency() = %v, want error: %v", err, tt.wantErr)
			}
		})
	}
}

func TestCompactor_Compact_ExistingDestination(t *testing.T) {
	setupSources := func(t *testing.T, client *existingDestCompactionClient) ([]byte, []byte) {
		t.Helper()
		createTestLTXFile(t, client, 0, 1, 1)
		createTestLTXFile(t, client, 0, 2, 2)

		b1, err := os.ReadFile(client.LTXFilePath(0, 1, 1))
		if err != nil {
			t.Fatal(err)
		}
		b2, err := os.ReadFile(client.LTXFilePath(0, 2, 2))
		if err != nil {
			t.Fatal(err)
		}
		return b1, b2
	}

	writeDirect := func(t *testing.T, path string, data []byte) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("ValidMatch", func(t *testing.T) {
		ctx := t.Context()
		client := &existingDestCompactionClient{
			createOnlyReplicaClient: &createOnlyReplicaClient{
				ReplicaClient: file.NewReplicaClient(t.TempDir()),
			},
		}
		b1, b2 := setupSources(t, client)

		// Produce the valid compacted L1 (1-2) file in a staging replica.
		staging := file.NewReplicaClient(t.TempDir())
		if _, err := staging.WriteLTXFile(ctx, 0, 1, 1, bytes.NewReader(b1)); err != nil {
			t.Fatal(err)
		}
		if _, err := staging.WriteLTXFile(ctx, 0, 2, 2, bytes.NewReader(b2)); err != nil {
			t.Fatal(err)
		}
		if _, err := litestream.NewCompactor(staging, slog.Default()).Compact(ctx, 1); err != nil {
			t.Fatal(err)
		}
		validL1Bytes, err := os.ReadFile(staging.LTXFilePath(1, 1, 2))
		if err != nil {
			t.Fatal(err)
		}

		// Simulate an interrupted compaction whose L1 upload already landed
		// remotely right before this retry attempts WriteLTXFile(1, 1, 2).
		client.beforeWrite = func(level int, minTXID, maxTXID ltx.TXID) error {
			if level == 1 && minTXID == 1 && maxTXID == 2 {
				writeDirect(t, client.LTXFilePath(1, 1, 2), validL1Bytes)
			}
			return nil
		}

		info, err := litestream.NewCompactor(client, slog.Default()).Compact(ctx, 1)
		if err != nil {
			t.Fatalf("Compact failed on valid existing destination: %v", err)
		}
		if got := client.existsErrs.Load(); got != 1 {
			t.Fatalf("existsErrs = %d, want 1", got)
		}
		if info == nil || info.Level != 1 || info.MinTXID != 1 || info.MaxTXID != 2 {
			t.Fatalf("unexpected FileInfo: %+v", info)
		}

		gotBytes, err := os.ReadFile(client.LTXFilePath(1, 1, 2))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotBytes, validL1Bytes) {
			t.Fatal("existing valid compacted L1 file was modified")
		}
	})

	t.Run("CorruptRemote", func(t *testing.T) {
		ctx := t.Context()
		client := &existingDestCompactionClient{
			createOnlyReplicaClient: &createOnlyReplicaClient{
				ReplicaClient: file.NewReplicaClient(t.TempDir()),
			},
		}
		setupSources(t, client)

		corruptBytes := []byte("corrupt-ltx-payload")
		client.beforeWrite = func(level int, minTXID, maxTXID ltx.TXID) error {
			if level == 1 && minTXID == 1 && maxTXID == 2 {
				writeDirect(t, client.LTXFilePath(1, 1, 2), corruptBytes)
			}
			return nil
		}

		if _, err := litestream.NewCompactor(client, slog.Default()).Compact(ctx, 1); err == nil {
			t.Fatal("expected Compact to fail when existing destination is corrupt")
		}
		if got := client.existsErrs.Load(); got != 1 {
			t.Fatalf("existsErrs = %d, want 1", got)
		}
		gotBytes, err := os.ReadFile(client.LTXFilePath(1, 1, 2))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotBytes, corruptBytes) {
			t.Fatal("existing remote file was overwritten")
		}
	})

	t.Run("MismatchedRange", func(t *testing.T) {
		ctx := t.Context()
		client := &existingDestCompactionClient{
			createOnlyReplicaClient: &createOnlyReplicaClient{
				ReplicaClient: file.NewReplicaClient(t.TempDir()),
			},
		}
		setupSources(t, client)

		staging := file.NewReplicaClient(t.TempDir())
		createTestLTXFile(t, staging, 1, 1, 99)
		mismatchedBytes, err := os.ReadFile(staging.LTXFilePath(1, 1, 99))
		if err != nil {
			t.Fatal(err)
		}

		client.beforeWrite = func(level int, minTXID, maxTXID ltx.TXID) error {
			if level == 1 && minTXID == 1 && maxTXID == 2 {
				writeDirect(t, client.LTXFilePath(1, 1, 2), mismatchedBytes)
			}
			return nil
		}

		if _, err := litestream.NewCompactor(client, slog.Default()).Compact(ctx, 1); err == nil {
			t.Fatal("expected Compact to fail when existing destination header range mismatches")
		}
		if got := client.existsErrs.Load(); got != 1 {
			t.Fatalf("existsErrs = %d, want 1", got)
		}
		gotBytes, err := os.ReadFile(client.LTXFilePath(1, 1, 2))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotBytes, mismatchedBytes) {
			t.Fatal("existing remote file was overwritten")
		}
	})
}

type existingDestCompactionClient struct {
	*createOnlyReplicaClient
	beforeWrite func(level int, minTXID, maxTXID ltx.TXID) error
}

func (c *existingDestCompactionClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if c.beforeWrite != nil {
		if err := c.beforeWrite(level, minTXID, maxTXID); err != nil {
			return nil, err
		}
	}
	return c.createOnlyReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
}
