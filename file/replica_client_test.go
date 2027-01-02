package file_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pierrec/lz4/v4"
	"github.com/superfly/ltx"
	_ "modernc.org/sqlite"

	"github.com/benbjohnson/litestream"

	"github.com/benbjohnson/litestream/file"
)

func TestReplicaClient_Path(t *testing.T) {
	c := file.NewReplicaClient("/foo/bar")
	if got, want := c.Path(), "/foo/bar"; got != want {
		t.Fatalf("Path()=%v, want %v", got, want)
	}
}

func TestReplicaClient_Type(t *testing.T) {
	if got, want := file.NewReplicaClient("").Type(), "file"; got != want {
		t.Fatalf("Type()=%v, want %v", got, want)
	}
}

// TestReplicaClient_WriteLTXFile_ErrorCleanup verifies temp files are cleaned up on errors
func TestReplicaClient_WriteLTXFile_ErrorCleanup(t *testing.T) {
	t.Run("DiskFull", func(t *testing.T) {
		tmpDir := t.TempDir()
		c := file.NewReplicaClient(tmpDir)

		// Create a reader that fails after 50 bytes to simulate disk full
		failReader := &failAfterReader{
			data: createLTXHeader(1, 2),
			n:    50,
			err:  fmt.Errorf("no space left on device"),
		}

		_, err := c.WriteLTXFile(context.Background(), 0, 1, 2, failReader)
		if err == nil {
			t.Fatal("expected error from failReader")
		}
		if !strings.Contains(err.Error(), "no space left on device") {
			t.Fatalf("expected disk full error, got: %v", err)
		}

		// Verify no .tmp files remain
		tmpFiles := findTmpFiles(t, tmpDir)
		if len(tmpFiles) > 0 {
			t.Fatalf("found %d .tmp files after error: %v", len(tmpFiles), tmpFiles)
		}
	})

	t.Run("SuccessNoLeaks", func(t *testing.T) {
		tmpDir := t.TempDir()
		c := file.NewReplicaClient(tmpDir)

		ltxData := createLTXData(1, 2, []byte("test data"))
		info, err := c.WriteLTXFile(context.Background(), 0, 1, 2, bytes.NewReader(ltxData))
		if err != nil {
			t.Fatal(err)
		}
		if info == nil {
			t.Fatal("expected FileInfo")
		}

		// Verify no .tmp files remain
		tmpFiles := findTmpFiles(t, tmpDir)
		if len(tmpFiles) > 0 {
			t.Fatalf("found %d .tmp files after successful write: %v", len(tmpFiles), tmpFiles)
		}

		// Verify final file exists
		finalPath := c.LTXFilePath(0, 1, 2)
		if _, err := os.Stat(finalPath); err != nil {
			t.Fatalf("final file missing: %v", err)
		}
	})

	t.Run("MultipleErrors", func(t *testing.T) {
		tmpDir := t.TempDir()
		c := file.NewReplicaClient(tmpDir)

		// Simulate multiple failed writes
		for i := range 5 {
			failReader := &failAfterReader{
				data: createLTXHeader(ltx.TXID(i+1), ltx.TXID(i+1)),
				n:    30,
				err:  fmt.Errorf("write error %d", i),
			}

			_, err := c.WriteLTXFile(context.Background(), 0, ltx.TXID(i+1), ltx.TXID(i+1), failReader)
			if err == nil {
				t.Fatalf("iteration %d: expected error from failReader", i)
			}
		}

		// Verify no .tmp files accumulated
		tmpFiles := findTmpFiles(t, tmpDir)
		if len(tmpFiles) > 0 {
			t.Fatalf("found %d .tmp files after multiple errors: %v", len(tmpFiles), tmpFiles)
		}
	})
}

// failAfterReader simulates io.Copy failure after reading n bytes
type failAfterReader struct {
	data []byte
	n    int // fail after n bytes
	pos  int
	err  error
}

func (r *failAfterReader) Read(p []byte) (n int, err error) {
	if r.pos >= r.n {
		return 0, r.err
	}
	remaining := r.n - r.pos
	toRead := min(min(len(p), remaining), len(r.data)-r.pos)
	if toRead == 0 {
		return 0, r.err
	}
	n = copy(p, r.data[r.pos:r.pos+toRead])
	r.pos += n
	return n, nil
}

// findTmpFiles recursively finds all .tmp files in the directory
func findTmpFiles(t *testing.T, root string) []string {
	t.Helper()
	var tmpFiles []string
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return nil
		}
		if !info.IsDir() && strings.HasSuffix(path, ".tmp") {
			tmpFiles = append(tmpFiles, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk error: %v", err)
	}
	return tmpFiles
}

// createLTXData creates a minimal valid LTX file with a header for testing
func createLTXData(minTXID, maxTXID ltx.TXID, data []byte) []byte {
	hdr := ltx.Header{
		Version:   ltx.Version,
		PageSize:  4096,
		Commit:    1,
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Timestamp: time.Now().UnixMilli(),
	}
	if minTXID == 1 {
		hdr.PreApplyChecksum = 0
	} else {
		hdr.PreApplyChecksum = ltx.ChecksumFlag
	}
	headerBytes, _ := hdr.MarshalBinary()
	return append(headerBytes, data...)
}

// createLTXHeader creates minimal LTX header for testing
func createLTXHeader(minTXID, maxTXID ltx.TXID) []byte {
	return createLTXData(minTXID, maxTXID, nil)
}

func TestReplicaClient_GenerationsV3(t *testing.T) {
	t.Run("NoGenerationsDir", func(t *testing.T) {
		tmpDir := t.TempDir()
		c := file.NewReplicaClient(tmpDir)

		generations, err := c.GenerationsV3(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(generations) != 0 {
			t.Fatalf("expected no generations, got %v", generations)
		}
	})

	t.Run("EmptyGenerationsDir", func(t *testing.T) {
		tmpDir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(tmpDir, "generations"), 0755); err != nil {
			t.Fatal(err)
		}
		c := file.NewReplicaClient(tmpDir)

		generations, err := c.GenerationsV3(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(generations) != 0 {
			t.Fatalf("expected no generations, got %v", generations)
		}
	})

	t.Run("MultipleGenerationsSorted", func(t *testing.T) {
		tmpDir := t.TempDir()
		genDir := filepath.Join(tmpDir, "generations")
		// Create in non-sorted order
		for _, gen := range []string{"ffffffffffffffff", "0000000000000001", "aaaaaaaaaaaaaaaa"} {
			if err := os.MkdirAll(filepath.Join(genDir, gen), 0755); err != nil {
				t.Fatal(err)
			}
		}
		c := file.NewReplicaClient(tmpDir)

		generations, err := c.GenerationsV3(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"0000000000000001", "aaaaaaaaaaaaaaaa", "ffffffffffffffff"}
		if len(generations) != len(want) {
			t.Fatalf("got %d generations, want %d", len(generations), len(want))
		}
		for i, g := range generations {
			if g != want[i] {
				t.Errorf("generations[%d] = %q, want %q", i, g, want[i])
			}
		}
	})

	t.Run("SkipsInvalidIDs", func(t *testing.T) {
		tmpDir := t.TempDir()
		genDir := filepath.Join(tmpDir, "generations")
		// Create mix of valid and invalid
		for _, name := range []string{
			"0000000000000001", // valid
			"invalid",          // invalid - not hex
			"0123456789abcde",  // invalid - 15 chars
			"0123456789ABCDEF", // invalid - uppercase
			"aaaaaaaaaaaaaaaa", // valid
		} {
			if err := os.MkdirAll(filepath.Join(genDir, name), 0755); err != nil {
				t.Fatal(err)
			}
		}
		c := file.NewReplicaClient(tmpDir)

		generations, err := c.GenerationsV3(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"0000000000000001", "aaaaaaaaaaaaaaaa"}
		if len(generations) != len(want) {
			t.Fatalf("got %d generations, want %d: %v", len(generations), len(want), generations)
		}
		for i, g := range generations {
			if g != want[i] {
				t.Errorf("generations[%d] = %q, want %q", i, g, want[i])
			}
		}
	})

	t.Run("SkipsFiles", func(t *testing.T) {
		tmpDir := t.TempDir()
		genDir := filepath.Join(tmpDir, "generations")
		if err := os.MkdirAll(genDir, 0755); err != nil {
			t.Fatal(err)
		}
		// Create a file with valid generation name (should be skipped)
		if err := os.WriteFile(filepath.Join(genDir, "0000000000000001"), []byte("test"), 0644); err != nil {
			t.Fatal(err)
		}
		// Create a valid directory
		if err := os.MkdirAll(filepath.Join(genDir, "aaaaaaaaaaaaaaaa"), 0755); err != nil {
			t.Fatal(err)
		}
		c := file.NewReplicaClient(tmpDir)

		generations, err := c.GenerationsV3(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(generations) != 1 || generations[0] != "aaaaaaaaaaaaaaaa" {
			t.Fatalf("expected only valid directory, got %v", generations)
		}
	})
}

func TestReplicaClient_SnapshotsV3(t *testing.T) {
	gen := "0123456789abcdef"

	t.Run("NoSnapshotsDir", func(t *testing.T) {
		tmpDir := t.TempDir()
		c := file.NewReplicaClient(tmpDir)

		snapshots, err := c.SnapshotsV3(context.Background(), gen)
		if err != nil {
			t.Fatal(err)
		}
		if len(snapshots) != 0 {
			t.Fatalf("expected no snapshots, got %v", snapshots)
		}
	})

	t.Run("EmptySnapshotsDir", func(t *testing.T) {
		tmpDir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(tmpDir, "generations", gen, "snapshots"), 0755); err != nil {
			t.Fatal(err)
		}
		c := file.NewReplicaClient(tmpDir)

		snapshots, err := c.SnapshotsV3(context.Background(), gen)
		if err != nil {
			t.Fatal(err)
		}
		if len(snapshots) != 0 {
			t.Fatalf("expected no snapshots, got %v", snapshots)
		}
	})

	t.Run("SingleSnapshot", func(t *testing.T) {
		tmpDir := t.TempDir()
		snapshotsDir := filepath.Join(tmpDir, "generations", gen, "snapshots")
		if err := os.MkdirAll(snapshotsDir, 0755); err != nil {
			t.Fatal(err)
		}
		// Create snapshot file
		path := filepath.Join(snapshotsDir, "00000001.snapshot.lz4")
		if err := os.WriteFile(path, []byte("test data"), 0644); err != nil {
			t.Fatal(err)
		}
		c := file.NewReplicaClient(tmpDir)

		snapshots, err := c.SnapshotsV3(context.Background(), gen)
		if err != nil {
			t.Fatal(err)
		}
		if len(snapshots) != 1 {
			t.Fatalf("expected 1 snapshot, got %d", len(snapshots))
		}
		if snapshots[0].Generation != gen {
			t.Errorf("Generation = %q, want %q", snapshots[0].Generation, gen)
		}
		if snapshots[0].Index != 1 {
			t.Errorf("Index = %d, want 1", snapshots[0].Index)
		}
		if snapshots[0].Size != 9 { // len("test data")
			t.Errorf("Size = %d, want 9", snapshots[0].Size)
		}
	})

	t.Run("MultipleSnapshotsSorted", func(t *testing.T) {
		tmpDir := t.TempDir()
		snapshotsDir := filepath.Join(tmpDir, "generations", gen, "snapshots")
		if err := os.MkdirAll(snapshotsDir, 0755); err != nil {
			t.Fatal(err)
		}
		// Create snapshots in non-sorted order
		for _, idx := range []int{0xff, 0x01, 0x10} {
			filename := fmt.Sprintf("%08x.snapshot.lz4", idx)
			if err := os.WriteFile(filepath.Join(snapshotsDir, filename), []byte("x"), 0644); err != nil {
				t.Fatal(err)
			}
		}
		c := file.NewReplicaClient(tmpDir)

		snapshots, err := c.SnapshotsV3(context.Background(), gen)
		if err != nil {
			t.Fatal(err)
		}
		if len(snapshots) != 3 {
			t.Fatalf("expected 3 snapshots, got %d", len(snapshots))
		}
		wantIndices := []int{0x01, 0x10, 0xff}
		for i, s := range snapshots {
			if s.Index != wantIndices[i] {
				t.Errorf("snapshots[%d].Index = %d, want %d", i, s.Index, wantIndices[i])
			}
		}
	})

	t.Run("SkipsInvalidFilenames", func(t *testing.T) {
		tmpDir := t.TempDir()
		snapshotsDir := filepath.Join(tmpDir, "generations", gen, "snapshots")
		if err := os.MkdirAll(snapshotsDir, 0755); err != nil {
			t.Fatal(err)
		}
		// Create mix of valid and invalid
		files := map[string]bool{
			"00000001.snapshot.lz4": true,  // valid
			"invalid.snapshot.lz4":  false, // invalid
			"00000002.snapshot":     false, // missing .lz4
			"00000003.wal.lz4":      false, // wrong type
			"00000004.snapshot.lz4": true,  // valid
		}
		for name := range files {
			if err := os.WriteFile(filepath.Join(snapshotsDir, name), []byte("x"), 0644); err != nil {
				t.Fatal(err)
			}
		}
		c := file.NewReplicaClient(tmpDir)

		snapshots, err := c.SnapshotsV3(context.Background(), gen)
		if err != nil {
			t.Fatal(err)
		}
		if len(snapshots) != 2 {
			t.Fatalf("expected 2 valid snapshots, got %d", len(snapshots))
		}
	})
}

func TestReplicaClient_WALSegmentsV3(t *testing.T) {
	gen := "0123456789abcdef"

	t.Run("NoWALDir", func(t *testing.T) {
		tmpDir := t.TempDir()
		c := file.NewReplicaClient(tmpDir)

		segments, err := c.WALSegmentsV3(context.Background(), gen)
		if err != nil {
			t.Fatal(err)
		}
		if len(segments) != 0 {
			t.Fatalf("expected no segments, got %v", segments)
		}
	})

	t.Run("EmptyWALDir", func(t *testing.T) {
		tmpDir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(tmpDir, "generations", gen, "wal"), 0755); err != nil {
			t.Fatal(err)
		}
		c := file.NewReplicaClient(tmpDir)

		segments, err := c.WALSegmentsV3(context.Background(), gen)
		if err != nil {
			t.Fatal(err)
		}
		if len(segments) != 0 {
			t.Fatalf("expected no segments, got %v", segments)
		}
	})

	t.Run("WALPathIsFile", func(t *testing.T) {
		tmpDir := t.TempDir()
		walPath := filepath.Join(tmpDir, "generations", gen, "wal")
		if err := os.MkdirAll(filepath.Dir(walPath), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(walPath, nil, 0644); err != nil {
			t.Fatal(err)
		}

		if _, err := file.NewReplicaClient(tmpDir).WALSegmentsV3(context.Background(), gen); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("SingleSegment", func(t *testing.T) {
		tmpDir := t.TempDir()
		walDir := filepath.Join(tmpDir, "generations", gen, "wal")
		if err := os.MkdirAll(walDir, 0755); err != nil {
			t.Fatal(err)
		}
		// Create WAL segment file
		path := filepath.Join(walDir, "00000001_00001000.wal.lz4")
		if err := os.WriteFile(path, []byte("wal data"), 0644); err != nil {
			t.Fatal(err)
		}
		c := file.NewReplicaClient(tmpDir)

		segments, err := c.WALSegmentsV3(context.Background(), gen)
		if err != nil {
			t.Fatal(err)
		}
		if len(segments) != 1 {
			t.Fatalf("expected 1 segment, got %d", len(segments))
		}
		if segments[0].Generation != gen {
			t.Errorf("Generation = %q, want %q", segments[0].Generation, gen)
		}
		if segments[0].Index != 1 {
			t.Errorf("Index = %d, want 1", segments[0].Index)
		}
		if segments[0].Offset != 0x1000 {
			t.Errorf("Offset = %d, want %d", segments[0].Offset, 0x1000)
		}
		if segments[0].Size != 8 { // len("wal data")
			t.Errorf("Size = %d, want 8", segments[0].Size)
		}
	})

	t.Run("MultipleSortedByIndexThenOffset", func(t *testing.T) {
		tmpDir := t.TempDir()
		walDir := filepath.Join(tmpDir, "generations", gen, "wal")
		if err := os.MkdirAll(walDir, 0755); err != nil {
			t.Fatal(err)
		}
		// Create WAL segments in non-sorted order
		segments := []struct {
			index  int
			offset int64
		}{
			{2, 0x2000},
			{1, 0x1000},
			{1, 0x0000},
			{2, 0x0000},
		}
		for _, s := range segments {
			filename := fmt.Sprintf("%08x_%08x.wal.lz4", s.index, s.offset)
			if err := os.WriteFile(filepath.Join(walDir, filename), []byte("x"), 0644); err != nil {
				t.Fatal(err)
			}
		}
		c := file.NewReplicaClient(tmpDir)

		result, err := c.WALSegmentsV3(context.Background(), gen)
		if err != nil {
			t.Fatal(err)
		}
		if len(result) != 4 {
			t.Fatalf("expected 4 segments, got %d", len(result))
		}
		// Verify sorted order: index 1 offset 0, index 1 offset 0x1000, index 2 offset 0, index 2 offset 0x2000
		expected := []struct {
			index  int
			offset int64
		}{
			{1, 0x0000},
			{1, 0x1000},
			{2, 0x0000},
			{2, 0x2000},
		}
		for i, s := range result {
			if s.Index != expected[i].index || s.Offset != expected[i].offset {
				t.Errorf("segments[%d] = (%d, %d), want (%d, %d)",
					i, s.Index, s.Offset, expected[i].index, expected[i].offset)
			}
		}
	})

	t.Run("LargeOffsets", func(t *testing.T) {
		tests := []struct {
			name       string
			wantOffset int64
		}{
			{name: "DifferenceExceedsMaxInt32", wantOffset: 0x80000001},
			{name: "MaximumOffset", wantOffset: 0x7fffffffffffffff},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				tmpDir := t.TempDir()
				walDir := filepath.Join(tmpDir, "generations", gen, "wal")
				if err := os.MkdirAll(walDir, 0755); err != nil {
					t.Fatal(err)
				}
				for _, offset := range []int64{0, tt.wantOffset} {
					filename := litestream.FormatWALSegmentFilenameV3(1, offset)
					if err := os.WriteFile(filepath.Join(walDir, filename), []byte("x"), 0644); err != nil {
						t.Fatal(err)
					}
				}

				segments, err := file.NewReplicaClient(tmpDir).WALSegmentsV3(context.Background(), gen)
				if err != nil {
					t.Fatal(err)
				}
				if len(segments) != 2 {
					t.Fatalf("expected 2 segments, got %d", len(segments))
				}
				if got, want := segments[0].Offset, int64(0); got != want {
					t.Errorf("segments[0].Offset = %d, want %d", got, want)
				}
				if got, want := segments[1].Offset, tt.wantOffset; got != want {
					t.Errorf("segments[1].Offset = %d, want %d", got, want)
				}
			})
		}
	})

	t.Run("SkipsInvalidFilenames", func(t *testing.T) {
		tmpDir := t.TempDir()
		walDir := filepath.Join(tmpDir, "generations", gen, "wal")
		if err := os.MkdirAll(walDir, 0755); err != nil {
			t.Fatal(err)
		}
		// Create mix of valid and invalid
		files := []string{
			"00000001_00000000.wal.lz4", // valid
			"invalid.wal.lz4",           // invalid
			"00000002.wal.lz4",          // missing offset
			"00000003_00001000.wal",     // missing .lz4
			"00000004_00002000.wal.lz4", // valid
		}
		for _, name := range files {
			if err := os.WriteFile(filepath.Join(walDir, name), []byte("x"), 0644); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.Mkdir(filepath.Join(walDir, "subdir"), 0755); err != nil {
			t.Fatal(err)
		}
		c := file.NewReplicaClient(tmpDir)

		result, err := c.WALSegmentsV3(context.Background(), gen)
		if err != nil {
			t.Fatal(err)
		}
		if len(result) != 2 {
			t.Fatalf("expected 2 valid segments, got %d", len(result))
		}
	})
}

func TestReplicaClient_OpenSnapshotV3(t *testing.T) {
	gen := "0123456789abcdef"

	t.Run("NotFound", func(t *testing.T) {
		tmpDir := t.TempDir()
		c := file.NewReplicaClient(tmpDir)

		_, err := c.OpenSnapshotV3(context.Background(), gen, 0)
		if !os.IsNotExist(err) {
			t.Errorf("expected not exist error, got %v", err)
		}
	})

	t.Run("ReadDecompressed", func(t *testing.T) {
		tmpDir := t.TempDir()
		snapshotsDir := filepath.Join(tmpDir, "generations", gen, "snapshots")
		if err := os.MkdirAll(snapshotsDir, 0755); err != nil {
			t.Fatal(err)
		}

		// Create LZ4-compressed test data
		original := []byte("test snapshot data for decompression")
		var buf bytes.Buffer
		w := lz4.NewWriter(&buf)
		if _, err := w.Write(original); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		// Write compressed file
		path := filepath.Join(snapshotsDir, "00000000.snapshot.lz4")
		if err := os.WriteFile(path, buf.Bytes(), 0644); err != nil {
			t.Fatal(err)
		}

		c := file.NewReplicaClient(tmpDir)
		r, err := c.OpenSnapshotV3(context.Background(), gen, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()

		data, err := io.ReadAll(r)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(data, original) {
			t.Errorf("decompressed data mismatch: got %q, want %q", data, original)
		}
	})
}

func TestReplicaClient_OpenWALSegmentV3(t *testing.T) {
	gen := "0123456789abcdef"

	t.Run("NotFound", func(t *testing.T) {
		tmpDir := t.TempDir()
		c := file.NewReplicaClient(tmpDir)

		_, err := c.OpenWALSegmentV3(context.Background(), gen, 0, 0)
		if !os.IsNotExist(err) {
			t.Errorf("expected not exist error, got %v", err)
		}
	})

	t.Run("ReadDecompressed", func(t *testing.T) {
		tmpDir := t.TempDir()
		walDir := filepath.Join(tmpDir, "generations", gen, "wal")
		if err := os.MkdirAll(walDir, 0755); err != nil {
			t.Fatal(err)
		}

		// Create LZ4-compressed test data
		original := []byte("test WAL segment data")
		var buf bytes.Buffer
		w := lz4.NewWriter(&buf)
		if _, err := w.Write(original); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		// Write compressed file
		path := filepath.Join(walDir, "00000001_00001000.wal.lz4")
		if err := os.WriteFile(path, buf.Bytes(), 0644); err != nil {
			t.Fatal(err)
		}

		c := file.NewReplicaClient(tmpDir)
		r, err := c.OpenWALSegmentV3(context.Background(), gen, 1, 4096)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()

		data, err := io.ReadAll(r)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(data, original) {
			t.Errorf("decompressed data mismatch: got %q, want %q", data, original)
		}
	})
}

/*
func TestReplica_Sync(t *testing.T) {
	// Ensure replica can successfully sync after DB has sync'd.
	t.Run("InitialSync", func(t *testing.T) {
		db, sqldb := MustOpenDBs(t)
		defer MustCloseDBs(t, db, sqldb)

		r := litestream.NewReplica(db, "", file.NewReplicaClient(t.TempDir()))
		r.MonitorEnabled = false
		db.Replicas = []*litestream.Replica{r}

		// Sync database & then sync replica.
		if err := db.Sync(context.Background()); err != nil {
			t.Fatal(err)
		} else if err := r.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}

		// Ensure posistions match.
		if want, err := db.Pos(); err != nil {
			t.Fatal(err)
		} else if got, err := r.Pos(context.Background()); err != nil {
			t.Fatal(err)
		} else if got != want {
			t.Fatalf("Pos()=%v, want %v", got, want)
		}
	})

	// Ensure replica can successfully sync multiple times.
	t.Run("MultiSync", func(t *testing.T) {
		db, sqldb := MustOpenDBs(t)
		defer MustCloseDBs(t, db, sqldb)

		r := litestream.NewReplica(db, "", file.NewReplicaClient(t.TempDir()))
		r.MonitorEnabled = false
		db.Replicas = []*litestream.Replica{r}

		if _, err := sqldb.Exec(`CREATE TABLE foo (bar TEXT);`); err != nil {
			t.Fatal(err)
		}

		// Write to the database multiple times and sync after each write.
		for i, n := 0, db.MinCheckpointPageN*2; i < n; i++ {
			if _, err := sqldb.Exec(`INSERT INTO foo (bar) VALUES ('baz')`); err != nil {
				t.Fatal(err)
			}

			// Sync periodically.
			if i%100 == 0 || i == n-1 {
				if err := db.Sync(context.Background()); err != nil {
					t.Fatal(err)
				} else if err := r.Sync(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
		}

		// Ensure posistions match.
		pos, err := db.Pos()
		if err != nil {
			t.Fatal(err)
		} else if got, want := pos.Index, 2; got != want {
			t.Fatalf("Index=%v, want %v", got, want)
		}

		if want, err := r.Pos(context.Background()); err != nil {
			t.Fatal(err)
		} else if got := pos; got != want {
			t.Fatalf("Pos()=%v, want %v", got, want)
		}
	})

	// Ensure replica returns an error if there is no generation available from the DB.
	t.Run("ErrNoGeneration", func(t *testing.T) {
		db, sqldb := MustOpenDBs(t)
		defer MustCloseDBs(t, db, sqldb)

		r := litestream.NewReplica(db, "", file.NewReplicaClient(t.TempDir()))
		r.MonitorEnabled = false
		db.Replicas = []*litestream.Replica{r}

		if err := r.Sync(context.Background()); err == nil || err.Error() != `no generation, waiting for data` {
			t.Fatal(err)
		}
	})
}
*/

func TestReplicaClient_OpenLTXFile_OpenErrorReturnsLTXError(t *testing.T) {
	t.Run("MissingFile", func(t *testing.T) {
		c := file.NewReplicaClient(t.TempDir())

		_, err := c.OpenLTXFile(context.Background(), 0, 1, 1, 0, 0)
		if err == nil {
			t.Fatal("expected error for missing LTX file")
		}

		var ltxErr *litestream.LTXError
		if !errors.As(err, &ltxErr) {
			t.Fatalf("expected *LTXError, got %T: %v", err, err)
		}
		if ltxErr.Op != "open" {
			t.Fatalf("expected op=open, got %q", ltxErr.Op)
		}
		if !ltxErr.IsAutoRecoverable() {
			t.Fatal("missing file error should be auto-recoverable")
		}
	})

	t.Run("PermissionDenied", func(t *testing.T) {
		if os.Getuid() == 0 {
			t.Skip("test requires non-root (chmod 000 has no effect as root)")
		}

		dir := t.TempDir()
		c := file.NewReplicaClient(dir)

		path := c.LTXFilePath(0, 1, 1)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("data"), 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(path, 0o644) })

		_, err := c.OpenLTXFile(context.Background(), 0, 1, 1, 0, 0)
		if err == nil {
			t.Fatal("expected error for unreadable LTX file")
		}

		var ltxErr *litestream.LTXError
		if !errors.As(err, &ltxErr) {
			t.Fatalf("expected *LTXError, got %T: %v", err, err)
		}
		if ltxErr.Op != "open" {
			t.Fatalf("expected op=open, got %q", ltxErr.Op)
		}
		if ltxErr.IsAutoRecoverable() {
			t.Fatal("permission-denied error should not be auto-recoverable")
		}
	})
}

func TestReplicaClient_WriteLTXFile_WholeFileClone(t *testing.T) {
	makeLTXWithTimestamp := func(minTXID, maxTXID ltx.TXID, ts time.Time, payload []byte) []byte {
		hdr := ltx.Header{
			Version:   ltx.Version,
			PageSize:  4096,
			Commit:    1,
			MinTXID:   minTXID,
			MaxTXID:   maxTXID,
			Timestamp: ts.UnixMilli(),
		}
		if minTXID > 1 {
			hdr.PreApplyChecksum = ltx.ChecksumFlag
		}
		b, err := hdr.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		return append(b, payload...)
	}

	t.Run("ContentsMetadataAndTimestamp", func(t *testing.T) {
		baseDir := t.TempDir()
		wantTS := time.Date(2025, 1, 2, 3, 4, 5, 123_000_000, time.UTC)
		ltxData := makeLTXWithTimestamp(1, 2, wantTS, bytes.Repeat([]byte("cloned-payload-"), 1024))

		srcPath := filepath.Join(baseDir, "staged.ltx")
		if err := os.WriteFile(srcPath, ltxData, 0o644); err != nil {
			t.Fatal(err)
		}
		staleTime := time.Date(2020, 6, 7, 8, 9, 10, 0, time.UTC)
		if err := os.Chtimes(srcPath, staleTime, staleTime); err != nil {
			t.Fatal(err)
		}

		c := file.NewReplicaClient(filepath.Join(baseDir, "replica"))
		srcFile, err := os.Open(srcPath)
		if err != nil {
			t.Fatal(err)
		}
		defer srcFile.Close()

		info, err := c.WriteLTXFile(context.Background(), 0, 1, 2, srcFile)
		if err != nil {
			t.Fatal(err)
		}
		if info.Level != 0 || info.MinTXID != 1 || info.MaxTXID != 2 {
			t.Fatalf("unexpected info: %+v", info)
		}
		if info.Size != int64(len(ltxData)) {
			t.Fatalf("info.Size=%d, want %d", info.Size, len(ltxData))
		}
		if !info.CreatedAt.Equal(wantTS) {
			t.Fatalf("info.CreatedAt=%v, want %v", info.CreatedAt, wantTS)
		}

		dstPath := c.LTXFilePath(0, 1, 2)
		dstInfo, err := os.Stat(dstPath)
		if err != nil {
			t.Fatal(err)
		}
		if !dstInfo.ModTime().UTC().Equal(wantTS) {
			t.Fatalf("dst ModTime=%v, want %v", dstInfo.ModTime().UTC(), wantTS)
		}

		gotData, err := os.ReadFile(dstPath)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotData, ltxData) {
			t.Fatal("replica contents mismatch")
		}

		// Source file remains intact for retry.
		srcData, err := os.ReadFile(srcPath)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(srcData, ltxData) {
			t.Fatal("source contents changed")
		}

		if tmpFiles := findTmpFiles(t, c.Path()); len(tmpFiles) > 0 {
			t.Fatalf("leftover .tmp files: %v", tmpFiles)
		}
	})

	t.Run("PermissionsDefaultAndReadOnlySource", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("POSIX file mode test")
		}
		baseDir := t.TempDir()
		c := file.NewReplicaClient(filepath.Join(baseDir, "replica"))
		ltxData := createLTXData(1, 1, []byte("readonly-source"))

		for i, srcMode := range []os.FileMode{0o400, 0o644} {
			srcPath := filepath.Join(baseDir, fmt.Sprintf("staged-%d.ltx", i))
			if err := os.WriteFile(srcPath, ltxData, srcMode); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(srcPath, 0o600) })

			f, err := os.Open(srcPath)
			if err != nil {
				t.Fatal(err)
			}
			txid := ltx.TXID(i + 1)
			_, err = c.WriteLTXFile(context.Background(), 0, txid, txid, f)
			_ = f.Close()
			if err != nil {
				t.Fatalf("srcMode %o: %v", srcMode, err)
			}

			fi, err := os.Stat(c.LTXFilePath(0, txid, txid))
			if err != nil {
				t.Fatal(err)
			}
			if got, want := fi.Mode().Perm(), os.FileMode(0o600); got != want {
				t.Fatalf("srcMode %o: replica mode=%o, want %o", srcMode, got, want)
			}
		}
	})

	t.Run("IndependentlyWritableAndSurvivesSourceDelete", func(t *testing.T) {
		baseDir := t.TempDir()
		c := file.NewReplicaClient(filepath.Join(baseDir, "replica"))
		ltxData := createLTXData(1, 1, bytes.Repeat([]byte("A"), 8192))

		// 1. Writing to replica does not mutate staged source.
		srcPath := filepath.Join(baseDir, "staged.ltx")
		if err := os.WriteFile(srcPath, ltxData, 0o600); err != nil {
			t.Fatal(err)
		}
		f, err := os.Open(srcPath)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.WriteLTXFile(context.Background(), 0, 1, 1, f); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		_ = f.Close()

		dstPath := c.LTXFilePath(0, 1, 1)
		dstFile, err := os.OpenFile(dstPath, os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("replica should be independently writable: %v", err)
		}
		if _, err := dstFile.WriteAt([]byte("MUTATED!"), int64(len(ltxData)-8)); err != nil {
			_ = dstFile.Close()
			t.Fatal(err)
		}
		if err := dstFile.Close(); err != nil {
			t.Fatal(err)
		}

		gotSrc, err := os.ReadFile(srcPath)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotSrc, ltxData) {
			t.Fatal("modifying replica mutated staged source file")
		}

		// 2. Modifying staged source does not mutate replica.
		f, err = os.Open(srcPath)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.WriteLTXFile(context.Background(), 0, 2, 2, f); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		_ = f.Close()

		if err := os.WriteFile(srcPath, bytes.Repeat([]byte("Z"), len(ltxData)), 0o600); err != nil {
			t.Fatal(err)
		}
		gotDst2, err := os.ReadFile(c.LTXFilePath(0, 2, 2))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotDst2, ltxData) {
			t.Fatal("modifying staged source mutated replica file")
		}

		// 3. Deleting staged source preserves replica integrity.
		if err := os.WriteFile(srcPath, ltxData, 0o600); err != nil {
			t.Fatal(err)
		}
		f, err = os.Open(srcPath)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.WriteLTXFile(context.Background(), 0, 3, 3, f); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		_ = f.Close()

		if err := os.Remove(srcPath); err != nil {
			t.Fatal(err)
		}
		gotDst3, err := os.ReadFile(c.LTXFilePath(0, 3, 3))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotDst3, ltxData) {
			t.Fatal("deleting staged source corrupted replica file")
		}
	})

	t.Run("StaleTempFileReplaced", func(t *testing.T) {
		baseDir := t.TempDir()
		c := file.NewReplicaClient(filepath.Join(baseDir, "replica"))
		ltxData := createLTXData(1, 1, []byte("fresh-data"))

		srcPath := filepath.Join(baseDir, "staged.ltx")
		if err := os.WriteFile(srcPath, ltxData, 0o600); err != nil {
			t.Fatal(err)
		}

		dstPath := c.LTXFilePath(0, 1, 1)
		if err := os.MkdirAll(filepath.Dir(dstPath), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dstPath+".tmp", []byte("stale-garbage"), 0o600); err != nil {
			t.Fatal(err)
		}

		f, err := os.Open(srcPath)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()

		if _, err := c.WriteLTXFile(context.Background(), 0, 1, 1, f); err != nil {
			t.Fatal(err)
		}

		gotData, err := os.ReadFile(dstPath)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotData, ltxData) {
			t.Fatal("replica contents mismatch after stale .tmp replacement")
		}
		if tmpFiles := findTmpFiles(t, c.Path()); len(tmpFiles) > 0 {
			t.Fatalf("leftover .tmp files: %v", tmpFiles)
		}
	})

	t.Run("CleanupOnPublishFailure", func(t *testing.T) {
		baseDir := t.TempDir()
		c := file.NewReplicaClient(filepath.Join(baseDir, "replica"))
		ltxData := createLTXData(1, 1, []byte("rename-fail-data"))

		srcPath := filepath.Join(baseDir, "staged.ltx")
		if err := os.WriteFile(srcPath, ltxData, 0o600); err != nil {
			t.Fatal(err)
		}

		// Make destination path a directory so os.Rename(tmp, dst) fails.
		dstPath := c.LTXFilePath(0, 1, 1)
		if err := os.MkdirAll(dstPath, 0o700); err != nil {
			t.Fatal(err)
		}

		f, err := os.Open(srcPath)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()

		if _, err := c.WriteLTXFile(context.Background(), 0, 1, 1, f); err == nil {
			t.Fatal("expected error when destination is a directory")
		}

		if tmpFiles := findTmpFiles(t, c.Path()); len(tmpFiles) > 0 {
			t.Fatalf("leftover .tmp files after failure: %v", tmpFiles)
		}
		gotSrc, err := os.ReadFile(srcPath)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotSrc, ltxData) {
			t.Fatal("source file must remain intact after failed publish")
		}
	})

	t.Run("NonZeroOffsetFallsBackToCopy", func(t *testing.T) {
		baseDir := t.TempDir()
		c := file.NewReplicaClient(filepath.Join(baseDir, "replica"))
		prefix := bytes.Repeat([]byte("PREFIX"), 64)
		ltxData := createLTXData(1, 1, []byte("after-offset"))

		srcPath := filepath.Join(baseDir, "offset.ltx")
		if err := os.WriteFile(srcPath, append(prefix, ltxData...), 0o600); err != nil {
			t.Fatal(err)
		}

		f, err := os.Open(srcPath)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.Seek(int64(len(prefix)), io.SeekStart); err != nil {
			t.Fatal(err)
		}

		info, err := c.WriteLTXFile(context.Background(), 0, 1, 1, f)
		if err != nil {
			t.Fatal(err)
		}
		if info.Size != int64(len(ltxData)) {
			t.Fatalf("info.Size=%d, want %d", info.Size, len(ltxData))
		}
		gotData, err := os.ReadFile(c.LTXFilePath(0, 1, 1))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotData, ltxData) {
			t.Fatal("non-zero offset source should copy only bytes from current offset")
		}
	})

	t.Run("PipeFileFallsBackToCopy", func(t *testing.T) {
		c := file.NewReplicaClient(filepath.Join(t.TempDir(), "replica"))
		ltxData := createLTXData(1, 1, []byte("pipe-payload"))

		pr, pw, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		defer pr.Close()

		writeErrCh := make(chan error, 1)
		go func() {
			_, err := pw.Write(ltxData)
			_ = pw.Close()
			writeErrCh <- err
		}()

		info, err := c.WriteLTXFile(context.Background(), 0, 1, 1, pr)
		if err != nil {
			t.Fatal(err)
		}
		if writeErr := <-writeErrCh; writeErr != nil {
			t.Fatal(writeErr)
		}
		if info.Size != int64(len(ltxData)) {
			t.Fatalf("info.Size=%d, want %d", info.Size, len(ltxData))
		}
		gotData, err := os.ReadFile(c.LTXFilePath(0, 1, 1))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotData, ltxData) {
			t.Fatal("pipe payload mismatch")
		}
	})

	t.Run("EndToEndSyncDeleteStagedAndRestore", func(t *testing.T) {
		baseDir := t.TempDir()
		dbPath := filepath.Join(baseDir, "test.db")
		replicaDir := filepath.Join(baseDir, "replica")

		sqldb, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		defer sqldb.Close()

		if _, err := sqldb.Exec(`PRAGMA journal_mode = wal; CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT);`); err != nil {
			t.Fatal(err)
		}
		if _, err := sqldb.Exec(`INSERT INTO items (val) VALUES ('alpha'), ('beta'), ('gamma');`); err != nil {
			t.Fatal(err)
		}

		if runtime.GOOS != "windows" {
			if err := os.Chmod(dbPath, 0o640); err != nil {
				t.Fatal(err)
			}
		}

		db := litestream.NewDB(dbPath)
		db.MonitorInterval = 0
		client := file.NewReplicaClient(replicaDir)
		r := litestream.NewReplicaWithClient(db, client)
		r.MonitorEnabled = false
		client.Replica = r
		db.Replica = r

		if err := db.Open(); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close(context.Background()) }()

		ctx := context.Background()
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := r.Sync(ctx); err != nil {
			t.Fatal(err)
		}

		// Write an additional transaction so we also replicate an L0 WAL LTX file.
		if _, err := sqldb.Exec(`INSERT INTO items (val) VALUES ('delta');`); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := r.Sync(ctx); err != nil {
			t.Fatal(err)
		}

		// Verify replica files (both snapshot and L0) inherited DB permissions.
		if runtime.GOOS != "windows" {
			for _, lvl := range []int{litestream.SnapshotLevel, 0} {
				itr, err := client.LTXFiles(ctx, lvl, 0, false)
				if err != nil {
					t.Fatal(err)
				}
				var found int
				for itr.Next() {
					item := itr.Item()
					fi, err := os.Stat(client.LTXFilePath(item.Level, item.MinTXID, item.MaxTXID))
					if err != nil {
						t.Fatal(err)
					}
					if got, want := fi.Mode().Perm(), os.FileMode(0o640); got != want {
						t.Fatalf("level %d replica LTX mode=%o, want %o", lvl, got, want)
					}
					found++
				}
				_ = itr.Close()
				if found == 0 {
					t.Fatalf("expected at least one replicated LTX file at level %d", lvl)
				}
			}
		}

		// Delete local staged LTX files and verify replica still restores cleanly.
		if err := os.RemoveAll(db.MetaPath()); err != nil {
			t.Fatal(err)
		}

		restorePath := filepath.Join(baseDir, "restored.db")
		opt := litestream.NewRestoreOptions()
		opt.OutputPath = restorePath
		if err := r.Restore(ctx, opt); err != nil {
			t.Fatal(err)
		}

		restoredDB, err := sql.Open("sqlite", restorePath)
		if err != nil {
			t.Fatal(err)
		}
		defer restoredDB.Close()

		var count int
		if err := restoredDB.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 4 {
			t.Fatalf("restored row count=%d, want 4", count)
		}
	})
}

func BenchmarkReplicaClient_WriteLTXFile(b *testing.B) {
	sizes := []struct {
		name string
		size int
	}{
		{name: "4KiB", size: 4 * 1024},
		{name: "1MiB", size: 1 << 20},
		{name: "64MiB", size: 64 << 20},
	}

	for _, sz := range sizes {
		payload := bytes.Repeat([]byte("litestream-cow-benchmark-payload"), sz.size/32)
		ltxData := createLTXData(1, 1, payload)

		b.Run("StagedFile/"+sz.name, func(b *testing.B) {
			baseDir := b.TempDir()
			srcPath := filepath.Join(baseDir, "staged.ltx")
			if err := os.WriteFile(srcPath, ltxData, 0o600); err != nil {
				b.Fatal(err)
			}
			c := file.NewReplicaClient(filepath.Join(baseDir, "replica"))
			ctx := context.Background()

			b.SetBytes(int64(len(ltxData)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				f, err := os.Open(srcPath)
				if err != nil {
					b.Fatal(err)
				}
				txid := ltx.TXID(i + 1)
				if _, err := c.WriteLTXFile(ctx, 0, txid, txid, f); err != nil {
					_ = f.Close()
					b.Fatal(err)
				}
				_ = f.Close()
				b.StopTimer()
				_ = os.Remove(c.LTXFilePath(0, txid, txid))
				b.StartTimer()
			}
		})

		b.Run("Reader/"+sz.name, func(b *testing.B) {
			c := file.NewReplicaClient(filepath.Join(b.TempDir(), "replica"))
			ctx := context.Background()

			b.SetBytes(int64(len(ltxData)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				txid := ltx.TXID(i + 1)
				if _, err := c.WriteLTXFile(ctx, 0, txid, txid, bytes.NewReader(ltxData)); err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				_ = os.Remove(c.LTXFilePath(0, txid, txid))
				b.StartTimer()
			}
		})
	}
}

func TestReplicaClient_LTXFiles(t *testing.T) {
	t.Run("MissingLevelDir", func(t *testing.T) {
		c := file.NewReplicaClient(t.TempDir())
		itr, err := c.LTXFiles(context.Background(), 0, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		defer itr.Close()

		if itr.Next() {
			t.Fatalf("expected empty iterator, got %+v", itr.Item())
		}
		if err := itr.Err(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("SortedOrderAndSeek", func(t *testing.T) {
		c := file.NewReplicaClient(t.TempDir())
		levelDir := c.LTXLevelDir(0)
		if err := os.MkdirAll(levelDir, 0o755); err != nil {
			t.Fatal(err)
		}

		// Create LTX files out of order along with non-LTX entries.
		txids := []ltx.TXID{5, 1, 10, 3, 2}
		for _, txid := range txids {
			p := c.LTXFilePath(0, txid, txid)
			if err := os.WriteFile(p, []byte("payload"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(levelDir, "0000000000000006-0000000000000006.ltx.tmp"), []byte("tmp"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(levelDir, "ignore.txt"), []byte("ignore"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(filepath.Join(levelDir, "subdir"), 0o755); err != nil {
			t.Fatal(err)
		}

		tests := []struct {
			name string
			seek ltx.TXID
			want []ltx.TXID
		}{
			{name: "Full", seek: 0, want: []ltx.TXID{1, 2, 3, 5, 10}},
			{name: "Middle", seek: 3, want: []ltx.TXID{3, 5, 10}},
			{name: "NearHead", seek: 10, want: []ltx.TXID{10}},
			{name: "PastHead", seek: 11, want: nil},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				itr, err := c.LTXFiles(context.Background(), 0, tt.seek, false)
				if err != nil {
					t.Fatal(err)
				}
				defer itr.Close()

				var got []ltx.TXID
				for itr.Next() {
					info := itr.Item()
					if info.Level != 0 {
						t.Fatalf("Level=%d, want 0", info.Level)
					}
					if info.MinTXID != info.MaxTXID {
						t.Fatalf("unexpected TXID range %d-%d", info.MinTXID, info.MaxTXID)
					}
					got = append(got, info.MinTXID)
				}
				if err := itr.Err(); err != nil {
					t.Fatal(err)
				}
				if len(got) != len(tt.want) {
					t.Fatalf("got %v, want %v", got, tt.want)
				}
				for i := range tt.want {
					if got[i] != tt.want[i] {
						t.Fatalf("got[%d]=%d, want %d (full=%v)", i, got[i], tt.want[i], got)
					}
				}
			})
		}
	})

	t.Run("ExactTimestampsAndSize", func(t *testing.T) {
		c := file.NewReplicaClient(t.TempDir())
		ctx := context.Background()

		ts1 := time.Date(2026, 3, 14, 15, 9, 26, 123_000_000, time.UTC)
		ts2 := time.Date(2026, 3, 15, 16, 10, 27, 456_000_000, time.UTC)

		writeWithTimestamp := func(txid ltx.TXID, ts time.Time, payload []byte) int64 {
			t.Helper()
			hdr := ltx.Header{
				Version:   ltx.Version,
				PageSize:  4096,
				Commit:    1,
				MinTXID:   txid,
				MaxTXID:   txid,
				Timestamp: ts.UnixMilli(),
			}
			if txid > 1 {
				hdr.PreApplyChecksum = ltx.ChecksumFlag
			}
			headerBytes, err := hdr.MarshalBinary()
			if err != nil {
				t.Fatal(err)
			}
			data := append(headerBytes, payload...)
			info, err := c.WriteLTXFile(ctx, 0, txid, txid, bytes.NewReader(data))
			if err != nil {
				t.Fatal(err)
			}
			return info.Size
		}

		size1 := writeWithTimestamp(1, ts1, []byte("alpha"))
		size2 := writeWithTimestamp(2, ts2, []byte("beta-longer"))

		// Read back actual ModTime from disk to account for filesystem timestamp precision.
		fi1, err := os.Stat(c.LTXFilePath(0, 1, 1))
		if err != nil {
			t.Fatal(err)
		}
		fi2, err := os.Stat(c.LTXFilePath(0, 2, 2))
		if err != nil {
			t.Fatal(err)
		}

		for _, useMetadata := range []bool{false, true} {
			itr, err := c.LTXFiles(ctx, 0, 0, useMetadata)
			if err != nil {
				t.Fatalf("useMetadata=%v: %v", useMetadata, err)
			}
			var got []*ltx.FileInfo
			for itr.Next() {
				got = append(got, itr.Item())
			}
			if err := itr.Close(); err != nil {
				t.Fatal(err)
			}
			if len(got) != 2 {
				t.Fatalf("useMetadata=%v: got %d files, want 2", useMetadata, len(got))
			}
			if got[0].Size != size1 || !got[0].CreatedAt.Equal(fi1.ModTime().UTC()) || got[0].CreatedAt.Location() != time.UTC {
				t.Fatalf("useMetadata=%v: got[0]=(size=%d, createdAt=%v), want (size=%d, createdAt=%v)",
					useMetadata, got[0].Size, got[0].CreatedAt, size1, fi1.ModTime().UTC())
			}
			if got[1].Size != size2 || !got[1].CreatedAt.Equal(fi2.ModTime().UTC()) || got[1].CreatedAt.Location() != time.UTC {
				t.Fatalf("useMetadata=%v: got[1]=(size=%d, createdAt=%v), want (size=%d, createdAt=%v)",
					useMetadata, got[1].Size, got[1].CreatedAt, size2, fi2.ModTime().UTC())
			}
		}
	})

	t.Run("ConcurrentlyDeletedFiles", func(t *testing.T) {
		c := file.NewReplicaClient(t.TempDir())
		levelDir := c.LTXLevelDir(0)
		if err := os.MkdirAll(levelDir, 0o755); err != nil {
			t.Fatal(err)
		}

		// Seed stable files so near-head seeks always observe valid entries too.
		const stableN = 64
		for i := 1; i <= stableN; i++ {
			if err := os.WriteFile(c.LTXFilePath(0, ltx.TXID(i), ltx.TXID(i)), []byte("stable"), 0o644); err != nil {
				t.Fatal(err)
			}
		}

		stop := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			const churnN = 32
			for {
				select {
				case <-stop:
					return
				default:
				}
				for i := stableN + 1; i <= stableN+churnN; i++ {
					p := c.LTXFilePath(0, ltx.TXID(i), ltx.TXID(i))
					_ = os.WriteFile(p, []byte("churn"), 0o644)
				}
				for i := stableN + 1; i <= stableN+churnN; i++ {
					p := c.LTXFilePath(0, ltx.TXID(i), ltx.TXID(i))
					_ = os.Remove(p)
				}
			}
		}()

		ctx := context.Background()
		for i := range 200 {
			seek := ltx.TXID(0)
			if i%2 == 1 {
				seek = ltx.TXID(stableN)
			}
			itr, err := c.LTXFiles(ctx, 0, seek, false)
			if err != nil {
				close(stop)
				wg.Wait()
				t.Fatalf("iteration %d (seek=%d): unexpected error: %v", i, seek, err)
			}
			var prev ltx.TXID
			for itr.Next() {
				info := itr.Item()
				if info.MinTXID < seek {
					_ = itr.Close()
					close(stop)
					wg.Wait()
					t.Fatalf("returned TXID %d < seek %d", info.MinTXID, seek)
				}
				if info.MinTXID < prev {
					_ = itr.Close()
					close(stop)
					wg.Wait()
					t.Fatalf("unsorted TXIDs: %d after %d", info.MinTXID, prev)
				}
				prev = info.MinTXID
			}
			if err := itr.Close(); err != nil {
				close(stop)
				wg.Wait()
				t.Fatalf("iteration %d: close error: %v", i, err)
			}
		}

		close(stop)
		wg.Wait()
	})

	t.Run("ErrorPropagation", func(t *testing.T) {
		t.Run("LevelPathIsFile", func(t *testing.T) {
			c := file.NewReplicaClient(t.TempDir())
			levelDir := c.LTXLevelDir(0)
			if err := os.MkdirAll(filepath.Dir(levelDir), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(levelDir, []byte("not-a-dir"), 0o644); err != nil {
				t.Fatal(err)
			}

			if _, err := c.LTXFiles(context.Background(), 0, 0, false); err == nil {
				t.Fatal("expected error when level path is a regular file")
			}
		})

		t.Run("UnreadableLevelDir", func(t *testing.T) {
			if runtime.GOOS == "windows" || os.Geteuid() == 0 {
				t.Skip("chmod 0000 permission test requires non-root unix")
			}
			c := file.NewReplicaClient(t.TempDir())
			levelDir := c.LTXLevelDir(0)
			if err := os.MkdirAll(levelDir, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(levelDir, 0o000); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = os.Chmod(levelDir, 0o755) }()

			_, err := c.LTXFiles(context.Background(), 0, 0, false)
			if err == nil {
				t.Fatal("expected permission error for unreadable level directory")
			}
			if errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected non-ErrNotExist error, got: %v", err)
			}
		})
	})
}

func BenchmarkReplicaClient_LTXFiles(b *testing.B) {
	ctx := context.Background()
	for _, n := range []int{64, 512, 4096} {
		b.Run(fmt.Sprintf("Files=%d", n), func(b *testing.B) {
			c := file.NewReplicaClient(b.TempDir())
			levelDir := c.LTXLevelDir(0)
			if err := os.MkdirAll(levelDir, 0o755); err != nil {
				b.Fatal(err)
			}
			for i := 1; i <= n; i++ {
				p := c.LTXFilePath(0, ltx.TXID(i), ltx.TXID(i))
				if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
					b.Fatal(err)
				}
			}

			cases := []struct {
				name string
				seek ltx.TXID
				want int
			}{
				{name: "Full", seek: 0, want: n},
				{name: "NearHead", seek: ltx.TXID(n), want: 1},
				{name: "PastHead", seek: ltx.TXID(n + 1), want: 0},
			}

			for _, tc := range cases {
				b.Run(tc.name, func(b *testing.B) {
					b.ReportAllocs()
					b.ResetTimer()
					for range b.N {
						itr, err := c.LTXFiles(ctx, 0, tc.seek, false)
						if err != nil {
							b.Fatal(err)
						}
						var count int
						for itr.Next() {
							_ = itr.Item()
							count++
						}
						if err := itr.Close(); err != nil {
							b.Fatal(err)
						}
						if count != tc.want {
							b.Fatalf("got %d files, want %d", count, tc.want)
						}
					}
				})
			}
		})
	}
}
