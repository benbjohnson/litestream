package litestream_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/benbjohnson/litestream"
)

func FuzzV3SnapshotFilename(f *testing.F) {
	for _, filename := range []string{
		"00000000.snapshot.lz4",
		"000000a0.snapshot.lz4",
		"7fffffff.snapshot.lz4",
		"80000000.snapshot.lz4",
		"0000000A.snapshot.lz4",
		"0000000.snapshot.lz4",
		"00000000.snapshot.lz4.bak",
		"",
	} {
		f.Add(filename)
	}

	f.Fuzz(func(t *testing.T, filename string) {
		stem, suffixOK := strings.CutSuffix(filename, ".snapshot.lz4")
		want, indexOK := v3Hex(stem, 8, 8, 31)
		index, err := litestream.ParseSnapshotFilenameV3(filename)
		if !suffixOK || !indexOK {
			if err == nil {
				t.Fatalf("invalid snapshot filename %q was accepted", filename)
			}
			return
		}
		if err != nil || index != int(want) {
			t.Fatalf("parse snapshot %q = (%d, %v), want %d", filename, index, err, want)
		}
		if name := litestream.FormatSnapshotFilenameV3(index); name != filename {
			t.Fatalf("format snapshot index %d = %q, want %q", index, name, filename)
		}
	})
}

func FuzzV3WALFilename(f *testing.F) {
	for _, filename := range []string{
		"00000000_00000000.wal.lz4",
		"00000001_00001000.wal.lz4",
		"7fffffff_80000001.wal.lz4",
		"80000000_00000000.wal.lz4",
		"000000ff_ffffffff.wal.lz4",
		"000000ff_100000000.wal.lz4",
		"000000ff_0000000100000000.wal.lz4",
		"00000001_7fffffffffffffff.wal.lz4",
		"00000001_8000000000000000.wal.lz4",
		"00000001_0000000A.wal.lz4",
		"00000001_0000000.wal.lz4",
		"00000001_00000000000000000.wal.lz4",
		"00000001_00000000.wal",
		"",
	} {
		f.Add(filename)
	}

	f.Fuzz(func(t *testing.T, filename string) {
		stem, suffixOK := strings.CutSuffix(filename, ".wal.lz4")
		indexText, offsetText, separated := strings.Cut(stem, "_")
		wantIndex, indexOK := v3Hex(indexText, 8, 8, 31)
		wantOffset, offsetOK := v3Hex(offsetText, 8, 16, 63)
		index, offset, err := litestream.ParseWALSegmentFilenameV3(filename)
		if !suffixOK || !separated || !indexOK || !offsetOK {
			if err == nil {
				t.Fatalf("invalid WAL filename %q was accepted", filename)
			}
			return
		}
		if err != nil || index != int(wantIndex) || offset != int64(wantOffset) {
			t.Fatalf("parse WAL %q = (%d, %d, %v), want (%d, %d)",
				filename, index, offset, err, wantIndex, wantOffset)
		}

		formatted := litestream.FormatWALSegmentFilenameV3(index, offset)
		roundIndex, roundOffset, err := litestream.ParseWALSegmentFilenameV3(formatted)
		if err != nil || roundIndex != index || roundOffset != offset {
			t.Fatalf("reparse WAL %q = (%d, %d, %v), want (%d, %d)",
				formatted, roundIndex, roundOffset, err, index, offset)
		}
	})
}

func v3Hex(text string, minWidth, maxWidth, bits int) (uint64, bool) {
	if len(text) < minWidth || len(text) > maxWidth || strings.ToLower(text) != text {
		return 0, false
	}
	value, err := strconv.ParseUint(text, 16, bits)
	return value, err == nil
}
