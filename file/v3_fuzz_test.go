package file_test

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
)

func FuzzV3WALSegmentOrdering(f *testing.F) {
	const generation = "0123456789abcdef"
	const recordSize = 13 // Four index bytes, eight offset bytes, and a padding flag.

	var boundary []byte
	for i, position := range []litestream.PosV3{
		{Index: 0, Offset: math.MaxInt64},
		{Index: 1, Offset: 0x100000000},
		{Index: 1, Offset: 0xffffffff},
		{Index: 1, Offset: 0x80000001},
		{Index: 1, Offset: 0},
		{Index: 1, Offset: 0},
		{Index: math.MaxInt32, Offset: 0},
	} {
		boundary = binary.LittleEndian.AppendUint32(boundary, uint32(position.Index))
		boundary = binary.LittleEndian.AppendUint64(boundary, uint64(position.Offset))
		boundary = append(boundary, byte(i%2))
	}
	f.Add(boundary)
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, records []byte) {
		root := t.TempDir()
		dir := litestream.WALPathV3(root, generation)
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatal(err)
		}
		want := make(map[litestream.PosV3]int)
		written := make(map[string]bool)
		for i := range min(len(records)/recordSize, 8) {
			record := records[i*recordSize : (i+1)*recordSize]
			index := int(binary.LittleEndian.Uint32(record[:4]) & math.MaxInt32)
			offset := int64(binary.LittleEndian.Uint64(record[4:12]) & math.MaxInt64)
			width := 8
			if record[12]%2 != 0 {
				width = 16
			}
			name := fmt.Sprintf("%08x_%0*x.wal.lz4", index, width, offset)
			if written[name] {
				continue
			}
			if err := os.WriteFile(filepath.Join(dir, name), nil, 0644); err != nil {
				t.Fatal(err)
			}
			written[name] = true
			want[litestream.PosV3{Generation: generation, Index: index, Offset: offset}]++
		}

		segments, err := file.NewReplicaClient(root).WALSegmentsV3(t.Context(), generation)
		if err != nil {
			t.Fatal(err)
		}
		if len(segments) != len(written) {
			t.Fatalf("listed %d segments, want %d", len(segments), len(written))
		}
		for i, segment := range segments {
			position := segment.Pos()
			if want[position] == 0 {
				t.Fatalf("unexpected WAL segment at %s", position)
			}
			want[position]--
			if i > 0 {
				prev := segments[i-1]
				if prev.Index > segment.Index || (prev.Index == segment.Index && prev.Offset > segment.Offset) {
					t.Fatalf("WAL segment %s was listed before %s", prev.Pos(), position)
				}
			}
		}
	})
}
