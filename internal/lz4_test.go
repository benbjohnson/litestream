package internal_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"io"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream/internal"
)

// TestNewLZ4Reader_WriteToAfterPartialRead pins the bug retracted in
// github.com/pierrec/lz4/v4 v4.1.23 (pierrec/lz4#251), where Reader.WriteTo
// silently dropped buffered data after a partial Read.
func TestNewLZ4Reader_WriteToAfterPartialRead(t *testing.T) {
	want := make([]byte, 128*1024)
	for i := range want {
		want[i] = byte((i*31 + i/257) & 0xff)
	}

	var compressed bytes.Buffer
	zw := lz4.NewWriter(&compressed)
	if _, err := zw.Write(want); err != nil {
		t.Fatalf("compress write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("compress close: %v", err)
	}

	rc := internal.NewLZ4Reader(io.NopCloser(bytes.NewReader(compressed.Bytes())))
	defer func() { _ = rc.Close() }()

	// Perform a partial Read before io.Copy invokes WriteTo.
	prefix := make([]byte, 32)
	if _, err := io.ReadFull(rc, prefix); err != nil {
		t.Fatalf("partial read: %v", err)
	}

	var rest bytes.Buffer
	if _, err := io.Copy(&rest, rc); err != nil {
		t.Fatalf("io.Copy (WriteTo) after partial read: %v", err)
	}

	got := append(prefix, rest.Bytes()...)
	if !bytes.Equal(got, want) {
		t.Fatalf("decompressed mismatch: got %d bytes, want %d bytes", len(got), len(want))
	}
}

func makeDeterministicPages(pageSize, count int) [][]byte {
	pages := make([][]byte, count)
	for p := range count {
		buf := make([]byte, pageSize)
		// Mix repeating runs and varied values to exercise literals and matches.
		for off := 0; off+8 <= pageSize; off += 8 {
			switch (off / 8) % 4 {
			case 0:
				binary.LittleEndian.PutUint64(buf[off:], uint64(p)<<32|uint64(off))
			case 1:
				binary.LittleEndian.PutUint64(buf[off:], 0x0102030405060708)
			case 2:
				binary.LittleEndian.PutUint64(buf[off:], uint64((p*131+off*17)&0xffff))
			case 3:
				// Leave zeroed to simulate sparse SQLite page slack space.
			}
		}
		pages[p] = buf
	}
	return pages
}

func encodeDeterministicLTX(tb testing.TB, pageSize, pageCount int) []byte {
	tb.Helper()

	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		tb.Fatalf("new encoder: %v", err)
	}
	if err := enc.EncodeHeader(ltx.Header{
		Version:  ltx.Version,
		Flags:    ltx.HeaderFlagNoChecksum,
		PageSize: uint32(pageSize),
		Commit:   uint32(pageCount),
		MinTXID:  1,
		MaxTXID:  1,
	}); err != nil {
		tb.Fatalf("encode header: %v", err)
	}

	pages := makeDeterministicPages(pageSize, pageCount)
	for i, page := range pages {
		if err := enc.EncodePage(ltx.PageHeader{Pgno: uint32(i + 1)}, page); err != nil {
			tb.Fatalf("encode page %d: %v", i+1, err)
		}
	}
	if err := enc.Close(); err != nil {
		tb.Fatalf("close encoder: %v", err)
	}
	return buf.Bytes()
}

func TestLTXEncodeByteIdenticalAcrossPageSizes(t *testing.T) {
	// Golden SHA-256 digests captured on pierrec/lz4 v4.1.23 across all valid SQLite page sizes.
	cases := []struct {
		pageSize  int
		pageCount int
		wantHex   string
	}{
		{512, 64, "a51f9872a34dc01b173501552e87a5be048951deacb462b4dbdbdcd83b7631f9"},
		{1024, 64, "e16120b89d3f7d4bd60b353c8d147973d3e1fd11f4b546d77af5cdd65f1c3bcc"},
		{2048, 64, "736a259a258d256aaf90ef71a69fee5eee8ea5ef9d7b17daa1283710b01286aa"},
		{4096, 64, "3dd93b1448211052b92374224a61e17e3d89ac4eb93807f91f02f8e74fa0dbd1"},
		{8192, 32, "7c7c883d791d8734ad65f713c8b086c08860b0b9c50bbe3ecfca493e5d916c06"},
		{16384, 16, "f0116647687a94a600682ffb1777b9edc9595554d81a4b7e857464ab4e72b56d"},
		{32768, 8, "4246fa8603d99bedcf24d75935a794c6d569597951d9ccd9936e92eec622c659"},
		{65536, 4, "461a3d5e5d88b118a98baa7be996ccfc33012c114fe093a851ad3d41f86f6cf8"},
	}

	for _, tc := range cases {
		encoded := encodeDeterministicLTX(t, tc.pageSize, tc.pageCount)
		sum := sha256.Sum256(encoded)
		gotHex := hex.EncodeToString(sum[:])

		dec := ltx.NewDecoder(bytes.NewReader(encoded))
		if err := dec.Verify(); err != nil {
			t.Fatalf("pageSize=%d verify: %v", tc.pageSize, err)
		}

		if gotHex != tc.wantHex {
			t.Fatalf("pageSize=%d digest mismatch: got %s, want %s", tc.pageSize, gotHex, tc.wantHex)
		}
	}
}

func BenchmarkLZ4Block(b *testing.B) {
	const pageSize = 4096
	pages := makeDeterministicPages(pageSize, 64)
	dst := make([]byte, lz4.CompressBlockBound(pageSize))
	out := make([]byte, pageSize)

	b.Run("CompressBlock_4KB", func(b *testing.B) {
		var c lz4.Compressor
		b.SetBytes(pageSize)
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			n, err := c.CompressBlock(pages[i%len(pages)], dst)
			if err != nil {
				b.Fatal(err)
			}
			if n == 0 {
				b.Fatal("expected compressible page")
			}
			i++
		}
	})

	compressed := make([][]byte, len(pages))
	var c lz4.Compressor
	for i, p := range pages {
		n, err := c.CompressBlock(p, dst)
		if err != nil {
			b.Fatal(err)
		}
		compressed[i] = append([]byte(nil), dst[:n]...)
	}

	b.Run("UncompressBlock_4KB", func(b *testing.B) {
		b.SetBytes(pageSize)
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			n, err := lz4.UncompressBlock(compressed[i%len(compressed)], out)
			if err != nil {
				b.Fatal(err)
			}
			if n != pageSize {
				b.Fatalf("unexpected decoded size: %d", n)
			}
			i++
		}
	})
}

func BenchmarkLTXDecodeVerify(b *testing.B) {
	const pageSize = 4096
	const pageCount = 4096 // 16 MiB uncompressed
	encoded := encodeDeterministicLTX(b, pageSize, pageCount)

	b.SetBytes(int64(pageSize * pageCount))
	b.ReportAllocs()
	for b.Loop() {
		dec := ltx.NewDecoder(bytes.NewReader(encoded))
		if err := dec.Verify(); err != nil {
			b.Fatal(err)
		}
	}
}
