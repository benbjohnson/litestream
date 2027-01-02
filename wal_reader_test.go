package litestream_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"os"
	"syscall"
	"testing"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/internal/testingutil"
)

func TestWALReader(t *testing.T) {
	t.Run("OK", func(t *testing.T) {
		buf := make([]byte, 4096)
		b, err := os.ReadFile("testdata/wal-reader/ok/wal")
		if err != nil {
			t.Fatal(err)
		}

		// Initialize reader with header info.
		r, err := litestream.NewWALReader(bytes.NewReader(b), slog.Default())
		if err != nil {
			t.Fatal(err)
		} else if got, want := r.PageSize(), uint32(4096); got != want {
			t.Fatalf("PageSize()=%d, want %d", got, want)
		} else if got, want := r.Offset(), int64(0); got != want {
			t.Fatalf("Offset()=%d, want %d", got, want)
		}

		// Read first frame.
		if pgno, commit, err := r.ReadFrame(context.Background(), buf); err != nil {
			t.Fatal(err)
		} else if got, want := pgno, uint32(1); got != want {
			t.Fatalf("pgno=%d, want %d", got, want)
		} else if got, want := commit, uint32(0); got != want {
			t.Fatalf("commit=%d, want %d", got, want)
		} else if !bytes.Equal(buf, b[56:4152]) {
			t.Fatal("page data mismatch")
		} else if got, want := r.Offset(), int64(32); got != want {
			t.Fatalf("Offset()=%d, want %d", got, want)
		}

		// Read second frame. End of transaction.
		if pgno, commit, err := r.ReadFrame(context.Background(), buf); err != nil {
			t.Fatal(err)
		} else if got, want := pgno, uint32(2); got != want {
			t.Fatalf("pgno=%d, want %d", got, want)
		} else if got, want := commit, uint32(2); got != want {
			t.Fatalf("commit=%d, want %d", got, want)
		} else if !bytes.Equal(buf, b[4176:8272]) {
			t.Fatal("page data mismatch")
		} else if got, want := r.Offset(), int64(4152); got != want {
			t.Fatalf("Offset()=%d, want %d", got, want)
		}

		// Read third frame.
		if pgno, commit, err := r.ReadFrame(context.Background(), buf); err != nil {
			t.Fatal(err)
		} else if got, want := pgno, uint32(2); got != want {
			t.Fatalf("pgno=%d, want %d", got, want)
		} else if got, want := commit, uint32(2); got != want {
			t.Fatalf("commit=%d, want %d", got, want)
		} else if !bytes.Equal(buf, b[8296:12392]) {
			t.Fatal("page data mismatch")
		} else if got, want := r.Offset(), int64(8272); got != want {
			t.Fatalf("Offset()=%d, want %d", got, want)
		}

		if _, _, err := r.ReadFrame(context.Background(), buf); !errors.Is(err, io.EOF) {
			t.Fatalf("unexpected error: %s", err)
		}
	})

	t.Run("SaltMismatch", func(t *testing.T) {
		buf := make([]byte, 4096)
		b, err := os.ReadFile("testdata/wal-reader/salt-mismatch/wal")
		if err != nil {
			t.Fatal(err)
		}

		// Initialize reader with header info.
		r, err := litestream.NewWALReader(bytes.NewReader(b), slog.Default())
		if err != nil {
			t.Fatal(err)
		} else if got, want := r.PageSize(), uint32(4096); got != want {
			t.Fatalf("PageSize()=%d, want %d", got, want)
		} else if got, want := r.Offset(), int64(0); got != want {
			t.Fatalf("Offset()=%d, want %d", got, want)
		}

		// Read first frame.
		if pgno, commit, err := r.ReadFrame(context.Background(), buf); err != nil {
			t.Fatal(err)
		} else if got, want := pgno, uint32(1); got != want {
			t.Fatalf("pgno=%d, want %d", got, want)
		} else if got, want := commit, uint32(0); got != want {
			t.Fatalf("commit=%d, want %d", got, want)
		} else if !bytes.Equal(buf, b[56:4152]) {
			t.Fatal("page data mismatch")
		}

		// Read second frame. Salt has been altered so it doesn't match header.
		if _, _, err := r.ReadFrame(context.Background(), buf); !errors.Is(err, io.EOF) {
			t.Fatalf("unexpected error: %s", err)
		}
	})

	t.Run("FrameChecksumMismatch", func(t *testing.T) {
		buf := make([]byte, 4096)
		b, err := os.ReadFile("testdata/wal-reader/frame-checksum-mismatch/wal")
		if err != nil {
			t.Fatal(err)
		}

		// Initialize reader with header info.
		r, err := litestream.NewWALReader(bytes.NewReader(b), slog.Default())
		if err != nil {
			t.Fatal(err)
		} else if got, want := r.PageSize(), uint32(4096); got != want {
			t.Fatalf("PageSize()=%d, want %d", got, want)
		} else if got, want := r.Offset(), int64(0); got != want {
			t.Fatalf("Offset()=%d, want %d", got, want)
		}

		// Read first frame.
		if pgno, commit, err := r.ReadFrame(context.Background(), buf); err != nil {
			t.Fatal(err)
		} else if got, want := pgno, uint32(1); got != want {
			t.Fatalf("pgno=%d, want %d", got, want)
		} else if got, want := commit, uint32(0); got != want {
			t.Fatalf("commit=%d, want %d", got, want)
		} else if !bytes.Equal(buf, b[56:4152]) {
			t.Fatal("page data mismatch")
		}

		// Read second frame. Checksum has been altered so it doesn't match.
		if _, _, err := r.ReadFrame(context.Background(), buf); !errors.Is(err, io.EOF) {
			t.Fatalf("unexpected error: %s", err)
		}
	})

	t.Run("ZeroLength", func(t *testing.T) {
		_, err := litestream.NewWALReader(bytes.NewReader(nil), slog.Default())
		if !errors.Is(err, io.EOF) {
			t.Fatalf("unexpected error: %#v", err)
		}
	})

	t.Run("PartialHeader", func(t *testing.T) {
		_, err := litestream.NewWALReader(bytes.NewReader(make([]byte, 10)), slog.Default())
		if !errors.Is(err, io.EOF) {
			t.Fatalf("unexpected error: %#v", err)
		}
	})

	t.Run("BadMagic", func(t *testing.T) {
		_, err := litestream.NewWALReader(bytes.NewReader(make([]byte, 32)), slog.Default())
		if err == nil || err.Error() != `invalid wal header magic: 0` {
			t.Fatalf("unexpected error: %#v", err)
		}
	})

	t.Run("BadHeaderChecksum", func(t *testing.T) {
		data := []byte{
			0x37, 0x7f, 0x06, 0x83, 0x00, 0x00, 0x00, 0x00,
			0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
			0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
			0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}
		_, err := litestream.NewWALReader(bytes.NewReader(data), slog.Default())
		if !errors.Is(err, io.EOF) {
			t.Fatalf("unexpected error: %#v", err)
		}
	})

	t.Run("BadHeaderVersion", func(t *testing.T) {
		data := []byte{
			0x37, 0x7f, 0x06, 0x83, 0x00, 0x00, 0x00, 0x01,
			0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
			0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
			0x15, 0x7b, 0x20, 0x92, 0xbb, 0xf8, 0x34, 0x1d}
		_, err := litestream.NewWALReader(bytes.NewReader(data), slog.Default())
		if err == nil || err.Error() != `unsupported wal version: 1` {
			t.Fatalf("unexpected error: %#v", err)
		}
	})

	t.Run("ErrBufferSize", func(t *testing.T) {
		b, err := os.ReadFile("testdata/wal-reader/ok/wal")
		if err != nil {
			t.Fatal(err)
		}

		// Initialize reader with header info.
		r, err := litestream.NewWALReader(bytes.NewReader(b), slog.Default())
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := r.ReadFrame(context.Background(), make([]byte, 512)); err == nil || err.Error() != `WALReader.ReadFrame(): buffer size (512) must match page size (4096)` {
			t.Fatalf("unexpected error: %#v", err)
		}
	})

	t.Run("ErrPartialFrameHeader", func(t *testing.T) {
		b, err := os.ReadFile("testdata/wal-reader/ok/wal")
		if err != nil {
			t.Fatal(err)
		}

		r, err := litestream.NewWALReader(bytes.NewReader(b[:40]), slog.Default())
		if err != nil {
			t.Fatal(err)
		} else if _, _, err := r.ReadFrame(context.Background(), make([]byte, 4096)); !errors.Is(err, io.EOF) {
			t.Fatalf("unexpected error: %#v", err)
		}
	})

	t.Run("ErrFrameHeaderOnly", func(t *testing.T) {
		b, err := os.ReadFile("testdata/wal-reader/ok/wal")
		if err != nil {
			t.Fatal(err)
		}

		r, err := litestream.NewWALReader(bytes.NewReader(b[:56]), slog.Default())
		if err != nil {
			t.Fatal(err)
		} else if _, _, err := r.ReadFrame(context.Background(), make([]byte, 4096)); !errors.Is(err, io.EOF) {
			t.Fatalf("unexpected error: %#v", err)
		}
	})

	t.Run("ErrPartialFrameData", func(t *testing.T) {
		b, err := os.ReadFile("testdata/wal-reader/ok/wal")
		if err != nil {
			t.Fatal(err)
		}

		r, err := litestream.NewWALReader(bytes.NewReader(b[:1000]), slog.Default())
		if err != nil {
			t.Fatal(err)
		} else if _, _, err := r.ReadFrame(context.Background(), make([]byte, 4096)); !errors.Is(err, io.EOF) {
			t.Fatalf("unexpected error: %#v", err)
		}
	})

	t.Run("ErrContextCanceled", func(t *testing.T) {
		b, err := os.ReadFile("testdata/wal-reader/ok/wal")
		if err != nil {
			t.Fatal(err)
		}

		r, err := litestream.NewWALReader(bytes.NewReader(b), slog.Default())
		if err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, _, err := r.ReadFrame(ctx, make([]byte, 4096)); !errors.Is(err, context.Canceled) {
			t.Fatalf("unexpected error: %#v", err)
		}
	})

	t.Run("ErrContextCanceledWithOffset", func(t *testing.T) {
		b, err := os.ReadFile("testdata/wal-reader/ok/wal")
		if err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		offset := int64(litestream.WALHeaderSize + litestream.WALFrameHeaderSize + 4096)
		_, err = litestream.NewWALReaderWithOffset(ctx, bytes.NewReader(b), offset, 0, 0, slog.Default())
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("unexpected error: %#v", err)
		}
		if _, ok := errors.AsType[*litestream.PrevFrameMismatchError](err); ok {
			t.Fatal("context cancellation must not be reported as a prev frame mismatch")
		}
	})
}

func TestWALReader_FrameSaltsUntil(t *testing.T) {
	t.Run("OK", func(t *testing.T) {
		b, err := os.ReadFile("testdata/wal-reader/frame-salts/wal")
		if err != nil {
			t.Fatal(err)
		}

		r, err := litestream.NewWALReader(bytes.NewReader(b), slog.Default())
		if err != nil {
			t.Fatal(err)
		}

		m, err := r.FrameSaltsUntil(context.Background(), [2]uint32{0x00000000, 0x00000000})
		if err != nil {
			t.Fatal(err)
		}
		if got, want := len(m), 3; got != want {
			t.Fatalf("len(m)=%d, want %d", got, want)
		}
		if _, ok := m[[2]uint32{0x1b9a294b, 0x37f91916}]; !ok {
			t.Fatalf("salt 0 not found")
		}
		if _, ok := m[[2]uint32{0x1b9a294a, 0x031f195e}]; !ok {
			t.Fatalf("salt 1 not found")
		}
		if _, ok := m[[2]uint32{0x1b9a2949, 0x13b3dd67}]; !ok {
			t.Fatalf("salt 2 not found")
		}
	})

	t.Run("PartialTailEOF", func(t *testing.T) {
		b, err := os.ReadFile("testdata/wal-reader/frame-salts/wal")
		if err != nil {
			t.Fatal(err)
		}

		// Truncate partway through the second frame header.
		frameSize := litestream.WALFrameHeaderSize + 4096
		truncated := b[:litestream.WALHeaderSize+frameSize+10]
		r, err := litestream.NewWALReader(bytes.NewReader(truncated), slog.Default())
		if err != nil {
			t.Fatal(err)
		}

		m, err := r.FrameSaltsUntil(context.Background(), [2]uint32{0x00000000, 0x00000000})
		if err != nil {
			t.Fatal(err)
		}
		if got, want := len(m), 1; got != want {
			t.Fatalf("len(m)=%d, want %d", got, want)
		}
		if _, ok := m[[2]uint32{0x1b9a294b, 0x37f91916}]; !ok {
			t.Fatalf("salt 0 not found")
		}
	})

	t.Run("ErrReadAt", func(t *testing.T) {
		b, err := os.ReadFile("testdata/wal-reader/frame-salts/wal")
		if err != nil {
			t.Fatal(err)
		}

		frameSize := int64(litestream.WALFrameHeaderSize + 4096)
		tests := []struct {
			name    string
			failOff int64
			partial int
			err     error
		}{
			{
				name:    "FirstFrameZeroBytes",
				failOff: litestream.WALHeaderSize,
				err:     syscall.EIO,
			},
			{
				name:    "SecondFramePartialBytes",
				failOff: litestream.WALHeaderSize + frameSize,
				partial: 8,
				err:     syscall.ESTALE,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				rd := &failingReaderAt{
					r:       bytes.NewReader(b),
					failOff: tc.failOff,
					partial: tc.partial,
					err:     tc.err,
				}
				r, err := litestream.NewWALReader(rd, slog.Default())
				if err != nil {
					t.Fatal(err)
				}

				if _, err := r.FrameSaltsUntil(context.Background(), [2]uint32{0x00000000, 0x00000000}); !errors.Is(err, tc.err) {
					t.Fatalf("FrameSaltsUntil() err=%v, want %v", err, tc.err)
				}
			})
		}
	})
}

func TestWALReader_ReadAtErrors(t *testing.T) {
	b, err := os.ReadFile("testdata/wal-reader/ok/wal")
	if err != nil {
		t.Fatal(err)
	}

	const pageSize = 4096
	frameSize := int64(litestream.WALFrameHeaderSize + pageSize)

	t.Run("ReadHeader", func(t *testing.T) {
		tests := []struct {
			name    string
			partial int
			err     error
		}{
			{name: "ZeroBytes", partial: 0, err: syscall.EIO},
			{name: "PartialBytes", partial: 10, err: syscall.ESTALE},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				rd := &failingReaderAt{
					r:       bytes.NewReader(b),
					failOff: 0,
					partial: tc.partial,
					err:     tc.err,
				}
				if _, err := litestream.NewWALReader(rd, slog.Default()); !errors.Is(err, tc.err) {
					t.Fatalf("NewWALReader() err=%v, want %v", err, tc.err)
				}
			})
		}
	})

	t.Run("ReadFrame", func(t *testing.T) {
		tests := []struct {
			name    string
			failOff int64
			partial int
			err     error
		}{
			{
				name:    "FrameHeaderZeroBytes",
				failOff: litestream.WALHeaderSize,
				partial: 0,
				err:     syscall.EIO,
			},
			{
				name:    "FrameHeaderPartialBytes",
				failOff: litestream.WALHeaderSize,
				partial: 8,
				err:     syscall.ESTALE,
			},
			{
				name:    "FrameDataZeroBytes",
				failOff: litestream.WALHeaderSize + litestream.WALFrameHeaderSize,
				partial: 0,
				err:     syscall.EIO,
			},
			{
				name:    "FrameDataPartialBytes",
				failOff: litestream.WALHeaderSize + litestream.WALFrameHeaderSize,
				partial: 512,
				err:     syscall.ESTALE,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				rd := &failingReaderAt{
					r:       bytes.NewReader(b),
					failOff: tc.failOff,
					partial: tc.partial,
					err:     tc.err,
				}
				r, err := litestream.NewWALReader(rd, slog.Default())
				if err != nil {
					t.Fatal(err)
				}
				if _, _, err := r.ReadFrame(context.Background(), make([]byte, pageSize)); !errors.Is(err, tc.err) {
					t.Fatalf("ReadFrame() err=%v, want %v", err, tc.err)
				}
			})
		}
	})

	t.Run("PageMap", func(t *testing.T) {
		tests := []struct {
			name    string
			failOff int64
			partial int
			err     error
		}{
			{
				name:    "FirstFrameHeaderError",
				failOff: litestream.WALHeaderSize,
				partial: 0,
				err:     syscall.EIO,
			},
			{
				name:    "FirstFrameDataError",
				failOff: litestream.WALHeaderSize + litestream.WALFrameHeaderSize,
				partial: 256,
				err:     syscall.ESTALE,
			},
			{
				name:    "LaterFrameHeaderError",
				failOff: litestream.WALHeaderSize + 2*frameSize,
				partial: 0,
				err:     syscall.EIO,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				rd := &failingReaderAt{
					r:       bytes.NewReader(b),
					failOff: tc.failOff,
					partial: tc.partial,
					err:     tc.err,
				}
				r, err := litestream.NewWALReader(rd, slog.Default())
				if err != nil {
					t.Fatal(err)
				}
				if _, _, _, err := r.PageMap(context.Background()); !errors.Is(err, tc.err) {
					t.Fatalf("PageMap() err=%v, want %v", err, tc.err)
				}
			})
		}
	})
}

type failingReaderAt struct {
	r       io.ReaderAt
	failOff int64
	partial int
	err     error
}

func (f *failingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off == f.failOff {
		if f.partial > 0 {
			n, _ := f.r.ReadAt(p[:min(f.partial, len(p))], off)
			return n, f.err
		}
		return 0, f.err
	}
	return f.r.ReadAt(p, off)
}

func buildSyntheticWAL(bo binary.ByteOrder, pageSize uint32, frameN int) []byte {
	magic := uint32(0x377f0682)
	if bo == binary.BigEndian {
		magic = 0x377f0683
	}
	const salt1, salt2 = uint32(0x12345678), uint32(0x9abcdef0)

	frameSize := litestream.WALFrameHeaderSize + int(pageSize)
	buf := make([]byte, litestream.WALHeaderSize+frameN*frameSize)

	// Write WAL header.
	binary.BigEndian.PutUint32(buf[0:], magic)
	binary.BigEndian.PutUint32(buf[4:], 3007000)
	binary.BigEndian.PutUint32(buf[8:], pageSize)
	binary.BigEndian.PutUint32(buf[12:], 1)
	binary.BigEndian.PutUint32(buf[16:], salt1)
	binary.BigEndian.PutUint32(buf[20:], salt2)
	s0, s1 := litestream.WALChecksum(bo, 0, 0, buf[:24])
	binary.BigEndian.PutUint32(buf[24:], s0)
	binary.BigEndian.PutUint32(buf[28:], s1)

	// Write frames, committing every 8 frames (and on the final frame).
	for i := range frameN {
		off := litestream.WALHeaderSize + i*frameSize
		hdr := buf[off : off+litestream.WALFrameHeaderSize]
		page := buf[off+litestream.WALFrameHeaderSize : off+frameSize]

		pgno := uint32(i + 1)
		var commit uint32
		if (i+1)%8 == 0 || i == frameN-1 {
			commit = pgno
		}
		binary.BigEndian.PutUint32(hdr[0:], pgno)
		binary.BigEndian.PutUint32(hdr[4:], commit)
		binary.BigEndian.PutUint32(hdr[8:], salt1)
		binary.BigEndian.PutUint32(hdr[12:], salt2)
		for j := range page {
			page[j] = byte((i*31 + j*7) & 0xff)
		}

		s0, s1 = litestream.WALChecksum(bo, s0, s1, hdr[:8])
		s0, s1 = litestream.WALChecksum(bo, s0, s1, page)
		binary.BigEndian.PutUint32(hdr[16:], s0)
		binary.BigEndian.PutUint32(hdr[20:], s1)
	}
	return buf
}

// referenceWALChecksum preserves the original interface-dispatched loop for
// differential testing against WALChecksum and Checksum.
func referenceWALChecksum(bo binary.ByteOrder, s0, s1 uint32, b []byte) (uint32, uint32) {
	for i := 0; i < len(b); i += 8 {
		s0 += bo.Uint32(b[i:]) + s1
		s1 += bo.Uint32(b[i+4:]) + s0
	}
	return s0, s1
}

type customByteOrder struct {
	binary.ByteOrder
	xor uint32
}

func (c customByteOrder) Uint32(b []byte) uint32 {
	return c.ByteOrder.Uint32(b) ^ c.xor
}

// funcByteOrder is an uncomparable binary.ByteOrder implementation (contains a
// func field) to ensure concrete type comparisons in WALChecksum never panic.
type funcByteOrder struct {
	binary.ByteOrder
	readUint32 func([]byte) uint32
}

func (f funcByteOrder) Uint32(b []byte) uint32 {
	return f.readUint32(b)
}

func TestWALChecksum_Differential(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x1819, 0x57414c))
	orders := []struct {
		name string
		bo   binary.ByteOrder
	}{
		{name: "LittleEndian", bo: binary.LittleEndian},
		{name: "BigEndian", bo: binary.BigEndian},
		{name: "CustomComparable", bo: customByteOrder{ByteOrder: binary.LittleEndian, xor: 0xa5a55a5a}},
		{name: "CustomUncomparable", bo: funcByteOrder{
			ByteOrder: binary.BigEndian,
			readUint32: func(b []byte) uint32 {
				return binary.BigEndian.Uint32(b) ^ 0x3c3cc3c3
			},
		}},
	}

	lengths := []int{0, 8, 16, 24, 64, 512, 4096, 8192, 16384, 32768, 65536}
	seedPairs := [][2]uint32{
		{0, 0},
		{math.MaxUint32, math.MaxUint32},
		{1, math.MaxUint32},
		{math.MaxUint32, 1},
	}
	for range 8 {
		seedPairs = append(seedPairs, [2]uint32{rng.Uint32(), rng.Uint32()})
	}

	for _, ord := range orders {
		t.Run(ord.name, func(t *testing.T) {
			for _, n := range lengths {
				buf := make([]byte, n)
				for i := range buf {
					buf[i] = byte(rng.Uint32())
				}

				for _, seed := range seedPairs {
					want0, want1 := referenceWALChecksum(ord.bo, seed[0], seed[1], buf)

					got0, got1 := litestream.WALChecksum(ord.bo, seed[0], seed[1], buf)
					if got0 != want0 || got1 != want1 {
						t.Fatalf("WALChecksum(len=%d, seed=%#x/%#x)=(%#x,%#x), want (%#x,%#x)",
							n, seed[0], seed[1], got0, got1, want0, want1)
					}

					chk0, chk1 := litestream.Checksum(ord.bo, seed[0], seed[1], buf)
					if chk0 != want0 || chk1 != want1 {
						t.Fatalf("Checksum(len=%d, seed=%#x/%#x)=(%#x,%#x), want (%#x,%#x)",
							n, seed[0], seed[1], chk0, chk1, want0, want1)
					}
				}
			}

			// Verify cumulative chaining across split buffers matches single-pass.
			t.Run("SplitBuffers", func(t *testing.T) {
				for _, totalLen := range []int{24, 64, 4096} {
					buf := make([]byte, totalLen)
					for i := range buf {
						buf[i] = byte(rng.Uint32())
					}
					s0, s1 := rng.Uint32(), rng.Uint32()
					want0, want1 := referenceWALChecksum(ord.bo, s0, s1, buf)

					// Exhaustive 2-way splits for small buffers, sampled multi-way splits for 4 KiB.
					if totalLen <= 64 {
						for split := 0; split <= totalLen; split += 8 {
							c0, c1 := litestream.WALChecksum(ord.bo, s0, s1, buf[:split])
							c0, c1 = litestream.WALChecksum(ord.bo, c0, c1, buf[split:])
							if c0 != want0 || c1 != want1 {
								t.Fatalf("2-way split(%d/%d)=(%#x,%#x), want (%#x,%#x)",
									split, totalLen, c0, c1, want0, want1)
							}
						}
					} else {
						for range 16 {
							c0, c1 := s0, s1
							k0, k1 := s0, s1
							for pos := 0; pos < totalLen; {
								remBlocks := (totalLen - pos) / 8
								take := (rng.IntN(min(remBlocks, 64)) + 1) * 8
								chunk := buf[pos : pos+take]
								c0, c1 = litestream.WALChecksum(ord.bo, c0, c1, chunk)
								k0, k1 = litestream.Checksum(ord.bo, k0, k1, chunk)
								pos += take
							}
							if c0 != want0 || c1 != want1 {
								t.Fatalf("multi-way WALChecksum split=(%#x,%#x), want (%#x,%#x)",
									c0, c1, want0, want1)
							}
							if k0 != want0 || k1 != want1 {
								t.Fatalf("multi-way Checksum split=(%#x,%#x), want (%#x,%#x)",
									k0, k1, want0, want1)
							}
						}
					}
				}
			})

			// Verify misaligned lengths panic identically for both WALChecksum and Checksum.
			t.Run("MisalignedLengths", func(t *testing.T) {
				for _, n := range []int{1, 2, 3, 4, 5, 6, 7, 9, 15, 25, 4095} {
					buf := make([]byte, n)
					for _, fn := range []struct {
						name string
						call func(binary.ByteOrder, uint32, uint32, []byte) (uint32, uint32)
					}{
						{name: "WALChecksum", call: litestream.WALChecksum},
						{name: "Checksum", call: litestream.Checksum},
					} {
						func() {
							defer func() {
								r := recover()
								if r == nil {
									t.Fatalf("%s(len=%d) did not panic", fn.name, n)
								}
								if got := fmt.Sprint(r); got != "assertion failed: misaligned checksum byte slice" {
									t.Fatalf("%s(len=%d) panic=%q, want %q", fn.name, n, got, "assertion failed: misaligned checksum byte slice")
								}
							}()
							fn.call(ord.bo, 0, 0, buf)
						}()
					}
				}
			})
		})
	}
}

func TestWALReader_DamagedFrames(t *testing.T) {
	const (
		pageSize = 4096
		frameN   = 4
	)
	frameSize := litestream.WALFrameHeaderSize + pageSize
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	for _, tc := range []struct {
		name string
		bo   binary.ByteOrder
	}{
		{name: "LittleEndian", bo: binary.LittleEndian},
		{name: "BigEndian", bo: binary.BigEndian},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := buildSyntheticWAL(tc.bo, pageSize, frameN)

			// Make every frame a commit frame so PageMap reports exact valid prefix length.
			s0 := binary.BigEndian.Uint32(base[24:])
			s1 := binary.BigEndian.Uint32(base[28:])
			for i := range frameN {
				off := litestream.WALHeaderSize + i*frameSize
				hdr := base[off : off+litestream.WALFrameHeaderSize]
				page := base[off+litestream.WALFrameHeaderSize : off+frameSize]
				binary.BigEndian.PutUint32(hdr[4:], uint32(i+1))
				s0, s1 = litestream.WALChecksum(tc.bo, s0, s1, hdr[:8])
				s0, s1 = litestream.WALChecksum(tc.bo, s0, s1, page)
				binary.BigEndian.PutUint32(hdr[16:], s0)
				binary.BigEndian.PutUint32(hdr[20:], s1)
			}

			// Verify unmodified WAL reads all frames cleanly.
			r, err := litestream.NewWALReader(bytes.NewReader(base), logger)
			if err != nil {
				t.Fatalf("NewWALReader(clean): %v", err)
			}
			m, _, commit, err := r.PageMap(t.Context())
			if err != nil {
				t.Fatalf("PageMap(clean): %v", err)
			}
			if len(m) != frameN || commit != frameN {
				t.Fatalf("clean PageMap: len=%d commit=%d, want %d", len(m), commit, frameN)
			}

			// Corrupting WAL header or header checksum must fail header validation with io.EOF.
			for _, hdrFlip := range []struct {
				name string
				off  int
			}{
				{name: "HeaderBody", off: 12},
				{name: "HeaderChecksum", off: 28},
			} {
				t.Run(hdrFlip.name, func(t *testing.T) {
					damaged := bytes.Clone(base)
					damaged[hdrFlip.off] ^= 0x01
					if _, err := litestream.NewWALReader(bytes.NewReader(damaged), logger); !errors.Is(err, io.EOF) {
						t.Fatalf("NewWALReader(damaged %s) err=%v, want io.EOF", hdrFlip.name, err)
					}
				})
			}

			// Corrupting frame 2 (index 1) must stop PageMap after frame 1.
			frame2Off := litestream.WALHeaderSize + frameSize
			for _, frameFlip := range []struct {
				name string
				off  int
			}{
				{name: "FrameHeader", off: frame2Off + 3},
				{name: "FramePayloadStart", off: frame2Off + litestream.WALFrameHeaderSize},
				{name: "FramePayloadMiddle", off: frame2Off + litestream.WALFrameHeaderSize + pageSize/2},
				{name: "FramePayloadEnd", off: frame2Off + frameSize - 1},
				{name: "FrameChecksum", off: frame2Off + 20},
			} {
				t.Run(frameFlip.name, func(t *testing.T) {
					damaged := bytes.Clone(base)
					damaged[frameFlip.off] ^= 0x80
					r, err := litestream.NewWALReader(bytes.NewReader(damaged), logger)
					if err != nil {
						t.Fatalf("NewWALReader(%s): %v", frameFlip.name, err)
					}
					m, _, commit, err := r.PageMap(t.Context())
					if err != nil {
						t.Fatalf("PageMap(%s): %v", frameFlip.name, err)
					}
					if len(m) != 1 || commit != 1 {
						t.Fatalf("PageMap(%s): len=%d commit=%d, want 1", frameFlip.name, len(m), commit)
					}
				})
			}
		})
	}
}

func TestDB_Sync_LargeWAL(t *testing.T) {
	ctx := t.Context()
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	db.MinCheckpointPageN = 0
	db.TruncatePageN = 0
	db.CheckpointInterval = 0

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE items (id INTEGER PRIMARY KEY, payload BLOB)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	const rowCount = 2000
	if _, err := sqldb.ExecContext(ctx, `
		WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < ?)
		INSERT INTO items (payload) SELECT randomblob(3000) FROM c
	`, rowCount); err != nil {
		t.Fatal(err)
	}

	walInfo, err := os.Stat(db.WALPath())
	if err != nil {
		t.Fatal(err)
	}
	if walInfo.Size() < 4<<20 {
		t.Fatalf("expected large WAL (>= 4 MiB), got %d bytes", walInfo.Size())
	}

	if err := db.Sync(ctx); err != nil {
		t.Fatalf("db.Sync: %v", err)
	}
	if err := db.Replica.Sync(ctx); err != nil {
		t.Fatalf("replica.Sync: %v", err)
	}

	replicaDir := db.Replica.Client.(*file.ReplicaClient).Path()
	assertBackupRestoresCleanly(t, replicaDir, `SELECT COUNT(*) FROM items WHERE length(payload) = 3000`, rowCount)
}

var (
	benchChecksumSink0 uint32
	benchChecksumSink1 uint32
)

func BenchmarkWALChecksum(b *testing.B) {
	buf := make([]byte, 4096)
	for i := range buf {
		buf[i] = byte(i * 7)
	}
	for _, tc := range []struct {
		name string
		bo   binary.ByteOrder
	}{
		{name: "LittleEndian", bo: binary.LittleEndian},
		{name: "BigEndian", bo: binary.BigEndian},
	} {
		b.Run(tc.name, func(b *testing.B) {
			bo := tc.bo
			b.SetBytes(int64(len(buf)))
			b.ReportAllocs()
			for b.Loop() {
				benchChecksumSink0, benchChecksumSink1 = litestream.WALChecksum(bo, benchChecksumSink0, benchChecksumSink1, buf)
			}
		})
	}
}

func BenchmarkWALReader_PageMap(b *testing.B) {
	const (
		pageSize = 4096
		frameN   = 2048
	)
	wal := buildSyntheticWAL(binary.LittleEndian, pageSize, frameN)
	rd := bytes.NewReader(wal)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx := context.Background()

	b.SetBytes(int64(len(wal)))
	b.ReportAllocs()
	for b.Loop() {
		r, err := litestream.NewWALReader(rd, logger)
		if err != nil {
			b.Fatal(err)
		}
		m, _, _, err := r.PageMap(ctx)
		if err != nil {
			b.Fatal(err)
		}
		if len(m) != frameN {
			b.Fatalf("len(m)=%d, want %d", len(m), frameN)
		}
	}
}
