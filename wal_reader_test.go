package litestream_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/benbjohnson/litestream"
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

	t.Run("ExactEOFWithFullRead", func(t *testing.T) {
		b, err := os.ReadFile("testdata/wal-reader/ok/wal")
		if err != nil {
			t.Fatal(err)
		}
		// Truncate right after the first frame header so ReadAt returns (24, io.EOF).
		hdrOnlyFrame := b[:litestream.WALHeaderSize+litestream.WALFrameHeaderSize]
		r, err := litestream.NewWALReader(&eofAtEndReaderAt{data: hdrOnlyFrame}, slog.Default())
		if err != nil {
			t.Fatal(err)
		}
		m, err := r.FrameSaltsUntil(context.Background(), [2]uint32{0, 0})
		if err != nil {
			t.Fatalf("FrameSaltsUntil returned unexpected error: %v", err)
		}
		if got, want := len(m), 1; got != want {
			t.Fatalf("len(m)=%d, want %d", got, want)
		}
	})

	t.Run("IOError", func(t *testing.T) {
		b, err := os.ReadFile("testdata/wal-reader/ok/wal")
		if err != nil {
			t.Fatal(err)
		}
		errDisk := errors.New("simulated disk read error")
		r, err := litestream.NewWALReader(&failAtOffsetReaderAt{
			data:       b,
			failOffset: litestream.WALHeaderSize,
			err:        errDisk,
		}, slog.Default())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.FrameSaltsUntil(context.Background(), [2]uint32{0, 0}); !errors.Is(err, errDisk) {
			t.Fatalf("FrameSaltsUntil err=%v, want %v", err, errDisk)
		}
	})

	t.Run("ContextCanceled", func(t *testing.T) {
		b, err := os.ReadFile("testdata/wal-reader/frame-salts/wal")
		if err != nil {
			t.Fatal(err)
		}
		r, err := litestream.NewWALReader(bytes.NewReader(b), slog.Default())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := r.FrameSaltsUntil(ctx, [2]uint32{0, 0}); !errors.Is(err, context.Canceled) {
			t.Fatalf("FrameSaltsUntil err=%v, want %v", err, context.Canceled)
		}
	})
}

func TestWALReader_ReadAtContractAndPageSize(t *testing.T) {
	t.Run("HeaderExactEOFWithFullRead", func(t *testing.T) {
		b, err := os.ReadFile("testdata/wal-reader/ok/wal")
		if err != nil {
			t.Fatal(err)
		}
		r, err := litestream.NewWALReader(&eofAtEndReaderAt{data: b[:litestream.WALHeaderSize]}, slog.Default())
		if err != nil {
			t.Fatalf("NewWALReader failed on exact-EOF 32-byte header: %v", err)
		}
		if got, want := r.PageSize(), uint32(4096); got != want {
			t.Fatalf("PageSize()=%d, want %d", got, want)
		}
	})

	t.Run("LastFrameExactEOFWithFullRead", func(t *testing.T) {
		b, err := os.ReadFile("testdata/wal-reader/ok/wal")
		if err != nil {
			t.Fatal(err)
		}
		r, err := litestream.NewWALReader(&eofAtEndReaderAt{data: b}, slog.Default())
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, r.PageSize())
		frames := 0
		for {
			_, _, err := r.ReadFrame(context.Background(), buf)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("frame %d unexpected error: %v", frames+1, err)
			}
			frames++
		}
		if got, want := frames, 3; got != want {
			t.Fatalf("read %d frames, want %d (final frame dropped on n==len(p) with io.EOF)", got, want)
		}
	})

	t.Run("PropagatesIOErrors", func(t *testing.T) {
		b, err := os.ReadFile("testdata/wal-reader/ok/wal")
		if err != nil {
			t.Fatal(err)
		}
		errDisk := errors.New("simulated EIO")

		// Header I/O error must not be disguised as io.EOF.
		if _, err := litestream.NewWALReader(&failAtOffsetReaderAt{
			data:       b,
			failOffset: 0,
			err:        errDisk,
		}, slog.Default()); !errors.Is(err, errDisk) {
			t.Fatalf("header read err=%v, want %v", err, errDisk)
		}

		// Frame header I/O error must not be disguised as io.EOF.
		r, err := litestream.NewWALReader(&failAtOffsetReaderAt{
			data:       b,
			failOffset: litestream.WALHeaderSize,
			err:        errDisk,
		}, slog.Default())
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := r.ReadFrame(context.Background(), make([]byte, r.PageSize())); !errors.Is(err, errDisk) {
			t.Fatalf("frame header read err=%v, want %v", err, errDisk)
		}

		// Frame page data I/O error must not be disguised as io.EOF.
		r, err = litestream.NewWALReader(&failAtOffsetReaderAt{
			data:       b,
			failOffset: litestream.WALHeaderSize + litestream.WALFrameHeaderSize,
			err:        errDisk,
		}, slog.Default())
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := r.ReadFrame(context.Background(), make([]byte, r.PageSize())); !errors.Is(err, errDisk) {
			t.Fatalf("frame data read err=%v, want %v", err, errDisk)
		}
	})

	t.Run("PageSizeValidation", func(t *testing.T) {
		makeHeader := func(pageSize uint32) []byte {
			hdr := make([]byte, litestream.WALHeaderSize)
			binary.BigEndian.PutUint32(hdr[0:4], 0x377f0683) // big-endian checksum magic
			binary.BigEndian.PutUint32(hdr[4:8], 3007000)    // SQLite WAL version
			binary.BigEndian.PutUint32(hdr[8:12], pageSize)
			c0, c1 := litestream.WALChecksum(binary.BigEndian, 0, 0, hdr[:24])
			binary.BigEndian.PutUint32(hdr[24:28], c0)
			binary.BigEndian.PutUint32(hdr[28:32], c1)
			return hdr
		}

		for _, invalid := range []uint32{0, 7, 256, 4095, 65535, 131072, 0xffffffe8} {
			_, err := litestream.NewWALReader(bytes.NewReader(makeHeader(invalid)), slog.Default())
			if err == nil || !strings.Contains(err.Error(), "invalid wal page size") {
				t.Fatalf("pageSize=%d: err=%v, want invalid wal page size error", invalid, err)
			}
		}

		for _, valid := range []uint32{512, 1024, 4096, 65536} {
			r, err := litestream.NewWALReader(bytes.NewReader(makeHeader(valid)), slog.Default())
			if err != nil {
				t.Fatalf("pageSize=%d: unexpected err=%v", valid, err)
			}
			if r.PageSize() != valid {
				t.Fatalf("PageSize()=%d, want %d", r.PageSize(), valid)
			}
		}
	})
}

// eofAtEndReaderAt implements io.ReaderAt returning (len(p), io.EOF) when a read
// reaches exact end-of-input, which is explicitly allowed by the io.ReaderAt contract.
type eofAtEndReaderAt struct {
	data []byte
}

func (r *eofAtEndReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off >= int64(len(r.data)) {
		return 0, io.EOF
	}
	n := copy(p, r.data[off:])
	if off+int64(n) >= int64(len(r.data)) {
		return n, io.EOF
	}
	return n, nil
}

// failAtOffsetReaderAt returns a non-EOF I/O error with partial/zero bytes at failOffset.
type failAtOffsetReaderAt struct {
	data       []byte
	failOffset int64
	err        error
}

func (r *failAtOffsetReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off >= r.failOffset {
		return 0, r.err
	}
	n := copy(p, r.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}
