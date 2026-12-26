package litestream_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"syscall"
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
