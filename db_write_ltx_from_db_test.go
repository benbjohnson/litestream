package litestream

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/superfly/ltx"
)

type countingReaderAt struct {
	r         io.ReaderAt
	calls     atomic.Int64
	bytesRead atomic.Int64
}

func (c *countingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.calls.Add(1)
	n, err := c.r.ReadAt(p, off)
	c.bytesRead.Add(int64(n))
	return n, err
}

// syntheticDBReaderAt generates deterministic page content on the fly without
// allocating a >1 GiB backing buffer, and fails if the lock page byte range is
// ever read.
type syntheticDBReaderAt struct {
	pageSize int
	lockPgno uint32
	lockHit  atomic.Bool
}

func (s *syntheticDBReaderAt) ReadAt(p []byte, off int64) (int, error) {
	lockStart := int64(s.lockPgno-1) * int64(s.pageSize)
	lockEnd := lockStart + int64(s.pageSize)
	if off < lockEnd && off+int64(len(p)) > lockStart {
		s.lockHit.Store(true)
		return 0, fmt.Errorf("read overlapped lock page %d (off=%d len=%d)", s.lockPgno, off, len(p))
	}
	if off%int64(s.pageSize) != 0 || len(p)%s.pageSize != 0 {
		return 0, fmt.Errorf("unaligned read off=%d len=%d", off, len(p))
	}
	startPgno := uint32(off/int64(s.pageSize)) + 1
	pages := len(p) / s.pageSize
	for i := range pages {
		pgno := startPgno + uint32(i)
		page := p[i*s.pageSize : (i+1)*s.pageSize]
		clear(page)
		binary.BigEndian.PutUint32(page[0:4], pgno)
		page[4] = 'D'
	}
	return len(p), nil
}

type funcReaderAt func(p []byte, off int64) (int, error)

func (f funcReaderAt) ReadAt(p []byte, off int64) (int, error) {
	return f(p, off)
}

type cancelingEncoder struct {
	inner       ltxPageEncoder
	cancelAfter int
	cancel      context.CancelCauseFunc
	cause       error
	count       int
}

func (e *cancelingEncoder) Header() ltx.Header {
	return e.inner.Header()
}

func (e *cancelingEncoder) EncodePage(hdr ltx.PageHeader, data []byte) error {
	e.count++
	if err := e.inner.EncodePage(hdr, data); err != nil {
		return err
	}
	if e.count == e.cancelAfter {
		e.cancel(e.cause)
	}
	return nil
}

func makePageBytes(pageSize int, pgno uint32, source byte) []byte {
	b := make([]byte, pageSize)
	binary.BigEndian.PutUint32(b[0:4], pgno)
	b[4] = source
	b[pageSize-1] = byte(pgno)
	return b
}

func buildDBAndWALBytes(pageSize int, dbPages, commit uint32, walPred func(pgno uint32) bool) ([]byte, []byte, map[uint32]int64) {
	dbBytes := make([]byte, int(dbPages)*pageSize)
	for pgno := uint32(1); pgno <= dbPages; pgno++ {
		copy(dbBytes[int(pgno-1)*pageSize:], makePageBytes(pageSize, pgno, 'D'))
	}

	var walBuf bytes.Buffer
	walBuf.Write(make([]byte, WALHeaderSize))
	pageMap := make(map[uint32]int64)
	lockPgno := ltx.LockPgno(uint32(pageSize))
	for pgno := uint32(1); pgno <= commit; pgno++ {
		if pgno == lockPgno {
			continue
		}
		if walPred != nil && walPred(pgno) {
			off := int64(walBuf.Len())
			var frameHdr [WALFrameHeaderSize]byte
			binary.BigEndian.PutUint32(frameHdr[0:4], pgno)
			walBuf.Write(frameHdr[:])
			walBuf.Write(makePageBytes(pageSize, pgno, 'W'))
			pageMap[pgno] = off
		}
	}
	return dbBytes, walBuf.Bytes(), pageMap
}

func encodeWithWriteLTXFromDB(t *testing.T, db *DB, dbFile, walFile io.ReaderAt, commit uint32, pageMap map[uint32]int64) ([]byte, error) {
	t.Helper()
	var out bytes.Buffer
	enc, err := ltx.NewEncoder(&out)
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.EncodeHeader(ltx.Header{
		Version:  ltx.Version,
		Flags:    ltx.HeaderFlagNoChecksum,
		PageSize: uint32(db.pageSize),
		Commit:   commit,
		MinTXID:  1,
		MaxTXID:  1,
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.writeLTXFromDB(t.Context(), enc, dbFile, walFile, commit, pageMap); err != nil {
		return nil, err
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes(), nil
}

func verifyLTXPages(t *testing.T, ltxBytes []byte, pageSize int, commit uint32, pageMap map[uint32]int64) {
	t.Helper()
	dec := ltx.NewDecoder(bytes.NewReader(ltxBytes))
	if err := dec.DecodeHeader(); err != nil {
		t.Fatal(err)
	}
	lockPgno := ltx.LockPgno(uint32(pageSize))
	buf := make([]byte, pageSize)
	for pgno := uint32(1); pgno <= commit; pgno++ {
		if pgno == lockPgno {
			continue
		}
		var hdr ltx.PageHeader
		if err := dec.DecodePage(&hdr, buf); err != nil {
			t.Fatalf("decode page %d: %v", pgno, err)
		}
		if hdr.Pgno != pgno {
			t.Fatalf("decoded pgno=%d, want %d", hdr.Pgno, pgno)
		}
		wantSrc := byte('D')
		if _, ok := pageMap[pgno]; ok {
			wantSrc = 'W'
		}
		want := makePageBytes(pageSize, pgno, wantSrc)
		if !bytes.Equal(buf, want) {
			t.Fatalf("page %d mismatch: got src=%q pgno=%d, want src=%q pgno=%d",
				pgno, buf[4], binary.BigEndian.Uint32(buf[0:4]), wantSrc, pgno)
		}
	}
	var hdr ltx.PageHeader
	if err := dec.DecodePage(&hdr, buf); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF after commit=%d, got err=%v pgno=%d", commit, err, hdr.Pgno)
	}
}

func TestDB_WriteLTXFromDB_BatchReadsAndOverlays(t *testing.T) {
	tests := []struct {
		name           string
		pageSize       int
		commit         uint32
		walPred        func(uint32) bool
		wantMaxDBReads int64
	}{
		{
			name:           "4KB_checkpointed_4MiB",
			pageSize:       4096,
			commit:         1024, // 4 MiB -> 4 batches of 1 MiB
			wantMaxDBReads: 4,
		},
		{
			name:           "512B_checkpointed_2MiB",
			pageSize:       512,
			commit:         4096, // 2 MiB -> 2 batches of 1 MiB
			wantMaxDBReads: 2,
		},
		{
			name:           "1KB_checkpointed_2MiB",
			pageSize:       1024,
			commit:         2048, // 2 MiB -> 2 batches of 1 MiB
			wantMaxDBReads: 2,
		},
		{
			name:           "8KB_checkpointed_2MiB",
			pageSize:       8192,
			commit:         256, // 2 MiB -> 2 batches of 1 MiB
			wantMaxDBReads: 2,
		},
		{
			name:           "16KB_checkpointed_2MiB",
			pageSize:       16384,
			commit:         128, // 2 MiB -> 2 batches of 1 MiB
			wantMaxDBReads: 2,
		},
		{
			name:           "32KB_checkpointed_2MiB",
			pageSize:       32768,
			commit:         64, // 2 MiB -> 2 batches of 1 MiB
			wantMaxDBReads: 2,
		},
		{
			name:           "64KB_checkpointed_2MiB",
			pageSize:       65536,
			commit:         32, // 2 MiB -> 2 batches of 1 MiB
			wantMaxDBReads: 2,
		},
		{
			name:           "4KB_small_3pages",
			pageSize:       4096,
			commit:         3,
			wantMaxDBReads: 1,
		},
		{
			name:           "4KB_sparse_wal_1pct",
			pageSize:       4096,
			commit:         1000,
			walPred:        func(pgno uint32) bool { return pgno%100 == 0 },
			wantMaxDBReads: 10, // 10 runs of 99 pages
		},
		{
			name:           "4KB_moderate_wal_10pct",
			pageSize:       4096,
			commit:         500,
			walPred:        func(pgno uint32) bool { return pgno%10 == 0 },
			wantMaxDBReads: 50, // 50 runs of 9 pages
		},
		{
			name:           "4KB_alternating_wal_50pct",
			pageSize:       4096,
			commit:         200,
			walPred:        func(pgno uint32) bool { return pgno%2 == 0 },
			wantMaxDBReads: 100, // 100 single-page DB runs, 0 wasted bytes
		},
		{
			name:           "4KB_dense_wal_90pct",
			pageSize:       4096,
			commit:         200,
			walPred:        func(pgno uint32) bool { return pgno%10 != 0 },
			wantMaxDBReads: 20, // 20 single-page DB runs, 0 wasted bytes
		},
		{
			name:           "4KB_all_wal_100pct",
			pageSize:       4096,
			commit:         200,
			walPred:        func(uint32) bool { return true },
			wantMaxDBReads: 0, // 0 DB reads when all pages come from WAL
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dbBytes, walBytes, pageMap := buildDBAndWALBytes(tc.pageSize, tc.commit, tc.commit, tc.walPred)
			dbReader := &countingReaderAt{r: bytes.NewReader(dbBytes)}
			walReader := &countingReaderAt{r: bytes.NewReader(walBytes)}

			db := NewDB(filepath.Join(t.TempDir(), "db"))
			db.pageSize = tc.pageSize
			db.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))

			ltxBytes, err := encodeWithWriteLTXFromDB(t, db, dbReader, walReader, tc.commit, pageMap)
			if err != nil {
				t.Fatalf("writeLTXFromDB: %v", err)
			}

			verifyLTXPages(t, ltxBytes, tc.pageSize, tc.commit, pageMap)

			if got := dbReader.calls.Load(); got > tc.wantMaxDBReads {
				t.Errorf("db ReadAt calls=%d, want <= %d", got, tc.wantMaxDBReads)
			}
			wantDBBytes := int64(int(tc.commit)-len(pageMap)) * int64(tc.pageSize)
			if got := dbReader.bytesRead.Load(); got != wantDBBytes {
				t.Errorf("db bytesRead=%d, want %d (must not read WAL-overlaid pages from DB)", got, wantDBBytes)
			}
			if got := walReader.calls.Load(); got != int64(len(pageMap)) {
				t.Errorf("wal ReadAt calls=%d, want %d", got, len(pageMap))
			}
		})
	}
}

func TestDB_WriteLTXFromDB_WALGrowthBeyondDBFile(t *testing.T) {
	const pageSize = 4096
	const dbPages = uint32(10)
	const commit = uint32(25)

	dbBytes, walBytes, pageMap := buildDBAndWALBytes(pageSize, dbPages, commit, func(pgno uint32) bool {
		return pgno > dbPages || pgno == 3
	})
	dbReader := &countingReaderAt{r: bytes.NewReader(dbBytes)}
	walReader := &countingReaderAt{r: bytes.NewReader(walBytes)}

	db := NewDB(filepath.Join(t.TempDir(), "db"))
	db.pageSize = pageSize
	db.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))

	ltxBytes, err := encodeWithWriteLTXFromDB(t, db, dbReader, walReader, commit, pageMap)
	if err != nil {
		t.Fatalf("writeLTXFromDB: %v", err)
	}
	verifyLTXPages(t, ltxBytes, pageSize, commit, pageMap)

	// DB pages are [1..2] and [4..10] -> 2 batched ReadAt calls, 9 pages total.
	if got := dbReader.calls.Load(); got != 2 {
		t.Errorf("db ReadAt calls=%d, want 2", got)
	}
	if got := dbReader.bytesRead.Load(); got != 9*pageSize {
		t.Errorf("db bytesRead=%d, want %d", got, 9*pageSize)
	}
}

type lockPageVerifyEncoder struct {
	hdr      ltx.Header
	lockPgno uint32
	pageMap  map[uint32]int64
	lastPgno uint32
	count    uint32
	t        *testing.T
}

func (e *lockPageVerifyEncoder) Header() ltx.Header { return e.hdr }

func (e *lockPageVerifyEncoder) EncodePage(hdr ltx.PageHeader, data []byte) error {
	if hdr.Pgno == e.lockPgno {
		e.t.Fatalf("lock page %d was encoded into LTX", e.lockPgno)
	}
	wantPgno := e.lastPgno + 1
	if wantPgno == e.lockPgno {
		wantPgno++
	}
	if hdr.Pgno != wantPgno {
		e.t.Fatalf("encoded pgno=%d, want %d", hdr.Pgno, wantPgno)
	}
	if gotPgno := binary.BigEndian.Uint32(data[0:4]); gotPgno != hdr.Pgno {
		e.t.Fatalf("page %d payload pgno=%d", hdr.Pgno, gotPgno)
	}
	wantSrc := byte('D')
	if _, ok := e.pageMap[hdr.Pgno]; ok {
		wantSrc = 'W'
	}
	if data[4] != wantSrc {
		e.t.Fatalf("page %d source=%q, want %q", hdr.Pgno, data[4], wantSrc)
	}
	e.lastPgno = hdr.Pgno
	e.count++
	return nil
}

func TestDB_WriteLTXFromDB_SkipsLockPage(t *testing.T) {
	const pageSize = 65536
	lockPgno := ltx.LockPgno(pageSize) // 16385 (at 0x40000000)

	for _, tc := range []struct {
		name     string
		commit   uint32
		walPages []uint32
	}{
		{
			name:   "DBOnlySpanningLockPage",
			commit: lockPgno + 5,
		},
		{
			name:   "CommitAtLockPage",
			commit: lockPgno,
		},
		{
			name:     "WALAdjacentToLockPage",
			commit:   lockPgno + 5,
			walPages: []uint32{lockPgno - 1, lockPgno + 1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synth := &syntheticDBReaderAt{pageSize: pageSize, lockPgno: lockPgno}
			dbReader := &countingReaderAt{r: synth}

			var walBuf bytes.Buffer
			walBuf.Write(make([]byte, WALHeaderSize))
			pageMap := make(map[uint32]int64)
			for _, pgno := range tc.walPages {
				off := int64(walBuf.Len())
				var frameHdr [WALFrameHeaderSize]byte
				binary.BigEndian.PutUint32(frameHdr[0:4], pgno)
				walBuf.Write(frameHdr[:])
				page := make([]byte, pageSize)
				binary.BigEndian.PutUint32(page[0:4], pgno)
				page[4] = 'W'
				walBuf.Write(page)
				pageMap[pgno] = off
			}

			db := NewDB(filepath.Join(t.TempDir(), "db"))
			db.pageSize = pageSize
			db.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))

			enc := &lockPageVerifyEncoder{
				hdr: ltx.Header{
					Version:  ltx.Version,
					Flags:    ltx.HeaderFlagNoChecksum,
					PageSize: pageSize,
					Commit:   tc.commit,
					MinTXID:  1,
					MaxTXID:  1,
				},
				lockPgno: lockPgno,
				pageMap:  pageMap,
				t:        t,
			}
			if err := db.writeLTXFromDB(t.Context(), enc, dbReader, bytes.NewReader(walBuf.Bytes()), tc.commit, pageMap); err != nil {
				t.Fatalf("writeLTXFromDB: %v", err)
			}

			if synth.lockHit.Load() {
				t.Fatalf("dbFile.ReadAt overlapped lock page %d", lockPgno)
			}

			wantCount := tc.commit - 1 // lockPgno is always <= tc.commit here
			if enc.count != wantCount {
				t.Fatalf("encoded page count=%d, want %d", enc.count, wantCount)
			}

			// At 64 KiB pages, 1 MiB batch = 16 pages/read -> ~1025 reads instead of 16384+.
			if got := dbReader.calls.Load(); got > 1100 {
				t.Errorf("db ReadAt calls=%d, expected batched reads <= 1100", got)
			}
		})
	}
}

func TestDB_WriteLTXFromDB_Cancellation(t *testing.T) {
	const pageSize = 4096
	const commit = uint32(100)
	dbBytes, walBytes, pageMap := buildDBAndWALBytes(pageSize, commit, commit, nil)

	db := NewDB(filepath.Join(t.TempDir(), "db"))
	db.pageSize = pageSize
	db.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))

	t.Run("AlreadyCanceled", func(t *testing.T) {
		dbReader := &countingReaderAt{r: bytes.NewReader(dbBytes)}
		enc, err := ltx.NewEncoder(io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		if err := enc.EncodeHeader(ltx.Header{
			Version:  ltx.Version,
			Flags:    ltx.HeaderFlagNoChecksum,
			PageSize: pageSize,
			Commit:   commit,
			MinTXID:  1,
			MaxTXID:  1,
		}); err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		err = db.writeLTXFromDB(ctx, enc, dbReader, bytes.NewReader(walBytes), commit, pageMap)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err=%v, want context.Canceled", err)
		}
		if got := dbReader.calls.Load(); got != 0 {
			t.Fatalf("db ReadAt calls=%d, want 0 when already canceled", got)
		}
	})

	t.Run("CanceledMidBatch", func(t *testing.T) {
		enc, err := ltx.NewEncoder(io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		if err := enc.EncodeHeader(ltx.Header{
			Version:  ltx.Version,
			Flags:    ltx.HeaderFlagNoChecksum,
			PageSize: pageSize,
			Commit:   commit,
			MinTXID:  1,
			MaxTXID:  1,
		}); err != nil {
			t.Fatal(err)
		}

		wantCause := errors.New("stop mid batch")
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)

		ce := &cancelingEncoder{
			inner:       enc,
			cancelAfter: 3,
			cancel:      cancel,
			cause:       wantCause,
		}
		err = db.writeLTXFromDB(ctx, ce, bytes.NewReader(dbBytes), bytes.NewReader(walBytes), commit, pageMap)
		if !errors.Is(err, wantCause) {
			t.Fatalf("err=%v, want %v", err, wantCause)
		}
		if ce.count != 3 {
			t.Fatalf("encoded %d pages, want 3 before stopping", ce.count)
		}
	})
}

func TestDB_WriteLTXFromDB_MissingBytesAndErrors(t *testing.T) {
	const pageSize = 4096

	db := NewDB(filepath.Join(t.TempDir(), "db"))
	db.pageSize = pageSize
	db.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))

	t.Run("TruncatedDBMidBatch", func(t *testing.T) {
		// DB only has 5 pages, but commit claims 10.
		dbBytes, walBytes, pageMap := buildDBAndWALBytes(pageSize, 5, 10, nil)
		_, err := encodeWithWriteLTXFromDB(t, db, bytes.NewReader(dbBytes), bytes.NewReader(walBytes), 10, pageMap)
		if !errors.Is(err, io.EOF) {
			t.Fatalf("err=%v, want io.EOF", err)
		}
	})

	t.Run("TruncatedDBSinglePage", func(t *testing.T) {
		dbBytes := make([]byte, pageSize/2)
		_, err := encodeWithWriteLTXFromDB(t, db, bytes.NewReader(dbBytes), bytes.NewReader(nil), 1, nil)
		if !errors.Is(err, io.EOF) {
			t.Fatalf("err=%v, want io.EOF", err)
		}
	})

	t.Run("ShortReadWithoutError", func(t *testing.T) {
		shortReader := funcReaderAt(func(p []byte, off int64) (int, error) {
			return len(p) - 1, nil
		})
		_, err := encodeWithWriteLTXFromDB(t, db, shortReader, bytes.NewReader(nil), 4, nil)
		if err == nil {
			t.Fatal("expected error on short read, got nil")
		}
	})

	t.Run("FullReadWithEOF", func(t *testing.T) {
		// Per io.ReaderAt docs, ReadAt may return (len(p), io.EOF) at exact end of input.
		dbBytes, walBytes, pageMap := buildDBAndWALBytes(pageSize, 4, 4, nil)
		eofAtEnd := funcReaderAt(func(p []byte, off int64) (int, error) {
			n, err := bytes.NewReader(dbBytes).ReadAt(p, off)
			if err == nil && off+int64(n) == int64(len(dbBytes)) {
				return n, io.EOF
			}
			return n, err
		})
		ltxBytes, err := encodeWithWriteLTXFromDB(t, db, eofAtEnd, bytes.NewReader(walBytes), 4, pageMap)
		if err != nil {
			t.Fatalf("unexpected error when ReadAt returns (len(p), io.EOF): %v", err)
		}
		verifyLTXPages(t, ltxBytes, pageSize, 4, pageMap)
	})

	t.Run("NonEOFErrorEvenWithFullCount", func(t *testing.T) {
		ioErr := errors.New("disk I/O error")
		errReader := funcReaderAt(func(p []byte, off int64) (int, error) {
			return len(p), ioErr
		})
		_, err := encodeWithWriteLTXFromDB(t, db, errReader, bytes.NewReader(nil), 4, nil)
		if !errors.Is(err, ioErr) {
			t.Fatalf("err=%v, want %v", err, ioErr)
		}
	})

	t.Run("TruncatedWAL", func(t *testing.T) {
		dbBytes, walBytes, pageMap := buildDBAndWALBytes(pageSize, 4, 4, func(pgno uint32) bool { return pgno == 2 })
		walBytes = walBytes[:len(walBytes)-10] // truncate last WAL page
		_, err := encodeWithWriteLTXFromDB(t, db, bytes.NewReader(dbBytes), bytes.NewReader(walBytes), 4, pageMap)
		if !errors.Is(err, io.EOF) {
			t.Fatalf("err=%v, want io.EOF", err)
		}
	})
}

func inWAL(pgno uint32, walPercent int) bool {
	switch walPercent {
	case 0:
		return false
	case 1:
		return pgno%100 == 0
	case 10:
		return pgno%10 == 0
	case 50:
		return pgno%2 == 0
	case 90:
		return pgno%10 != 0
	case 100:
		return true
	default:
		return int((pgno-1)%100) < walPercent
	}
}

func createBenchDBAndWAL(tb testing.TB, pageSize int, commit uint32, walPercent int) (*os.File, *os.File, map[uint32]int64) {
	tb.Helper()
	dir := tb.TempDir()

	dbPath := filepath.Join(dir, "db")
	dbFile, err := os.Create(dbPath)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = dbFile.Close() })

	// Populate DB file in 1 MiB chunks for fast setup.
	chunk := make([]byte, min(1<<20, int(commit)*pageSize))
	for i := range chunk {
		chunk[i] = byte(i*31 + 7)
	}
	totalBytes := int64(commit) * int64(pageSize)
	for written := int64(0); written < totalBytes; {
		n := min(int64(len(chunk)), totalBytes-written)
		if _, err := dbFile.Write(chunk[:n]); err != nil {
			tb.Fatal(err)
		}
		written += n
	}

	walPath := filepath.Join(dir, "db-wal")
	walFile, err := os.Create(walPath)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = walFile.Close() })

	pageMap := make(map[uint32]int64)
	if walPercent > 0 {
		// Write WAL header.
		hdr := make([]byte, WALHeaderSize)
		if _, err := walFile.Write(hdr); err != nil {
			tb.Fatal(err)
		}

		bw := bufio.NewWriterSize(walFile, 1<<20)
		frame := make([]byte, WALFrameHeaderSize+pageSize)
		for i := WALFrameHeaderSize; i < len(frame); i++ {
			frame[i] = 0xA5
		}

		offset := int64(WALHeaderSize)
		lockPgno := ltx.LockPgno(uint32(pageSize))
		for pgno := uint32(1); pgno <= commit; pgno++ {
			if pgno == lockPgno {
				continue
			}
			// Deterministic scattered distribution of WAL pages.
			if inWAL(pgno, walPercent) {
				binary.BigEndian.PutUint32(frame[0:4], pgno)
				if _, err := bw.Write(frame); err != nil {
					tb.Fatal(err)
				}
				pageMap[pgno] = offset
				offset += int64(len(frame))
			}
		}
		if err := bw.Flush(); err != nil {
			tb.Fatal(err)
		}
	}

	return dbFile, walFile, pageMap
}

func BenchmarkDB_WriteLTXFromDB(b *testing.B) {
	cases := []struct {
		name       string
		pageSize   int
		sizeBytes  int64
		walPercent int
	}{
		{name: "32MiB_4KB_wal0", pageSize: 4096, sizeBytes: 32 << 20, walPercent: 0},
		{name: "32MiB_4KB_wal1", pageSize: 4096, sizeBytes: 32 << 20, walPercent: 1},
		{name: "32MiB_4KB_wal10", pageSize: 4096, sizeBytes: 32 << 20, walPercent: 10},
		{name: "32MiB_4KB_wal50", pageSize: 4096, sizeBytes: 32 << 20, walPercent: 50},
		{name: "32MiB_4KB_wal90", pageSize: 4096, sizeBytes: 32 << 20, walPercent: 90},
		{name: "32MiB_4KB_wal100", pageSize: 4096, sizeBytes: 32 << 20, walPercent: 100},
		{name: "32MiB_1KB_wal0", pageSize: 1024, sizeBytes: 32 << 20, walPercent: 0},
		{name: "32MiB_16KB_wal0", pageSize: 16384, sizeBytes: 32 << 20, walPercent: 0},
		{name: "32MiB_64KB_wal0", pageSize: 65536, sizeBytes: 32 << 20, walPercent: 0},
		{name: "216MiB_4KB_wal0", pageSize: 4096, sizeBytes: 216 << 20, walPercent: 0},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			commit := uint32(tc.sizeBytes / int64(tc.pageSize))
			dbFile, walFile, pageMap := createBenchDBAndWAL(b, tc.pageSize, commit, tc.walPercent)

			db := NewDB(filepath.Join(b.TempDir(), "db"))
			db.pageSize = tc.pageSize
			db.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))

			ctx := context.Background()
			b.SetBytes(tc.sizeBytes)
			b.ReportAllocs()
			b.ResetTimer()

			for b.Loop() {
				enc, err := ltx.NewEncoder(io.Discard)
				if err != nil {
					b.Fatal(err)
				}
				if err := enc.EncodeHeader(ltx.Header{
					Version:  ltx.Version,
					Flags:    ltx.HeaderFlagNoChecksum,
					PageSize: uint32(tc.pageSize),
					Commit:   commit,
					MinTXID:  1,
					MaxTXID:  1,
				}); err != nil {
					b.Fatal(err)
				}
				if err := db.writeLTXFromDB(ctx, enc, dbFile, walFile, commit, pageMap); err != nil {
					b.Fatal(err)
				}
				if err := enc.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
