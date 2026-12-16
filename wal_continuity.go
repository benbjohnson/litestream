package litestream

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/benbjohnson/litestream/internal"
)

const (
	walContinuityChecksumVersion = 1
	walContinuityChecksumSize    = 33
	walContinuityPrefixSize      = 25
)

// encodeWALContinuityChecksum encodes WAL continuity metadata into a fixed
// 33-byte big-endian record:
//
//	[0]     version   (uint8)
//	[1:9]   txid      (uint64)
//	[9:17]  offset    (int64)
//	[17:21] salt1     (uint32)
//	[21:25] salt2     (uint32)
//	[25:29] checksum1 (uint32)
//	[29:33] checksum2 (uint32)
func encodeWALContinuityChecksum(txid uint64, offset int64, salt1, salt2, checksum1, checksum2 uint32) [walContinuityChecksumSize]byte {
	var buf [walContinuityChecksumSize]byte
	buf[0] = walContinuityChecksumVersion
	binary.BigEndian.PutUint64(buf[1:9], txid)
	binary.BigEndian.PutUint64(buf[9:17], uint64(offset))
	binary.BigEndian.PutUint32(buf[17:21], salt1)
	binary.BigEndian.PutUint32(buf[21:25], salt2)
	binary.BigEndian.PutUint32(buf[25:29], checksum1)
	binary.BigEndian.PutUint32(buf[29:33], checksum2)
	return buf
}

func (db *DB) walContinuityChecksumPath() string {
	return filepath.Join(db.LTXDir(), "wal-checksum")
}

// writeWALContinuityChecksum atomically writes checksum metadata for an LTX
// file that has already been durably published. The metadata is advisory: if
// it is missing, stale, or corrupt after a crash, verification forces a safe
// resnapshot on the next open.
func (db *DB) writeWALContinuityChecksum(txid uint64, offset int64, salt1, salt2, checksum1, checksum2 uint32) error {
	path := db.walContinuityChecksumPath()
	f, err := os.CreateTemp(filepath.Dir(path), "wal-checksum-*.tmp")
	if err != nil {
		return fmt.Errorf("create wal continuity checksum temp file: %w", err)
	}
	tmpPath := f.Name()
	defer func() {
		if f != nil {
			_ = f.Close()
		}
		_ = os.Remove(tmpPath)
	}()

	if db.fileInfo != nil {
		_ = f.Chmod(db.fileInfo.Mode().Perm())
	}
	uid, gid := internal.Fileinfo(db.fileInfo)
	_ = f.Chown(uid, gid)

	buf := encodeWALContinuityChecksum(txid, offset, salt1, salt2, checksum1, checksum2)
	if _, err := f.Write(buf[:]); err != nil {
		return fmt.Errorf("write wal continuity checksum: %w", err)
	}
	if err := f.Close(); err != nil {
		f = nil
		return fmt.Errorf("close wal continuity checksum: %w", err)
	}
	f = nil
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("rename wal continuity checksum: %w", err)
	}
	return nil
}

func (db *DB) verifyWALContinuity(ctx context.Context, txid uint64, offset int64, salt1, salt2 uint32) (bool, error) {
	cf, err := os.Open(db.walContinuityChecksumPath())
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("read wal continuity checksum: %w", err)
	}
	var raw [walContinuityChecksumSize + 1]byte
	n, err := io.ReadFull(cf, raw[:])
	_ = cf.Close()
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return false, fmt.Errorf("read wal continuity checksum: %w", err)
	}
	b := raw[:n]
	if len(b) != walContinuityChecksumSize {
		db.Logger.Debug("ignoring invalid wal continuity checksum", "size", len(b))
		return false, nil
	}
	if b[0] != walContinuityChecksumVersion {
		db.Logger.Debug("ignoring unsupported wal continuity checksum version", "version", b[0])
		return false, nil
	}
	prefix := encodeWALContinuityChecksum(txid, offset, salt1, salt2, 0, 0)
	if !bytes.Equal(b[:walContinuityPrefixSize], prefix[:walContinuityPrefixSize]) {
		return false, nil
	}

	f, err := os.Open(db.WALPath())
	if err != nil {
		return false, fmt.Errorf("open wal for continuity verification: %w", err)
	}
	defer func() { _ = f.Close() }()

	rd, err := NewWALReader(f, db.Logger.With(LogKeySubsystem, LogSubsystemWALReader))
	if err != nil {
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		return false, fmt.Errorf("create wal reader for continuity verification: %w", err)
	}
	if rd.salt1 != salt1 || rd.salt2 != salt2 || int(rd.PageSize()) != db.pageSize {
		return false, nil
	}
	frameSize := int64(rd.PageSize()) + WALFrameHeaderSize
	if offset < WALHeaderSize || (offset-WALHeaderSize)%frameSize != 0 {
		return false, nil
	}
	if offset > WALHeaderSize {
		page := make([]byte, rd.PageSize())
		for walOffset := int64(WALHeaderSize); walOffset < offset; walOffset += frameSize {
			if _, _, err := rd.ReadFrame(ctx, page); err != nil {
				if errors.Is(err, io.EOF) {
					return false, nil
				}
				return false, fmt.Errorf("read wal frame during continuity verification: %w", err)
			}
		}
	}
	checksum1, checksum2 := rd.Checksum()
	expected := encodeWALContinuityChecksum(txid, offset, salt1, salt2, checksum1, checksum2)
	return bytes.Equal(b, expected[:]), nil
}
