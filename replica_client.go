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

	"github.com/superfly/ltx"
)

var ErrStopIter = errors.New("stop iterator")

// ReplicaClient represents client to connect to a Replica.
type ReplicaClient interface {
	// Type returns the type of client.
	Type() string

	// Init initializes the replica client connection.
	// This may establish connections, validate configuration, etc.
	// Implementations should be idempotent (no-op if already initialized).
	Init(ctx context.Context) error

	// LTXFiles returns an iterator of all LTX files on the replica for a given level.
	// If seek is specified, the iterator start from the given TXID or the next available if not found.
	// If useMetadata is true, the iterator fetches accurate timestamps from metadata for timestamp-based restore.
	// When false, the iterator uses fast timestamps (LastModified/Created/ModTime) for normal operations.
	LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error)

	// OpenLTXFile returns a reader that contains an LTX file at a given TXID.
	// If seek is specified, the reader will start at the given offset.
	// Returns an os.ErrNotFound error if the LTX file does not exist.
	OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error)

	// WriteLTXFile writes an LTX file to the replica.
	// Returns metadata for the written file.
	WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error)

	// DeleteLTXFiles deletes one or more LTX files.
	DeleteLTXFiles(ctx context.Context, a []*ltx.FileInfo) error

	// DeleteAll deletes all files.
	DeleteAll(ctx context.Context) error

	// SetLogger sets the logger for the client.
	SetLogger(logger *slog.Logger)
}

// FindLTXFiles returns a list of files that match filter.
// The useMetadata parameter is passed through to LTXFiles to control whether accurate timestamps
// are fetched from metadata. When true (timestamp-based restore), accurate timestamps are required.
// When false (normal operations), fast timestamps are sufficient.
func FindLTXFiles(ctx context.Context, client ReplicaClient, level int, useMetadata bool, filter func(*ltx.FileInfo) (bool, error)) ([]*ltx.FileInfo, error) {
	itr, err := client.LTXFiles(ctx, level, 0, useMetadata)
	if err != nil {
		return nil, err
	}
	defer func() { _ = itr.Close() }()

	var a []*ltx.FileInfo
	for itr.Next() {
		item := itr.Item()

		match, err := filter(item)
		if match {
			a = append(a, item)
		}

		if errors.Is(err, ErrStopIter) {
			break
		} else if err != nil {
			return a, err
		}
	}

	if err := itr.Close(); err != nil {
		return nil, err
	}
	return a, nil
}

// DefaultEstimatedPageIndexSize is size that is first fetched when fetching the page index.
// If the fetch was smaller than the actual page index, another call is made to fetch the rest.
const DefaultEstimatedPageIndexSize = 32 * 1024 // 32KB

func FetchPageIndex(ctx context.Context, client ReplicaClient, info *ltx.FileInfo) (map[uint32]ltx.PageIndexElem, error) {
	rc, _, _, err := fetchPageIndexData(ctx, client, info, false)
	if err != nil {
		return nil, err
	}
	defer rc.Close()

	return ltx.DecodePageIndex(bufio.NewReader(rc), info.Level, info.MinTXID, info.MaxTXID)
}

// fetchPageIndexAndHeader reads the page index and LTX header for info.
// When the initial tail fetch covers the entire object from offset 0, the header is decoded
// directly from those bytes without issuing a second OpenLTXFile call. Larger files, short
// reads, and large-index fallbacks fetch the header separately.
func fetchPageIndexAndHeader(ctx context.Context, client ReplicaClient, info *ltx.FileInfo) (map[uint32]ltx.PageIndexElem, ltx.Header, error) {
	rc, hdr, hasHeader, err := fetchPageIndexData(ctx, client, info, true)
	if err != nil {
		return nil, ltx.Header{}, fmt.Errorf("fetch page index: %w", err)
	}
	defer rc.Close()

	idx, err := ltx.DecodePageIndex(bufio.NewReader(rc), info.Level, info.MinTXID, info.MaxTXID)
	if err != nil {
		return nil, ltx.Header{}, fmt.Errorf("fetch page index: %w", err)
	}

	if !hasHeader {
		hdr, err = FetchLTXHeader(ctx, client, info)
		if err != nil {
			return nil, ltx.Header{}, fmt.Errorf("fetch header: %w", err)
		}
	}
	if err := hdr.Validate(); err != nil {
		return nil, ltx.Header{}, fmt.Errorf("validate header: %w", err)
	}

	return idx, hdr, nil
}

// FetchLTXHeader reads & returns the LTX header for the given file info.
func FetchLTXHeader(ctx context.Context, client ReplicaClient, info *ltx.FileInfo) (ltx.Header, error) {
	rc, err := client.OpenLTXFile(ctx, info.Level, info.MinTXID, info.MaxTXID, 0, ltx.HeaderSize)
	if err != nil {
		return ltx.Header{}, fmt.Errorf("open ltx file: %w", err)
	}
	defer rc.Close()
	hdr, _, err := ltx.PeekHeader(rc)
	if err != nil {
		return ltx.Header{}, fmt.Errorf("peek header: %w", err)
	}
	return hdr, nil
}

// fetchPageIndexData fetches a chunk of the end of the file to get the page index.
// If the fetch was smaller than the actual page index, another call is made to fetch the rest.
// When wantHeader is true and the initial fetch covers the entire object from offset 0, it also
// decodes and returns the LTX header from those bytes with hasHeader=true.
func fetchPageIndexData(ctx context.Context, client ReplicaClient, info *ltx.FileInfo, wantHeader bool) (io.ReadCloser, ltx.Header, bool, error) {
	// Fetch the end of the file to get the page index.
	offset := max(info.Size-DefaultEstimatedPageIndexSize, 0)

	f, err := client.OpenLTXFile(ctx, info.Level, info.MinTXID, info.MaxTXID, offset, 0)
	if err != nil {
		return nil, ltx.Header{}, false, fmt.Errorf("open ltx file: %w", err)
	}
	defer f.Close()

	// If we have read the full size of the page index, return the page index block as a reader.
	b, err := io.ReadAll(f)
	if err != nil {
		return nil, ltx.Header{}, false, fmt.Errorf("read ltx page index: %w", err)
	}
	// The replica may return fewer bytes than a page index footer occupies, for
	// example if the file is truncated or otherwise corrupt. Slicing the footer
	// off the end unchecked would index past the start of the buffer and panic.
	if len(b) < ltx.TrailerSize+8 {
		return nil, ltx.Header{}, false, fmt.Errorf("ltx file too short to contain a page index: %d bytes", len(b))
	}
	if info.Size < ltx.TrailerSize+8 {
		return nil, ltx.Header{}, false, fmt.Errorf("ltx file too short to contain a page index: %d bytes", info.Size)
	}

	size := binary.BigEndian.Uint64(b[len(b)-ltx.TrailerSize-8:])
	maxIndexSize := info.Size - ltx.TrailerSize - 8
	if size > uint64(maxIndexSize) { //nolint:gosec // maxIndexSize >= 0 checked above
		return nil, ltx.Header{}, false, fmt.Errorf("invalid ltx page index size: %d exceeds available %d bytes", size, maxIndexSize)
	}
	indexSize := int64(size) //nolint:gosec // bounded by maxIndexSize <= math.MaxInt64
	if avail := int64(len(b) - ltx.TrailerSize - 8); indexSize <= avail {
		off := int(avail - indexSize)
		var hdr ltx.Header
		var hasHeader bool
		if wantHeader && offset == 0 && int64(len(b)) == info.Size {
			if len(b) < ltx.HeaderSize {
				return nil, ltx.Header{}, false, fmt.Errorf("ltx file too short to contain a header: %d bytes", len(b))
			}
			if err := hdr.UnmarshalBinary(b[:ltx.HeaderSize]); err != nil {
				return nil, ltx.Header{}, false, fmt.Errorf("unmarshal header: %w", err)
			}
			hasHeader = true
		}
		return io.NopCloser(bytes.NewReader(b[off:])), hdr, hasHeader, nil
	}

	// Otherwise read the file from the start of the page index.
	pageIndexOffset := maxIndexSize - indexSize
	f, err = client.OpenLTXFile(ctx, info.Level, info.MinTXID, info.MaxTXID, pageIndexOffset, 0)
	if err != nil {
		return nil, ltx.Header{}, false, fmt.Errorf("open ltx file: %w", err)
	}
	return f, ltx.Header{}, false, nil
}

// FetchPage fetches and decodes a single page frame from an LTX file.
func FetchPage(ctx context.Context, client ReplicaClient, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (ltx.PageHeader, []byte, error) {
	f, err := client.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
	if err != nil {
		return ltx.PageHeader{}, nil, fmt.Errorf("open ltx file: %w", err)
	}
	defer f.Close()

	b, err := io.ReadAll(f)
	if err != nil {
		return ltx.PageHeader{}, nil, fmt.Errorf("read ltx page frame: %w", err)
	}
	return ltx.DecodePageData(b)
}
