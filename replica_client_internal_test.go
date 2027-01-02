package litestream

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/superfly/ltx"
)

func encodeTestLTXFile(t *testing.T, level int, minTXID, maxTXID ltx.TXID, pageSize uint32, pgnos []uint32, incompressible bool) ([]byte, *ltx.FileInfo) {
	t.Helper()

	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		t.Fatalf("new encoder: %v", err)
	}
	var commit uint32
	for _, pgno := range pgnos {
		if pgno > commit {
			commit = pgno
		}
	}
	if err := enc.EncodeHeader(ltx.Header{
		Version:   ltx.Version,
		Flags:     ltx.HeaderFlagNoChecksum,
		PageSize:  pageSize,
		Commit:    commit,
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Timestamp: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("encode header: %v", err)
	}
	for _, pgno := range pgnos {
		page := make([]byte, pageSize)
		if incompressible {
			if _, err := rand.Read(page); err != nil {
				t.Fatalf("rand read: %v", err)
			}
		}
		if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, page); err != nil {
			t.Fatalf("encode page %d: %v", pgno, err)
		}
	}
	if err := enc.Close(); err != nil {
		t.Fatalf("close encoder: %v", err)
	}

	data := buf.Bytes()
	info := &ltx.FileInfo{
		Level:     level,
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Size:      int64(len(data)),
		CreatedAt: time.Now().UTC(),
	}
	return data, info
}

type funcReplicaClient struct {
	ReplicaClient
	openFunc func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error)
}

func (c *funcReplicaClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	return c.openFunc(ctx, level, minTXID, maxTXID, offset, size)
}

func sliceRange(data []byte, offset, size int64) []byte {
	if offset >= int64(len(data)) {
		return nil
	}
	end := int64(len(data))
	if size > 0 && offset+size < end {
		end = offset + size
	}
	return data[offset:end]
}

func TestFetchPageIndexAndHeader(t *testing.T) {
	t.Run("small file uses single fetch", func(t *testing.T) {
		data, info := encodeTestLTXFile(t, 0, 1, 1, 4096, []uint32{1}, false)
		if info.Size > DefaultEstimatedPageIndexSize {
			t.Fatalf("expected small file <= %d, got %d", DefaultEstimatedPageIndexSize, info.Size)
		}

		var openCalls int
		client := &funcReplicaClient{
			openFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
				openCalls++
				return io.NopCloser(bytes.NewReader(sliceRange(data, offset, size))), nil
			},
		}

		idx, hdr, err := fetchPageIndexAndHeader(t.Context(), client, info)
		if err != nil {
			t.Fatalf("fetchPageIndexAndHeader: %v", err)
		}
		if openCalls != 1 {
			t.Fatalf("OpenLTXFile calls = %d, want 1", openCalls)
		}
		if hdr.PageSize != 4096 || hdr.Commit != 1 || hdr.MinTXID != 1 || hdr.MaxTXID != 1 {
			t.Fatalf("unexpected header: %+v", hdr)
		}
		if _, ok := idx[1]; !ok {
			t.Fatalf("expected page 1 in index, got %v", idx)
		}
	})

	t.Run("large file fetches header separately", func(t *testing.T) {
		// 12 incompressible 4 KiB pages exceed DefaultEstimatedPageIndexSize (32 KiB).
		pgnos := make([]uint32, 12)
		for i := range pgnos {
			pgnos[i] = uint32(i + 1)
		}
		data, info := encodeTestLTXFile(t, 0, 1, 1, 4096, pgnos, true)
		if info.Size <= DefaultEstimatedPageIndexSize {
			t.Fatalf("expected large file > %d, got %d", DefaultEstimatedPageIndexSize, info.Size)
		}

		type openReq struct{ offset, size int64 }
		var reqs []openReq
		client := &funcReplicaClient{
			openFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
				reqs = append(reqs, openReq{offset: offset, size: size})
				return io.NopCloser(bytes.NewReader(sliceRange(data, offset, size))), nil
			},
		}

		idx, hdr, err := fetchPageIndexAndHeader(t.Context(), client, info)
		if err != nil {
			t.Fatalf("fetchPageIndexAndHeader: %v", err)
		}
		if len(reqs) != 2 {
			t.Fatalf("OpenLTXFile calls = %d (%+v), want 2", len(reqs), reqs)
		}
		if reqs[0].offset != info.Size-DefaultEstimatedPageIndexSize || reqs[0].size != 0 {
			t.Fatalf("first request = %+v, want tail offset=%d size=0", reqs[0], info.Size-DefaultEstimatedPageIndexSize)
		}
		if reqs[1].offset != 0 || reqs[1].size != ltx.HeaderSize {
			t.Fatalf("second request = %+v, want header offset=0 size=%d", reqs[1], ltx.HeaderSize)
		}
		if hdr.PageSize != 4096 || hdr.Commit != 12 {
			t.Fatalf("unexpected header: %+v", hdr)
		}
		if len(idx) != 12 {
			t.Fatalf("index len = %d, want 12", len(idx))
		}
	})

	t.Run("large index fallback fetches header separately", func(t *testing.T) {
		data, info := encodeTestLTXFile(t, 0, 1, 1, 4096, []uint32{1, 2}, false)
		footerSize := binary.BigEndian.Uint64(data[len(data)-ltx.TrailerSize-8:])
		pageIndexStart := int64(len(data)) - ltx.TrailerSize - 8 - int64(footerSize)

		var calls int
		client := &funcReplicaClient{
			openFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
				calls++
				if calls == 1 {
					// Return only footer + 1 byte to trigger the large-index fallback.
					tailStart := len(data) - ltx.TrailerSize - 8 - 1
					return io.NopCloser(bytes.NewReader(data[tailStart:])), nil
				}
				return io.NopCloser(bytes.NewReader(sliceRange(data, offset, size))), nil
			},
		}

		idx, hdr, err := fetchPageIndexAndHeader(t.Context(), client, info)
		if err != nil {
			t.Fatalf("fetchPageIndexAndHeader: %v", err)
		}
		if calls != 3 {
			t.Fatalf("OpenLTXFile calls = %d, want 3 (tail + fallback index + header)", calls)
		}
		if pageIndexStart <= 0 {
			t.Fatalf("unexpected pageIndexStart %d", pageIndexStart)
		}
		if hdr.PageSize != 4096 || hdr.Commit != 2 {
			t.Fatalf("unexpected header: %+v", hdr)
		}
		if len(idx) != 2 {
			t.Fatalf("index len = %d, want 2", len(idx))
		}
	})

	t.Run("short read at offset zero falls back to separate header fetch", func(t *testing.T) {
		data, info := encodeTestLTXFile(t, 0, 1, 1, 4096, []uint32{1}, false)
		footerSize := binary.BigEndian.Uint64(data[len(data)-ltx.TrailerSize-8:])
		pageIndexStart := int64(len(data)) - ltx.TrailerSize - 8 - int64(footerSize)

		var calls int
		client := &funcReplicaClient{
			openFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
				calls++
				if calls == 1 {
					// Return only from pageIndexStart (shorter than info.Size) even though offset==0.
					return io.NopCloser(bytes.NewReader(data[pageIndexStart:])), nil
				}
				return io.NopCloser(bytes.NewReader(sliceRange(data, offset, size))), nil
			},
		}

		idx, hdr, err := fetchPageIndexAndHeader(t.Context(), client, info)
		if err != nil {
			t.Fatalf("fetchPageIndexAndHeader: %v", err)
		}
		if calls != 2 {
			t.Fatalf("OpenLTXFile calls = %d, want 2", calls)
		}
		if hdr.PageSize != 4096 || hdr.Commit != 1 {
			t.Fatalf("unexpected header: %+v", hdr)
		}
		if _, ok := idx[1]; !ok {
			t.Fatalf("expected page 1 in index, got %v", idx)
		}
	})

	t.Run("truncated small file shorter than header fails", func(t *testing.T) {
		buf := make([]byte, ltx.TrailerSize+8) // 24 bytes: enough for footer (indexSize=0), too short for 100-byte header
		var calls int
		client := &funcReplicaClient{
			openFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
				calls++
				return io.NopCloser(bytes.NewReader(buf)), nil
			},
		}

		_, _, err := fetchPageIndexAndHeader(t.Context(), client, &ltx.FileInfo{
			Level:   0,
			MinTXID: 1,
			MaxTXID: 1,
			Size:    int64(len(buf)),
		})
		if err == nil || !strings.Contains(err.Error(), "too short to contain a header") {
			t.Fatalf("expected header too-short error, got %v", err)
		}
		if calls != 1 {
			t.Fatalf("OpenLTXFile calls = %d, want 1", calls)
		}
	})

	t.Run("corrupt header magic rejected in small file", func(t *testing.T) {
		data, info := encodeTestLTXFile(t, 0, 1, 1, 4096, []uint32{1}, false)
		corrupt := append([]byte(nil), data...)
		copy(corrupt[:4], "XXXX")

		var calls int
		client := &funcReplicaClient{
			openFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
				calls++
				return io.NopCloser(bytes.NewReader(sliceRange(corrupt, offset, size))), nil
			},
		}

		_, _, err := fetchPageIndexAndHeader(t.Context(), client, info)
		if err == nil || !strings.Contains(err.Error(), "unmarshal header") {
			t.Fatalf("expected unmarshal header error, got %v", err)
		}
		if calls != 1 {
			t.Fatalf("OpenLTXFile calls = %d, want 1", calls)
		}
	})

	t.Run("invalid header fields rejected by validation in small and large files", func(t *testing.T) {
		for _, tc := range []struct {
			name           string
			pgnos          []uint32
			incompressible bool
			wantCalls      int
		}{
			{name: "small", pgnos: []uint32{1}, incompressible: false, wantCalls: 1},
			{name: "large", pgnos: []uint32{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}, incompressible: true, wantCalls: 2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				data, info := encodeTestLTXFile(t, 0, 1, 1, 4096, tc.pgnos, tc.incompressible)
				corrupt := append([]byte(nil), data...)
				// Set PageSize (bytes 8..12) to invalid value 1234.
				binary.BigEndian.PutUint32(corrupt[8:12], 1234)

				var calls int
				client := &funcReplicaClient{
					openFunc: func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
						calls++
						return io.NopCloser(bytes.NewReader(sliceRange(corrupt, offset, size))), nil
					},
				}

				_, _, err := fetchPageIndexAndHeader(t.Context(), client, info)
				if err == nil || !strings.Contains(err.Error(), "validate header") {
					t.Fatalf("expected validate header error, got %v", err)
				}
				if calls != tc.wantCalls {
					t.Fatalf("OpenLTXFile calls = %d, want %d", calls, tc.wantCalls)
				}
			})
		}
	})
}
