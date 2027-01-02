package file

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
)

func TestReplicaClient_WriteLTXFile_LinkUnsupportedFallback(t *testing.T) {
	t1 := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	t2 := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)

	makeLTX := func(minTXID, maxTXID ltx.TXID, payload []byte, ts time.Time) []byte {
		hdr := ltx.Header{
			Version:   ltx.Version,
			PageSize:  4096,
			Commit:    1,
			MinTXID:   minTXID,
			MaxTXID:   maxTXID,
			Timestamp: ts.UnixMilli(),
		}
		if minTXID != 1 {
			hdr.PreApplyChecksum = ltx.ChecksumFlag
		}
		b, _ := hdr.MarshalBinary()
		return append(b, payload...)
	}

	cases := []struct {
		name    string
		linkErr error
	}{
		{"EPERM", &os.LinkError{Op: "link", Err: syscall.EPERM}},
		{"EOPNOTSUPP", &os.LinkError{Op: "link", Err: syscall.EOPNOTSUPP}},
		{"ENOSYS", &os.LinkError{Op: "link", Err: syscall.ENOSYS}},
		{"EXDEV", &os.LinkError{Op: "link", Err: syscall.EXDEV}},
		{"ErrUnsupported", errors.ErrUnsupported},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			c := NewReplicaClient(tmpDir)
			c.linkFn = func(oldname, newname string) error {
				return tc.linkErr
			}

			first := makeLTX(1, 1, []byte("first payload"), t1)
			second := makeLTX(1, 1, []byte("second payload"), t2)

			info, err := c.WriteLTXFile(context.Background(), 0, 1, 1, bytes.NewReader(first))
			if err != nil {
				t.Fatalf("first WriteLTXFile() error = %v", err)
			}
			if info.Size != int64(len(first)) {
				t.Fatalf("Size = %d, want %d", info.Size, len(first))
			}

			_, err = c.WriteLTXFile(context.Background(), 0, 1, 1, bytes.NewReader(second))
			if !errors.Is(err, litestream.ErrLTXExists) || !errors.Is(err, os.ErrExist) {
				t.Fatalf("second WriteLTXFile() error = %v, want ErrLTXExists/os.ErrExist", err)
			}

			path := c.LTXFilePath(0, 1, 1)
			got, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, first) {
				t.Fatalf("existing file was overwritten: got %d bytes, want %d bytes", len(got), len(first))
			}

			entries, err := os.ReadDir(filepath.Dir(path))
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range entries {
				if filepath.Ext(e.Name()) == ".tmp" {
					t.Fatalf("leftover temp file: %s", e.Name())
				}
			}
		})
	}
}
