//go:build linux

package file

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/superfly/ltx"
	"golang.org/x/sys/unix"
)

func makeTestLTX(t *testing.T, minTXID, maxTXID ltx.TXID, payload []byte) []byte {
	t.Helper()
	hdr := ltx.Header{
		Version:   ltx.Version,
		PageSize:  4096,
		Commit:    1,
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Timestamp: time.Now().UTC().Truncate(time.Millisecond).UnixMilli(),
	}
	if minTXID > 1 {
		hdr.PreApplyChecksum = ltx.ChecksumFlag
	}
	b, err := hdr.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	return append(b, payload...)
}

func TestCloneLinux_ClonePathInvoked(t *testing.T) {
	orig := linuxIoctlFileClone
	t.Cleanup(func() { linuxIoctlFileClone = orig })

	var calls int
	var lastErr error
	linuxIoctlFileClone = func(dstFd, srcFd int) error {
		calls++
		lastErr = orig(dstFd, srcFd)
		return lastErr
	}

	baseDir := t.TempDir()
	ltxData := makeTestLTX(t, 1, 1, bytes.Repeat([]byte("linux-clone-"), 256))
	srcPath := filepath.Join(baseDir, "staged.ltx")
	if err := os.WriteFile(srcPath, ltxData, 0o600); err != nil {
		t.Fatal(err)
	}

	c := NewReplicaClient(filepath.Join(baseDir, "replica"))
	f, err := os.Open(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	if _, err := c.WriteLTXFile(context.Background(), 0, 1, 1, f); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("linuxIoctlFileClone calls=%d, want 1", calls)
	}

	got, err := os.ReadFile(c.LTXFilePath(0, 1, 1))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, ltxData) {
		t.Fatal("replica file contents mismatch")
	}

	t.Logf("FICLONE result on %s: err=%v", baseDir, lastErr)
}

func TestCloneLinux_FallbackAfterCloneError(t *testing.T) {
	for _, tc := range []struct {
		name         string
		err          error
		writePartial bool
	}{
		{name: "EOPNOTSUPP", err: unix.EOPNOTSUPP},
		{name: "EXDEV", err: unix.EXDEV},
		{name: "ENOTTY", err: unix.ENOTTY},
		{name: "EINTR", err: unix.EINTR},
		{name: "PartialWriteThenError", err: errors.New("synthetic partial clone"), writePartial: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			orig := linuxIoctlFileClone
			t.Cleanup(func() { linuxIoctlFileClone = orig })

			var calls int
			linuxIoctlFileClone = func(dstFd, _ int) error {
				calls++
				if tc.writePartial {
					_, _ = unix.Write(dstFd, []byte("STALE-PARTIAL-BYTES"))
				}
				return tc.err
			}

			baseDir := t.TempDir()
			ltxData := makeTestLTX(t, 1, 2, bytes.Repeat([]byte("linux-fallback-"), 512))
			srcPath := filepath.Join(baseDir, "staged.ltx")
			if err := os.WriteFile(srcPath, ltxData, 0o600); err != nil {
				t.Fatal(err)
			}

			c := NewReplicaClient(filepath.Join(baseDir, "replica"))
			f, err := os.Open(srcPath)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()

			info, err := c.WriteLTXFile(context.Background(), 0, 1, 2, f)
			if err != nil {
				t.Fatalf("expected streaming fallback to succeed, got: %v", err)
			}
			if calls != 1 {
				t.Fatalf("clone attempts=%d, want 1", calls)
			}
			if info.Size != int64(len(ltxData)) {
				t.Fatalf("info.Size=%d, want %d", info.Size, len(ltxData))
			}

			got, err := os.ReadFile(c.LTXFilePath(0, 1, 2))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, ltxData) {
				t.Fatal("fallback file contents mismatch")
			}
		})
	}
}
