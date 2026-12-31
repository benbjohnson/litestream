//go:build darwin

package file

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/superfly/ltx"
	"golang.org/x/sys/unix"
	_ "modernc.org/sqlite"

	"github.com/benbjohnson/litestream"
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

func TestCloneDarwin_CloneActuallyCalled(t *testing.T) {
	orig := darwinFclonefileat
	t.Cleanup(func() { darwinFclonefileat = orig })

	var calls int
	var lastErr error
	darwinFclonefileat = func(srcFd, dstDirFd int, dst string, flags int) error {
		calls++
		lastErr = orig(srcFd, dstDirFd, dst, flags)
		return lastErr
	}

	baseDir := t.TempDir()
	ltxData := makeTestLTX(t, 1, 1, bytes.Repeat([]byte("apfs-clone-"), 256))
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
		t.Fatalf("darwinFclonefileat calls=%d, want 1", calls)
	}
	if lastErr != nil {
		t.Skipf("underlying filesystem does not support clonefile: %v", lastErr)
	}

	got, err := os.ReadFile(c.LTXFilePath(0, 1, 1))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, ltxData) {
		t.Fatal("cloned file contents mismatch")
	}
}

func TestCloneDarwin_FallbackAfterCloneError(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "ENOTSUP", err: unix.ENOTSUP},
		{name: "EXDEV", err: unix.EXDEV},
		{name: "ENOTTY", err: unix.ENOTTY},
		{name: "UnexpectedError", err: errors.New("synthetic clone error")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			orig := darwinFclonefileat
			t.Cleanup(func() { darwinFclonefileat = orig })

			var calls int
			darwinFclonefileat = func(int, int, string, int) error {
				calls++
				return tc.err
			}

			baseDir := t.TempDir()
			ltxData := makeTestLTX(t, 1, 2, bytes.Repeat([]byte("fallback-body-"), 512))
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

func TestCloneDarwin_UmaskParity(t *testing.T) {
	baseDir := t.TempDir()
	dbPath := filepath.Join(baseDir, "test.db")
	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()
	if _, err := sqldb.Exec(`CREATE TABLE t (x INT);`); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dbPath, 0o644); err != nil {
		t.Fatal(err)
	}

	db := litestream.NewDB(dbPath)
	db.MonitorInterval = 0
	c := NewReplicaClient(filepath.Join(baseDir, "replica"))
	r := litestream.NewReplicaWithClient(db, c)
	r.MonitorEnabled = false
	c.Replica = r
	db.Replica = r

	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(context.Background()) }()

	oldUmask := syscall.Umask(0o077)
	t.Cleanup(func() { syscall.Umask(oldUmask) })

	ltxData := makeTestLTX(t, 1, 1, []byte("umask-parity"))
	srcPath := filepath.Join(baseDir, "staged.ltx")
	if err := os.WriteFile(srcPath, ltxData, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(srcPath, 0o644); err != nil {
		t.Fatal(err)
	}

	f, err := os.Open(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	if _, err := c.WriteLTXFile(context.Background(), 0, 1, 1, f); err != nil {
		t.Fatal(err)
	}
	if _, err := c.WriteLTXFile(context.Background(), 0, 2, 2, bytes.NewReader(ltxData)); err != nil {
		t.Fatal(err)
	}

	cloneFI, err := os.Stat(c.LTXFilePath(0, 1, 1))
	if err != nil {
		t.Fatal(err)
	}
	streamFI, err := os.Stat(c.LTXFilePath(0, 2, 2))
	if err != nil {
		t.Fatal(err)
	}
	if cloneFI.Mode().Perm() != streamFI.Mode().Perm() {
		t.Fatalf("mode mismatch under umask 0077: clone=%o, stream=%o", cloneFI.Mode().Perm(), streamFI.Mode().Perm())
	}
	if got, want := cloneFI.Mode().Perm(), os.FileMode(0o600); got != want {
		t.Fatalf("clone mode=%o, want %o", got, want)
	}
}

func TestCloneDarwin_XattrsStripped(t *testing.T) {
	baseDir := t.TempDir()
	ltxData := makeTestLTX(t, 1, 1, []byte("xattr-strip-test"))
	srcPath := filepath.Join(baseDir, "staged.ltx")
	if err := os.WriteFile(srcPath, ltxData, 0o600); err != nil {
		t.Fatal(err)
	}

	const attrName = "user.litestream.test"
	if err := unix.Setxattr(srcPath, attrName, []byte("staged-only"), 0); err != nil {
		t.Skipf("filesystem does not support xattrs: %v", err)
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

	dstPath := c.LTXFilePath(0, 1, 1)
	buf := make([]byte, 64)
	if _, err := unix.Getxattr(dstPath, attrName, buf); !errors.Is(err, unix.ENOATTR) {
		t.Fatalf("expected ENOATTR on cloned replica, got err=%v", err)
	}
}
