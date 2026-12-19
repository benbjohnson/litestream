//go:build unix

package file_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/benbjohnson/litestream/file"
)

func TestReplicaClient_OpenLTXFile_ClosesFileOnSeekError(t *testing.T) {
	c := file.NewReplicaClient(t.TempDir())
	fifoPath := c.LTXFilePath(0, 1, 1)
	if err := os.MkdirAll(filepath.Dir(fifoPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatal(err)
	}

	type openResult struct {
		f   *os.File
		err error
	}
	writerCh := make(chan openResult, 1)
	go func() {
		f, err := os.OpenFile(fifoPath, os.O_WRONLY, 0)
		writerCh <- openResult{f: f, err: err}
	}()

	// Non-zero offset triggers Seek on the non-seekable FIFO, returning ESPIPE.
	rc, err := c.OpenLTXFile(context.Background(), 0, 1, 1, 16, 0)
	if err == nil {
		_ = rc.Close()
		t.Fatal("expected seek error on FIFO")
	}

	res := <-writerCh
	if res.err != nil {
		t.Fatal(res.err)
	}
	defer res.f.Close()

	// If OpenLTXFile closed its read descriptor on seek failure, writing to the
	// FIFO must immediately fail with EPIPE instead of succeeding into a leaked fd.
	if _, writeErr := res.f.Write([]byte("x")); !errors.Is(writeErr, syscall.EPIPE) {
		t.Fatalf("write to FIFO after failed OpenLTXFile err=%v, want EPIPE (read fd leaked)", writeErr)
	}
}
