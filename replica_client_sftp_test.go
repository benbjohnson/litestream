//go:build !s3only

package litestream_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/superfly/ltx"
	"golang.org/x/crypto/ssh"

	"github.com/benbjohnson/litestream/internal/testingutil"
)

func TestReplicaClient_SFTP_HostKeyValidation(t *testing.T) {
	privateKey := mustParseTestSFTPHostKey(t)

	t.Run("ValidHostKey", func(t *testing.T) {
		addr := testingutil.MockSFTPServer(t, privateKey)
		expectedHostKey := string(ssh.MarshalAuthorizedKey(privateKey.PublicKey()))

		c := testingutil.NewSFTPReplicaClient(t)
		c.User = "foo"
		c.Host = addr
		c.HostKey = expectedHostKey

		err := c.Init(context.Background())
		if err != nil {
			t.Fatalf("SFTP connection failed: %v", err)
		}
	})
	t.Run("InvalidHostKey", func(t *testing.T) {
		addr := testingutil.MockSFTPServer(t, privateKey)
		invalidHostKey := "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIEqM2NkGvKKhR1oiKO0E72L3tOsYk+aX7H8Xn4bbZKsa"

		c := testingutil.NewSFTPReplicaClient(t)
		c.User = "foo"
		c.Host = addr
		c.HostKey = invalidHostKey

		err := c.Init(context.Background())
		if err == nil {
			t.Fatalf("SFTP connection established despite invalid host key")
		}
		if !strings.Contains(err.Error(), "ssh: host key mismatch") {
			t.Errorf("expected host key validation error, got: %v", err)
		}
	})
	t.Run("IgnoreHostKey", func(t *testing.T) {
		previousLogger := slog.Default()
		t.Cleanup(func() { slog.SetDefault(previousLogger) })

		var capturedMu sync.Mutex
		var captured []string
		slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{
			Level: slog.LevelWarn,
			ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
				if a.Key == slog.MessageKey {
					capturedMu.Lock()
					captured = append(captured, a.Value.String())
					capturedMu.Unlock()
				}
				return a
			},
		})))

		addr := testingutil.MockSFTPServer(t, privateKey)

		c := testingutil.NewSFTPReplicaClient(t)
		c.User = "foo"
		c.Host = addr

		err := c.Init(context.Background())
		if err != nil {
			t.Fatalf("SFTP connection failed: %v", err)
		}

		capturedMu.Lock()
		foundWarning := slices.ContainsFunc(captured, func(msg string) bool {
			return strings.Contains(msg, "sftp host key not verified")
		})
		capturedMu.Unlock()
		if !foundWarning {
			t.Errorf("Expected warning not found")
		}
	})
}

func TestReplicaClient_SFTP_WriteLTXFileAtomic(t *testing.T) {
	privateKey := mustParseTestSFTPHostKey(t)
	addr := testingutil.MockSFTPServer(t, privateKey)
	expectedHostKey := string(ssh.MarshalAuthorizedKey(privateKey.PublicKey()))

	c := testingutil.NewSFTPReplicaClient(t)
	c.User = "foo"
	c.Host = addr
	c.HostKey = expectedHostKey
	c.Path = t.TempDir()

	data := createLTXData(1, 1, bytes.Repeat([]byte("x"), 1024))
	r := newBlockingReader(data, ltx.HeaderSize)
	errCh := make(chan error, 1)

	go func() {
		_, err := c.WriteLTXFile(context.Background(), 0, 1, 1, r)
		errCh <- err
	}()

	select {
	case <-r.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for blocked SFTP write")
	}

	itr, err := c.LTXFiles(context.Background(), 0, 0, false)
	if err != nil {
		close(r.release)
		t.Fatal(err)
	}
	if itr.Next() {
		close(r.release)
		t.Fatalf("LTXFiles exposed in-progress file: %+v", itr.Item())
	}
	if err := itr.Close(); err != nil {
		close(r.release)
		t.Fatal(err)
	}

	close(r.release)
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for SFTP write")
	}

	itr, err = c.LTXFiles(context.Background(), 0, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	defer itr.Close()
	if !itr.Next() {
		t.Fatal("expected completed LTX file")
	}
	info := itr.Item()
	if info.MinTXID != 1 || info.MaxTXID != 1 {
		t.Fatalf("unexpected LTX file: %+v", info)
	}
	if itr.Next() {
		t.Fatalf("unexpected extra LTX file: %+v", itr.Item())
	}
}

func mustParseTestSFTPHostKey(t *testing.T) ssh.Signer {
	t.Helper()

	privateKey, err := ssh.ParsePrivateKey([]byte(testSFTPHostKeyPEM))
	if err != nil {
		t.Fatal(err)
	}
	return privateKey
}

const testSFTPHostKeyPEM = `-----BEGIN OPENSSH PRIVATE KEY-----
b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAAAMwAAAAtzc2gtZW
QyNTUxOQAAACAJytPhncDnpV5QF3ai8f6r0u1hzK96x+81tvtA7ZiuawAAAJAIcGGVCHBh
lQAAAAtzc2gtZWQyNTUxOQAAACAJytPhncDnpV5QF3ai8f6r0u1hzK96x+81tvtA7Ziuaw
AAAEDzV1D6COyvFGhSiZa6ll9aXZ2IMWED3KGrvCNjEEtYHwnK0+GdwOelXlAXdqLx/qvS
7WHMr3rH7zW2+0DtmK5rAAAADGZlbGl4QGJvcmVhcwE=
-----END OPENSSH PRIVATE KEY-----`

type blockingReader struct {
	r          *bytes.Reader
	blockAfter int64
	blocked    chan struct{}
	release    chan struct{}
	once       sync.Once
	n          int64
}

func newBlockingReader(data []byte, blockAfter int64) *blockingReader {
	return &blockingReader{
		r:          bytes.NewReader(data),
		blockAfter: blockAfter,
		blocked:    make(chan struct{}),
		release:    make(chan struct{}),
	}
}

func (r *blockingReader) Read(p []byte) (int, error) {
	if r.n >= r.blockAfter {
		r.once.Do(func() { close(r.blocked) })
		<-r.release
	}
	n, err := r.r.Read(p)
	r.n += int64(n)
	return n, err
}
