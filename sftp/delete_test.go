package sftp

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/sftp"
	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
)

const (
	sshFXPInit   = 1
	sshFXPRemove = 13
	sshFXPRmdir  = 15
	sshFXPStat   = 17
	sshFXPStatus = 101

	sshFXOK               = 0
	sshFXNoSuchFile       = 2
	sshFXPermissionDenied = 3
)

type sftpDeleteServer struct {
	mu       sync.Mutex
	deleted  map[string]int
	notFound map[string]bool
	failPath string
	delay    time.Duration

	reqs        atomic.Int64
	inFlight    atomic.Int64
	maxInFlight atomic.Int64
}

func newSFTPDeleteServer() *sftpDeleteServer {
	return &sftpDeleteServer{
		deleted:  make(map[string]int),
		notFound: make(map[string]bool),
	}
}

func makeStatusPacket(reqID []byte, status uint32) []byte {
	// length(4) + type(1) + reqID(4) + status(4) + msgLen(4) + langLen(4) = 21 bytes (length field = 17)
	pkt := make([]byte, 21)
	binary.BigEndian.PutUint32(pkt[0:4], 17)
	pkt[4] = sshFXPStatus
	copy(pkt[5:9], reqID)
	binary.BigEndian.PutUint32(pkt[9:13], status)
	return pkt
}

func parseSFTPPath(pkt []byte) string {
	// pkt: length(4) + type(1) + reqID(4) + pathLen(4) + path
	if len(pkt) < 13 {
		return ""
	}
	n := binary.BigEndian.Uint32(pkt[9:13])
	if int(13+n) > len(pkt) {
		return ""
	}
	return string(pkt[13 : 13+n])
}

func (s *sftpDeleteServer) serve(conn net.Conn) {
	var writeMu sync.Mutex
	var wg sync.WaitGroup
	defer func() {
		wg.Wait()
		_ = conn.Close()
	}()

	writeReply := func(pkt []byte) {
		writeMu.Lock()
		defer writeMu.Unlock()
		_, _ = conn.Write(pkt)
	}

	for {
		pkt, err := readPacket(conn)
		if err != nil {
			return
		}
		if len(pkt) < 9 {
			return
		}

		pktType := pkt[4]
		reqID := append([]byte(nil), pkt[5:9]...)

		if pktType == sshFXPInit {
			// SSH_FXP_VERSION = 2, version = 3
			writeReply([]byte{0, 0, 0, 5, 2, 0, 0, 0, 3})
			continue
		}

		filePath := parseSFTPPath(pkt)
		wg.Add(1)
		go func(pktType byte, reqID []byte, filePath string) {
			defer wg.Done()

			if pktType == sshFXPRemove {
				s.reqs.Add(1)
				cur := s.inFlight.Add(1)
				for {
					prev := s.maxInFlight.Load()
					if cur <= prev || s.maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				if s.delay > 0 {
					time.Sleep(s.delay)
				}
				s.inFlight.Add(-1)
			}

			var status uint32 = sshFXOK
			s.mu.Lock()
			switch pktType {
			case sshFXPRemove:
				switch {
				case s.failPath != "" && filePath == s.failPath:
					status = sshFXPermissionDenied
				case s.notFound[filePath]:
					status = sshFXNoSuchFile
				default:
					s.deleted[filePath]++
				}
			case sshFXPRmdir, sshFXPStat:
				if s.notFound[filePath] {
					status = sshFXNoSuchFile
				} else if s.failPath != "" && filePath == s.failPath {
					status = sshFXPermissionDenied
				}
			}
			s.mu.Unlock()

			writeReply(makeStatusPacket(reqID, status))
		}(pktType, reqID, filePath)
	}
}

func newTestSFTPDeleteClient(tb testing.TB, srv *sftpDeleteServer) *ReplicaClient {
	tb.Helper()

	clientConn, serverConn := net.Pipe()
	go srv.serve(serverConn)

	sftpClient, err := sftp.NewClientPipe(clientConn, clientConn)
	if err != nil {
		tb.Fatalf("sftp.NewClientPipe: %v", err)
	}
	tb.Cleanup(func() {
		_ = sftpClient.Close()
		_ = clientConn.Close()
		_ = serverConn.Close()
	})

	c := NewReplicaClient()
	c.Path = "/replica"
	c.conn = &replicaConn{sftp: sftpClient}
	return c
}

func makeTestLTXFiles(n int) []*ltx.FileInfo {
	files := make([]*ltx.FileInfo, n)
	for i := range n {
		txid := ltx.TXID(i + 1)
		files[i] = &ltx.FileInfo{Level: 0, MinTXID: txid, MaxTXID: txid}
	}
	return files
}

func TestReplicaClient_DeleteLTXFiles_Concurrent(t *testing.T) {
	srv := newSFTPDeleteServer()
	srv.delay = 5 * time.Millisecond
	c := newTestSFTPDeleteClient(t, srv)

	files := makeTestLTXFiles(30)
	if err := c.DeleteLTXFiles(t.Context(), files); err != nil {
		t.Fatalf("DeleteLTXFiles: %v", err)
	}

	if got := srv.reqs.Load(); got != 30 {
		t.Fatalf("requests=%d, want 30", got)
	}
	if got := srv.maxInFlight.Load(); got < 2 {
		t.Fatalf("maxInFlight=%d, want >= 2 (concurrent deletes)", got)
	} else if got > 16 {
		t.Fatalf("maxInFlight=%d, want <= 16 (bounded concurrency)", got)
	}
	if len(srv.deleted) != 30 {
		t.Fatalf("deleted=%d, want 30", len(srv.deleted))
	}
}

func TestReplicaClient_DeleteLTXFiles_NotFoundIgnored(t *testing.T) {
	srv := newSFTPDeleteServer()
	c := newTestSFTPDeleteClient(t, srv)

	files := makeTestLTXFiles(5)
	missingPath := litestream.LTXFilePath(c.Path, 0, 2, 2)
	srv.notFound[missingPath] = true

	if err := c.DeleteLTXFiles(t.Context(), files); err != nil {
		t.Fatalf("DeleteLTXFiles: %v", err)
	}
	if len(srv.deleted) != 4 {
		t.Fatalf("deleted=%d, want 4", len(srv.deleted))
	}
}

func TestReplicaClient_DeleteLTXFiles_PartialFailure(t *testing.T) {
	srv := newSFTPDeleteServer()
	c := newTestSFTPDeleteClient(t, srv)

	files := makeTestLTXFiles(10)
	failPath := litestream.LTXFilePath(c.Path, 0, 4, 4)
	srv.failPath = failPath

	err := c.DeleteLTXFiles(t.Context(), files)
	if err == nil {
		t.Fatal("expected error on partial failure, got nil")
	}
	if !strings.Contains(err.Error(), failPath) {
		t.Fatalf("error=%q, want it to mention %q", err.Error(), failPath)
	}
}

func TestReplicaClient_DeleteLTXFiles_EmptyAndCanceled(t *testing.T) {
	srv := newSFTPDeleteServer()
	c := newTestSFTPDeleteClient(t, srv)

	if err := c.DeleteLTXFiles(t.Context(), nil); err != nil {
		t.Fatalf("DeleteLTXFiles(nil): %v", err)
	}
	if got := srv.reqs.Load(); got != 0 {
		t.Fatalf("requests=%d, want 0", got)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := c.DeleteLTXFiles(ctx, makeTestLTXFiles(5))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("DeleteLTXFiles(canceled) err=%v, want context.Canceled", err)
	}
}

func BenchmarkReplicaClient_DeleteLTXFiles(b *testing.B) {
	srv := newSFTPDeleteServer()
	srv.delay = 2 * time.Millisecond
	c := newTestSFTPDeleteClient(b, srv)
	files := makeTestLTXFiles(30)
	ctx := b.Context()

	b.ResetTimer()
	for b.Loop() {
		if err := c.DeleteLTXFiles(ctx, files); err != nil {
			b.Fatalf("DeleteLTXFiles: %v", err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(srv.reqs.Load())/float64(b.N), "reqs/op")
	b.ReportMetric(float64(srv.maxInFlight.Load()), "max-inflight")
}
