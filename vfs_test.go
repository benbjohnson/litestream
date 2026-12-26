//go:build vfs

package litestream

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/superfly/ltx"

	"github.com/psanford/sqlite3vfs"
)

func TestVFSFile_LockStateMachine(t *testing.T) {
	f := &VFSFile{logger: slog.Default(), writeEnabled: true}
	f.cond = sync.NewCond(&f.mu)

	if err := f.Lock(sqlite3vfs.LockShared); err != nil {
		t.Fatalf("lock shared: %v", err)
	}
	if reserved, _ := f.CheckReservedLock(); reserved {
		t.Fatalf("shared lock should not report reserved")
	}

	if err := f.Lock(sqlite3vfs.LockReserved); err != nil {
		t.Fatalf("lock reserved: %v", err)
	}
	if reserved, _ := f.CheckReservedLock(); !reserved {
		t.Fatalf("reserved lock should report reserved")
	}

	if err := f.Lock(sqlite3vfs.LockShared); err == nil {
		t.Fatalf("expected downgrade via Lock to fail")
	}

	if err := f.Unlock(sqlite3vfs.LockShared); err != nil {
		t.Fatalf("unlock to shared: %v", err)
	}
	if reserved, _ := f.CheckReservedLock(); reserved {
		t.Fatalf("unlock to shared should clear reserved state")
	}

	if err := f.Unlock(sqlite3vfs.LockPending); err == nil {
		t.Fatalf("expected unlock to pending to fail")
	}

	if err := f.Lock(sqlite3vfs.LockExclusive); err != nil {
		t.Fatalf("lock exclusive: %v", err)
	}

	if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
		t.Fatalf("unlock to none: %v", err)
	}
}

func TestVFSFile_PendingIndexIsolation(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'a'))

	f := NewVFSFile(client, "test.db", slog.Default())
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}

	if err := f.Lock(sqlite3vfs.LockShared); err != nil {
		t.Fatalf("lock shared: %v", err)
	}

	client.addFixture(t, buildLTXFixture(t, 2, 'b'))
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll replica: %v", err)
	}

	f.mu.Lock()
	pendingLen := len(f.pending)
	current := f.index[1]
	f.mu.Unlock()

	if pendingLen == 0 {
		t.Fatalf("expected pending index entries while shared lock held")
	}
	if current.MinTXID != 1 {
		t.Fatalf("main index should still reference first txid, got %s", current.MinTXID)
	}

	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatalf("read during lock: %v", err)
	}
	if buf[0] != 'a' {
		t.Fatalf("expected old data during lock, got %q", buf[0])
	}

	if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
		t.Fatalf("unlock: %v", err)
	}

	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatalf("read after unlock: %v", err)
	}
	if buf[0] != 'b' {
		t.Fatalf("expected updated data after unlock, got %q", buf[0])
	}
}

func TestVFSFile_Hydration_PendingIndexIsolation(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2}, 'a'))

	f := NewVFSFile(client, "test.db", slog.Default())
	f.hydrationPath = filepath.Join(t.TempDir(), "hydration.db")
	f.PollInterval = time.Hour
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})

	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !f.hydrator.Complete() {
		select {
		case <-deadline.C:
			t.Fatal("hydration did not complete")
		case <-ticker.C:
		}
	}

	if err := f.Lock(sqlite3vfs.LockShared); err != nil {
		t.Fatalf("lock shared: %v", err)
	}

	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatalf("read before poll: %v", err)
	}
	if buf[0] != 'a' {
		t.Fatalf("read before poll=%q, want %q", buf[0], 'a')
	}

	client.addFixture(t, buildLTXFixtureWithPages(t, 2, 4096, []uint32{1, 2}, 'b'))
	if err := f.pollReplicaClient(t.Context()); err != nil {
		t.Fatalf("poll replica: %v", err)
	}

	if _, err := f.ReadAt(buf, 4096); err != nil {
		t.Fatalf("read during shared lock: %v", err)
	}
	if buf[0] != 'a' {
		t.Fatalf("read during shared lock=%q, want %q", buf[0], 'a')
	}

	if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
		t.Fatalf("unlock: %v", err)
	}
	if _, err := f.ReadAt(buf, 4096); err != nil {
		t.Fatalf("read after unlock: %v", err)
	}
	if buf[0] != 'b' {
		t.Fatalf("read after unlock=%q, want %q", buf[0], 'b')
	}
}

func TestVFSFile_PendingIndexRace(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'a'))

	f := NewVFSFile(client, "race.db", slog.Default())
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}

	if err := f.Lock(sqlite3vfs.LockShared); err != nil {
		t.Fatalf("lock shared: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()

	// continuously stream new fixtures
	go func() {
		txid := ltx.TXID(2)
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}
			client.addFixture(t, buildLTXFixture(t, txid, byte('a'+int(txid%26))))
			if err := f.pollReplicaClient(context.Background()); err != nil {
				t.Errorf("poll replica: %v", err)
				return
			}
			txid++
			time.Sleep(2 * time.Millisecond)
		}
	}()

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			buf := make([]byte, 4096)
			for {
				select {
				case <-ctx.Done():
					return
				default:
				}
				if _, err := f.ReadAt(buf, 0); err != nil {
					t.Errorf("reader %d: %v", id, err)
					return
				}
			}
		}(i)
	}

	<-ctx.Done()
	f.Unlock(sqlite3vfs.LockNone)
	wg.Wait()
}

func TestVFSFileMonitorStopsOnCancel(t *testing.T) {
	client := newCountingReplicaClient()
	f := &VFSFile{client: client, logger: slog.Default(), PollInterval: 5 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { f.monitorReplicaClient(ctx) })

	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		if client.calls.Load() > 0 {
			break
		}
		time.Sleep(1 * time.Millisecond)
	}
	if client.calls.Load() == 0 {
		t.Fatalf("monitor never invoked LTXFiles")
	}

	cancel()
	finished := make(chan struct{})
	go func() {
		wg.Wait()
		close(finished)
	}()

	select {
	case <-finished:
	case <-time.After(200 * time.Millisecond):
		t.Fatalf("monitor goroutine did not exit after cancel")
	}
}

func TestVFSFile_NonContiguousTXIDError(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'a'))

	f := NewVFSFile(client, "gap.db", slog.Default())
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}

	client.addFixture(t, buildLTXFixture(t, 3, 'c'))
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll replica: %v", err)
	}
	if pos := f.Pos(); pos.TXID != 1 {
		t.Fatalf("unexpected txid advance after gap: got %s", pos.TXID.String())
	}
}

func TestVFSFile_IndexMemoryDoesNotGrowUnbounded(t *testing.T) {
	const pageLimit = 16
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'a'))

	f := NewVFSFile(client, "mem.db", slog.Default())
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}

	for i := range 100 {
		pgno := uint32(i%pageLimit) + 2
		client.addFixture(t, buildLTXFixtureWithPages(t, ltx.TXID(i+2), 4096, []uint32{pgno}, byte('b'+byte(i%26))))
		if err := f.pollReplicaClient(context.Background()); err != nil {
			t.Fatalf("poll replica: %v", err)
		}
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if l := len(f.index); l > pageLimit+1 { // +1 for initial page 1
		t.Fatalf("index grew unexpectedly: got %d want <= %d", l, pageLimit+1)
	}
}

func TestVFSFile_AutoVacuumShrinksCommit(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2, 3, 4}, 'a'))

	f := NewVFSFile(client, "autovac.db", slog.Default())
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}

	client.addFixture(t, buildLTXFixtureWithPages(t, 2, 4096, []uint32{1, 2}, 'b'))
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll replica: %v", err)
	}

	size, err := f.FileSize()
	if err != nil {
		t.Fatalf("file size: %v", err)
	}
	if size != int64(2*4096) {
		t.Fatalf("unexpected file size after vacuum: got %d want %d", size, 2*4096)
	}

	buf := make([]byte, 4096)
	lockOffset := int64(3-1) * 4096
	if _, err := f.ReadAt(buf, lockOffset); err == nil || !strings.Contains(err.Error(), "page not found") {
		t.Fatalf("expected missing page after vacuum, got %v", err)
	}
}

func TestVFSFile_PendingIndexReplacementRemovesStalePages(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2, 3, 4}, 'a'))

	f := NewVFSFile(client, "pending-replace.db", slog.Default())
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}

	if err := f.Lock(sqlite3vfs.LockShared); err != nil {
		t.Fatalf("lock shared: %v", err)
	}

	client.addFixture(t, buildLTXFixtureWithPages(t, 2, 4096, []uint32{1, 2}, 'b'))
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll replica: %v", err)
	}

	f.mu.Lock()
	if _, ok := f.index[4]; !ok {
		t.Fatalf("expected stale page to remain in main index while lock is held")
	}
	if f.pendingShrinkCommit != 2 {
		t.Fatalf("expected pending shrink commit=2, got %d", f.pendingShrinkCommit)
	}
	if f.pendingReplace {
		t.Fatalf("expected incremental shrink not to set full pending replacement flag")
	}
	f.mu.Unlock()

	if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
		t.Fatalf("unlock: %v", err)
	}

	size, err := f.FileSize()
	if err != nil {
		t.Fatalf("file size: %v", err)
	}
	if size != int64(2*4096) {
		t.Fatalf("unexpected file size after pending replacement applied: got %d want %d", size, 2*4096)
	}

	buf := make([]byte, 4096)
	lockOffset := int64(3-1) * 4096
	if _, err := f.ReadAt(buf, lockOffset); err == nil || !strings.Contains(err.Error(), "page not found") {
		t.Fatalf("expected missing page after pending replacement applied, got %v", err)
	}
}

func TestVFSFile_MixedLevelShrinkExcludesStaleL1TailPages(t *testing.T) {
	cases := []struct {
		name     string
		pending  bool
		hydrate  bool
		regrowth bool
	}{
		{name: "immediate_remote", pending: false, hydrate: false, regrowth: false},
		{name: "pending_remote", pending: true, hydrate: false, regrowth: false},
		{name: "immediate_hydrated", pending: false, hydrate: true, regrowth: false},
		{name: "pending_hydrated", pending: true, hydrate: true, regrowth: false},
		{name: "immediate_remote_regrowth", pending: false, hydrate: false, regrowth: true},
		{name: "pending_remote_regrowth", pending: true, hydrate: false, regrowth: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := newMockReplicaClient()
			client.addFixture(t, buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2, 3, 4}, 'a'))

			f := NewVFSFile(client, "mixed-level-shrink.db", slog.Default())
			f.PollInterval = time.Hour
			if tc.hydrate {
				f.hydrationPath = filepath.Join(t.TempDir(), "hydrated.db")
			}
			if err := f.Open(); err != nil {
				t.Fatalf("open vfs file: %v", err)
			}
			t.Cleanup(func() {
				if err := f.Close(); err != nil {
					t.Errorf("close: %v", err)
				}
			})
			if tc.hydrate {
				waitForHydration(t, f)
			}

			if tc.pending {
				if err := f.Lock(sqlite3vfs.LockShared); err != nil {
					t.Fatalf("lock shared: %v", err)
				}
			}

			// L0 TXID 2 writes 4 pages, L0 TXID 3 shrinks to 2 pages (leaving page 2 unchanged from TXID 2),
			// and an older L1 covers TXIDs 1-2 with all 4 pages.
			client.addFixture(t, buildLTXFixtureWithPages(t, 2, 4096, []uint32{1, 2, 3, 4}, 'b'))
			fx3 := buildLTXFixtureWithPages(t, 3, 4096, []uint32{1, 2}, 'c')
			// Overwrite fx3 with only page 1 modified while Commit=2 so page 2 is an unchanged survivor.
			{
				var buf bytes.Buffer
				enc, err := ltx.NewEncoder(&buf)
				if err != nil {
					t.Fatalf("new encoder: %v", err)
				}
				hdr := ltx.Header{
					Version:   ltx.Version,
					PageSize:  4096,
					Commit:    2,
					MinTXID:   3,
					MaxTXID:   3,
					Timestamp: time.Now().UnixMilli(),
					Flags:     ltx.HeaderFlagNoChecksum,
				}
				if err := enc.EncodeHeader(hdr); err != nil {
					t.Fatalf("encode header: %v", err)
				}
				if err := enc.EncodePage(ltx.PageHeader{Pgno: 1}, bytes.Repeat([]byte{'c'}, 4096)); err != nil {
					t.Fatalf("encode page 1: %v", err)
				}
				if err := enc.Close(); err != nil {
					t.Fatalf("close encoder: %v", err)
				}
				fx3 = &ltxFixture{
					info: &ltx.FileInfo{
						Level:     0,
						MinTXID:   3,
						MaxTXID:   3,
						Size:      int64(buf.Len()),
						CreatedAt: time.Now().UTC(),
					},
					data: buf.Bytes(),
				}
			}
			client.addFixture(t, fx3)
			if tc.regrowth {
				client.addFixture(t, buildLTXFixtureWithPages(t, 4, 4096, []uint32{3}, 'd'))
			}
			l1 := buildLTXFixtureRangeWithPages(t, 1, 2, 4096, []uint32{1, 2, 3, 4}, 'b')
			l1.info.Level = 1
			client.addFixture(t, l1)

			if err := f.pollReplicaClient(t.Context()); err != nil {
				t.Fatalf("poll replica: %v", err)
			}

			if tc.pending {
				if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
					t.Fatalf("unlock: %v", err)
				}
			}

			wantPages := int64(2)
			if tc.regrowth {
				wantPages = 3
			}
			wantSize := wantPages * 4096
			size, err := f.FileSize()
			if err != nil {
				t.Fatalf("file size: %v", err)
			}
			if size != wantSize {
				t.Fatalf("file size=%d, want %d", size, wantSize)
			}

			buf := make([]byte, 4096)
			if _, err := f.ReadAt(buf, 0); err != nil {
				t.Fatalf("read page 1: %v", err)
			}
			if buf[0] != 'c' {
				t.Fatalf("page 1=%q, want 'c'", buf[0])
			}
			if _, err := f.ReadAt(buf, 4096); err != nil {
				t.Fatalf("read surviving page 2: %v", err)
			}
			if buf[0] != 'b' {
				t.Fatalf("page 2=%q, want 'b'", buf[0])
			}
			if tc.regrowth {
				if _, err := f.ReadAt(buf, 2*4096); err != nil {
					t.Fatalf("read regrown page 3: %v", err)
				}
				if buf[0] != 'd' {
					t.Fatalf("page 3=%q, want 'd'", buf[0])
				}
			}

			if tc.hydrate {
				fi, err := os.Stat(f.hydrationPath)
				if err != nil {
					t.Fatalf("stat hydrated file: %v", err)
				}
				if fi.Size() != wantSize {
					t.Fatalf("hydrated file size=%d, want %d", fi.Size(), wantSize)
				}
				// Verify the remote index also dropped page 4 (not just the local file).
				f.hydrator.Disable()
			}
			if _, err := f.ReadAt(buf, 3*4096); err == nil || !strings.Contains(err.Error(), "page not found") {
				t.Fatalf("expected page 4 beyond final commit to return page not found, got %v", err)
			}
			if !tc.regrowth {
				if _, err := f.ReadAt(buf, 2*4096); err == nil || !strings.Contains(err.Error(), "page not found") {
					t.Fatalf("expected page 3 beyond final commit to return page not found, got %v", err)
				}
			}
		})
	}
}

func TestVFSFile_CorruptedPageIndexRecovery(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, &ltxFixture{info: &ltx.FileInfo{Level: 0, MinTXID: 1, MaxTXID: 1, Size: 0}, data: []byte("bad-index")})

	f := NewVFSFile(client, "corrupt.db", slog.Default())
	if err := f.Open(); err == nil {
		t.Fatalf("expected open to fail on corrupted index")
	}
}

func TestVFSFile_OpenSeedsLevel1Position(t *testing.T) {
	client := newMockReplicaClient()
	snapshot := buildLTXFixture(t, 1, 's')
	snapshot.info.Level = SnapshotLevel
	client.addFixture(t, snapshot)
	l1 := buildLTXFixture(t, 2, 'l')
	l1.info.Level = 1
	client.addFixture(t, l1)
	l0 := buildLTXFixture(t, 3, 'z')
	l0.info.Level = 0
	client.addFixture(t, l0)

	f := NewVFSFile(client, "seed-level1.db", slog.Default())
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	defer f.Close()

	if got, want := f.maxTXID1, l1.info.MaxTXID; got != want {
		t.Fatalf("unexpected maxTXID1: got %s want %s", got, want)
	}
	if got, want := f.Pos().TXID, l0.info.MaxTXID; got != want {
		t.Fatalf("unexpected pos after open: got %s want %s", got, want)
	}
}

func TestVFSFile_OpenSeedsLevel1PositionFromPos(t *testing.T) {
	client := newMockReplicaClient()
	snapshot := buildLTXFixture(t, 1, 's')
	snapshot.info.Level = SnapshotLevel
	client.addFixture(t, snapshot)
	l0 := buildLTXFixture(t, 2, '0')
	l0.info.Level = 0
	client.addFixture(t, l0)

	f := NewVFSFile(client, "seed-default.db", slog.Default())
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	defer f.Close()

	pos := f.Pos().TXID
	if pos == 0 {
		t.Fatalf("expected non-zero position")
	}
	if got := f.maxTXID1; got != pos {
		t.Fatalf("expected maxTXID1 to equal pos when no L1 files, got %s want %s", got, pos)
	}
}

func TestVFSFile_HeaderForcesDeleteJournal(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'h'))

	f := NewVFSFile(client, "header.db", slog.Default())
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	defer f.Close()

	buf := make([]byte, 32)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatalf("read header: %v", err)
	}
	if buf[18] != 0x01 || buf[19] != 0x01 {
		t.Fatalf("journal mode bytes not forced to DELETE, got %x %x", buf[18], buf[19])
	}
}

func TestVFSFile_ReadAtLockPageBoundary(t *testing.T) {
	pageSizes := []uint32{512, 1024, 2048, 4096, 8192, 16384, 32768, 65536}
	for _, pageSize := range pageSizes {
		t.Run(fmt.Sprintf("page_%d", pageSize), func(t *testing.T) {
			client := newMockReplicaClient()
			lockPgno := ltx.LockPgno(pageSize)
			before := lockPgno - 1
			after := lockPgno + 1

			client.addFixture(t, buildLTXFixtureWithPage(t, 1, pageSize, 1, 'z'))
			client.addFixture(t, buildLTXFixtureWithPage(t, 2, pageSize, before, 'b'))
			client.addFixture(t, buildLTXFixtureWithPage(t, 3, pageSize, after, 'a'))

			f := NewVFSFile(client, fmt.Sprintf("lock-boundary-%d.db", pageSize), slog.Default())
			if err := f.Open(); err != nil {
				t.Fatalf("open vfs file: %v", err)
			}
			defer f.Close()

			buf := make([]byte, int(pageSize))
			off := int64(before-1) * int64(pageSize)
			if _, err := f.ReadAt(buf, off); err != nil {
				t.Fatalf("read before lock page: %v", err)
			}
			if buf[0] != 'b' {
				t.Fatalf("unexpected data before lock page: got %q", buf[0])
			}

			buf = make([]byte, int(pageSize))
			off = int64(after-1) * int64(pageSize)
			if _, err := f.ReadAt(buf, off); err != nil {
				t.Fatalf("read after lock page: %v", err)
			}
			if buf[0] != 'a' {
				t.Fatalf("unexpected data after lock page: got %q", buf[0])
			}

			buf = make([]byte, int(pageSize))
			lockOffset := int64(lockPgno-1) * int64(pageSize)
			if _, err := f.ReadAt(buf, lockOffset); err == nil || !strings.Contains(err.Error(), "page not found") {
				t.Fatalf("expected missing lock page error, got %v", err)
			}
		})
	}
}

func TestVFS_TempFileLifecycleStress(t *testing.T) {
	vfs := NewVFS(nil, slog.Default())
	const (
		workers    = 8
		iterations = 50
	)

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := range workers {
		wg.Go(func() {
			for i := range iterations {
				name := fmt.Sprintf("temp-%02d-%02d.db", w, i)
				flags := sqlite3vfs.OpenTempDB | sqlite3vfs.OpenReadWrite | sqlite3vfs.OpenCreate
				deleteOnClose := (w+i)%2 == 0
				if deleteOnClose {
					flags |= sqlite3vfs.OpenDeleteOnClose
				}

				file, _, err := vfs.openTempFile(name, flags)
				if err != nil {
					errCh <- fmt.Errorf("open temp file: %w", err)
					return
				}
				tf := file.(*localTempFile)
				if _, err := tf.WriteAt([]byte("hot-data"), 0); err != nil {
					errCh <- fmt.Errorf("write temp file: %w", err)
					return
				}

				path, tracked := vfs.loadTempFilePath(name)
				if !tracked && name != "" {
					errCh <- fmt.Errorf("temp file %s was not tracked", name)
					return
				}

				if err := tf.Close(); err != nil {
					errCh <- fmt.Errorf("close temp file: %w", err)
					return
				}

				if deleteOnClose {
					if path != "" {
						if _, err := os.Stat(path); err == nil || !os.IsNotExist(err) {
							errCh <- fmt.Errorf("delete-on-close leaked temp file %s", path)
							return
						}
					}
				} else {
					if path == "" {
						errCh <- fmt.Errorf("missing tracked path for %s", name)
						return
					}
					if _, err := os.Stat(path); err != nil {
						errCh <- fmt.Errorf("expected temp file on disk: %v", err)
						return
					}
					if err := os.Remove(path); err != nil {
						errCh <- fmt.Errorf("cleanup temp file: %v", err)
						return
					}
				}
			}
		})
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("temp file stress: %v", err)
		}
	}

	leak := false
	vfs.tempFiles.Range(func(key, value any) bool {
		leak = true
		return false
	})
	if leak {
		t.Fatalf("temp files still tracked after stress run")
	}

	if dir := vfs.tempDir; dir != "" {
		entries, err := os.ReadDir(dir)
		if err != nil && !os.IsNotExist(err) {
			t.Fatalf("read temp dir: %v", err)
		}
		if err == nil && len(entries) > 0 {
			names := make([]string, 0, len(entries))
			for _, entry := range entries {
				names = append(names, entry.Name())
			}
			t.Fatalf("temp dir not cleaned: %v", names)
		}
	}
}

func TestVFS_TempFileNameCollision(t *testing.T) {
	vfs := NewVFS(nil, slog.Default())
	name := "collision.db"
	flags := sqlite3vfs.OpenTempDB | sqlite3vfs.OpenReadWrite | sqlite3vfs.OpenCreate

	file1, _, err := vfs.openTempFile(name, flags)
	if err != nil {
		t.Fatalf("open temp file1: %v", err)
	}
	tf1 := file1.(*localTempFile)
	path1, ok := vfs.loadTempFilePath(name)
	if !ok {
		t.Fatalf("first temp file not tracked")
	}

	file2, _, err := vfs.openTempFile(name, flags|sqlite3vfs.OpenDeleteOnClose)
	if err != nil {
		t.Fatalf("open temp file2: %v", err)
	}
	tf2 := file2.(*localTempFile)
	path2, ok := vfs.loadTempFilePath(name)
	if !ok {
		t.Fatalf("second temp file not tracked")
	}
	if path1 != path2 {
		t.Fatalf("expected same canonical path, got %s vs %s", path1, path2)
	}

	if err := tf2.Close(); err != nil {
		t.Fatalf("close second file: %v", err)
	}
	if _, err := os.Stat(path2); err == nil || !os.IsNotExist(err) {
		t.Fatalf("expected file removed after delete-on-close")
	}
	if _, ok := vfs.loadTempFilePath(name); ok {
		t.Fatalf("canonical entry should be cleared after delete-on-close")
	}
	if err := tf1.Close(); err != nil {
		t.Fatalf("close first file: %v", err)
	}
}

func TestVFS_TempFileSameBasenameDifferentDirs(t *testing.T) {
	vfs := NewVFS(nil, slog.Default())
	flags := sqlite3vfs.OpenTempDB | sqlite3vfs.OpenReadWrite | sqlite3vfs.OpenCreate

	name1 := filepath.Join("foo", "shared.db")
	name2 := filepath.Join("bar", "shared.db")

	file1, _, err := vfs.openTempFile(name1, flags)
	if err != nil {
		t.Fatalf("open first temp file: %v", err)
	}
	tf1 := file1.(*localTempFile)
	path1, ok := vfs.loadTempFilePath(name1)
	if !ok {
		t.Fatalf("first temp file not tracked")
	}

	file2, _, err := vfs.openTempFile(name2, flags|sqlite3vfs.OpenDeleteOnClose)
	if err != nil {
		t.Fatalf("open second temp file: %v", err)
	}
	tf2 := file2.(*localTempFile)
	path2, ok := vfs.loadTempFilePath(name2)
	if !ok {
		t.Fatalf("second temp file not tracked")
	}

	if path1 == path2 {
		t.Fatalf("expected unique paths for %s and %s", name1, name2)
	}

	if err := tf1.Close(); err != nil {
		t.Fatalf("close first file: %v", err)
	}

	if _, ok := vfs.loadTempFilePath(name2); !ok {
		t.Fatalf("closing first file should not unregister second")
	}

	if path1 != "" {
		if err := os.Remove(path1); err != nil && !os.IsNotExist(err) {
			t.Fatalf("cleanup first temp file: %v", err)
		}
	}

	if err := tf2.Close(); err != nil {
		t.Fatalf("close second file: %v", err)
	}
	if _, ok := vfs.loadTempFilePath(name2); ok {
		t.Fatalf("delete-on-close should clear second temp file")
	}
}

func TestVFS_TempFileDeleteOnClose(t *testing.T) {
	vfs := NewVFS(nil, slog.Default())
	name := "delete-on-close.db"
	flags := sqlite3vfs.OpenTempDB | sqlite3vfs.OpenReadWrite | sqlite3vfs.OpenCreate | sqlite3vfs.OpenDeleteOnClose

	file, _, err := vfs.openTempFile(name, flags)
	if err != nil {
		t.Fatalf("open temp file: %v", err)
	}
	tf := file.(*localTempFile)
	path, ok := vfs.loadTempFilePath(name)
	if !ok {
		t.Fatalf("temp file not tracked")
	}

	if _, err := tf.WriteAt([]byte("x"), 0); err != nil {
		t.Fatalf("write temp file: %v", err)
	}
	if err := tf.Close(); err != nil {
		t.Fatalf("close temp file: %v", err)
	}
	if _, err := os.Stat(path); err == nil || !os.IsNotExist(err) {
		t.Fatalf("expected delete-on-close to remove temp file")
	}
	if _, ok := vfs.loadTempFilePath(name); ok {
		t.Fatalf("temp file tracking entry should be cleared")
	}
	if err := vfs.Delete(name, false); err != nil {
		t.Fatalf("delete should ignore missing temp files: %v", err)
	}
	if err := vfs.Delete(name, false); err != nil {
		t.Fatalf("delete should ignore repeated temp deletes: %v", err)
	}
}

func TestLocalTempFileLocking(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "local-temp-*")
	if err != nil {
		t.Fatalf("create temp: %v", err)
	}
	tf := newLocalTempFile(f, false, nil)
	defer tf.Close()

	assertReserved := func(want bool) {
		t.Helper()
		got, err := tf.CheckReservedLock()
		if err != nil {
			t.Fatalf("check reserved: %v", err)
		}
		if got != want {
			t.Fatalf("reserved lock state mismatch: got %v want %v", got, want)
		}
	}

	assertReserved(false)

	if err := tf.Lock(sqlite3vfs.LockShared); err != nil {
		t.Fatalf("lock shared: %v", err)
	}
	assertReserved(false)

	if err := tf.Lock(sqlite3vfs.LockReserved); err != nil {
		t.Fatalf("lock reserved: %v", err)
	}
	assertReserved(true)

	if err := tf.Unlock(sqlite3vfs.LockShared); err != nil {
		t.Fatalf("unlock shared: %v", err)
	}
	assertReserved(false)

	if err := tf.Lock(sqlite3vfs.LockExclusive); err != nil {
		t.Fatalf("lock exclusive: %v", err)
	}
	assertReserved(true)

	if err := tf.Unlock(sqlite3vfs.LockNone); err != nil {
		t.Fatalf("unlock none: %v", err)
	}
	assertReserved(false)
}

func TestVFS_DeleteIgnoresMissingTempFiles(t *testing.T) {
	vfs := NewVFS(nil, slog.Default())

	t.Run("AlreadyRemovedEntry", func(t *testing.T) {
		name := "already-removed.db"
		flags := sqlite3vfs.OpenTempDB | sqlite3vfs.OpenReadWrite | sqlite3vfs.OpenCreate | sqlite3vfs.OpenDeleteOnClose

		file, _, err := vfs.openTempFile(name, flags)
		if err != nil {
			t.Fatalf("open temp file: %v", err)
		}
		tf := file.(*localTempFile)
		if err := tf.Close(); err != nil {
			t.Fatalf("close temp file: %v", err)
		}
		if err := vfs.Delete(name, false); err != nil {
			t.Fatalf("delete should ignore missing tracked entry: %v", err)
		}
	})

	t.Run("MissingOnDisk", func(t *testing.T) {
		name := "missing-on-disk.db"
		flags := sqlite3vfs.OpenTempDB | sqlite3vfs.OpenReadWrite | sqlite3vfs.OpenCreate

		file, _, err := vfs.openTempFile(name, flags)
		if err != nil {
			t.Fatalf("open temp file: %v", err)
		}
		tf := file.(*localTempFile)

		path, ok := vfs.loadTempFilePath(name)
		if !ok {
			t.Fatalf("temp file not tracked")
		}
		if err := os.Remove(path); err != nil {
			t.Fatalf("remove backing file: %v", err)
		}
		if err := vfs.Delete(name, false); err != nil {
			t.Fatalf("delete should ignore missing file: %v", err)
		}
		if _, ok := vfs.loadTempFilePath(name); ok {
			t.Fatalf("temp file tracking entry should be cleared")
		}
		if err := tf.Close(); err != nil {
			t.Fatalf("close temp file: %v", err)
		}
	})
}

func TestVFS_TempDirExhaustion(t *testing.T) {
	vfs := NewVFS(nil, slog.Default())
	injected := fmt.Errorf("temp dir exhausted")
	vfs.tempDirOnce.Do(func() { vfs.tempDirErr = injected })

	if _, err := vfs.ensureTempDir(); !errors.Is(err, injected) {
		t.Fatalf("expected ensureTempDir error, got %v", err)
	}

	if _, _, err := vfs.openTempFile("exhausted.db", sqlite3vfs.OpenTempDB); !errors.Is(err, injected) {
		t.Fatalf("openTempFile should surface exhaustion error, got %v", err)
	}
}

func TestVFSFile_PollingCancelsBlockedLTXFiles(t *testing.T) {
	client := newBlockingReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'a'))

	f := NewVFSFile(client, "blocking.db", slog.Default())
	f.PollInterval = 5 * time.Millisecond
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}

	client.blockNext.Store(true)
	deadline := time.After(200 * time.Millisecond)
	select {
	case <-client.blocked:
	case <-deadline:
		t.Fatalf("expected monitor to block on LTXFiles")
	}

	done := make(chan struct{})
	go func() {
		_ = f.Close()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("close did not unblock blocked LTXFiles call")
	}

	if !client.cancelled.Load() {
		t.Fatalf("blocking client did not observe context cancellation")
	}
}

type vfsTestLogger struct{}

func (vfsTestLogger) SetLogger(*slog.Logger) {}

// mockReplicaClient implements ReplicaClient for deterministic LTX fixtures.
type mockReplicaClient struct {
	vfsTestLogger
	mu             sync.Mutex
	files          []*ltx.FileInfo
	data           map[string][]byte
	closeErr       error
	openCount      atomic.Uint64
	wholeOpenCount atomic.Uint64
}

type hydrationTestReader struct {
	io.Reader
	err error
}

func (r *hydrationTestReader) Close() error { return r.err }

type blockingReplicaClient struct {
	*mockReplicaClient
	blockNext atomic.Bool
	blocked   chan struct{}
	cancelled atomic.Bool
	once      sync.Once
}

type blockingOpenReplicaClient struct {
	*mockReplicaClient
	block   atomic.Bool
	started chan struct{}
	release chan struct{}
}

type failingWholeOpenReplicaClient struct {
	*mockReplicaClient
	fail atomic.Bool
	err  error
}

type boundedWholeReadReplicaClient struct {
	*mockReplicaClient
	maxReadSize int
	largestRead atomic.Int64
}

type boundedReadCloser struct {
	io.ReadCloser
	maxReadSize int
	largestRead *atomic.Int64
}

type countingReplicaClient struct {
	vfsTestLogger
	calls         atomic.Uint64
	snapshotCalls atomic.Uint64
}

type failingPageReplicaClient struct {
	*mockReplicaClient
	failPageReads atomic.Bool
	opens         atomic.Uint64
}

func newCountingReplicaClient() *countingReplicaClient { return &countingReplicaClient{} }

func newFailingPageReplicaClient() *failingPageReplicaClient {
	return &failingPageReplicaClient{mockReplicaClient: newMockReplicaClient()}
}

func (c *countingReplicaClient) Type() string { return "count" }

func (c *countingReplicaClient) Init(context.Context) error { return nil }

func (c *countingReplicaClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	c.calls.Add(1)
	if level == SnapshotLevel {
		c.snapshotCalls.Add(1)
	}
	return ltx.NewFileInfoSliceIterator(nil), nil
}

func (c *countingReplicaClient) OpenLTXFile(context.Context, int, ltx.TXID, ltx.TXID, int64, int64) (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(nil)), nil
}

func (c *countingReplicaClient) WriteLTXFile(context.Context, int, ltx.TXID, ltx.TXID, io.Reader) (*ltx.FileInfo, error) {
	return nil, fmt.Errorf("not implemented")
}

func (c *countingReplicaClient) DeleteLTXFiles(context.Context, []*ltx.FileInfo) error { return nil }

func (c *countingReplicaClient) DeleteAll(context.Context) error { return nil }

func (c *countingReplicaClient) SetLogger(*slog.Logger) {}

func newMockReplicaClient() *mockReplicaClient {
	return &mockReplicaClient{data: make(map[string][]byte)}
}

func newBlockingReplicaClient() *blockingReplicaClient {
	return &blockingReplicaClient{
		mockReplicaClient: newMockReplicaClient(),
		blocked:           make(chan struct{}),
	}
}

func (c *mockReplicaClient) Type() string { return "mock" }

func (c *mockReplicaClient) Init(context.Context) error { return nil }

func (c *mockReplicaClient) addFixture(tb testing.TB, fx *ltxFixture) {
	tb.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.files = append(c.files, fx.info)
	c.data[c.key(fx.info)] = fx.data
}

func (c *mockReplicaClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*ltx.FileInfo
	for _, info := range c.files {
		if info.Level == level && info.MinTXID >= seek {
			out = append(out, info)
		}
	}
	return ltx.NewFileInfoSliceIterator(out), nil
}

func (c *mockReplicaClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	c.openCount.Add(1)
	if offset == 0 && size == 0 {
		c.wholeOpenCount.Add(1)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	key := c.makeKey(level, minTXID, maxTXID)
	data, ok := c.data[key]
	if !ok {
		return nil, fmt.Errorf("ltx file not found")
	}
	if offset > int64(len(data)) {
		return nil, fmt.Errorf("offset beyond data")
	}
	slice := data[offset:]
	if size > 0 && size < int64(len(slice)) {
		slice = slice[:size]
	}
	if c.closeErr != nil {
		return &hydrationTestReader{Reader: bytes.NewReader(slice), err: c.closeErr}, nil
	}
	return io.NopCloser(bytes.NewReader(slice)), nil
}

func (c *failingPageReplicaClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	c.opens.Add(1)
	if c.failPageReads.Load() && offset > 0 && size > 0 {
		return nil, errors.New("injected page read failure")
	}
	return c.mockReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
}

func (c *mockReplicaClient) WriteLTXFile(context.Context, int, ltx.TXID, ltx.TXID, io.Reader) (*ltx.FileInfo, error) {
	return nil, fmt.Errorf("not implemented")
}

func (c *mockReplicaClient) DeleteLTXFiles(context.Context, []*ltx.FileInfo) error {
	return fmt.Errorf("not implemented")
}

func (c *mockReplicaClient) DeleteAll(context.Context) error {
	return fmt.Errorf("not implemented")
}

func (c *mockReplicaClient) SetLogger(*slog.Logger) {}

func (c *blockingReplicaClient) Type() string { return "blocking" }

func (c *blockingReplicaClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	if seek > 1 && c.blockNext.Load() {
		if c.blockNext.CompareAndSwap(true, false) {
			c.once.Do(func() { close(c.blocked) })
			<-ctx.Done()
			c.cancelled.Store(true)
			return nil, ctx.Err()
		}
	}
	return c.mockReplicaClient.LTXFiles(ctx, level, seek, useMetadata)
}

func (c *blockingReplicaClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	return c.mockReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
}

func (c *blockingOpenReplicaClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	if offset == 0 && size == 0 && c.block.CompareAndSwap(true, false) {
		close(c.started)
		select {
		case <-c.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return c.mockReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
}

func (c *failingWholeOpenReplicaClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	if offset == 0 && size == 0 && c.fail.Load() {
		return nil, c.err
	}
	return c.mockReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
}

func (c *boundedWholeReadReplicaClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	rc, err := c.mockReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
	if err != nil {
		return nil, err
	}
	if offset != 0 || size != 0 {
		return rc, nil
	}
	return &boundedReadCloser{ReadCloser: rc, maxReadSize: c.maxReadSize, largestRead: &c.largestRead}, nil
}

func (r *boundedReadCloser) Read(p []byte) (int, error) {
	n := int64(len(p))
	for current := r.largestRead.Load(); n > current; current = r.largestRead.Load() {
		if r.largestRead.CompareAndSwap(current, n) {
			break
		}
	}
	if len(p) > r.maxReadSize {
		return 0, fmt.Errorf("read buffer size %d exceeds limit %d", len(p), r.maxReadSize)
	}
	return r.ReadCloser.Read(p)
}

func (c *blockingReplicaClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	return c.mockReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
}

func (c *blockingReplicaClient) DeleteLTXFiles(ctx context.Context, files []*ltx.FileInfo) error {
	return c.mockReplicaClient.DeleteLTXFiles(ctx, files)
}

func (c *blockingReplicaClient) DeleteAll(ctx context.Context) error {
	return c.mockReplicaClient.DeleteAll(ctx)
}

func (c *mockReplicaClient) key(info *ltx.FileInfo) string {
	return c.makeKey(info.Level, info.MinTXID, info.MaxTXID)
}

func (c *mockReplicaClient) makeKey(level int, minTXID, maxTXID ltx.TXID) string {
	return fmt.Sprintf("%d:%s:%s", level, minTXID.String(), maxTXID.String())
}

type ltxFixture struct {
	info *ltx.FileInfo
	data []byte
}

func buildLTXFixture(tb testing.TB, txid ltx.TXID, fill byte) *ltxFixture {
	return buildLTXFixtureWithPage(tb, txid, 4096, 1, fill)
}

func buildLTXFixtureRange(tb testing.TB, minTXID, maxTXID ltx.TXID, fill byte) *ltxFixture {
	return buildLTXFixtureRangeWithPages(tb, minTXID, maxTXID, 4096, []uint32{1}, fill)
}

func buildLTXFixtureWithPage(tb testing.TB, txid ltx.TXID, pageSize, pgno uint32, fill byte) *ltxFixture {
	return buildLTXFixtureWithPages(tb, txid, pageSize, []uint32{pgno}, fill)
}

func buildLTXFixtureWithPages(tb testing.TB, txid ltx.TXID, pageSize uint32, pgnos []uint32, fill byte) *ltxFixture {
	return buildLTXFixtureRangeWithPages(tb, txid, txid, pageSize, pgnos, fill)
}

func buildLTXFixtureRangeWithPages(tb testing.TB, minTXID, maxTXID ltx.TXID, pageSize uint32, pgnos []uint32, fill byte) *ltxFixture {
	tb.Helper()
	if len(pgnos) == 0 {
		tb.Fatalf("pgnos required")
	}
	if minTXID == 1 {
		if len(pgnos) == 0 || pgnos[0] != 1 {
			tb.Fatalf("snapshot fixture must start at page 1")
		}
	}

	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		tb.Fatalf("new encoder: %v", err)
	}
	maxPg := uint32(0)
	for _, pg := range pgnos {
		if pg > maxPg {
			maxPg = pg
		}
	}
	if maxPg == 0 {
		maxPg = 1
	}
	hdr := ltx.Header{
		Version:   ltx.Version,
		PageSize:  pageSize,
		Commit:    maxPg,
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Timestamp: time.Now().UnixMilli(),
		Flags:     ltx.HeaderFlagNoChecksum,
	}
	if err := enc.EncodeHeader(hdr); err != nil {
		tb.Fatalf("encode header: %v", err)
	}
	for _, pg := range pgnos {
		if pg == 0 {
			pg = 1
		}
		page := bytes.Repeat([]byte{fill}, int(pageSize))
		if err := enc.EncodePage(ltx.PageHeader{Pgno: pg}, page); err != nil {
			tb.Fatalf("encode page %d: %v", pg, err)
		}
	}
	if err := enc.Close(); err != nil {
		tb.Fatalf("close encoder: %v", err)
	}

	info := &ltx.FileInfo{
		Level:     0,
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Size:      int64(buf.Len()),
		CreatedAt: time.Now().UTC(),
	}

	return &ltxFixture{info: info, data: buf.Bytes()}
}

func openVFSFileAtSnapshot(tb testing.TB, maxTXID ltx.TXID, fill byte) (*VFSFile, *mockReplicaClient) {
	tb.Helper()
	client := newMockReplicaClient()
	snapshot := buildLTXFixtureRange(tb, 1, maxTXID, fill)
	snapshot.info.Level = SnapshotLevel
	client.addFixture(tb, snapshot)

	f := NewVFSFile(client, "test.db", slog.Default())
	if err := f.Open(); err != nil {
		tb.Fatalf("open vfs file: %v", err)
	}
	tb.Cleanup(func() { _ = f.Close() })
	return f, client
}

func waitForHydration(tb testing.TB, f *VFSFile) {
	tb.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()

	for {
		if f.hydrator != nil && f.hydrator.Complete() {
			return
		}
		select {
		case <-ticker.C:
		case <-timer.C:
			tb.Fatalf("hydration did not complete in time")
		}
	}
}

func buildChecksumTrackedLTXFixture(tb testing.TB, hdr ltx.Header, pgnos []uint32, pages [][]byte, postApplyChecksum ltx.Checksum) *ltxFixture {
	tb.Helper()

	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		tb.Fatalf("new encoder: %v", err)
	}
	if err := enc.EncodeHeader(hdr); err != nil {
		tb.Fatalf("encode header: %v", err)
	}
	for i, pgno := range pgnos {
		if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, pages[i]); err != nil {
			tb.Fatalf("encode page %d: %v", pgno, err)
		}
	}
	enc.SetPostApplyChecksum(postApplyChecksum)
	if err := enc.Close(); err != nil {
		tb.Fatalf("close encoder: %v", err)
	}

	data := append([]byte(nil), buf.Bytes()...)
	if err := ltx.NewDecoder(bytes.NewReader(data)).Verify(); err != nil {
		tb.Fatalf("verify fixture: %v", err)
	}
	return &ltxFixture{
		info: &ltx.FileInfo{
			Level:     0,
			MinTXID:   hdr.MinTXID,
			MaxTXID:   hdr.MaxTXID,
			Size:      int64(len(data)),
			CreatedAt: time.UnixMilli(hdr.Timestamp).UTC(),
		},
		data: data,
	}
}

func TestHydrator_Restore_ChecksumTracked(t *testing.T) {
	const pageSize = 512

	client := newMockReplicaClient()
	page1 := bytes.Repeat([]byte{0x11}, pageSize)
	page2 := bytes.Repeat([]byte{0x22}, pageSize)
	updatedPage2 := bytes.Repeat([]byte{0x33}, pageSize)

	snapshotChecksum := ltx.ChecksumFlag
	snapshotChecksum = ltx.ChecksumFlag | (snapshotChecksum ^ ltx.ChecksumPage(1, page1))
	snapshotChecksum = ltx.ChecksumFlag | (snapshotChecksum ^ ltx.ChecksumPage(2, page2))
	snapshot := buildChecksumTrackedLTXFixture(t, ltx.Header{
		Version:   ltx.Version,
		PageSize:  pageSize,
		Commit:    2,
		MinTXID:   1,
		MaxTXID:   1,
		Timestamp: 1000,
	}, []uint32{1, 2}, [][]byte{page1, page2}, snapshotChecksum)
	snapshot.info.Level = SnapshotLevel
	client.addFixture(t, snapshot)

	updatedChecksum := ltx.ChecksumFlag | (snapshotChecksum ^ ltx.ChecksumPage(2, page2) ^ ltx.ChecksumPage(2, updatedPage2))
	incremental := buildChecksumTrackedLTXFixture(t, ltx.Header{
		Version:          ltx.Version,
		PageSize:         pageSize,
		Commit:           2,
		MinTXID:          2,
		MaxTXID:          2,
		Timestamp:        2000,
		PreApplyChecksum: snapshotChecksum,
	}, []uint32{2}, [][]byte{updatedPage2}, updatedChecksum)
	client.addFixture(t, incremental)

	h := NewHydrator(filepath.Join(t.TempDir(), "hydration.db"), false, pageSize, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := h.Close(); err != nil {
			t.Error(err)
		}
	})

	if err := h.Restore(context.Background(), []*ltx.FileInfo{snapshot.info, incremental.info}); err != nil {
		t.Fatal(err)
	}
	if got, want := h.TXID(), incremental.info.MaxTXID; got != want {
		t.Fatalf("txid=%s, want %s", got, want)
	}

	got := make([]byte, 2*pageSize)
	if _, err := h.file.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	want := append(append([]byte(nil), page1...), updatedPage2...)
	if !bytes.Equal(got, want) {
		t.Fatalf("hydrated database mismatch: got %d bytes, want %d bytes", len(got), len(want))
	}
}

// TestVFSFile_Hydration_Basic tests that hydration completes and reads from local file.
func TestVFSFile_Hydration_Basic(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'a'))

	// Create temp directory for hydration
	hydrationDir := t.TempDir()

	// Create VFSFile with hydration enabled
	f := NewVFSFile(client, "test.db", slog.Default())
	f.hydrationPath = filepath.Join(hydrationDir, "test.db.hydration.db")
	f.PollInterval = 100 * time.Millisecond

	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	defer f.Close()

	// Wait for hydration to complete
	deadline := time.Now().Add(5 * time.Second)
	for f.hydrator == nil || !f.hydrator.Complete() {
		if time.Now().After(deadline) {
			t.Fatalf("hydration did not complete in time")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Verify hydration file exists
	if _, err := os.Stat(f.hydrationPath); err != nil {
		t.Fatalf("hydration file not found: %v", err)
	}

	// Read a page - should come from hydrated file
	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatalf("read at: %v", err)
	}

	// Check that the data matches (excluding modified header bytes)
	for i := 28; i < len(buf); i++ {
		if buf[i] != 'a' {
			t.Fatalf("expected byte 'a' at position %d, got %q", i, buf[i])
		}
	}
}

// TestVFSFile_Hydration_ReadsDuringHydration tests that reads work via cache/remote during hydration.
func TestVFSFile_Hydration_ReadsDuringHydration(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'b'))

	hydrationDir := t.TempDir()

	f := NewVFSFile(client, "test.db", slog.Default())
	f.hydrationPath = filepath.Join(hydrationDir, "test.db.hydration.db")
	f.PollInterval = 100 * time.Millisecond

	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	defer f.Close()

	// Read immediately - should work even if hydration is still in progress
	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatalf("read at during hydration: %v", err)
	}

	// Data should be correct regardless of hydration status
	for i := 28; i < len(buf); i++ {
		if buf[i] != 'b' {
			t.Fatalf("expected byte 'b' at position %d, got %q", i, buf[i])
		}
	}
}

// TestVFSFile_Hydration_CloseEarly tests clean shutdown during hydration.
func TestVFSFile_Hydration_CloseEarly(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'c'))

	hydrationDir := t.TempDir()

	f := NewVFSFile(client, "test.db", slog.Default())
	f.hydrationPath = filepath.Join(hydrationDir, "test.db.hydration.db")
	f.PollInterval = 100 * time.Millisecond

	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}

	// Close immediately without waiting for hydration
	if err := f.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Hydration file should be removed
	if _, err := os.Stat(f.hydrationPath); !os.IsNotExist(err) {
		t.Fatalf("hydration file should be removed after close")
	}
}

// TestVFSFile_Hydration_Disabled tests that hydration has no effect when disabled.
func TestVFSFile_Hydration_Disabled(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'd'))

	f := NewVFSFile(client, "test.db", slog.Default())
	// hydrationPath is empty by default (hydration disabled)
	f.PollInterval = 100 * time.Millisecond

	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	defer f.Close()

	// Hydrator should be nil when hydration is disabled
	if f.hydrator != nil {
		t.Fatalf("hydrator should be nil when disabled")
	}

	// Reads should still work via cache/remote
	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatalf("read at: %v", err)
	}
}

// TestVFSFile_Hydration_IncrementalUpdates tests that new LTX files are applied to hydrated file.
func TestVFSFile_Hydration_IncrementalUpdates(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'e'))

	hydrationDir := t.TempDir()

	f := NewVFSFile(client, "test.db", slog.Default())
	f.hydrationPath = filepath.Join(hydrationDir, "test.db.hydration.db")
	f.PollInterval = 50 * time.Millisecond

	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	defer f.Close()

	// Wait for hydration to complete
	deadline := time.Now().Add(5 * time.Second)
	for f.hydrator == nil || !f.hydrator.Complete() {
		if time.Now().After(deadline) {
			t.Fatalf("hydration did not complete in time")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Add a new LTX file
	client.addFixture(t, buildLTXFixture(t, 2, 'f'))

	// Wait for poll to pick up the update
	time.Sleep(200 * time.Millisecond)

	// Read the page - should have updated data
	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatalf("read at: %v", err)
	}

	// Data should be updated (excluding header bytes)
	for i := 28; i < len(buf); i++ {
		if buf[i] != 'f' {
			t.Fatalf("expected byte 'f' at position %d, got %q", i, buf[i])
		}
	}
}

func TestHydrator_ApplyUpdates_WholeFile(t *testing.T) {
	client := newMockReplicaClient()
	fixture := buildLTXFixtureWithPages(t, 2, 4096, []uint32{1, 2, 3, 4, 5, 6, 7, 8}, 'g')
	client.addFixture(t, fixture)

	index, err := FetchPageIndex(t.Context(), client, fixture.info)
	if err != nil {
		t.Fatalf("fetch page index: %v", err)
	}
	updates := make(map[uint32]ltx.PageIndexElem)
	for pgno := uint32(1); pgno <= 7; pgno++ {
		updates[pgno] = index[pgno]
	}
	client.openCount.Store(0)
	client.wholeOpenCount.Store(0)

	h := NewHydrator(filepath.Join(t.TempDir(), "hydration.db"), false, 4096, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatalf("init: %v", err)
	}
	t.Cleanup(func() {
		if err := h.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})

	for pgno := uint32(1); pgno <= 8; pgno++ {
		if err := h.WritePage(pgno, bytes.Repeat([]byte{'x'}, 4096)); err != nil {
			t.Fatalf("write page %d: %v", pgno, err)
		}
	}

	if err := h.applyUpdateSet(t.Context(), updates, []*ltx.FileInfo{fixture.info}); err != nil {
		t.Fatalf("apply updates: %v", err)
	}
	if got, want := client.openCount.Load(), uint64(1); got != want {
		t.Fatalf("open count=%d, want %d", got, want)
	}
	if got, want := client.wholeOpenCount.Load(), uint64(1); got != want {
		t.Fatalf("whole open count=%d, want %d", got, want)
	}

	buf := make([]byte, 4096)
	if _, err := h.ReadAt(buf, 6*4096); err != nil {
		t.Fatalf("read updated page: %v", err)
	}
	if !bytes.Equal(buf, bytes.Repeat([]byte{'g'}, 4096)) {
		t.Fatalf("updated page data mismatch")
	}
	if _, err := h.ReadAt(buf, 7*4096); err != nil {
		t.Fatalf("read excluded page: %v", err)
	}
	if !bytes.Equal(buf, bytes.Repeat([]byte{'x'}, 4096)) {
		t.Fatalf("excluded page was overwritten")
	}
}

func TestHydrator_ApplyUpdates_WholeFileTXIDMismatch(t *testing.T) {
	object := buildLTXFixtureWithPages(t, 3, 4096, []uint32{1, 2, 3, 4, 5, 6, 7, 8}, 'x')
	for _, tt := range []struct {
		name    string
		minTXID ltx.TXID
		maxTXID ltx.TXID
	}{
		{name: "min", minTXID: 2, maxTXID: 3},
		{name: "max", minTXID: 3, maxTXID: 4},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client := newMockReplicaClient()
			info := *object.info
			info.MinTXID = tt.minTXID
			info.MaxTXID = tt.maxTXID
			client.data[client.key(&info)] = object.data

			index, err := FetchPageIndex(t.Context(), client, &info)
			if err != nil {
				t.Fatalf("fetch page index: %v", err)
			}

			h := NewHydrator(filepath.Join(t.TempDir(), "hydration.db"), false, 4096, client, slog.Default())
			if err := h.Init(); err != nil {
				t.Fatalf("init: %v", err)
			}
			t.Cleanup(func() {
				if err := h.Close(); err != nil {
					t.Errorf("close: %v", err)
				}
			})

			err = h.applyUpdateSet(t.Context(), index, []*ltx.FileInfo{&info})
			want := fmt.Sprintf("ltx transaction range %s-%s does not match requested %s-%s",
				object.info.MinTXID, object.info.MaxTXID, info.MinTXID, info.MaxTXID)
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("apply error=%v", err)
			}
		})
	}
}

func TestHydrator_ApplyUpdates_WholeFileTruncatedTail(t *testing.T) {
	fixture := buildLTXFixtureWithPages(t, 2, 4096, []uint32{1, 2, 3, 4, 5, 6, 7, 8}, 'g')
	baseClient := newMockReplicaClient()
	baseClient.addFixture(t, fixture)
	index, err := FetchPageIndex(t.Context(), baseClient, fixture.info)
	if err != nil {
		t.Fatalf("fetch page index: %v", err)
	}

	var pageBlockEnd int64
	for _, elem := range index {
		if end := elem.Offset + elem.Size; end > pageBlockEnd {
			pageBlockEnd = end
		}
	}
	truncatedSize := pageBlockEnd + ltx.PageHeaderSize + 4
	if truncatedSize >= int64(len(fixture.data)) {
		t.Fatalf("truncated size=%d, fixture size=%d", truncatedSize, len(fixture.data))
	}

	client := newMockReplicaClient()
	client.addFixture(t, &ltxFixture{
		info: fixture.info,
		data: append([]byte(nil), fixture.data[:truncatedSize]...),
	})
	h := NewHydrator(filepath.Join(t.TempDir(), "hydration.db"), false, 4096, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatalf("init: %v", err)
	}
	t.Cleanup(func() {
		if err := h.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})

	if err := h.applyUpdateSet(t.Context(), index, []*ltx.FileInfo{fixture.info}); err == nil {
		t.Fatal("expected truncated tail error")
	}
}

func TestHydrator_ApplyUpdates_WholeFileBoundedTailRead(t *testing.T) {
	const maxReadSize = 16 * 1024

	pgnos := make([]uint32, 16384)
	for i := range pgnos {
		pgnos[i] = uint32(i + 1)
	}
	fixture := buildLTXFixtureWithPages(t, 2, 512, pgnos, 'g')
	baseClient := newMockReplicaClient()
	baseClient.addFixture(t, fixture)
	index, err := FetchPageIndex(t.Context(), baseClient, fixture.info)
	if err != nil {
		t.Fatalf("fetch page index: %v", err)
	}

	var pageBlockEnd int64
	for _, elem := range index {
		if end := elem.Offset + elem.Size; end > pageBlockEnd {
			pageBlockEnd = end
		}
	}
	tailSize := fixture.info.Size - pageBlockEnd - ltx.PageHeaderSize
	if tailSize <= maxReadSize {
		t.Fatalf("tail size=%d, want greater than %d", tailSize, maxReadSize)
	}

	client := &boundedWholeReadReplicaClient{
		mockReplicaClient: baseClient,
		maxReadSize:       maxReadSize,
	}
	h := NewHydrator(filepath.Join(t.TempDir(), "hydration.db"), false, 512, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatalf("init: %v", err)
	}
	t.Cleanup(func() {
		if err := h.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})

	if err := h.applyUpdateSet(t.Context(), index, []*ltx.FileInfo{fixture.info}); err != nil {
		t.Fatalf("apply updates: %v", err)
	}
	if got := client.largestRead.Load(); got > maxReadSize {
		t.Fatalf("largest read=%d, want at most %d", got, maxReadSize)
	}
}

func TestHydrator_ApplyUpdates_WholeFileBeyondLockPage(t *testing.T) {
	client := newMockReplicaClient()
	pgno := ltx.LockPgno(4096) + 1
	fixture := buildLTXFixtureWithPages(t, 2, 4096, []uint32{1, 2, 3, 4, 5, 6, 7, pgno}, 'n')
	client.addFixture(t, fixture)

	index, err := FetchPageIndex(t.Context(), client, fixture.info)
	if err != nil {
		t.Fatalf("fetch page index: %v", err)
	}
	client.openCount.Store(0)
	client.wholeOpenCount.Store(0)

	h := NewHydrator(filepath.Join(t.TempDir(), "hydration.db"), false, 4096, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatalf("init: %v", err)
	}
	t.Cleanup(func() {
		if err := h.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})

	if err := h.applyUpdateSet(t.Context(), index, []*ltx.FileInfo{fixture.info}); err != nil {
		t.Fatalf("apply updates: %v", err)
	}
	if got, want := client.openCount.Load(), uint64(1); got != want {
		t.Fatalf("open count=%d, want %d", got, want)
	}
	if got, want := client.wholeOpenCount.Load(), uint64(1); got != want {
		t.Fatalf("whole open count=%d, want %d", got, want)
	}

	buf := make([]byte, 4096)
	off := int64(pgno-1) * 4096
	if _, err := h.ReadAt(buf, off); err != nil {
		t.Fatalf("read page beyond lock page: %v", err)
	}
	if !bytes.Equal(buf, bytes.Repeat([]byte{'n'}, 4096)) {
		t.Fatal("page beyond lock page data mismatch")
	}
}

func TestHydrator_ApplyUpdates_SparseFile(t *testing.T) {
	client := newMockReplicaClient()
	fixture := buildLTXFixtureWithPages(t, 2, 4096, []uint32{1, 2, 3, 4, 5, 6, 7, 8}, 'h')
	client.addFixture(t, fixture)

	index, err := FetchPageIndex(t.Context(), client, fixture.info)
	if err != nil {
		t.Fatalf("fetch page index: %v", err)
	}
	updates := map[uint32]ltx.PageIndexElem{2: index[2]}
	client.openCount.Store(0)
	client.wholeOpenCount.Store(0)

	h := NewHydrator(filepath.Join(t.TempDir(), "hydration.db"), false, 4096, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatalf("init: %v", err)
	}
	t.Cleanup(func() {
		if err := h.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})

	if err := h.applyUpdateSet(t.Context(), updates, []*ltx.FileInfo{fixture.info}); err != nil {
		t.Fatalf("apply updates: %v", err)
	}
	if got, want := client.openCount.Load(), uint64(1); got != want {
		t.Fatalf("open count=%d, want %d", got, want)
	}
	if got := client.wholeOpenCount.Load(); got != 0 {
		t.Fatalf("whole open count=%d, want 0", got)
	}
}

func TestHydrator_ApplyUpdates_ReadDuringFetch(t *testing.T) {
	baseClient := newMockReplicaClient()
	fixture := buildLTXFixtureWithPages(t, 2, 4096, []uint32{1, 2, 3, 4, 5, 6, 7, 8}, 'i')
	baseClient.addFixture(t, fixture)

	index, err := FetchPageIndex(t.Context(), baseClient, fixture.info)
	if err != nil {
		t.Fatalf("fetch page index: %v", err)
	}

	client := &blockingOpenReplicaClient{
		mockReplicaClient: baseClient,
		started:           make(chan struct{}),
		release:           make(chan struct{}),
	}
	h := NewHydrator(filepath.Join(t.TempDir(), "hydration.db"), false, 4096, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatalf("init: %v", err)
	}
	t.Cleanup(func() {
		if err := h.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	if err := h.WritePage(1, bytes.Repeat([]byte{'x'}, 4096)); err != nil {
		t.Fatalf("write page: %v", err)
	}

	client.block.Store(true)
	applyErr := make(chan error, 1)
	go func() {
		applyErr <- h.applyUpdateSet(t.Context(), index, []*ltx.FileInfo{fixture.info})
	}()

	select {
	case <-client.started:
	case <-time.After(time.Second):
		t.Fatal("apply did not start remote fetch")
	}

	readErr := make(chan error, 1)
	go func() {
		_, err := h.ReadAt(make([]byte, 4096), 0)
		readErr <- err
	}()

	select {
	case err := <-readErr:
		if err != nil {
			t.Fatalf("read during fetch: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("read blocked during remote fetch")
	}

	close(client.release)
	if err := <-applyErr; err != nil {
		t.Fatalf("apply updates: %v", err)
	}
}

func TestVFSFile_Hydration_ReadDuringIncrementalFetch(t *testing.T) {
	baseClient := newMockReplicaClient()
	pgnos := make([]uint32, 2048)
	for i := range pgnos {
		pgnos[i] = uint32(i + 1)
	}
	initial := buildLTXFixtureWithPages(t, 1, 4096, pgnos, 'j')
	if initial.info.Size <= DefaultEstimatedPageIndexSize {
		t.Fatalf("fixture size=%d, want greater than %d", initial.info.Size, DefaultEstimatedPageIndexSize)
	}
	baseClient.addFixture(t, initial)
	client := &blockingOpenReplicaClient{
		mockReplicaClient: baseClient,
		started:           make(chan struct{}),
		release:           make(chan struct{}),
	}

	f := NewVFSFile(client, "test.db", slog.Default())
	f.hydrationPath = filepath.Join(t.TempDir(), "hydration.db")
	f.PollInterval = time.Hour
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})

	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !f.hydrator.Complete() {
		select {
		case <-deadline.C:
			t.Fatal("hydration did not complete")
		case <-ticker.C:
		}
	}

	client.wholeOpenCount.Store(0)
	baseClient.addFixture(t, buildLTXFixtureWithPages(t, 2, 4096, pgnos, 'k'))
	client.block.Store(true)
	pollErr := make(chan error, 1)
	go func() {
		pollErr <- f.pollReplicaClient(f.ctx)
	}()

	select {
	case <-client.started:
	case <-time.After(time.Second):
		t.Fatal("poll did not start hydration fetch")
	}

	readData := make([]byte, 4096)
	readErr := make(chan error, 1)
	off := int64(pgnos[len(pgnos)-1]-1) * 4096
	go func() {
		_, err := f.ReadAt(readData, off)
		readErr <- err
	}()

	select {
	case err := <-readErr:
		if err != nil {
			t.Fatalf("read during fetch: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("read blocked during hydration fetch")
	}
	if !bytes.Equal(readData, bytes.Repeat([]byte{'k'}, 4096)) {
		t.Fatal("read during hydration fetch returned stale data")
	}

	close(client.release)
	if err := <-pollErr; err != nil {
		t.Fatalf("poll replica client: %v", err)
	}

	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, off); err != nil {
		t.Fatalf("read updated page: %v", err)
	}
	if !bytes.Equal(buf, bytes.Repeat([]byte{'k'}, 4096)) {
		t.Fatal("updated page data mismatch")
	}
	if got, want := client.wholeOpenCount.Load(), uint64(1); got != want {
		t.Fatalf("whole open count=%d, want %d", got, want)
	}
}

func TestVFSFile_Hydration_ApplyFailureFallsBackToRemote(t *testing.T) {
	baseClient := newMockReplicaClient()
	pgnos := make([]uint32, 2048)
	for i := range pgnos {
		pgnos[i] = uint32(i + 1)
	}
	baseClient.addFixture(t, buildLTXFixtureWithPages(t, 1, 4096, pgnos, 'l'))
	openErr := errors.New("whole file unavailable")
	client := &failingWholeOpenReplicaClient{
		mockReplicaClient: baseClient,
		err:               openErr,
	}

	f := NewVFSFile(client, "test.db", slog.Default())
	f.hydrationPath = filepath.Join(t.TempDir(), "hydration.db")
	f.PollInterval = time.Hour
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})

	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !f.hydrator.Complete() {
		select {
		case <-deadline.C:
			t.Fatal("hydration did not complete")
		case <-ticker.C:
		}
	}

	baseClient.addFixture(t, buildLTXFixtureWithPages(t, 2, 4096, pgnos, 'm'))
	client.fail.Store(true)
	if err := f.pollReplicaClient(f.ctx); !errors.Is(err, openErr) {
		t.Fatalf("poll error=%v, want %v", err, openErr)
	}
	if f.hydrator.Complete() {
		t.Fatal("hydrated reads remained enabled after apply failure")
	}
	if err := f.hydrator.Err(); !errors.Is(err, openErr) {
		t.Fatalf("hydration error=%v, want %v", err, openErr)
	}

	buf := make([]byte, 4096)
	off := int64(pgnos[len(pgnos)-1]-1) * 4096
	if _, err := f.ReadAt(buf, off); err != nil {
		t.Fatalf("read remote fallback: %v", err)
	}
	if !bytes.Equal(buf, bytes.Repeat([]byte{'m'}, 4096)) {
		t.Fatal("remote fallback data mismatch")
	}
}

func TestVFSFile_Hydration_FailedApplyDoesNotReenableOnUnlock(t *testing.T) {
	openErr := errors.New("injected whole-file failure")
	baseClient := newMockReplicaClient()
	pgnos := make([]uint32, 2048)
	for i := range pgnos {
		pgnos[i] = uint32(i + 1)
	}
	baseClient.addFixture(t, buildLTXFixtureWithPages(t, 1, 4096, pgnos, 'a'))
	client := &failingWholeOpenReplicaClient{
		mockReplicaClient: baseClient,
		err:               openErr,
	}

	f := NewVFSFile(client, "test.db", slog.Default())
	f.hydrationPath = filepath.Join(t.TempDir(), "hydration.db")
	f.PollInterval = time.Hour
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	waitForHydration(t, f)

	// Simulate deferred-ready state (hydration finished while LockShared was held).
	if err := f.Lock(sqlite3vfs.LockShared); err != nil {
		t.Fatalf("lock shared: %v", err)
	}
	f.mu.Lock()
	f.hydrator.Disable()
	f.hydrationReady = true
	f.mu.Unlock()

	baseClient.addFixture(t, buildLTXFixtureWithPages(t, 2, 4096, pgnos, 'b'))
	client.fail.Store(true)
	if err := f.pollReplicaClient(t.Context()); !errors.Is(err, openErr) {
		t.Fatalf("poll error=%v, want %v", err, openErr)
	}

	// Unlock must not re-enable a failed hydrator, even if SetComplete is called directly.
	if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
		t.Fatalf("unlock: %v", err)
	}
	f.hydrator.SetComplete()
	if f.hydrator.Complete() {
		t.Fatal("hydrated reads were re-enabled after fatal apply failure")
	}
	if err := f.hydrator.Err(); !errors.Is(err, openErr) {
		t.Fatalf("hydration error=%v, want %v", err, openErr)
	}

	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 4096); err != nil {
		t.Fatalf("read remote fallback: %v", err)
	}
	if !bytes.Equal(buf, bytes.Repeat([]byte{'b'}, 4096)) {
		t.Fatalf("remote fallback page 2=%q, want 'b'", buf[0])
	}
}

func TestVFSFile_Hydration_ShrinkMidFetchPreservesUnchangedPages(t *testing.T) {
	baseClient := newMockReplicaClient()
	pgnos1 := make([]uint32, 2049)
	for i := range pgnos1 {
		pgnos1[i] = uint32(i + 1)
	}
	baseClient.addFixture(t, buildLTXFixtureWithPages(t, 1, 4096, pgnos1, 'a'))
	client := &blockingOpenReplicaClient{
		mockReplicaClient: baseClient,
		started:           make(chan struct{}),
		release:           make(chan struct{}),
	}

	f := NewVFSFile(client, "test.db", slog.Default())
	f.hydrationPath = filepath.Join(t.TempDir(), "hydration.db")
	f.PollInterval = time.Hour
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	waitForHydration(t, f)

	// Incremental shrink from 2049 pages to 2048 pages, leaving page 2 unchanged.
	pgnos2 := make([]uint32, 0, 2047)
	pgnos2 = append(pgnos2, 1)
	for pg := uint32(3); pg <= 2048; pg++ {
		pgnos2 = append(pgnos2, pg)
	}
	baseClient.addFixture(t, buildLTXFixtureWithPages(t, 2, 4096, pgnos2, 'b'))
	client.block.Store(true)

	pollDone := make(chan error, 1)
	go func() {
		pollDone <- f.pollReplicaClient(f.ctx)
	}()

	select {
	case <-client.started:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for whole-file hydration fetch")
	}

	// Acquire LockShared mid-fetch so snapshot creation is skipped on applyMu contention.
	if err := f.Lock(sqlite3vfs.LockShared); err != nil {
		t.Fatalf("lock shared: %v", err)
	}
	close(client.release)
	if err := <-pollDone; err != nil {
		t.Fatalf("poll shrink: %v", err)
	}

	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 4096); err != nil {
		t.Fatalf("read unchanged page 2 after shrink: %v", err)
	}
	if !bytes.Equal(buf, bytes.Repeat([]byte{'a'}, 4096)) {
		t.Fatalf("page 2=%q, want 'a'", buf[0])
	}
	if _, err := f.ReadAt(buf, 8192); err != nil {
		t.Fatalf("read updated page 3 after shrink: %v", err)
	}
	if !bytes.Equal(buf, bytes.Repeat([]byte{'b'}, 4096)) {
		t.Fatalf("page 3=%q, want 'b'", buf[0])
	}
	if _, err := f.ReadAt(buf, 2048*4096); err == nil {
		t.Fatal("expected pruned page 2049 to return page not found")
	}

	// Hold LockShared through the next poll (which modifies page 2 and grows back to 2049 pages).
	baseClient.addFixture(t, buildLTXFixtureWithPages(t, 3, 4096, []uint32{2, 2049}, 'c'))
	if err := f.pollReplicaClient(t.Context()); err != nil {
		t.Fatalf("poll growth while locked: %v", err)
	}
	if _, err := f.ReadAt(buf, 4096); err != nil {
		t.Fatalf("repeatable read page 2 during next poll: %v", err)
	}
	if !bytes.Equal(buf, bytes.Repeat([]byte{'a'}, 4096)) {
		t.Fatalf("page 2 during shared lock=%q, want 'a'", buf[0])
	}

	if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
		t.Fatalf("unlock: %v", err)
	}
	if _, err := f.ReadAt(buf, 4096); err != nil {
		t.Fatalf("read page 2 after unlock: %v", err)
	}
	if !bytes.Equal(buf, bytes.Repeat([]byte{'c'}, 4096)) {
		t.Fatalf("page 2 after unlock=%q, want 'c'", buf[0])
	}
}

func TestHydrator_ApplyUpdates_PersistentFailureInvalidatesMetaAndTaints(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "hydration.db")

	baseClient := newMockReplicaClient()
	fx1 := buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2, 3, 4}, 'a')
	baseClient.addFixture(t, fx1)

	h1 := NewHydrator(path, true, 4096, baseClient, slog.Default())
	if err := h1.Init(); err != nil {
		t.Fatalf("init h1: %v", err)
	}
	if err := h1.Restore(t.Context(), []*ltx.FileInfo{fx1.info}); err != nil {
		t.Fatalf("restore h1: %v", err)
	}
	if err := h1.Close(); err != nil {
		t.Fatalf("close h1: %v", err)
	}

	// Reopen persistent hydrator; .meta exists at TXID 1.
	h2 := NewHydrator(path, true, 4096, baseClient, slog.Default())
	if err := h2.Init(); err != nil {
		t.Fatalf("init h2: %v", err)
	}
	if got := h2.TXID(); got != 1 {
		t.Fatalf("resumed txid=%d, want 1", got)
	}

	// Dense fx2 (16 pages) runs in the whole-file loop first (mutating the file), then sparse fx3
	// fails in the per-page loop because it is absent from baseClient.
	pgnos2 := make([]uint32, 16)
	for i := range pgnos2 {
		pgnos2[i] = uint32(i + 1)
	}
	fx2 := buildLTXFixtureWithPages(t, 2, 4096, pgnos2, 'b')
	fx3 := buildLTXFixtureWithPages(t, 3, 4096, []uint32{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17}, 'c')
	baseClient.addFixture(t, fx2)
	idx2, err := FetchPageIndex(t.Context(), baseClient, fx2.info)
	if err != nil {
		t.Fatalf("fetch idx2: %v", err)
	}
	tmpClient := newMockReplicaClient()
	tmpClient.addFixture(t, fx3)
	idx3, err := FetchPageIndex(t.Context(), tmpClient, fx3.info)
	if err != nil {
		t.Fatalf("fetch idx3: %v", err)
	}

	updates := make(map[uint32]ltx.PageIndexElem, len(idx2)+1)
	for k, v := range idx2 {
		updates[k] = v
	}
	updates[17] = idx3[17]
	baseClient.wholeOpenCount.Store(0)
	if err := h2.applyUpdateSet(t.Context(), updates, []*ltx.FileInfo{fx2.info, fx3.info}); err == nil {
		t.Fatal("expected error from missing sparse page")
	}
	if got := baseClient.wholeOpenCount.Load(); got != 1 {
		t.Fatalf("whole open count=%d, want 1", got)
	}

	// Even before Close(), .meta must already be removed so a crash cannot resume TXID 1 with mixed pages.
	if _, err := os.Stat(h2.metaPath()); !os.IsNotExist(err) {
		t.Fatalf("meta file still exists after mutation: err=%v", err)
	}
	if !h2.tainted.Load() {
		t.Fatal("expected hydrator to be tainted after partial failure")
	}
	if err := h2.Close(); err != nil {
		t.Fatalf("close h2: %v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("tainted persistent hydration file was not removed on close: err=%v", err)
	}
}

func TestHydrator_Close_Persistent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "hydration.db")
	client := newMockReplicaClient()

	h := NewHydrator(path, true, 4096, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatalf("init: %v", err)
	}

	h.SetTXID(5)

	if err := h.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	if _, err := os.Stat(path); err != nil {
		t.Fatalf("hydration file should be preserved: %v", err)
	}

	metaPath := path + ".meta"
	data, err := os.ReadFile(metaPath)
	if err != nil {
		t.Fatalf("meta file should exist: %v", err)
	}
	if got := strings.TrimSpace(string(data)); got != "5" {
		t.Fatalf("expected meta TXID=5, got %q", got)
	}
}

func TestHydrator_Restore_WriteFailure(t *testing.T) {
	stack := make([]byte, 1<<20)
	before := strings.Count(string(stack[:runtime.Stack(stack, true)]), "(*Hydrator).Restore.func")
	client := newMockReplicaClient()
	client.closeErr = errors.New("injected hydration input close failure")
	pgnos := make([]uint32, 100)
	for i := range pgnos {
		pgnos[i] = uint32(i + 1)
	}
	fixture := buildLTXFixtureWithPages(t, 1, 4096, pgnos, 'a')
	client.addFixture(t, fixture)

	h := NewHydrator(filepath.Join(t.TempDir(), "hydration.db"), true, 4096, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatal(err)
	}
	if err := h.file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := h.Restore(t.Context(), []*ltx.FileInfo{fixture.info}); !errors.Is(err, client.closeErr) || !errors.Is(err, os.ErrClosed) {
		t.Fatalf("expected hydration closed-file and input-close errors, got %v", err)
	}
	for deadline := time.Now().Add(time.Second); ; {
		after := strings.Count(string(stack[:runtime.Stack(stack, true)]), "(*Hydrator).Restore.func")
		if after <= before {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("hydration compactor outlived failed restore")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestHydrator_Init_Resume(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "hydration.db")
	client := newMockReplicaClient()

	if err := os.WriteFile(path, []byte("existing-db-data"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+".meta", []byte("42\n"), 0600); err != nil {
		t.Fatal(err)
	}

	h := NewHydrator(path, true, 4096, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatalf("init: %v", err)
	}
	defer h.Close()

	if got := h.TXID(); got != 42 {
		t.Fatalf("expected TXID=42, got %d", got)
	}

	data := make([]byte, 16)
	n, err := h.file.ReadAt(data, 0)
	if err != nil && err != io.EOF {
		t.Fatalf("read: %v", err)
	}
	if string(data[:n]) != "existing-db-data" {
		t.Fatalf("file contents should be preserved, got %q", string(data[:n]))
	}
}

func TestHydrator_Close_TempFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "hydration.db")
	client := newMockReplicaClient()

	h := NewHydrator(path, false, 4096, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatalf("init: %v", err)
	}

	h.SetTXID(10)

	if err := h.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("temp hydration file should be deleted")
	}
	if _, err := os.Stat(path + ".meta"); !os.IsNotExist(err) {
		t.Fatalf("meta file should not exist for temp hydrator")
	}
}

func TestHydrator_Init_StaleMeta(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "hydration.db")
	client := newMockReplicaClient()

	if err := os.WriteFile(path+".meta", []byte("99\n"), 0600); err != nil {
		t.Fatal(err)
	}

	h := NewHydrator(path, true, 4096, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatalf("init: %v", err)
	}
	defer h.Close()

	if got := h.TXID(); got != 0 {
		t.Fatalf("expected TXID=0 for stale meta, got %d", got)
	}

	if _, err := os.Stat(path + ".meta"); !os.IsNotExist(err) {
		t.Fatalf("stale meta file should be removed")
	}
}

func TestVFSFile_Hydration_PersistentResumeOnReopen(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'g'))

	hydrationDir := t.TempDir()
	hydrationPath := filepath.Join(hydrationDir, "persistent-hydration.db")

	f := NewVFSFile(client, "test.db", slog.Default())
	f.hydrationPath = hydrationPath
	f.hydrationPersistent = true
	f.PollInterval = 50 * time.Millisecond

	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file (first): %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for f.hydrator == nil || !f.hydrator.Complete() {
		if time.Now().After(deadline) {
			t.Fatalf("first hydration did not complete in time")
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := f.Close(); err != nil {
		t.Fatalf("close vfs file (first): %v", err)
	}

	if _, err := os.Stat(hydrationPath); err != nil {
		t.Fatalf("persistent hydration file should exist after close: %v", err)
	}
	if _, err := os.Stat(hydrationPath + ".meta"); err != nil {
		t.Fatalf("persistent hydration meta should exist after close: %v", err)
	}
	initialInfo, err := os.Stat(hydrationPath)
	if err != nil {
		t.Fatalf("stat hydration file after first close: %v", err)
	}

	f2 := NewVFSFile(client, "test.db", slog.Default())
	f2.hydrationPath = hydrationPath
	f2.hydrationPersistent = true
	f2.PollInterval = 50 * time.Millisecond

	if err := f2.Open(); err != nil {
		t.Fatalf("open vfs file (second): %v", err)
	}

	deadline = time.Now().Add(5 * time.Second)
	for f2.hydrator == nil || !f2.hydrator.Complete() {
		if time.Now().After(deadline) {
			t.Fatalf("second hydration did not complete in time")
		}
		time.Sleep(10 * time.Millisecond)
	}

	if got := f2.hydrator.TXID(); got != 1 {
		t.Fatalf("expected resumed hydration txid=1, got %d", got)
	}
	if err := f2.Close(); err != nil {
		t.Fatalf("close vfs file (second): %v", err)
	}

	reopenedInfo, err := os.Stat(hydrationPath)
	if err != nil {
		t.Fatalf("stat hydration file after second close: %v", err)
	}
	if !reopenedInfo.ModTime().Equal(initialInfo.ModTime()) {
		t.Fatalf("expected hydration file modtime unchanged on reopen resume")
	}
}

func TestVFSFile_PollLevel1DoesNotRegressNewerL0Pages(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'a'))

	f := NewVFSFile(client, "regress.db", slog.Default())
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	defer f.Close()

	client.addFixture(t, buildLTXFixture(t, 2, 'b'))
	client.addFixture(t, buildLTXFixture(t, 3, 'c'))
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll L0: %v", err)
	}
	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatalf("read after L0: %v", err)
	}
	if buf[0] != 'c' {
		t.Fatalf("expected newest L0 page, got %q", buf[0])
	}

	l1 := buildLTXFixture(t, 2, 'b')
	l1.info.Level = 1
	client.addFixture(t, l1)
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll L1: %v", err)
	}
	if got := f.MaxTXID1(); got != 2 {
		t.Fatalf("maxTXID1 = %s, want 2", got)
	}
	if got := f.Pos().TXID; got != 3 {
		t.Fatalf("pos = %s, want 3", got)
	}
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatalf("read after L1: %v", err)
	}
	if buf[0] != 'c' {
		t.Fatalf("L1 poll regressed page 1 to older version %q, want 'c'", buf[0])
	}
}

func TestVFSFile_PollLevel1RecoversStraddlingCompactions(t *testing.T) {
	f, client := openVFSFileAtSnapshot(t, 6, 'a')

	straddler := buildLTXFixtureRange(t, 1, 11, 'b')
	straddler.info.Level = 1
	client.addFixture(t, straddler)
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll straddling L1: %v", err)
	}
	if got := f.MaxTXID1(); got != 11 {
		t.Fatalf("maxTXID1 = %s, want 11", got)
	}

	next := buildLTXFixtureRange(t, 12, 29, 'c')
	next.info.Level = 1
	client.addFixture(t, next)
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll next L1: %v", err)
	}
	if got := f.MaxTXID1(); got != 29 {
		t.Fatalf("maxTXID1 = %s, want 29", got)
	}
	if got := f.Pos().TXID; got != 29 {
		t.Fatalf("pos = %s, want 29", got)
	}

	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatalf("read after L1 recovery: %v", err)
	}
	if buf[0] != 'c' {
		t.Fatalf("read = %q, want newest L1 page 'c'", buf[0])
	}
}

func TestVFSFile_PollLevel1RecoversStraddlerAndNextFileTogether(t *testing.T) {
	f, client := openVFSFileAtSnapshot(t, 6, 'a')

	straddler := buildLTXFixtureRange(t, 1, 11, 'b')
	straddler.info.Level = 1
	client.addFixture(t, straddler)
	next := buildLTXFixtureRange(t, 12, 29, 'c')
	next.info.Level = 1
	client.addFixture(t, next)

	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll L1 files: %v", err)
	}
	if got := f.MaxTXID1(); got != 29 {
		t.Fatalf("maxTXID1 = %s, want 29", got)
	}
	if got := f.Pos().TXID; got != 29 {
		t.Fatalf("pos = %s, want 29", got)
	}
}

func TestVFSFile_PollLevel1KeepsWatermarkForCoveredFile(t *testing.T) {
	f, client := openVFSFileAtSnapshot(t, 6, 'a')

	covered := buildLTXFixtureRange(t, 1, 5, 'b')
	covered.info.Level = 1
	client.addFixture(t, covered)

	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll covered L1: %v", err)
	}
	if got := f.MaxTXID1(); got != 6 {
		t.Fatalf("maxTXID1 = %s, want 6", got)
	}
}

func TestVFSFile_PollLevel1RepointsPageBelowWatermark(t *testing.T) {
	client := newFailingPageReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'a'))
	l0 := buildLTXFixture(t, 2, 'b')
	client.addFixture(t, l0)
	client.addFixture(t, buildLTXFixtureWithPage(t, 3, 4096, 2, 'c'))

	f := NewVFSFile(client, "covered-l1.db", slog.Default())
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	defer f.Close()

	covered := buildLTXFixtureRange(t, 1, 2, 'b')
	covered.info.Level = 1
	client.addFixture(t, covered)
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll covered L1: %v", err)
	}
	if got := f.MaxTXID1(); got != 3 {
		t.Fatalf("maxTXID1 = %s, want 3", got)
	}
	opens := client.opens.Load()
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("repeat poll of covered L1: %v", err)
	}
	if got := client.opens.Load(); got != opens {
		t.Fatalf("repeat poll opened %d unchanged L1 files", got-opens)
	}

	f.mu.Lock()
	elem := f.index[1]
	f.mu.Unlock()
	if elem.Level != 1 || elem.MaxTXID != 2 {
		t.Fatalf("page index = %+v, want L1 at TXID 2", elem)
	}
	client.mu.Lock()
	delete(client.data, client.key(l0.info))
	client.mu.Unlock()
	f.cache.Purge()
	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatalf("read retained L1 page: %v", err)
	}
	if buf[0] != 'b' {
		t.Fatalf("retained L1 page = %q, want 'b'", buf[0])
	}
}

func TestVFSFile_PollIdleSnapshotListRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newCountingReplicaClient()
		f := NewVFSFile(client, "test.db", slog.Default())
		for range 180 {
			if err := f.pollReplicaClient(t.Context()); err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Second)
		}
		if got := client.snapshotCalls.Load(); got != 3 {
			t.Fatalf("snapshot LIST calls=%d, want 3 across 180 idle polls", got)
		}
		if got := client.calls.Load() - client.snapshotCalls.Load(); got != 360 {
			t.Fatalf("L0/L1 LIST calls=%d, want 360", got)
		}
	})
}

func TestVFSFile_PollIdleSnapshotEventually(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newMockReplicaClient()
		snapshot := buildLTXFixtureRange(t, 1, 2, 'a')
		snapshot.info.Level = SnapshotLevel
		client.addFixture(t, snapshot)
		f := NewVFSFile(client, "test.db", slog.Default())
		f.PollInterval = time.Hour
		if err := f.Open(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		if err := f.pollReplicaClient(t.Context()); err != nil {
			t.Fatal(err)
		}
		snapshot = buildLTXFixtureRange(t, 1, 6, 'b')
		snapshot.info.Level = SnapshotLevel
		client.addFixture(t, snapshot)
		for range 59 {
			time.Sleep(time.Second)
			if err := f.pollReplicaClient(t.Context()); err != nil {
				t.Fatal(err)
			}
			if f.Pos().TXID != 2 {
				t.Fatalf("snapshot adopted before cadence elapsed: %s", f.Pos().TXID)
			}
		}
		time.Sleep(time.Second)
		if err := f.pollReplicaClient(t.Context()); err != nil {
			t.Fatal(err)
		}
		if f.Pos().TXID != 6 {
			t.Fatalf("snapshot not adopted after one minute: %s", f.Pos().TXID)
		}
		snapshot = buildLTXFixtureRange(t, 1, 8, 'c')
		snapshot.info.Level = SnapshotLevel
		client.addFixture(t, snapshot)
		if err := f.pollReplicaClient(t.Context()); err != nil {
			t.Fatal(err)
		}
		if f.Pos().TXID != 8 {
			t.Fatalf("progress did not reset reconciliation: %s", f.Pos().TXID)
		}
	})
}

func TestVFSFile_PollSnapshotGapBypassesIdleCadence(t *testing.T) {
	f, client := openVFSFileAtSnapshot(t, 2, 'a')
	if err := f.pollReplicaClient(t.Context()); err != nil {
		t.Fatal(err)
	}
	snapshot := buildLTXFixtureRange(t, 1, 6, 'b')
	snapshot.info.Level = SnapshotLevel
	client.addFixture(t, snapshot)
	tail := buildLTXFixtureRange(t, 7, 8, 'c')
	tail.info.Level = 1
	client.addFixture(t, tail)
	if err := f.pollReplicaClient(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.Pos().TXID != 8 {
		t.Fatalf("gap recovery delayed: %s", f.Pos().TXID)
	}
}

func TestVFSFile_PollIdleSnapshot(t *testing.T) {
	f, client := openVFSFileAtSnapshot(t, 2, 'a')
	snapshot := buildLTXFixtureRange(t, 1, 6, 'b')
	snapshot.info.Level = SnapshotLevel
	snapshot.info.CreatedAt = f.LatestLTXTime().Add(time.Hour)
	client.addFixture(t, snapshot)
	if err := f.pollReplicaClient(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.Pos().TXID != 6 {
		t.Fatalf("idle reader at %s", f.Pos().TXID)
	}
	if got := f.LatestLTXTime(); !got.Equal(snapshot.info.CreatedAt) {
		t.Fatalf("latest LTX time=%v, want snapshot time %v", got, snapshot.info.CreatedAt)
	}
	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	if buf[0] != 'b' {
		t.Fatalf("snapshot page=%q", buf[0])
	}
}

func TestVFSFile_PollSnapshotBehindGlobalPosition(t *testing.T) {
	f, client := openVFSFileAtSnapshot(t, 2, 'a')
	for txid := ltx.TXID(3); txid <= 8; txid++ {
		client.addFixture(t, buildLTXFixture(t, txid, 'c'))
	}
	if err := f.pollReplicaClient(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.Pos().TXID != 8 {
		t.Fatal(f.Pos())
	}
	snapshot := buildLTXFixtureRange(t, 1, 6, 'b')
	snapshot.info.Level = SnapshotLevel
	client.addFixture(t, snapshot)
	oldL1 := buildLTXFixtureRange(t, 5, 6, 'b')
	oldL1.info.Level = 1
	client.addFixture(t, oldL1)
	client.mu.Lock()
	delete(client.data, client.key(snapshot.info))
	client.mu.Unlock()
	if err := f.pollReplicaClient(t.Context()); err != nil {
		t.Fatalf("read snapshot behind global position: %v", err)
	}
	if f.Pos().TXID != 8 {
		t.Fatalf("position regressed: %s", f.Pos().TXID)
	}
}

func TestVFSFile_PollPrefersStraddlerToSnapshot(t *testing.T) {
	f, client := openVFSFileAtSnapshot(t, 2, 'a')
	straddler := buildLTXFixtureRange(t, 1, 8, 'c')
	straddler.info.Level = 1
	client.addFixture(t, straddler)
	client.addFixture(t, buildLTXFixture(t, 5, 'b'))
	snapshot := buildLTXFixtureRange(t, 1, 6, 'b')
	snapshot.info.Level = SnapshotLevel
	client.addFixture(t, snapshot)
	client.mu.Lock()
	delete(client.data, client.key(snapshot.info))
	client.mu.Unlock()
	if err := f.pollReplicaClient(t.Context()); err != nil {
		t.Fatalf("read unnecessary snapshot: %v", err)
	}
	if f.Pos().TXID != 8 {
		t.Fatalf("reader at %s", f.Pos().TXID)
	}
}

func TestVFSFile_PollSnapshotGapReplacesIndex(t *testing.T) {
	for _, locked := range []bool{false, true} {
		t.Run(fmt.Sprint(locked), func(t *testing.T) {
			client := newMockReplicaClient()
			prefix := buildLTXFixtureRangeWithPages(t, 1, 2, 4096, []uint32{1, 2, 3}, 'a')
			prefix.info.Level = SnapshotLevel
			client.addFixture(t, prefix)
			f := NewVFSFile(client, "snapshot-gap.db", slog.Default())
			if err := f.Open(); err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			oldL1 := buildLTXFixtureRangeWithPages(t, 1, 2, 4096, []uint32{1, 2, 3}, 'a')
			oldL1.info.Level = 1
			client.addFixture(t, oldL1)
			buf := make([]byte, 4096)
			if _, err := f.ReadAt(buf, 0); err != nil {
				t.Fatal(err)
			}
			// Warm page 3 in the LRU cache before the shrink so we verify cache purge.
			if _, err := f.ReadAt(buf, 8192); err != nil {
				t.Fatal(err)
			}
			if buf[0] != 'a' {
				t.Fatalf("initial page 3=%q, want a", buf[0])
			}
			if locked {
				if err := f.Lock(sqlite3vfs.LockShared); err != nil {
					t.Fatal(err)
				}
			}
			snapshot := buildLTXFixtureRangeWithPages(t, 1, 6, 4096, []uint32{1, 2}, 'b')
			snapshot.info.Level = SnapshotLevel
			client.addFixture(t, snapshot)
			client.addFixture(t, buildLTXFixtureWithPage(t, 7, 4096, 2, 'c'))
			if err := f.pollReplicaClient(t.Context()); err != nil {
				t.Fatal(err)
			}
			if locked {
				if _, err := f.ReadAt(buf, 0); err != nil {
					t.Fatal(err)
				}
				if buf[0] != 'a' {
					t.Fatalf("active reader changed: %q", buf[0])
				}
				if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := f.ReadAt(buf, 0); err != nil {
				t.Fatal(err)
			}
			if buf[0] != 'b' {
				t.Fatalf("snapshot page=%q", buf[0])
			}
			if _, err := f.ReadAt(buf, 4096); err != nil {
				t.Fatal(err)
			}
			if buf[0] != 'c' {
				t.Fatalf("tail page=%q", buf[0])
			}
			if _, err := f.ReadAt(buf, 8192); err == nil {
				t.Fatal("retired page remains readable")
			}
		})
	}
}

func TestVFSFile_PollMixedSnapshotL0AndL1Gap(t *testing.T) {
	f, client := openVFSFileAtSnapshot(t, 2, 'a')

	snapshot := buildLTXFixtureRangeWithPages(t, 1, 6, 4096, []uint32{1, 2, 3}, 's')
	snapshot.info.Level = SnapshotLevel
	client.addFixture(t, snapshot)

	for txid := ltx.TXID(7); txid <= 9; txid++ {
		client.addFixture(t, buildLTXFixtureRangeWithPages(t, txid, txid, 4096, []uint32{2, 3}, 'l'))
	}
	l1 := buildLTXFixtureRangeWithPages(t, 10, 12, 4096, []uint32{3}, 'c')
	l1.info.Level = 1
	client.addFixture(t, l1)

	if err := f.pollReplicaClient(t.Context()); err != nil {
		t.Fatalf("poll mixed snapshot+L0+L1: %v", err)
	}
	if f.Pos().TXID != 12 {
		t.Fatalf("pos=%s, want 12", f.Pos().TXID)
	}

	buf := make([]byte, 4096)
	for pgno, want := range map[uint32]byte{1: 's', 2: 'l', 3: 'c'} {
		if _, err := f.ReadAt(buf, int64(pgno-1)*4096); err != nil {
			t.Fatalf("read page %d: %v", pgno, err)
		}
		if buf[0] != want {
			t.Fatalf("page %d=%q, want %q", pgno, buf[0], want)
		}
	}
}

func TestVFSFile_PollHydratedSnapshotShrinkTruncates(t *testing.T) {
	client := newMockReplicaClient()
	prefix := buildLTXFixtureRangeWithPages(t, 1, 2, 4096, []uint32{1, 2, 3}, 'a')
	prefix.info.Level = SnapshotLevel
	client.addFixture(t, prefix)

	f := NewVFSFile(client, "hydrated-shrink.db", slog.Default())
	f.hydrationPath = filepath.Join(t.TempDir(), "hydrated-shrink.db")
	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	waitForHydration(t, f)

	snapshot := buildLTXFixtureRangeWithPages(t, 1, 6, 4096, []uint32{1, 2}, 'b')
	snapshot.info.Level = SnapshotLevel
	client.addFixture(t, snapshot)

	if err := f.pollReplicaClient(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.Pos().TXID != 6 {
		t.Fatalf("pos=%s, want 6", f.Pos().TXID)
	}

	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	if buf[0] != 'b' {
		t.Fatalf("page 1=%q, want b", buf[0])
	}
	if n, err := f.ReadAt(buf, 8192); err == nil && n != 0 {
		t.Fatalf("retired page 3 still readable from truncated hydrated file: n=%d", n)
	}
	fi, err := os.Stat(f.hydrationPath)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Size() != 8192 {
		t.Fatalf("hydrated file size=%d, want 8192", fi.Size())
	}
}

func TestVFSFile_HydrationCatchUpAcrossSnapshotAdoption(t *testing.T) {
	client := newMockReplicaClient()
	prefix := buildLTXFixtureRangeWithPages(t, 1, 2, 4096, []uint32{1, 2}, 'a')
	prefix.info.Level = SnapshotLevel
	client.addFixture(t, prefix)

	h := NewHydrator(filepath.Join(t.TempDir(), "catchup.db"), false, 4096, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if err := h.Restore(t.Context(), []*ltx.FileInfo{prefix.info}); err != nil {
		t.Fatal(err)
	}

	// Simulate an unhealable L0 gap covered by snapshot 1-6 (no L0 3..6).
	snapshot := buildLTXFixtureRangeWithPages(t, 1, 6, 4096, []uint32{1, 2}, 'b')
	snapshot.info.Level = SnapshotLevel
	client.addFixture(t, snapshot)

	if err := h.CatchUp(t.Context(), 2, 6); err != nil {
		t.Fatalf("CatchUp across snapshot adoption: %v", err)
	}
	if h.TXID() != 6 {
		t.Fatalf("hydrator txid=%s, want 6", h.TXID())
	}
	buf := make([]byte, 4096)
	if _, err := h.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	if buf[0] != 'b' {
		t.Fatalf("hydrated page 1=%q, want b", buf[0])
	}
}

func TestVFSFile_PollSnapshotCoveredGap(t *testing.T) {
	for _, level := range []int{0, 1} {
		t.Run(fmt.Sprint(level), func(t *testing.T) {
			f, client := openVFSFileAtSnapshot(t, 2, 'a')
			snapshot := buildLTXFixtureRange(t, 1, 6, 'b')
			snapshot.info.Level = SnapshotLevel
			client.addFixture(t, snapshot)
			tail := buildLTXFixtureRange(t, 7, 8, 'c')
			tail.info.Level = level
			client.addFixture(t, tail)
			if err := f.pollReplicaClient(t.Context()); err != nil {
				t.Fatal(err)
			}
			if f.Pos().TXID != 8 {
				t.Fatalf("reader stalled at %s", f.Pos().TXID)
			}
			buf := make([]byte, 4096)
			if _, err := f.ReadAt(buf, 0); err != nil {
				t.Fatal(err)
			}
			if buf[0] != 'c' {
				t.Fatalf("page=%q, want c", buf[0])
			}
		})
	}
}

func TestVFSFile_PollLevel1RejectsRealGap(t *testing.T) {
	f, client := openVFSFileAtSnapshot(t, 6, 'a')

	gap := buildLTXFixtureRange(t, 8, 11, 'b')
	gap.info.Level = 1
	client.addFixture(t, gap)

	err := f.pollReplicaClient(context.Background())
	if err == nil {
		t.Fatal("expected non-contiguous L1 error")
	}
	if got, want := err.Error(), "poll L1: non-contiguous ltx file: level=1, current=0000000000000006, next=0000000000000008-000000000000000b"; got != want {
		t.Fatalf("error = %q, want %q", got, want)
	}
}

func TestVFSFile_PollLevel1RecoversFirstFileStartingAboveOne(t *testing.T) {
	f, client := openVFSFileAtSnapshot(t, 6, 'a')

	straddler := buildLTXFixtureRange(t, 4, 9, 'b')
	straddler.info.Level = 1
	client.addFixture(t, straddler)

	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll first L1: %v", err)
	}
	if got := f.MaxTXID1(); got != 9 {
		t.Fatalf("maxTXID1 = %s, want 9", got)
	}
}

func TestVFSFile_PollStraddlingLevel1DoesNotRegressNewerL0Pages(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'a'))

	f := NewVFSFile(client, "straddling-regress.db", slog.Default())
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	defer f.Close()

	client.addFixture(t, buildLTXFixture(t, 2, 'b'))
	client.addFixture(t, buildLTXFixture(t, 3, 'c'))
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll L0: %v", err)
	}

	l1 := buildLTXFixtureRange(t, 1, 2, 'b')
	l1.info.Level = 1
	client.addFixture(t, l1)
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll straddling L1: %v", err)
	}

	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatalf("read after L1: %v", err)
	}
	if buf[0] != 'c' {
		t.Fatalf("L1 poll regressed page 1 to %q, want 'c'", buf[0])
	}
}

func TestVFSFile_PendingLevel1DoesNotRegressNewerL0Pages(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'a'))

	f := NewVFSFile(client, "pending-regress.db", slog.Default())
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	defer f.Close()

	client.addFixture(t, buildLTXFixture(t, 2, 'b'))
	client.addFixture(t, buildLTXFixture(t, 3, 'c'))
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll L0: %v", err)
	}
	if err := f.Lock(sqlite3vfs.LockShared); err != nil {
		t.Fatalf("lock shared: %v", err)
	}

	l1 := buildLTXFixture(t, 2, 'b')
	l1.info.Level = 1
	client.addFixture(t, l1)
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll L1: %v", err)
	}
	f.mu.Lock()
	elem, ok := f.pending[1]
	f.mu.Unlock()
	if ok {
		t.Fatalf("pending page regressed to L1 entry %+v", elem)
	}
	if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
		t.Fatalf("unlock: %v", err)
	}

	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatalf("read after unlock: %v", err)
	}
	if buf[0] != 'c' {
		t.Fatalf("L1 poll regressed page 1 to %q, want 'c'", buf[0])
	}
}

func TestVFSFile_HydratedLevel1DoesNotRegressNewerL0Pages(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'a'))

	f := NewVFSFile(client, "hydrated-regress.db", slog.Default())
	f.hydrationPath = filepath.Join(t.TempDir(), "hydrated-regress.db")
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	defer f.Close()
	waitForHydration(t, f)

	client.addFixture(t, buildLTXFixture(t, 2, 'b'))
	client.addFixture(t, buildLTXFixture(t, 3, 'c'))
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll L0: %v", err)
	}

	l1 := buildLTXFixture(t, 2, 'b')
	l1.info.Level = 1
	client.addFixture(t, l1)
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll L1: %v", err)
	}

	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatalf("read hydrated page: %v", err)
	}
	if buf[0] != 'c' {
		t.Fatalf("L1 poll regressed hydrated page 1 to %q, want 'c'", buf[0])
	}
}

func TestVFSFile_PollLevel1RepointsEqualTXIDPage(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'a'))
	l0 := buildLTXFixture(t, 2, 'b')
	client.addFixture(t, l0)

	f := NewVFSFile(client, "equal-txid.db", slog.Default())
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	defer f.Close()

	f.mu.Lock()
	elem := f.index[1]
	anchored := f.maxTXID1Anchored
	f.mu.Unlock()
	if elem.Level != 0 || elem.MaxTXID != 2 || anchored {
		t.Fatalf("initial page index = %+v, anchored=%t; want unanchored level 0 at TXID 2", elem, anchored)
	}

	l1 := buildLTXFixtureRange(t, 1, 2, 'b')
	l1.info.Level = 1
	client.addFixture(t, l1)
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll L1: %v", err)
	}

	f.mu.Lock()
	elem = f.index[1]
	anchored = f.maxTXID1Anchored
	f.mu.Unlock()
	if elem.Level != 1 || elem.MaxTXID != 2 || !anchored {
		t.Fatalf("page index = %+v, anchored=%t; want anchored level 1 at TXID 2", elem, anchored)
	}

	client.mu.Lock()
	delete(client.data, client.key(l0.info))
	client.mu.Unlock()
	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatalf("read compacted page: %v", err)
	}
	if buf[0] != 'b' {
		t.Fatalf("read compacted page = %q, want 'b'", buf[0])
	}
}

func TestVFSFile_PollLevel1RepointsEqualTXIDPageBeforeSuccessor(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'a'))
	l0 := buildLTXFixture(t, 2, 'b')
	client.addFixture(t, l0)

	f := NewVFSFile(client, "equal-txid-successor.db", slog.Default())
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	defer f.Close()

	l1 := buildLTXFixtureRange(t, 1, 2, 'b')
	l1.info.Level = 1
	client.addFixture(t, l1)
	successor := buildLTXFixtureWithPage(t, 3, 4096, 2, 'c')
	successor.info.Level = 1
	client.addFixture(t, successor)

	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll L1: %v", err)
	}

	f.mu.Lock()
	elem := f.index[1]
	f.mu.Unlock()
	if elem.Level != 1 || elem.MaxTXID != 2 {
		t.Fatalf("page index = %+v, want L1 at TXID 2", elem)
	}

	client.mu.Lock()
	delete(client.data, client.key(l0.info))
	client.mu.Unlock()
	f.cache.Purge()
	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatalf("read retained L1 page: %v", err)
	}
	if buf[0] != 'b' {
		t.Fatalf("retained L1 page = %q, want 'b'", buf[0])
	}
}

func TestVFSFile_PollLevel1KeepsNewerL0Page(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'a'))

	f := NewVFSFile(client, "newer-l0.db", slog.Default())
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	defer f.Close()

	client.addFixture(t, buildLTXFixture(t, 2, 'b'))
	client.addFixture(t, buildLTXFixture(t, 3, 'c'))
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll L0: %v", err)
	}

	l1 := buildLTXFixture(t, 2, 'b')
	l1.info.Level = 1
	client.addFixture(t, l1)
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll L1: %v", err)
	}

	f.mu.Lock()
	elem := f.index[1]
	f.mu.Unlock()
	if elem.Level != 0 || elem.MaxTXID != 3 {
		t.Fatalf("page index = %+v, want level 0 at TXID 3", elem)
	}
	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatalf("read newer L0 page: %v", err)
	}
	if buf[0] != 'c' {
		t.Fatalf("read newer L0 page = %q, want 'c'", buf[0])
	}
}

func TestVFSFile_PollOlderLevel1KeepsNewerL0Growth(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'a'))

	f := NewVFSFile(client, "older-l1-growth.db", slog.Default())
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	defer f.Close()

	client.addFixture(t, buildLTXFixtureWithPage(t, 2, 4096, 2, 'b'))
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll L0 growth: %v", err)
	}

	l1 := buildLTXFixture(t, 1, 'a')
	l1.info.Level = 1
	client.addFixture(t, l1)
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll older L1: %v", err)
	}

	f.mu.Lock()
	commit := f.commit
	_, hasPage2 := f.index[2]
	f.mu.Unlock()
	if commit != 2 || !hasPage2 {
		t.Fatalf("older L1 discarded newer L0 growth: commit=%d, hasPage2=%t", commit, hasPage2)
	}
	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 4096); err != nil {
		t.Fatalf("read newer L0 page: %v", err)
	}
	if buf[0] != 'b' {
		t.Fatalf("newer L0 page = %q, want 'b'", buf[0])
	}
}

func TestVFSFile_HydrationUpdateFailureDisablesHydration(t *testing.T) {
	client := newFailingPageReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'a'))

	f := NewVFSFile(client, "hydration-failure.db", slog.Default())
	f.hydrationPath = filepath.Join(t.TempDir(), "hydration-failure.db")
	if err := f.Open(); err != nil {
		t.Fatalf("open vfs file: %v", err)
	}
	defer f.Close()
	waitForHydration(t, f)

	client.addFixture(t, buildLTXFixture(t, 2, 'b'))
	l1 := buildLTXFixture(t, 2, 'b')
	l1.info.Level = 1
	client.addFixture(t, l1)
	client.failPageReads.Store(true)

	err := f.pollReplicaClient(context.Background())
	if err == nil || !strings.Contains(err.Error(), "apply hydration updates") {
		t.Fatalf("poll error = %v, want hydration update failure", err)
	}
	if f.hydrator.Complete() {
		t.Fatal("hydration remained enabled after update failure")
	}
	if got := f.Pos().TXID; got != 2 {
		t.Fatalf("pos = %s, want 2", got)
	}
	if got := f.MaxTXID1(); got != 2 {
		t.Fatalf("maxTXID1 = %s, want 2", got)
	}

	client.failPageReads.Store(false)
	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatalf("read remote fallback: %v", err)
	}
	if buf[0] != 'b' {
		t.Fatalf("read remote fallback = %q, want 'b'", buf[0])
	}
}

func TestVFSFile_Hydration_RepeatableReads(t *testing.T) {
	for _, hydrated := range []bool{false, true} {
		t.Run(fmt.Sprintf("hydrated=%t", hydrated), func(t *testing.T) {
			client := newMockReplicaClient()
			client.addFixture(t, buildLTXFixture(t, 1, 'a'))
			f := NewVFSFile(client, "repeatable.db", slog.Default())
			f.PollInterval = time.Hour
			if hydrated {
				f.hydrationPath = filepath.Join(t.TempDir(), "hydrated.db")
			}
			if err := f.Open(); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := f.Close(); err != nil {
					t.Error(err)
				}
			}()
			if hydrated {
				waitForHydration(t, f)
			}
			read := func(want byte) {
				t.Helper()
				f.cache.Purge()
				buf := make([]byte, 4096)
				if _, err := f.ReadAt(buf, 0); err != nil {
					t.Fatal(err)
				}
				if buf[100] != want {
					t.Fatalf("read = %q, want %q", buf[100], want)
				}
			}
			if err := f.Lock(sqlite3vfs.LockShared); err != nil {
				t.Fatal(err)
			}
			read('a')
			for txid := ltx.TXID(2); txid <= 3; txid++ {
				client.addFixture(t, buildLTXFixture(t, txid, byte('a'+txid-1)))
				if err := f.pollReplicaClient(context.Background()); err != nil {
					t.Fatal(err)
				}
				read('a')
			}
			if err := f.Unlock(sqlite3vfs.LockShared); err != nil {
				t.Fatal(err)
			}
			read('a')
			if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
				t.Fatal(err)
			}
			if err := f.Lock(sqlite3vfs.LockShared); err != nil {
				t.Fatal(err)
			}
			read('c')
			if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestVFSFile_Hydration_UnlockWithoutReplicaReads(t *testing.T) {
	client := newFailingPageReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'a'))
	f := NewVFSFile(client, "unlock-local.db", slog.Default())
	f.PollInterval = time.Hour
	f.hydrationPath = filepath.Join(t.TempDir(), "hydrated.db")
	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	}()
	waitForHydration(t, f)
	if err := f.Lock(sqlite3vfs.LockShared); err != nil {
		t.Fatal(err)
	}
	client.addFixture(t, buildLTXFixture(t, 2, 'b'))
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatal(err)
	}
	client.failPageReads.Store(true)
	if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
		t.Fatalf("unlock must not fetch replica pages: %v", err)
	}
	if !f.hydrator.Complete() {
		t.Fatal("unlock disabled hydration")
	}
	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	if buf[100] != 'b' {
		t.Fatalf("read = %q, want 'b'", buf[100])
	}
}

type snapshotTestVFS struct {
	*VFS
	file *VFSFile
}

func (v *snapshotTestVFS) Open(name string, flags sqlite3vfs.OpenFlag) (sqlite3vfs.File, sqlite3vfs.OpenFlag, error) {
	return v.OpenURI(name, nil, flags)
}

func (v *snapshotTestVFS) OpenURI(name string, params map[string]string, flags sqlite3vfs.OpenFlag) (sqlite3vfs.File, sqlite3vfs.OpenFlag, error) {
	f, outFlags, err := v.VFS.OpenURI(name, params, flags)
	if mainFile, ok := f.(*VFSFile); ok {
		v.file = mainFile
	}
	return f, outFlags, err
}

func TestVFSFile_Hydration_SQLiteRepeatableReads(t *testing.T) {
	path := filepath.Join(t.TempDir(), "source.db")
	source, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := source.Close(); err != nil {
			t.Error(err)
		}
	}()
	if _, err := source.Exec(`PRAGMA page_size=4096;
		CREATE TABLE cache_probe (id INTEGER PRIMARY KEY, generation INTEGER NOT NULL, payload BLOB NOT NULL);
		WITH RECURSIVE numbers(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM numbers WHERE n<2048)
		INSERT INTO cache_probe SELECT n, 0, zeroblob(3500) FROM numbers;`); err != nil {
		t.Fatal(err)
	}
	client := newMockReplicaClient()
	publish := func(txid ltx.TXID) {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		enc, err := ltx.NewEncoder(&buf)
		if err != nil {
			t.Fatal(err)
		}
		pages := uint32(len(data) / 4096)
		if err := enc.EncodeHeader(ltx.Header{Version: ltx.Version, PageSize: 4096, Commit: pages, MinTXID: txid, MaxTXID: txid, Flags: ltx.HeaderFlagNoChecksum}); err != nil {
			t.Fatal(err)
		}
		for pgno := uint32(1); pgno <= pages; pgno++ {
			if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, data[(pgno-1)*4096:pgno*4096]); err != nil {
				t.Fatal(err)
			}
		}
		if err := enc.Close(); err != nil {
			t.Fatal(err)
		}
		client.addFixture(t, &ltxFixture{info: &ltx.FileInfo{Level: 0, MinTXID: txid, MaxTXID: txid, Size: int64(buf.Len()), CreatedAt: time.Now()}, data: buf.Bytes()})
	}
	publish(1)
	vfs := &snapshotTestVFS{VFS: NewVFS(client, slog.Default())}
	vfs.HydrationEnabled = true
	vfs.PollInterval = time.Hour
	name := fmt.Sprintf("repeatable-%d", time.Now().UnixNano())
	if err := sqlite3vfs.RegisterVFS(name, vfs); err != nil {
		t.Fatal(err)
	}
	reader, err := sql.Open("sqlite3", "file:replica.db?vfs="+name+"&mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := reader.Close(); err != nil {
			t.Error(err)
		}
	}()
	reader.SetMaxOpenConns(1)
	if _, err := reader.Exec("PRAGMA cache_size=-1024; PRAGMA mmap_size=0;"); err != nil {
		t.Fatal(err)
	}
	waitForHydration(t, vfs.file)
	if _, err := reader.Exec("BEGIN"); err != nil {
		t.Fatal(err)
	}
	query := func(want int) {
		t.Helper()
		var count, min, max int
		if err := reader.QueryRow("SELECT count(*), min(generation), max(generation) FROM cache_probe NOT INDEXED").Scan(&count, &min, &max); err != nil {
			t.Fatal(err)
		}
		if count != 2048 || min != want || max != want {
			t.Fatalf("query = %d | %d | %d, want 2048 | %d | %d", count, min, max, want, want)
		}
	}
	query(0)
	if _, err := source.Exec("UPDATE cache_probe SET generation=1"); err != nil {
		t.Fatal(err)
	}
	publish(2)
	if err := vfs.file.pollReplicaClient(context.Background()); err != nil {
		t.Fatal(err)
	}
	query(0)
	if _, err := reader.Exec("COMMIT"); err != nil {
		t.Fatal(err)
	}
	query(1)
}

func TestVFSFile_Hydration_LocalSnapshot(t *testing.T) {
	for _, closeFile := range []bool{false, true} {
		t.Run(fmt.Sprintf("close=%t", closeFile), func(t *testing.T) {
			client := newFailingPageReplicaClient()
			client.addFixture(t, buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2, 3}, 'a'))
			f := NewVFSFile(client, "snapshot.db", slog.Default())
			f.PollInterval = time.Hour
			f.hydrationPath = filepath.Join(t.TempDir(), "hydrated.db")
			if err := f.Open(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if f != nil {
					if err := f.Close(); err != nil {
						t.Error(err)
					}
				}
			})
			waitForHydration(t, f)
			if err := f.Lock(sqlite3vfs.LockShared); err != nil {
				t.Fatal(err)
			}
			for txid := ltx.TXID(2); txid <= 3; txid++ {
				want := byte('a' + txid - 1)
				client.addFixture(t, buildLTXFixtureWithPages(t, txid, 4096, []uint32{2, 4}, want))
				if err := f.pollReplicaClient(context.Background()); err != nil {
					t.Fatal(err)
				}
				buf := make([]byte, 4096)
				if _, err := f.hydrator.file.ReadAt(buf, 4096); err != nil {
					t.Fatal(err)
				}
				if buf[100] != want {
					t.Fatalf("poll did not update hydrated file: got %q, want %q", buf[100], want)
				}
				client.failPageReads.Store(true)
				if _, err := f.ReadAt(buf, 4096); err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(buf, bytes.Repeat([]byte{'a'}, 4096)) {
					t.Fatal("snapshot page changed")
				}
				spanning := make([]byte, 4096+200)
				if _, err := f.hydrator.ReadAt(spanning, 4096-100); err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(spanning, bytes.Repeat([]byte{'a'}, len(spanning))) {
					t.Fatal("read spanning snapshot and unchanged pages changed")
				}
				client.failPageReads.Store(false)
			}
			snapshotPath := f.hydrator.snapshot.Name()
			if closeFile {
				if err := f.Close(); err != nil {
					t.Fatal(err)
				}
				f = nil
			} else {
				client.failPageReads.Store(true)
				if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
					t.Fatal(err)
				}
				if err := f.Lock(sqlite3vfs.LockShared); err != nil {
					t.Fatal(err)
				}
				buf := make([]byte, 4096)
				if _, err := f.ReadAt(buf, 4096); err != nil {
					t.Fatal(err)
				}
				if buf[100] != 'c' {
					t.Fatalf("next transaction read = %q, want 'c'", buf[100])
				}
			}
			if _, err := os.Stat(snapshotPath); !os.IsNotExist(err) {
				t.Fatalf("snapshot remains after release: %v", err)
			}
		})
	}
}

func TestVFSFile_Hydration_SnapshotFailure(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixture(t, 1, 'a'))
	f := NewVFSFile(client, "snapshot-failure.db", slog.Default())
	f.PollInterval = time.Hour
	f.hydrationPath = filepath.Join(t.TempDir(), "hydrated.db")
	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	}()
	waitForHydration(t, f)
	if err := f.Lock(sqlite3vfs.LockShared); err != nil {
		t.Fatal(err)
	}
	path := f.hydrator.path
	f.hydrator.path = filepath.Join(t.TempDir(), "missing", "hydrated.db")
	client.addFixture(t, buildLTXFixture(t, 2, 'b'))
	err := f.pollReplicaClient(context.Background())
	f.hydrator.path = path
	if err == nil || !strings.Contains(err.Error(), "create hydration snapshot") {
		t.Fatalf("poll error = %v, want snapshot failure", err)
	}
	if f.hydrator.Complete() {
		t.Fatal("hydration remained enabled after snapshot failure")
	}
	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	if buf[100] != 'a' {
		t.Fatalf("snapshot fallback = %q, want 'a'", buf[100])
	}
	if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
		t.Fatal(err)
	}
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	if buf[100] != 'b' {
		t.Fatalf("current fallback = %q, want 'b'", buf[100])
	}
}

func TestHydrator_SnapshotLocalWrite(t *testing.T) {
	h := NewHydrator(filepath.Join(t.TempDir(), "hydrated.db"), false, 4096, newMockReplicaClient(), slog.Default())
	if err := h.Init(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := h.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := h.WritePage(1, bytes.Repeat([]byte{'a'}, 4096)); err != nil {
		t.Fatal(err)
	}
	h.beginSnapshot(1)
	h.mu.Lock()
	err := h.preserveSnapshotPage(1)
	h.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err := h.WritePage(1, bytes.Repeat([]byte{'b'}, 4096)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4096)
	if _, err := h.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	if buf[100] != 'b' {
		t.Fatalf("local write hidden by snapshot: got %q, want 'b'", buf[100])
	}
}

func TestVFSFile_Hydration_CompletionPreservesActiveRead(t *testing.T) {
	for _, failUpdate := range []bool{false, true} {
		t.Run(fmt.Sprintf("failUpdate=%t", failUpdate), func(t *testing.T) {
			client := newFailingPageReplicaClient()
			initial := buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2}, 'a')
			client.addFixture(t, initial)
			f := NewVFSFile(client, "initial-read.db", slog.Default())
			f.PollInterval = time.Hour
			if err := f.Open(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := f.Close(); err != nil {
					t.Error(err)
				}
			})
			f.hydrator = NewHydrator(filepath.Join(t.TempDir(), "hydrated.db"), false, 4096, client, slog.Default())
			if err := f.hydrator.Init(); err != nil {
				t.Fatal(err)
			}
			if err := f.Lock(sqlite3vfs.LockShared); err != nil {
				t.Fatal(err)
			}
			page := make([]byte, 4096)
			if _, err := f.ReadAt(page, 0); err != nil {
				t.Fatal(err)
			}
			if page[128] != 'a' {
				t.Fatal("initial read is not the expected fixture")
			}
			client.addFixture(t, buildLTXFixtureWithPages(t, 2, 4096, []uint32{1, 2}, 'b'))
			if err := f.pollReplicaClient(context.Background()); err != nil {
				t.Fatal(err)
			}
			f.wg.Add(1)
			f.runHydration([]*ltx.FileInfo{initial.info})
			if _, err := f.ReadAt(page, 4096); err != nil {
				t.Fatal(err)
			}
			if page[128] != 'a' {
				t.Fatalf("hydration completion changed active snapshot to %q", page[128])
			}
			if f.hydrator.Complete() {
				t.Fatal("hydration activated during shared read")
			}
			client.failPageReads.Store(failUpdate)
			client.addFixture(t, buildLTXFixtureWithPages(t, 3, 4096, []uint32{1, 2}, 'c'))
			err := f.pollReplicaClient(context.Background())
			if failUpdate {
				if err == nil || !strings.Contains(err.Error(), "apply hydration updates") {
					t.Fatalf("poll error = %v, want hydration update failure", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			client.failPageReads.Store(false)
			if err := f.Unlock(sqlite3vfs.LockShared); err != nil {
				t.Fatal(err)
			}
			f.cache.Purge()
			if _, err := f.ReadAt(page, 4096); err != nil {
				t.Fatal(err)
			}
			if page[128] != 'a' {
				t.Fatalf("shared unlock changed active snapshot to %q", page[128])
			}
			if f.hydrator.Complete() {
				t.Fatal("shared unlock activated hydration")
			}
			client.failPageReads.Store(true)
			if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
				t.Fatal(err)
			}
			if got := f.hydrator.Complete(); got != !failUpdate {
				t.Fatalf("hydration active = %t, want %t", got, !failUpdate)
			}
			client.failPageReads.Store(false)
			if _, err := f.ReadAt(page, 4096); err != nil {
				t.Fatal(err)
			}
			if page[128] != 'c' {
				t.Fatalf("released snapshot did not advance: %q", page[128])
			}
		})
	}
}

func TestHydrator_Restore_CancelsSourceOnWriteError(t *testing.T) {
	t.Run("ContextUnblocksRead", func(t *testing.T) { testHydratorRestoreWriteError(t, false) })
	t.Run("CloseUnblocksRead", func(t *testing.T) { testHydratorRestoreWriteError(t, true) })
}

func testHydratorRestoreWriteError(t *testing.T, closeUnblocksRead bool) {
	t.Helper()
	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		t.Fatal(err)
	}
	hdr := ltx.Header{Version: ltx.Version, Flags: ltx.HeaderFlagNoChecksum, PageSize: 512, Commit: 2, MinTXID: 1, MaxTXID: 1}
	if err := enc.EncodeHeader(hdr); err != nil {
		t.Fatal(err)
	}
	if err := enc.EncodePage(ltx.PageHeader{Pgno: 1}, make([]byte, 512)); err != nil {
		t.Fatal(err)
	}
	closeErr := errors.New("close hydration source")
	client := &cancelledHydrationClient{ReplicaClient: newMockReplicaClient(), data: buf.Bytes(), closeErr: closeErr}
	var sourceWriter *io.PipeWriter
	if closeUnblocksRead {
		client.pipe, sourceWriter = io.Pipe()
		defer sourceWriter.Close()
	}
	h := NewHydrator(filepath.Join(t.TempDir(), "hydration.db"), false, 512, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatal(err)
	}
	if err := h.file.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- h.Restore(ctx, []*ltx.FileInfo{{MinTXID: 1, MaxTXID: 1, Size: int64(buf.Len())}}) }()
	select {
	case err := <-done:
		if !errors.Is(err, os.ErrClosed) || !errors.Is(err, closeErr) {
			t.Fatalf("want destination and source close errors, got %v", err)
		}
		if got := client.closeN.Load(); got != 1 {
			t.Fatalf("source closed %d times, want 1", got)
		}
	case <-time.After(time.Second):
		cancel()
		if sourceWriter != nil {
			_ = sourceWriter.Close()
		}
		<-done
		t.Fatal("hydration did not stop its source after destination failure")
	}
}

type cancelledHydrationClient struct {
	ReplicaClient
	data     []byte
	closeErr error
	pipe     *io.PipeReader
	closeN   atomic.Int32
}

func (c *cancelledHydrationClient) OpenLTXFile(ctx context.Context, _ int, _, _ ltx.TXID, _, _ int64) (io.ReadCloser, error) {
	return &cancelledHydrationReader{Reader: bytes.NewReader(c.data), ctx: ctx, client: c}, nil
}

type cancelledHydrationReader struct {
	*bytes.Reader
	ctx    context.Context
	client *cancelledHydrationClient
}

func (r *cancelledHydrationReader) Read(p []byte) (int, error) {
	if r.Len() == 0 {
		if r.client.pipe != nil {
			return r.client.pipe.Read(p)
		}
		<-r.ctx.Done()
		return 0, r.ctx.Err()
	}
	return r.Reader.Read(p)
}

func (r *cancelledHydrationReader) Close() error {
	<-r.ctx.Done()
	r.client.closeN.Add(1)
	if r.client.pipe != nil {
		_ = r.client.pipe.Close()
	}
	return r.client.closeErr
}

func TestHydrator_ApplyLTX_VerifiesFile(t *testing.T) {
	newHydrator := func(t *testing.T, client ReplicaClient) *Hydrator {
		t.Helper()
		h := NewHydrator(filepath.Join(t.TempDir(), "hydration.db"), false, 4096, client, slog.Default())
		if err := h.Init(); err != nil {
			t.Fatalf("init: %v", err)
		}
		t.Cleanup(func() {
			if err := h.Close(); err != nil {
				t.Error(err)
			}
		})
		return h
	}

	t.Run("CorruptChecksumRejected", func(t *testing.T) {
		client := newMockReplicaClient()
		fx := buildLTXFixture(t, 1, 'a')
		fx.data = bytes.Clone(fx.data)
		fx.data[len(fx.data)-1] ^= 0xFF // flip a byte of the trailer's file checksum
		client.addFixture(t, fx)
		h := newHydrator(t, client)
		if err := h.ApplyLTX(context.Background(), fx.info); err == nil {
			t.Fatal("expected ApplyLTX to reject a file whose checksum does not verify")
		}
	})

	t.Run("TaintedPersistentHydrationIsDiscarded", func(t *testing.T) {
		client := newMockReplicaClient()
		fx := buildLTXFixture(t, 1, 'a')
		fx.data = bytes.Clone(fx.data)
		fx.data[len(fx.data)-1] ^= 0xFF
		client.addFixture(t, fx)
		path := filepath.Join(t.TempDir(), "hydration.db")
		h := NewHydrator(path, true, 4096, client, slog.Default())
		if err := h.Init(); err != nil {
			t.Fatalf("init: %v", err)
		}
		h.SetTXID(1)
		if err := h.ApplyLTX(context.Background(), fx.info); err == nil {
			t.Fatal("expected verification failure")
		}
		if !h.tainted.Load() {
			t.Fatal("expected hydrator to be tainted")
		}
		if err := h.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		if _, err := os.Stat(path + ".meta"); !os.IsNotExist(err) {
			t.Fatalf("tainted persistent hydration must not save meta for resume (err=%v)", err)
		}
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("tainted persistent hydration file must be removed (err=%v)", err)
		}
	})

	t.Run("PersistentMetaRemovedBeforePagesChange", func(t *testing.T) {
		client := newMockReplicaClient()
		valid := buildLTXFixture(t, 1, 'a')
		client.addFixture(t, valid)
		path := filepath.Join(t.TempDir(), "hydration.db")
		h := NewHydrator(path, true, 4096, client, slog.Default())
		if err := h.Init(); err != nil {
			t.Fatalf("init: %v", err)
		}
		if err := h.ApplyLTX(context.Background(), valid.info); err != nil {
			t.Fatalf("apply valid file: %v", err)
		}
		h.SetTXID(1)
		if err := h.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}

		corrupt := buildLTXFixtureWithPages(t, 2, 4096, []uint32{1}, 'b')
		corrupt.data = bytes.Clone(corrupt.data)
		corrupt.data[len(corrupt.data)-1] ^= 0xFF
		client.addFixture(t, corrupt)
		h = NewHydrator(path, true, 4096, client, slog.Default())
		if err := h.Init(); err != nil {
			t.Fatalf("resume: %v", err)
		}
		if got := h.TXID(); got != 1 {
			t.Fatalf("expected to resume at TXID 1, got %d", got)
		}
		if err := h.ApplyLTX(context.Background(), corrupt.info); err == nil {
			t.Fatal("expected verification failure")
		}
		if _, err := os.Stat(path + ".meta"); !os.IsNotExist(err) {
			t.Fatalf("meta must be removed before a changed file can be resumed (err=%v)", err)
		}
		if err := h.Close(); err != nil {
			t.Fatalf("close tainted hydrator: %v", err)
		}
	})

	t.Run("MidFileCorruptionTaints", func(t *testing.T) {
		client := newMockReplicaClient()
		fx := buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2}, 'a')
		fx.data = bytes.Clone(fx.data)
		// Corrupt the second page frame's header so decoding fails after
		// page 1 has already been written to the hydration file. Frames are
		// LZ4-compressed, so locate the second one from the first frame's
		// size field rather than the page size.
		firstFrame := ltx.HeaderSize
		firstSize := int(binary.BigEndian.Uint32(fx.data[firstFrame+ltx.PageHeaderSize:]))
		second := firstFrame + ltx.PageHeaderSize + 4 + firstSize
		fx.data[second+4] = 0xFF
		client.addFixture(t, fx)
		path := filepath.Join(t.TempDir(), "hydration.db")
		h := NewHydrator(path, true, 4096, client, slog.Default())
		if err := h.Init(); err != nil {
			t.Fatalf("init: %v", err)
		}
		h.SetTXID(1)
		if err := h.ApplyLTX(context.Background(), fx.info); err == nil || !strings.Contains(err.Error(), "decode page: invalid page header flags") {
			t.Fatalf("expected page decoding failure, got %v", err)
		}
		if !h.tainted.Load() {
			t.Fatal("expected hydrator to be tainted after a mid-file failure")
		}
		if err := h.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		if _, err := os.Stat(path + ".meta"); !os.IsNotExist(err) {
			t.Fatalf("meta must not be saved for a tainted hydration (err=%v)", err)
		}
	})

	t.Run("TruncatedIndexRejected", func(t *testing.T) {
		client := newMockReplicaClient()
		fx := buildLTXFixture(t, 1, 'a')
		fx.data = bytes.Clone(fx.data[:len(fx.data)-ltx.TrailerSize-4])
		client.addFixture(t, fx)
		h := newHydrator(t, client)
		if err := h.ApplyLTX(context.Background(), fx.info); err == nil {
			t.Fatal("expected ApplyLTX to reject a truncated file")
		}
	})
}

func TestHydrator_ApplyLTX_Canceled(t *testing.T) {
	client := newMockReplicaClient()
	fx := buildLTXFixture(t, 1, 'a')
	client.addFixture(t, fx)
	h := NewHydrator(filepath.Join(t.TempDir(), "hydration.db"), true, 4096, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := h.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := h.ApplyLTX(ctx, fx.info); !errors.Is(err, context.Canceled) {
		t.Fatalf("apply canceled: %v", err)
	}
	if !h.tainted.Load() {
		t.Fatal("canceled apply must prevent persistence")
	}
}

func TestHydrator_Close_PersistenceErrors(t *testing.T) {
	for _, failure := range []string{"sync", "metadata"} {
		t.Run(failure, func(t *testing.T) {
			h := NewHydrator(filepath.Join(t.TempDir(), "hydration.db"), true, 4096, newMockReplicaClient(), slog.Default())
			if err := h.Init(); err != nil {
				t.Fatal(err)
			}
			h.SetTXID(1)
			if failure == "sync" {
				if err := h.file.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := os.Mkdir(h.metaPath(), 0700); err != nil {
					t.Fatal(err)
				}
			}
			if err := h.Close(); err == nil {
				t.Fatal("expected persistence error")
			}
			if _, err := os.Stat(h.metaPath()); !os.IsNotExist(err) {
				t.Fatalf("failed persistence left resume metadata: %v", err)
			}
		})
	}
}

func TestHydrator_ApplyLTX_CrashBeforeClose(t *testing.T) {
	client := newMockReplicaClient()
	fx := buildLTXFixture(t, 1, 'a')
	client.addFixture(t, fx)
	path := filepath.Join(t.TempDir(), "hydration.db")
	h := NewHydrator(path, true, 4096, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatal(err)
	}
	if err := h.ApplyLTX(t.Context(), fx.info); err != nil {
		t.Fatal(err)
	}
	h.SetTXID(1)
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	h = NewHydrator(path, true, 4096, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatal(err)
	}
	fx = buildLTXFixtureWithPages(t, 2, 4096, []uint32{1}, 'b')
	fx.data[len(fx.data)-1] ^= 0xff
	client.addFixture(t, fx)
	applyErr := h.ApplyLTX(t.Context(), fx.info)
	if err := h.file.Close(); err != nil {
		t.Fatal(err)
	}
	if applyErr == nil {
		t.Fatal("expected corrupt file rejection")
	}
	restarted := NewHydrator(path, true, 4096, client, slog.Default())
	if err := restarted.Init(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := restarted.Close(); err != nil {
			t.Error(err)
		}
	}()
	if restarted.TXID() != 0 {
		t.Fatal("resumed partially applied hydration after crash")
	}
	fi, err := restarted.file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if fi.Size() != 0 {
		t.Fatal("restart retained unverified pages")
	}
}

func TestVFSFile_SnapshotCompactionCatchUp(t *testing.T) {
	client := newWriteTestReplicaClient()
	write := func(level int, min, max ltx.TXID) {
		var buf bytes.Buffer
		enc, err := ltx.NewEncoder(&buf)
		if err != nil {
			t.Fatal(err)
		}
		if err := enc.EncodeHeader(ltx.Header{Version: ltx.Version, Flags: ltx.HeaderFlagNoChecksum, PageSize: 4096, Commit: 1, MinTXID: min, MaxTXID: max, Timestamp: time.Now().UnixMilli()}); err != nil {
			t.Fatal(err)
		}
		if err := enc.EncodePage(ltx.PageHeader{Pgno: 1}, bytes.Repeat([]byte{byte(max)}, 4096)); err != nil {
			t.Fatal(err)
		}
		if err := enc.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := client.WriteLTXFile(t.Context(), level, min, max, &buf); err != nil {
			t.Fatal(err)
		}
	}
	c := NewCompactor(client, slog.Default())
	compact := func() {
		if _, err := c.Compact(t.Context(), 1); err != nil && !errors.Is(err, ErrNoCompaction) {
			t.Fatal(err)
		}
	}
	write(SnapshotLevel, 1, 1)
	write(0, 2, 2)
	write(0, 3, 3)
	compact()
	f := NewVFSFile(client, "replica.db", slog.Default())
	f.PollInterval = time.Hour
	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if got := f.Pos().TXID; got != 3 {
		t.Fatalf("initial pos=%d", got)
	}
	if err := f.Lock(sqlite3vfs.LockShared); err != nil {
		t.Fatal(err)
	}
	write(0, 4, 4)
	write(SnapshotLevel, 1, 5)
	compact()
	write(0, 6, 6)
	compact()
	client.mu.Lock()
	client.ltxFiles[0] = client.ltxFiles[0][len(client.ltxFiles[0])-1:]
	client.mu.Unlock()
	if err := f.pollReplicaClient(t.Context()); err != nil {
		t.Errorf("poll after L0 retention: %v", err)
	}
	if got := f.Pos().TXID; got != 6 {
		t.Errorf("live pos=%d, want 6", got)
	}
	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	if buf[0] != 3 {
		t.Fatalf("active reader changed to %d, want 3", buf[0])
	}
	if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
		t.Fatal(err)
	}
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	if buf[0] != 6 {
		t.Fatalf("page after catch-up = %d, want 6", buf[0])
	}
	fresh := NewVFSFile(client, "fresh.db", slog.Default())
	fresh.PollInterval = time.Hour
	if err := fresh.Open(); err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	if got := fresh.Pos().TXID; got != 6 {
		t.Errorf("fresh pos=%d, want 6", got)
	}
}

func buildLTXFixtureWithCommitAndPages(t *testing.T, level int, minTXID, maxTXID ltx.TXID, pageSize, commit uint32, pages []uint32, fill byte) *ltxFixture {
	t.Helper()
	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		t.Fatalf("new encoder: %v", err)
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
	page := bytes.Repeat([]byte{fill}, int(pageSize))
	for _, pgno := range pages {
		if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, page); err != nil {
			t.Fatalf("encode page %d: %v", pgno, err)
		}
	}
	if err := enc.Close(); err != nil {
		t.Fatalf("close encoder: %v", err)
	}
	return &ltxFixture{
		info: &ltx.FileInfo{
			Level:     level,
			MinTXID:   minTXID,
			MaxTXID:   maxTXID,
			Size:      int64(buf.Len()),
			CreatedAt: time.Now(),
		},
		data: buf.Bytes(),
	}
}

func TestVFSFile_OpenAfterShrinkPrunesTailPages(t *testing.T) {
	t.Run("VacuumShrink", func(t *testing.T) {
		client := newMockReplicaClient()
		client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, SnapshotLevel, 1, 1, 4096, 10, []uint32{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, 'a'))
		client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, 0, 2, 2, 4096, 4, []uint32{1, 2, 3, 4}, 'b'))

		f := NewVFSFile(client, "open-shrink-vacuum.db", slog.Default())
		f.PollInterval = time.Hour
		if err := f.Open(); err != nil {
			t.Fatalf("open: %v", err)
		}
		defer f.Close()

		size, err := f.FileSize()
		if err != nil {
			t.Fatalf("file size: %v", err)
		}
		if size != 4*4096 {
			t.Fatalf("FileSize() = %d, want %d", size, 4*4096)
		}

		f.mu.Lock()
		for pgno := range f.index {
			if pgno > 4 {
				f.mu.Unlock()
				t.Fatalf("stale tail page %d survived in index after shrink to 4", pgno)
			}
		}
		f.mu.Unlock()

		buf := make([]byte, 4096)
		if _, err := f.ReadAt(buf, 4*4096); err == nil || !strings.Contains(err.Error(), "page not found") {
			t.Fatalf("expected page not found for truncated page 5, got %v", err)
		}
	})

	t.Run("PartialAutoVacuumShrink", func(t *testing.T) {
		client := newMockReplicaClient()
		client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, SnapshotLevel, 1, 1, 4096, 10, []uint32{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, 'a'))
		// Partial shrink: only pages 1 and 3 were modified; pages 2 and 4 remain from snapshot.
		client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, 0, 2, 2, 4096, 4, []uint32{1, 3}, 'b'))

		f := NewVFSFile(client, "open-shrink-autovac.db", slog.Default())
		f.PollInterval = time.Hour
		if err := f.Open(); err != nil {
			t.Fatalf("open: %v", err)
		}
		defer f.Close()

		size, err := f.FileSize()
		if err != nil {
			t.Fatalf("file size: %v", err)
		}
		if size != 4*4096 {
			t.Fatalf("FileSize() = %d, want %d", size, 4*4096)
		}

		buf := make([]byte, 4096)
		// Unmodified page 2 must still be readable from snapshot.
		if _, err := f.ReadAt(buf, 1*4096); err != nil {
			t.Fatalf("read preserved page 2: %v", err)
		}
		if buf[0] != 'a' {
			t.Fatalf("page 2 = %q, want 'a'", buf[0])
		}
		// Truncated page 5 must not be present.
		if _, err := f.ReadAt(buf, 4*4096); err == nil || !strings.Contains(err.Error(), "page not found") {
			t.Fatalf("expected page not found for truncated page 5, got %v", err)
		}
	})

	t.Run("ShrinkThenRegrow", func(t *testing.T) {
		client := newMockReplicaClient()
		client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, SnapshotLevel, 1, 1, 4096, 10, []uint32{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, 'a'))
		client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, 0, 2, 2, 4096, 4, []uint32{1, 2, 3, 4}, 'b'))
		client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, 0, 3, 3, 4096, 6, []uint32{1, 5, 6}, 'c'))

		f := NewVFSFile(client, "open-shrink-regrow.db", slog.Default())
		f.PollInterval = time.Hour
		if err := f.Open(); err != nil {
			t.Fatalf("open: %v", err)
		}
		defer f.Close()

		size, err := f.FileSize()
		if err != nil {
			t.Fatalf("file size: %v", err)
		}
		if size != 6*4096 {
			t.Fatalf("FileSize() = %d, want %d", size, 6*4096)
		}

		f.mu.Lock()
		for pgno := range f.index {
			if pgno > 6 {
				f.mu.Unlock()
				t.Fatalf("stale tail page %d survived in index after shrink+regrow to 6", pgno)
			}
		}
		f.mu.Unlock()
	})
}

func TestVFSFile_PartialShrinkPollPrunesTailPagesAndPreservesUnmodified(t *testing.T) {
	for _, hydrated := range []bool{false, true} {
		for _, locked := range []bool{false, true} {
			name := fmt.Sprintf("hydrated=%t/locked=%t", hydrated, locked)
			t.Run(name, func(t *testing.T) {
				client := newMockReplicaClient()
				client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, SnapshotLevel, 1, 1, 4096, 4, []uint32{1, 2, 3, 4}, 'a'))

				f := NewVFSFile(client, "partial-shrink.db", slog.Default())
				f.PollInterval = time.Hour
				if hydrated {
					f.hydrationPath = filepath.Join(t.TempDir(), "partial-shrink.db")
				}
				if err := f.Open(); err != nil {
					t.Fatalf("open: %v", err)
				}
				defer f.Close()
				if hydrated {
					waitForHydration(t, f)
				}

				// Warm all pages in cache (for remote-index mode).
				buf := make([]byte, 4096)
				for pgno := uint32(1); pgno <= 4; pgno++ {
					if _, err := f.ReadAt(buf, int64(pgno-1)*4096); err != nil {
						t.Fatalf("warm read page %d: %v", pgno, err)
					}
				}

				if locked {
					if err := f.Lock(sqlite3vfs.LockShared); err != nil {
						t.Fatalf("lock shared: %v", err)
					}
				}

				// Partial shrink (like auto_vacuum): commit drops from 4 to 2, only page 1 is rewritten.
				client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, 0, 2, 2, 4096, 2, []uint32{1}, 'b'))
				if err := f.pollReplicaClient(context.Background()); err != nil {
					t.Fatalf("poll shrink: %v", err)
				}

				if locked {
					// Active reader must still see the pre-shrink snapshot size.
					size, err := f.FileSize()
					if err != nil {
						t.Fatalf("locked file size: %v", err)
					}
					if size != 4*4096 {
						t.Fatalf("locked FileSize() = %d, want %d", size, 4*4096)
					}
					if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
						t.Fatalf("unlock: %v", err)
					}
				}

				size, err := f.FileSize()
				if err != nil {
					t.Fatalf("file size: %v", err)
				}
				if size != 2*4096 {
					t.Fatalf("FileSize() = %d, want %d", size, 2*4096)
				}

				// Page 1 should have new data 'b'.
				if _, err := f.ReadAt(buf, 0); err != nil {
					t.Fatalf("read page 1: %v", err)
				}
				if buf[0] != 'b' {
					t.Fatalf("page 1 = %q, want 'b'", buf[0])
				}

				// Unmodified page 2 must still be intact with 'a'.
				if _, err := f.ReadAt(buf, 4096); err != nil {
					t.Fatalf("read preserved page 2: %v", err)
				}
				if buf[0] != 'a' {
					t.Fatalf("page 2 = %q, want 'a'", buf[0])
				}

				// Tail pages 3 & 4 must be pruned from index and cache.
				f.mu.Lock()
				for _, pgno := range []uint32{3, 4} {
					if _, ok := f.index[pgno]; ok {
						f.mu.Unlock()
						t.Fatalf("tail page %d still in index after partial shrink", pgno)
					}
					if _, ok := f.cache.Peek(pgno); ok {
						f.mu.Unlock()
						t.Fatalf("tail page %d still in cache after partial shrink", pgno)
					}
				}
				f.mu.Unlock()

				if hydrated {
					fi, err := os.Stat(f.hydrationPath)
					if err != nil {
						t.Fatalf("stat hydrated file: %v", err)
					}
					if fi.Size() != 2*4096 {
						t.Fatalf("hydrated file size = %d, want %d", fi.Size(), 2*4096)
					}
				}
			})
		}
	}
}

func TestVFSFile_OlderL1AfterShrinkDoesNotResurrectTailPages(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, 0, 1, 1, 4096, 4, []uint32{1, 2, 3, 4}, 'a'))
	client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, 0, 2, 2, 4096, 2, []uint32{1, 2}, 'b'))

	f := NewVFSFile(client, "older-l1-shrink.db", slog.Default())
	f.PollInterval = time.Hour
	if err := f.Open(); err != nil {
		t.Fatalf("open: %v", err)
	}
	defer f.Close()

	// Compacted L1 covering pre-shrink TXID 1 arrives later.
	client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, 1, 1, 1, 4096, 4, []uint32{1, 2, 3, 4}, 'a'))
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll older L1: %v", err)
	}

	size, err := f.FileSize()
	if err != nil {
		t.Fatalf("file size: %v", err)
	}
	if size != 2*4096 {
		t.Fatalf("FileSize() = %d, want %d", size, 2*4096)
	}

	f.mu.Lock()
	for pgno := range f.index {
		if pgno > 2 {
			f.mu.Unlock()
			t.Fatalf("older L1 resurrected tail page %d after shrink", pgno)
		}
	}
	f.mu.Unlock()
}

func TestVFSFile_HydratorApplyLTXTruncatesOnShrink(t *testing.T) {
	client := newMockReplicaClient()
	snap := buildLTXFixtureWithCommitAndPages(t, SnapshotLevel, 1, 1, 4096, 6, []uint32{1, 2, 3, 4, 5, 6}, 'a')
	client.addFixture(t, snap)
	shrink := buildLTXFixtureWithCommitAndPages(t, 0, 2, 2, 4096, 2, []uint32{1, 2}, 'b')
	client.addFixture(t, shrink)

	hydPath := filepath.Join(t.TempDir(), "catchup-shrink.db")
	h := NewHydrator(hydPath, false, 4096, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatalf("init hydrator: %v", err)
	}
	defer h.Close()

	if err := h.Restore(t.Context(), []*ltx.FileInfo{snap.info}); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if err := h.CatchUp(t.Context(), 1, 2); err != nil {
		t.Fatalf("catch up: %v", err)
	}

	fi, err := os.Stat(hydPath)
	if err != nil {
		t.Fatalf("stat hydrated file: %v", err)
	}
	if fi.Size() != 2*4096 {
		t.Fatalf("hydrated file size after CatchUp shrink = %d, want %d", fi.Size(), 2*4096)
	}
}

func TestVFSFile_WritableTruncatePrunesIndexAndCache(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, SnapshotLevel, 1, 1, 4096, 4, []uint32{1, 2, 3, 4}, 'a'))

	f := NewVFSFile(client, "writable-truncate.db", slog.Default())
	f.PollInterval = time.Hour
	f.writeEnabled = true
	f.dirty = make(map[uint32]int64)
	f.bufferPath = filepath.Join(t.TempDir(), "write-buffer")
	if err := f.Open(); err != nil {
		t.Fatalf("open: %v", err)
	}
	defer f.Close()

	buf := make([]byte, 4096)
	for pgno := uint32(1); pgno <= 4; pgno++ {
		if _, err := f.ReadAt(buf, int64(pgno-1)*4096); err != nil {
			t.Fatalf("warm read page %d: %v", pgno, err)
		}
	}

	if err := f.Truncate(2 * 4096); err != nil {
		t.Fatalf("truncate: %v", err)
	}

	size, err := f.FileSize()
	if err != nil {
		t.Fatalf("file size: %v", err)
	}
	if size != 2*4096 {
		t.Fatalf("FileSize() after Truncate = %d, want %d", size, 2*4096)
	}

	f.mu.Lock()
	for _, pgno := range []uint32{3, 4} {
		if _, ok := f.index[pgno]; ok {
			f.mu.Unlock()
			t.Fatalf("tail page %d still in index after Truncate", pgno)
		}
		if _, ok := f.cache.Peek(pgno); ok {
			f.mu.Unlock()
			t.Fatalf("tail page %d still in cache after Truncate", pgno)
		}
	}
	f.mu.Unlock()
}

func TestVFSFile_SQLiteVacuumShrinkAndRegrow(t *testing.T) {
	for _, hydrated := range []bool{false, true} {
		name := fmt.Sprintf("hydrated=%t", hydrated)
		t.Run(name, func(t *testing.T) {
			sourcePath := filepath.Join(t.TempDir(), "source.db")
			source, err := sql.Open("sqlite3", sourcePath)
			if err != nil {
				t.Fatalf("open source db: %v", err)
			}
			defer source.Close()
			source.SetMaxOpenConns(1)

			if _, err := source.Exec(`CREATE TABLE items (id INTEGER PRIMARY KEY, payload TEXT)`); err != nil {
				t.Fatalf("create table: %v", err)
			}

			client := newMockReplicaClient()
			publish := func(level int, txid ltx.TXID) int {
				t.Helper()
				if _, err := source.Exec("PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
					t.Fatalf("checkpoint: %v", err)
				}
				raw, err := os.ReadFile(sourcePath)
				if err != nil {
					t.Fatalf("read source db: %v", err)
				}
				const pageSize = 4096
				pageCount := len(raw) / pageSize
				var buf bytes.Buffer
				enc, err := ltx.NewEncoder(&buf)
				if err != nil {
					t.Fatalf("new encoder: %v", err)
				}
				if err := enc.EncodeHeader(ltx.Header{
					Version:   ltx.Version,
					Flags:     ltx.HeaderFlagNoChecksum,
					PageSize:  pageSize,
					Commit:    uint32(pageCount),
					MinTXID:   txid,
					MaxTXID:   txid,
					Timestamp: time.Now().UnixMilli(),
				}); err != nil {
					t.Fatalf("encode header: %v", err)
				}
				for pgno := uint32(1); pgno <= uint32(pageCount); pgno++ {
					off := int(pgno-1) * pageSize
					if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, raw[off:off+pageSize]); err != nil {
						t.Fatalf("encode page %d: %v", pgno, err)
					}
				}
				if err := enc.Close(); err != nil {
					t.Fatalf("close encoder: %v", err)
				}
				client.addFixture(t, &ltxFixture{
					info: &ltx.FileInfo{
						Level:     level,
						MinTXID:   txid,
						MaxTXID:   txid,
						Size:      int64(buf.Len()),
						CreatedAt: time.Now(),
					},
					data: buf.Bytes(),
				})
				return pageCount
			}

			verifyReader := func(t *testing.T, label string, reader *sql.DB, vf *VFSFile, wantPages int) {
				t.Helper()
				var gotPages int
				if err := reader.QueryRow("PRAGMA page_count").Scan(&gotPages); err != nil {
					t.Fatalf("%s: PRAGMA page_count: %v", label, err)
				}
				if gotPages != wantPages {
					t.Fatalf("%s: PRAGMA page_count = %d, want %d", label, gotPages, wantPages)
				}

				var integrity string
				if err := reader.QueryRow("PRAGMA integrity_check").Scan(&integrity); err != nil {
					t.Fatalf("%s: PRAGMA integrity_check: %v", label, err)
				}
				if integrity != "ok" {
					t.Fatalf("%s: PRAGMA integrity_check = %q, want ok", label, integrity)
				}

				size, err := vf.FileSize()
				if err != nil {
					t.Fatalf("%s: FileSize: %v", label, err)
				}
				if size != int64(wantPages)*4096 {
					t.Fatalf("%s: FileSize() = %d, want %d", label, size, int64(wantPages)*4096)
				}

				vf.mu.Lock()
				for pgno := range vf.index {
					if int(pgno) > wantPages {
						vf.mu.Unlock()
						t.Fatalf("%s: stale tail page %d in index (want <= %d)", label, pgno, wantPages)
					}
				}
				for pgno := uint32(wantPages + 1); pgno <= uint32(wantPages+64); pgno++ {
					if _, ok := vf.cache.Peek(pgno); ok {
						vf.mu.Unlock()
						t.Fatalf("%s: stale tail page %d in cache (want <= %d)", label, pgno, wantPages)
					}
				}
				vf.mu.Unlock()

				if hydrated && vf.hydrator != nil && vf.hydrator.Complete() {
					fi, err := os.Stat(vf.hydrationPath)
					if err != nil {
						t.Fatalf("%s: stat hydrated file: %v", label, err)
					}
					if fi.Size() != int64(wantPages)*4096 {
						t.Fatalf("%s: hydrated file size = %d, want %d", label, fi.Size(), int64(wantPages)*4096)
					}
				}
			}

			openReader := func(t *testing.T, tag string) (*sql.DB, *VFSFile) {
				t.Helper()
				vfs := &snapshotTestVFS{VFS: NewVFS(client, slog.Default())}
				vfs.HydrationEnabled = hydrated
				vfs.PollInterval = time.Hour
				vfsName := fmt.Sprintf("shrink-%s-%t-%d", tag, hydrated, time.Now().UnixNano())
				if err := sqlite3vfs.RegisterVFS(vfsName, vfs); err != nil {
					t.Fatalf("register vfs: %v", err)
				}
				reader, err := sql.Open("sqlite3", "file:replica.db?vfs="+vfsName+"&mode=ro")
				if err != nil {
					t.Fatalf("open reader: %v", err)
				}
				reader.SetMaxOpenConns(1)
				t.Cleanup(func() { _ = reader.Close() })
				if _, err := reader.Exec("PRAGMA cache_size=-1024; PRAGMA mmap_size=0;"); err != nil {
					t.Fatalf("reader pragmas: %v", err)
				}
				if hydrated {
					waitForHydration(t, vfs.file)
				}
				return reader, vfs.file
			}

			// Phase 1: Grow database to >100 pages and publish initial L9 snapshot.
			if _, err := source.Exec(`
				WITH RECURSIVE cnt(x) AS (
					SELECT 1 UNION ALL SELECT x+1 FROM cnt WHERE x < 200
				)
				INSERT INTO items (id, payload) SELECT x, printf('%02000d', x) FROM cnt
			`); err != nil {
				t.Fatalf("insert grow rows: %v", err)
			}
			growPages := publish(SnapshotLevel, 1)
			if growPages < 50 {
				t.Fatalf("expected grown db >= 50 pages, got %d", growPages)
			}

			liveReader, liveFile := openReader(t, "live")
			verifyReader(t, "live-after-grow", liveReader, liveFile, growPages)

			// Phase 2: DELETE most rows + VACUUM to shrink database.
			if _, err := source.Exec(`DELETE FROM items WHERE id > 10`); err != nil {
				t.Fatalf("delete rows: %v", err)
			}
			if _, err := source.Exec(`VACUUM`); err != nil {
				t.Fatalf("vacuum: %v", err)
			}
			shrinkPages := publish(0, 2)
			if shrinkPages >= growPages {
				t.Fatalf("expected VACUUM to shrink db: growPages=%d shrinkPages=%d", growPages, shrinkPages)
			}

			// Poll live reader through shrink.
			if err := liveFile.pollReplicaClient(context.Background()); err != nil {
				t.Fatalf("poll live reader after shrink: %v", err)
			}
			verifyReader(t, "live-after-shrink", liveReader, liveFile, shrinkPages)

			// Open a fresh reader directly at post-shrink state (exercises buildIndexMap).
			freshReader, freshFile := openReader(t, "fresh-post-shrink")
			verifyReader(t, "fresh-after-shrink", freshReader, freshFile, shrinkPages)

			// Phase 3: Regrow partially (still smaller than original growPages).
			if _, err := source.Exec(`
				WITH RECURSIVE cnt(x) AS (
					SELECT 1001 UNION ALL SELECT x+1 FROM cnt WHERE x < 1060
				)
				INSERT INTO items (id, payload) SELECT x, printf('%02000d', x) FROM cnt
			`); err != nil {
				t.Fatalf("insert regrow rows: %v", err)
			}
			regrowPages := publish(0, 3)
			if regrowPages <= shrinkPages || regrowPages >= growPages {
				t.Fatalf("expected shrinkPages (%d) < regrowPages (%d) < growPages (%d)", shrinkPages, regrowPages, growPages)
			}

			if err := liveFile.pollReplicaClient(context.Background()); err != nil {
				t.Fatalf("poll live reader after regrow: %v", err)
			}
			verifyReader(t, "live-after-regrow", liveReader, liveFile, regrowPages)

			freshRegrowReader, freshRegrowFile := openReader(t, "fresh-post-regrow")
			verifyReader(t, "fresh-after-regrow", freshRegrowReader, freshRegrowFile, regrowPages)
		})
	}
}

func TestVFSFile_WritableTruncatePreservedAgainstOlderL1Poll(t *testing.T) {
	for _, targetPages := range []int64{3, 0} {
		t.Run(fmt.Sprintf("truncate=%d", targetPages), func(t *testing.T) {
			client := newMockReplicaClient()
			client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, 0, 1, 1, 4096, 4, []uint32{1, 2, 3, 4}, 'a'))

			f := NewVFSFile(client, "writable-truncate-l1.db", slog.Default())
			f.PollInterval = time.Hour
			f.writeEnabled = true
			f.dirty = make(map[uint32]int64)
			f.bufferPath = filepath.Join(t.TempDir(), "write-buffer")
			if err := f.Open(); err != nil {
				t.Fatalf("open: %v", err)
			}
			defer f.Close()

			if err := f.Truncate(targetPages * 4096); err != nil {
				t.Fatalf("truncate: %v", err)
			}

			// Compacted L1 copy of the original TXID 1 arrives before Sync.
			client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, 1, 1, 1, 4096, 4, []uint32{1, 2, 3, 4}, 'a'))
			if err := f.pollReplicaClient(context.Background()); err != nil {
				t.Fatalf("poll older L1: %v", err)
			}

			size, err := f.FileSize()
			if err != nil {
				t.Fatalf("file size: %v", err)
			}
			if size != targetPages*4096 {
				t.Fatalf("FileSize() = %d, want %d", size, targetPages*4096)
			}

			f.mu.Lock()
			if _, ok := f.index[4]; ok {
				f.mu.Unlock()
				t.Fatalf("older L1 resurrected truncated page 4")
			}
			if targetPages >= 1 {
				if elem, ok := f.index[1]; !ok || elem.Level != 1 {
					f.mu.Unlock()
					t.Fatalf("surviving page 1 not repointed to L1: ok=%t elem=%+v", ok, elem)
				}
			} else if len(f.index) != 0 {
				f.mu.Unlock()
				t.Fatalf("expected empty index after truncate to 0, got %d entries", len(f.index))
			}
			f.mu.Unlock()

			// Reading truncated page 4 in write mode must return zeros, not old 'a'.
			buf := make([]byte, 4096)
			if _, err := f.ReadAt(buf, 3*4096); err != nil {
				t.Fatalf("read truncated page 4: %v", err)
			}
			if buf[0] != 0 {
				t.Fatalf("truncated page 4 byte = %q, want 0", buf[0])
			}
		})
	}
}

func TestVFSFile_WriteAtBufferFailureDoesNotAdvanceFileSize(t *testing.T) {
	client := newMockReplicaClient()
	client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, SnapshotLevel, 1, 1, 4096, 4, []uint32{1, 2, 3, 4}, 'a'))

	f := NewVFSFile(client, "write-fail.db", slog.Default())
	f.PollInterval = time.Hour
	f.writeEnabled = true
	f.dirty = make(map[uint32]int64)
	f.bufferPath = filepath.Join(t.TempDir(), "write-buffer")
	if err := f.Open(); err != nil {
		t.Fatalf("open: %v", err)
	}
	defer f.Close()

	// Force bufferFile.WriteAt to fail by closing the underlying file.
	f.mu.Lock()
	if err := f.bufferFile.Close(); err != nil {
		f.mu.Unlock()
		t.Fatalf("close buffer file: %v", err)
	}
	prevOff := f.bufferNextOff
	f.mu.Unlock()

	page := bytes.Repeat([]byte{'z'}, 4096)
	if _, err := f.WriteAt(page, 4*4096); err == nil {
		t.Fatalf("expected WriteAt to fail with closed buffer file")
	}

	size, err := f.FileSize()
	if err != nil {
		t.Fatalf("file size: %v", err)
	}
	if size != 4*4096 {
		t.Fatalf("FileSize() after failed WriteAt = %d, want %d", size, 4*4096)
	}

	f.mu.Lock()
	gotOff := f.bufferNextOff
	_, hasDirty5 := f.dirty[5]
	f.mu.Unlock()
	if gotOff != prevOff {
		t.Fatalf("bufferNextOff advanced on failed WriteAt: got %d, want %d", gotOff, prevOff)
	}
	if hasDirty5 {
		t.Fatalf("failed WriteAt left page 5 in dirty map")
	}
}

type blockingPageClient struct {
	*mockReplicaClient
	blockOffset int64
	started     chan struct{}
	release     chan struct{}
	once        sync.Once
}

func (c *blockingPageClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	if offset == c.blockOffset && size > 0 {
		c.once.Do(func() {
			close(c.started)
			<-c.release
		})
	}
	return c.mockReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
}

func TestVFSFile_ReadAtStaleFetchDoesNotRepopulateCacheAfterShrink(t *testing.T) {
	base := newMockReplicaClient()
	base.addFixture(t, buildLTXFixtureWithCommitAndPages(t, SnapshotLevel, 1, 1, 4096, 4, []uint32{1, 2, 3, 4}, 'a'))

	client := &blockingPageClient{
		mockReplicaClient: base,
		blockOffset:       -1,
		started:           make(chan struct{}),
		release:           make(chan struct{}),
	}

	f := NewVFSFile(client, "stale-cache.db", slog.Default())
	f.PollInterval = time.Hour
	if err := f.Open(); err != nil {
		t.Fatalf("open: %v", err)
	}
	defer f.Close()

	f.mu.Lock()
	elem4 := f.index[4]
	f.mu.Unlock()
	client.blockOffset = elem4.Offset

	errCh := make(chan error, 1)
	go func() {
		buf := make([]byte, 4096)
		_, err := f.ReadAt(buf, 3*4096)
		errCh <- err
	}()

	<-client.started

	// Shrink from 4 to 3 pages while ReadAt(page 4) is in flight.
	base.addFixture(t, buildLTXFixtureWithCommitAndPages(t, 0, 2, 2, 4096, 3, []uint32{1, 3}, 'b'))
	if err := f.pollReplicaClient(context.Background()); err != nil {
		t.Fatalf("poll shrink: %v", err)
	}

	close(client.release)
	if err := <-errCh; err != nil {
		t.Fatalf("in-flight ReadAt failed: %v", err)
	}

	f.mu.Lock()
	_, inCache := f.cache.Peek(4)
	f.mu.Unlock()
	if inCache {
		t.Fatalf("stale in-flight fetch repopulated cache for pruned page 4")
	}

	buf := make([]byte, 4096)
	if _, err := f.ReadAt(buf, 3*4096); err == nil || !strings.Contains(err.Error(), "page not found") {
		t.Fatalf("expected page not found for pruned page 4, got %v", err)
	}
}

func TestVFSFile_WritableQueuedL1RepointBeforeTruncate(t *testing.T) {
	for _, pollBefore := range []bool{true, false} {
		name := "pollAfterTruncate"
		if pollBefore {
			name = "pollBeforeTruncate"
		}
		t.Run(name, func(t *testing.T) {
			client := newWriteTestReplicaClient()
			initial := buildLTXFixtureWithCommitAndPages(t, 0, 1, 1, 4096, 4, []uint32{1, 2, 3, 4}, 'a')
			if _, err := client.WriteLTXFile(context.Background(), 0, 1, 1, bytes.NewReader(initial.data)); err != nil {
				t.Fatalf("write initial L0: %v", err)
			}

			f := NewVFSFile(client, "writable-queued-l1.db", slog.Default())
			f.PollInterval = time.Hour
			f.writeEnabled = true
			f.dirty = make(map[uint32]int64)
			f.bufferPath = filepath.Join(t.TempDir(), "write-buffer")
			if err := f.Open(); err != nil {
				t.Fatalf("open: %v", err)
			}
			defer f.Close()

			if err := f.Lock(sqlite3vfs.LockShared); err != nil {
				t.Fatalf("lock shared: %v", err)
			}
			if err := f.Lock(sqlite3vfs.LockReserved); err != nil {
				t.Fatalf("lock reserved: %v", err)
			}
			if err := f.Lock(sqlite3vfs.LockExclusive); err != nil {
				t.Fatalf("lock exclusive: %v", err)
			}

			// Compact TXID 1 into L1.
			compacted := buildLTXFixtureWithCommitAndPages(t, 1, 1, 1, 4096, 4, []uint32{1, 2, 3, 4}, 'a')
			if _, err := client.WriteLTXFile(context.Background(), 1, 1, 1, bytes.NewReader(compacted.data)); err != nil {
				t.Fatalf("write compacted L1: %v", err)
			}

			if pollBefore {
				if err := f.pollReplicaClient(context.Background()); err != nil {
					t.Fatalf("poll L1 before truncate: %v", err)
				}
			}

			// Rewrite page 1 and truncate to 3 pages.
			page1 := bytes.Repeat([]byte{'b'}, 4096)
			if _, err := f.WriteAt(page1, 0); err != nil {
				t.Fatalf("write page 1: %v", err)
			}
			if err := f.Truncate(3 * 4096); err != nil {
				t.Fatalf("truncate: %v", err)
			}

			if !pollBefore {
				if err := f.pollReplicaClient(context.Background()); err != nil {
					t.Fatalf("poll L1 after truncate: %v", err)
				}
			}

			if err := f.Unlock(sqlite3vfs.LockShared); err != nil {
				t.Fatalf("unlock shared: %v", err)
			}
			if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
				t.Fatalf("unlock: %v", err)
			}
			if err := f.Sync(0); err != nil {
				t.Fatalf("sync: %v", err)
			}

			size, err := f.FileSize()
			if err != nil {
				t.Fatalf("file size: %v", err)
			}
			if size != 3*4096 {
				t.Fatalf("FileSize() = %d, want %d", size, 3*4096)
			}

			// Partially write 1 byte to regrown page 4: remaining bytes must be 0, not old 'a'.
			if _, err := f.WriteAt([]byte{'R'}, 3*4096); err != nil {
				t.Fatalf("write page 4: %v", err)
			}
			if err := f.Sync(0); err != nil {
				t.Fatalf("sync regrow: %v", err)
			}

			fresh := NewVFSFile(client, "fresh-verify.db", slog.Default())
			fresh.PollInterval = time.Hour
			if err := fresh.Open(); err != nil {
				t.Fatalf("open fresh reader: %v", err)
			}
			defer fresh.Close()

			buf := make([]byte, 4096)
			if _, err := fresh.ReadAt(buf, 3*4096); err != nil {
				t.Fatalf("read regrown page 4: %v", err)
			}
			if buf[0] != 'R' || buf[1] != 0 {
				t.Fatalf("regrown page 4 prefix = %q%x, want 'R'\\x00", buf[0], buf[1])
			}
		})
	}
}

type hookOpenReplicaClient struct {
	*mockReplicaClient
	onOpen func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, bool, error)
}

func (c *hookOpenReplicaClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	if c.onOpen != nil {
		if rc, handled, err := c.onOpen(ctx, level, minTXID, maxTXID, offset, size); handled {
			return rc, err
		}
	}
	return c.mockReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
}

func seedPersistentHydratorFile(t *testing.T, client ReplicaClient, infos ...*ltx.FileInfo) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "hydrated.db")
	h := NewHydrator(path, true, 4096, client, slog.Default())
	if err := h.Init(); err != nil {
		t.Fatal(err)
	}
	if err := h.Restore(context.Background(), infos); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

func openPersistentHydratedVFSFile(t *testing.T, client ReplicaClient, name string, initial *ltxFixture, complete bool) (*VFSFile, string) {
	t.Helper()
	f := NewVFSFile(client, name, slog.Default())
	f.PollInterval = time.Hour
	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "hydrated.db")
	f.hydrator = NewHydrator(path, true, 4096, client, slog.Default())
	if err := f.hydrator.Init(); err != nil {
		t.Fatal(err)
	}
	if initial != nil {
		if err := f.hydrator.Restore(context.Background(), []*ltx.FileInfo{initial.info}); err != nil {
			t.Fatal(err)
		}
	}
	if complete {
		f.hydrator.SetComplete()
	}
	return f, path
}

func assertHydrationMeta(t *testing.T, path, want string) {
	t.Helper()
	meta, err := os.ReadFile(path + ".meta")
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(string(meta)); got != want {
		t.Fatalf("saved applied position = %s, want %s", got, want)
	}
}

func assertHydrationDiscarded(t *testing.T, path string) {
	t.Helper()
	if _, statErr := os.Stat(path + ".meta"); !os.IsNotExist(statErr) {
		meta, _ := os.ReadFile(path + ".meta")
		t.Fatalf("expected .meta to be removed, got %q (stat err: %v)", strings.TrimSpace(string(meta)), statErr)
	}
	if _, statErr := os.Stat(path); !os.IsNotExist(statErr) {
		t.Fatalf("expected hydrated file to be removed (stat err: %v)", statErr)
	}
}

func assertHydrationFileSize(t *testing.T, path string, want int64) {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Size() != want {
		t.Fatalf("hydrated file size = %d, want %d", fi.Size(), want)
	}
}

func assertPageMarkers(t *testing.T, f *VFSFile, offsets []int64, want byte) {
	t.Helper()
	buf := make([]byte, 4096)
	for _, off := range offsets {
		if _, err := f.ReadAt(buf, off); err != nil {
			t.Fatal(err)
		}
		if buf[128] != want {
			t.Fatalf("page at off=%d marker = %q, want %q", off, buf[128], want)
		}
	}
}

func assertPersistentReopenNoReplay(t *testing.T, client *mockReplicaClient, name, path string, initial *ltxFixture, wantTXID ltx.TXID, offsets []int64, wantMarker byte) {
	t.Helper()
	f2 := NewVFSFile(client, name, slog.Default())
	f2.PollInterval = time.Hour
	if err := f2.Open(); err != nil {
		t.Fatal(err)
	}
	defer f2.Close()
	f2.hydrator = NewHydrator(path, true, 4096, client, slog.Default())
	if err := f2.hydrator.Init(); err != nil {
		t.Fatal(err)
	}
	if got := f2.hydrator.TXID(); got != wantTXID {
		t.Fatalf("reopened hydrator TXID = %s, want %s", got, wantTXID)
	}
	opensBefore := client.openCount.Load()
	f2.wg.Add(1)
	f2.runHydration([]*ltx.FileInfo{initial.info})
	if got := client.openCount.Load(); got != opensBefore {
		t.Fatalf("expected 0 LTX opens on resumed reopen, got %d", got-opensBefore)
	}
	assertPageMarkers(t, f2, offsets, wantMarker)
}

func TestHydrator_FailedRebuildDoesNotPersistStaleMeta(t *testing.T) {
	t.Run("catchup_fallback", func(t *testing.T) {
		client := &hookOpenReplicaClient{mockReplicaClient: newMockReplicaClient()}
		fx1 := buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2}, 'a')
		client.addFixture(t, fx1)
		path := seedPersistentHydratorFile(t, client, fx1.info)

		// Snapshot 1-3 with no L0 TX2 forces CatchUp into destructive rebuild.
		client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, SnapshotLevel, 1, 3, 4096, 2, []uint32{1, 2}, 'c'))
		client.onOpen = func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, bool, error) {
			if level == SnapshotLevel && offset == 0 && size == 0 {
				return nil, true, errors.New("injected snapshot open failure")
			}
			return nil, false, nil
		}

		h2 := NewHydrator(path, true, 4096, client, slog.Default())
		if err := h2.Init(); err != nil {
			t.Fatal(err)
		}
		if got := h2.TXID(); got != 1 {
			t.Fatalf("resumed TXID = %s, want 1", got)
		}
		err := h2.CatchUp(context.Background(), 1, 3)
		if err == nil {
			t.Fatal("expected CatchUp rebuild failure")
		}
		h2.SetErr(err)
		if closeErr := h2.Close(); closeErr != nil {
			t.Fatal(closeErr)
		}
		assertHydrationDiscarded(t, path)

		reopened := NewHydrator(path, true, 4096, client, slog.Default())
		if err := reopened.Init(); err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()
		if got := reopened.TXID(); got != 0 {
			t.Fatalf("reopened TXID = %s, want 0", got)
		}
	})

	t.Run("remote_regression", func(t *testing.T) {
		seedClient := newMockReplicaClient()
		fx1 := buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2}, 'a')
		fx2 := buildLTXFixtureWithPages(t, 2, 4096, []uint32{1, 2}, 'b')
		seedClient.addFixture(t, fx1)
		seedClient.addFixture(t, fx2)
		path := seedPersistentHydratorFile(t, seedClient, fx1.info, fx2.info)

		// Remote regressed to TX1 only; fail full restore open after truncation.
		regressedClient := &hookOpenReplicaClient{mockReplicaClient: newMockReplicaClient()}
		regressedClient.addFixture(t, fx1)

		f := NewVFSFile(regressedClient, "regressed.db", slog.Default())
		f.PollInterval = time.Hour
		if err := f.Open(); err != nil {
			t.Fatal(err)
		}
		f.hydrator = NewHydrator(path, true, 4096, regressedClient, slog.Default())
		if err := f.hydrator.Init(); err != nil {
			t.Fatal(err)
		}
		if got := f.hydrator.TXID(); got != 2 {
			t.Fatalf("resumed TXID = %s, want 2", got)
		}
		regressedClient.onOpen = func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, bool, error) {
			if offset == 0 && size == 0 {
				return nil, true, errors.New("injected regression restore failure")
			}
			return nil, false, nil
		}

		f.wg.Add(1)
		f.runHydration([]*ltx.FileInfo{fx1.info})
		if f.hydrator.Err() == nil {
			t.Fatal("expected runHydration error on regressed restore failure")
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		assertHydrationDiscarded(t, path)

		reopened := NewHydrator(path, true, 4096, regressedClient, slog.Default())
		if err := reopened.Init(); err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()
		if got := reopened.TXID(); got != 0 {
			t.Fatalf("reopened TXID = %s, want 0", got)
		}
	})
}

func TestVFSFile_SetTargetTimeDisablesConcurrentHydrationCompletion(t *testing.T) {
	client := &hookOpenReplicaClient{mockReplicaClient: newMockReplicaClient()}
	t1 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	fx1 := buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2}, 'a')
	fx1.info.CreatedAt = t1
	fx2 := buildLTXFixtureWithPages(t, 2, 4096, []uint32{1, 2}, 'b')
	fx2.info.CreatedAt = t1.Add(10 * time.Second)
	client.addFixture(t, fx1)
	client.addFixture(t, fx2)

	f := NewVFSFile(client, "timetravel-race.db", slog.Default())
	f.PollInterval = time.Hour
	if err := f.Open(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	f.hydrator = NewHydrator(filepath.Join(t.TempDir(), "hydrated.db"), false, 4096, client, slog.Default())
	if err := f.hydrator.Init(); err != nil {
		t.Fatal(err)
	}

	var triggered atomic.Bool
	client.onOpen = func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, bool, error) {
		if minTXID == 1 && maxTXID == 1 && (offset != 0 || size != 0) && triggered.CompareAndSwap(false, true) {
			f.wg.Add(1)
			f.runHydration([]*ltx.FileInfo{fx1.info, fx2.info})
		}
		return nil, false, nil
	}

	if err := f.SetTargetTime(context.Background(), t1.Add(5*time.Second)); err != nil {
		t.Fatal(err)
	}
	if !triggered.Load() {
		t.Fatal("expected test hook to trigger concurrent hydration completion")
	}
	if got := f.Pos().TXID; got != 1 {
		t.Fatalf("Pos().TXID = %s, want 1", got)
	}
	if f.hydrator.Complete() {
		t.Fatal("expected hydrator to be disabled after SetTargetTime")
	}
	assertPageMarkers(t, f, []int64{4096}, 'a')
}

func TestVFSFile_HydrationPersistsAppliedPosition(t *testing.T) {
	t.Run("direct_poll_and_reopen", func(t *testing.T) {
		client := newMockReplicaClient()
		fx1 := buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2}, 'a')
		client.addFixture(t, fx1)

		f, path := openPersistentHydratedVFSFile(t, client, "position.db", fx1, true)
		client.addFixture(t, buildLTXFixtureWithPages(t, 2, 4096, []uint32{1, 2}, 'b'))
		if err := f.pollReplicaClient(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}

		assertHydrationMeta(t, path, "2")
		assertPersistentReopenNoReplay(t, client, "position.db", path, fx1, 2, []int64{0, 4096}, 'b')
	})

	t.Run("pinned_poll_unlock_and_reopen", func(t *testing.T) {
		client := newMockReplicaClient()
		fx1 := buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2}, 'a')
		client.addFixture(t, fx1)

		f, path := openPersistentHydratedVFSFile(t, client, "pinned.db", fx1, true)
		if err := f.Lock(sqlite3vfs.LockShared); err != nil {
			t.Fatal(err)
		}
		client.addFixture(t, buildLTXFixtureWithPages(t, 2, 4096, []uint32{1, 2}, 'b'))
		if err := f.pollReplicaClient(context.Background()); err != nil {
			t.Fatal(err)
		}

		// Active shared reader must still observe pinned TX1 bytes and size.
		if sz, err := f.FileSize(); err != nil || sz != 2*4096 {
			t.Fatalf("pinned FileSize() = %d, err=%v; want %d", sz, err, 2*4096)
		}
		assertPageMarkers(t, f, []int64{0, 4096}, 'a')

		if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
			t.Fatal(err)
		}
		assertPageMarkers(t, f, []int64{0, 4096}, 'b')
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}

		assertHydrationMeta(t, path, "2")
		assertPersistentReopenNoReplay(t, client, "pinned.db", path, fx1, 2, []int64{0, 4096}, 'b')
	})

	t.Run("staged_ready_poll", func(t *testing.T) {
		client := newMockReplicaClient()
		fx1 := buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2}, 'a')
		client.addFixture(t, fx1)

		f, path := openPersistentHydratedVFSFile(t, client, "staged.db", nil, false)
		if err := f.Lock(sqlite3vfs.LockShared); err != nil {
			t.Fatal(err)
		}
		f.wg.Add(1)
		f.runHydration([]*ltx.FileInfo{fx1.info})
		if f.hydrator.Complete() {
			t.Fatal("expected hydrator to stay staged during shared lock")
		}

		client.addFixture(t, buildLTXFixtureWithPages(t, 2, 4096, []uint32{1, 2}, 'b'))
		if err := f.pollReplicaClient(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		assertHydrationMeta(t, path, "2")
	})

	t.Run("no_page_advance", func(t *testing.T) {
		client := newMockReplicaClient()
		fx1 := buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2}, 'a')
		client.addFixture(t, fx1)

		f, path := openPersistentHydratedVFSFile(t, client, "nopage.db", fx1, true)
		client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, 0, 2, 2, 4096, 2, nil, 0))
		if err := f.pollReplicaClient(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		assertHydrationMeta(t, path, "2")
	})

	t.Run("pinned_shrink_and_regrow", func(t *testing.T) {
		client := newMockReplicaClient()
		fx1 := buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2, 3, 4}, 'a')
		client.addFixture(t, fx1)

		f, path := openPersistentHydratedVFSFile(t, client, "shrink-regrow.db", fx1, true)
		if err := f.Lock(sqlite3vfs.LockShared); err != nil {
			t.Fatal(err)
		}

		// Poll 1: shrink 4 -> 2 pages. Poll 2: regrow 2 -> 3 pages while still pinned.
		client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, 0, 2, 2, 4096, 2, []uint32{1}, 'b'))
		if err := f.pollReplicaClient(context.Background()); err != nil {
			t.Fatal(err)
		}
		if got := f.hydrator.TXID(); got != 1 {
			t.Fatalf("TXID during deferred shrink = %s, want 1", got)
		}

		client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, 0, 3, 3, 4096, 3, []uint32{3}, 'c'))
		if err := f.pollReplicaClient(context.Background()); err != nil {
			t.Fatal(err)
		}
		if got := f.hydrator.TXID(); got != 1 {
			t.Fatalf("TXID during deferred shrink+regrow = %s, want 1", got)
		}
		if sz, err := f.FileSize(); err != nil || sz != 4*4096 {
			t.Fatalf("pinned FileSize() = %d, err=%v; want %d", sz, err, 4*4096)
		}

		if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
			t.Fatal(err)
		}
		if got := f.hydrator.TXID(); got != 3 {
			t.Fatalf("TXID after unlock finalize = %s, want 3", got)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		assertHydrationMeta(t, path, "3")
		assertHydrationFileSize(t, path, 3*4096)
	})

	t.Run("pinned_shrink_close_before_unlock_discards", func(t *testing.T) {
		client := newMockReplicaClient()
		fx1 := buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2, 3, 4}, 'a')
		client.addFixture(t, fx1)

		f, path := openPersistentHydratedVFSFile(t, client, "shrink-close.db", fx1, true)
		if err := f.Lock(sqlite3vfs.LockShared); err != nil {
			t.Fatal(err)
		}
		client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, 0, 2, 2, 4096, 2, []uint32{1}, 'b'))
		if err := f.pollReplicaClient(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		assertHydrationDiscarded(t, path)
	})

	t.Run("pinned_snapshot_replacement", func(t *testing.T) {
		client := newMockReplicaClient()
		fx1 := buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2, 3}, 'a')
		client.addFixture(t, fx1)

		f, path := openPersistentHydratedVFSFile(t, client, "snap-replace.db", fx1, true)
		if err := f.Lock(sqlite3vfs.LockShared); err != nil {
			t.Fatal(err)
		}
		client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, SnapshotLevel, 1, 3, 4096, 2, []uint32{1, 2}, 'c'))
		if err := f.pollReplicaClient(context.Background()); err != nil {
			t.Fatal(err)
		}
		if got := f.hydrator.TXID(); got != 1 {
			t.Fatalf("TXID during deferred snapshot replace = %s, want 1", got)
		}
		if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
			t.Fatal(err)
		}
		if got := f.hydrator.TXID(); got != 3 {
			t.Fatalf("TXID after unlock finalize = %s, want 3", got)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		assertHydrationMeta(t, path, "3")
		assertHydrationFileSize(t, path, 2*4096)
	})

	t.Run("pinned_blocked_shrink_crossing_unlock", func(t *testing.T) {
		client := &hookOpenReplicaClient{mockReplicaClient: newMockReplicaClient()}
		fx1 := buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2, 3, 4}, 'a')
		client.addFixture(t, fx1)

		f, path := openPersistentHydratedVFSFile(t, client, "blocked-shrink.db", fx1, true)
		if err := f.Lock(sqlite3vfs.LockShared); err != nil {
			t.Fatal(err)
		}

		fx2 := buildLTXFixtureWithCommitAndPages(t, 0, 2, 2, 4096, 2, []uint32{1}, 'b')
		client.addFixture(t, fx2)

		inApply := make(chan struct{})
		releaseApply := make(chan struct{})
		var blockedOnce atomic.Bool
		client.onOpen = func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, bool, error) {
			if minTXID == 2 && maxTXID == 2 && (size == 0 || (offset > 0 && size != int64(ltx.HeaderSize) && offset < fx2.info.Size-int64(ltx.TrailerSize))) {
				if !f.hydrator.applyMu.TryRLock() {
					if blockedOnce.CompareAndSwap(false, true) {
						close(inApply)
						<-releaseApply
					}
				} else {
					f.hydrator.applyMu.RUnlock()
				}
			}
			return nil, false, nil
		}

		pollDone := make(chan error, 1)
		go func() { pollDone <- f.pollReplicaClient(context.Background()) }()

		select {
		case <-inApply:
		case err := <-pollDone:
			t.Fatalf("poll finished before blocking in apply: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for applyUpdates to block")
		}

		unlockDone := make(chan error, 1)
		go func() { unlockDone <- f.Unlock(sqlite3vfs.LockNone) }()

		contendDeadline := time.NewTimer(5 * time.Second)
		defer contendDeadline.Stop()
		for {
			if !f.mu.TryLock() {
				break
			}
			f.mu.Unlock()
			select {
			case err := <-unlockDone:
				t.Fatalf("unlock completed before apply released: %v", err)
			case <-contendDeadline.C:
				t.Fatal("timed out waiting for unlock to acquire f.mu and contend on applyMu")
			default:
				runtime.Gosched()
			}
		}
		close(releaseApply)

		if err := <-pollDone; err != nil {
			t.Fatalf("poll error: %v", err)
		}
		if err := <-unlockDone; err != nil {
			t.Fatalf("unlock error: %v", err)
		}
		if got := f.hydrator.TXID(); got != 2 {
			t.Fatalf("TXID after concurrent unlock = %s, want 2", got)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		assertHydrationMeta(t, path, "2")
		assertHydrationFileSize(t, path, 2*4096)
	})
}

func TestHydrator_ApplyLTX_ReaderCloseErrorAfterMutation(t *testing.T) {
	t.Run("after_mutation_discards_file", func(t *testing.T) {
		client := &hookOpenReplicaClient{mockReplicaClient: newMockReplicaClient()}
		fx1 := buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2}, 'a')
		client.addFixture(t, fx1)
		path := seedPersistentHydratorFile(t, client, fx1.info)

		fx2 := buildLTXFixtureWithPages(t, 2, 4096, []uint32{1, 2}, 'b')
		client.addFixture(t, fx2)
		client.onOpen = func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, bool, error) {
			if level == 0 && minTXID == 2 && maxTXID == 2 {
				return &hydrationTestReader{Reader: bytes.NewReader(fx2.data), err: errors.New("injected reader close failure")}, true, nil
			}
			return nil, false, nil
		}

		h2 := NewHydrator(path, true, 4096, client, slog.Default())
		if err := h2.Init(); err != nil {
			t.Fatal(err)
		}
		err := h2.CatchUp(context.Background(), 1, 2)
		if err == nil || !strings.Contains(err.Error(), "injected reader close failure") {
			t.Fatalf("CatchUp error = %v, want injected reader close failure", err)
		}
		if closeErr := h2.Close(); closeErr != nil {
			t.Fatal(closeErr)
		}
		assertHydrationDiscarded(t, path)
	})

	t.Run("before_mutation_preserves_file", func(t *testing.T) {
		client := &hookOpenReplicaClient{mockReplicaClient: newMockReplicaClient()}
		fx1 := buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2}, 'a')
		client.addFixture(t, fx1)
		path := seedPersistentHydratorFile(t, client, fx1.info)

		fx2 := buildLTXFixtureWithPages(t, 2, 4096, []uint32{1, 2}, 'b')
		client.addFixture(t, fx2)
		client.onOpen = func(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, bool, error) {
			if level == 0 && minTXID == 2 && maxTXID == 2 {
				return &hydrationTestReader{Reader: bytes.NewReader([]byte("bad")), err: errors.New("injected reader close failure")}, true, nil
			}
			return nil, false, nil
		}

		h2 := NewHydrator(path, true, 4096, client, slog.Default())
		if err := h2.Init(); err != nil {
			t.Fatal(err)
		}
		if err := h2.ApplyLTX(context.Background(), fx2.info); err == nil {
			t.Fatal("expected ApplyLTX error on truncated header")
		}
		if h2.tainted.Load() {
			t.Fatal("expected pre-mutation ApplyLTX failure not to taint hydrator")
		}
		if closeErr := h2.Close(); closeErr != nil {
			t.Fatal(closeErr)
		}
		assertHydrationMeta(t, path, "1")
	})
}

func TestVFSFile_HydrationContinuityGapDisablesAndDiscards(t *testing.T) {
	client := newWriteTestReplicaClient()
	fx1 := buildLTXFixtureWithPages(t, 1, 4096, []uint32{1, 2}, 'a')
	if _, err := client.WriteLTXFile(context.Background(), 0, 1, 1, bytes.NewReader(fx1.data)); err != nil {
		t.Fatal(err)
	}

	vfs := NewVFS(client, slog.Default())
	dir := t.TempDir()
	hydrationPath := filepath.Join(dir, "hydrated.db")

	newHandle := func(name, bufName string, withHydration bool) *VFSFile {
		f := NewVFSFile(client, name, slog.Default())
		f.vfs = vfs
		f.replicaURL = "test://shared"
		f.PollInterval = time.Hour
		f.writeEnabled = true
		f.dirty = make(map[uint32]int64)
		f.syncInterval = 0
		f.bufferPath = filepath.Join(dir, bufName)
		if withHydration {
			f.hydrationPath = hydrationPath
			f.hydrationPersistent = true
		}
		if err := f.Open(); err != nil {
			t.Fatalf("open %s: %v", name, err)
		}
		return f
	}

	a := newHandle("a.db", "buf-a", true)
	waitForHydration(t, a)
	b := newHandle("b.db", "buf-b", false)
	defer b.Close()

	// B syncs page 2 = 'b' at TX2.
	for _, lock := range []sqlite3vfs.LockType{sqlite3vfs.LockShared, sqlite3vfs.LockReserved} {
		if err := b.Lock(lock); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.WriteAt(bytes.Repeat([]byte{'b'}, 4096), 4096); err != nil {
		t.Fatal(err)
	}
	if err := b.Unlock(sqlite3vfs.LockShared); err != nil {
		t.Fatal(err)
	}
	if err := b.Unlock(sqlite3vfs.LockNone); err != nil {
		t.Fatal(err)
	}
	if err := b.Sync(0); err != nil {
		t.Fatal(err)
	}

	// A takes SHARED -> RESERVED and unlocks without writing, copying lastSyncedTXID (2) into A.pos.
	for _, lock := range []sqlite3vfs.LockType{sqlite3vfs.LockShared, sqlite3vfs.LockReserved} {
		if err := a.Lock(lock); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Unlock(sqlite3vfs.LockNone); err != nil {
		t.Fatal(err)
	}
	if got := a.Pos().TXID; got != 2 {
		t.Fatalf("A pos = %s, want 2", got)
	}
	if got := a.hydrator.TXID(); got != 1 {
		t.Fatalf("A hydrator TXID = %s, want 1", got)
	}

	// B syncs only page 1 = 'c' at TX3.
	for _, lock := range []sqlite3vfs.LockType{sqlite3vfs.LockShared, sqlite3vfs.LockReserved} {
		if err := b.Lock(lock); err != nil {
			t.Fatal(err)
		}
	}
	page1 := make([]byte, 4096)
	if _, err := b.ReadAt(page1, 0); err != nil {
		t.Fatal(err)
	}
	page1[128] = 'c'
	if _, err := b.WriteAt(page1, 0); err != nil {
		t.Fatal(err)
	}
	if err := b.Unlock(sqlite3vfs.LockShared); err != nil {
		t.Fatal(err)
	}
	if err := b.Unlock(sqlite3vfs.LockNone); err != nil {
		t.Fatal(err)
	}
	if err := b.Sync(0); err != nil {
		t.Fatal(err)
	}

	// A polls TX3 from pos=2 while hydrator is at 1 -> continuity gap disables and discards.
	err := a.pollReplicaClient(context.Background())
	if err == nil || !strings.Contains(err.Error(), "continuity") {
		t.Fatalf("A poll error = %v, want hydration continuity error", err)
	}
	if a.hydrator.Complete() {
		t.Fatal("expected A hydrator to be disabled on continuity gap")
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	assertHydrationDiscarded(t, hydrationPath)

	// Reopening A restores TX1..TX3 and reads page 2 = 'b' and page 1 = 'c'.
	a2 := newHandle("a2.db", "buf-a2", true)
	defer a2.Close()
	waitForHydration(t, a2)
	assertPageMarkers(t, a2, []int64{4096}, 'b')
	assertPageMarkers(t, a2, []int64{0}, 'c')
}

func TestVFSFile_ZeroPageLTXDeletionRejected(t *testing.T) {
	now := time.Now().UnixMilli()
	page1 := bytes.Repeat([]byte{'a'}, 4096)
	copy(page1[:16], "SQLite format 3\x00")
	binary.BigEndian.PutUint16(page1[16:18], 4096)
	page2 := bytes.Repeat([]byte{'a'}, 4096)
	chksum := ltx.ChecksumFlag | (ltx.ChecksumPage(1, page1) ^ ltx.ChecksumPage(2, page2))

	fx1 := buildChecksumTrackedLTXFixture(t, ltx.Header{
		Version: ltx.Version, PageSize: 4096, Commit: 2, MinTXID: 1, MaxTXID: 1, Timestamp: now,
	}, []uint32{1, 2}, [][]byte{page1, page2}, chksum)
	fx2 := buildChecksumTrackedLTXFixture(t, ltx.Header{
		Version: ltx.Version, PageSize: 4096, Commit: 0, MinTXID: 2, MaxTXID: 2, Timestamp: now, PreApplyChecksum: chksum,
	}, nil, nil, ltx.ChecksumFlag)

	t.Run("poll_rejects_commit_zero", func(t *testing.T) {
		client := newMockReplicaClient()
		client.addFixture(t, fx1)

		f, path := openPersistentHydratedVFSFile(t, client, "zero-poll.db", fx1, true)
		client.addFixture(t, fx2)
		if err := f.pollReplicaClient(context.Background()); err == nil || !strings.Contains(err.Error(), "zero-page") {
			t.Fatalf("poll error = %v, want unsupported zero-page deletion error", err)
		}
		if got := f.Pos().TXID; got != 1 {
			t.Fatalf("Pos().TXID = %s, want 1", got)
		}
		if got := f.hydrator.TXID(); got != 1 {
			t.Fatalf("hydrator TXID = %s, want 1", got)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		assertHydrationMeta(t, path, "1")
	})

	t.Run("catchup_rejects_commit_zero", func(t *testing.T) {
		client := newMockReplicaClient()
		client.addFixture(t, fx1)
		path := seedPersistentHydratorFile(t, client, fx1.info)

		client.addFixture(t, fx2)
		h2 := NewHydrator(path, true, 4096, client, slog.Default())
		if err := h2.Init(); err != nil {
			t.Fatal(err)
		}
		if err := h2.CatchUp(context.Background(), 1, 2); err == nil || !strings.Contains(err.Error(), "zero-page") {
			t.Fatalf("CatchUp error = %v, want unsupported zero-page deletion error", err)
		}
		if got := h2.TXID(); got != 1 {
			t.Fatalf("hydrator TXID = %s, want 1", got)
		}
		if err := h2.Close(); err != nil {
			t.Fatal(err)
		}
		assertHydrationMeta(t, path, "1")
	})
}

func TestVFSFile_CachePageExactCapacity(t *testing.T) {
	t.Run("decode_page_data_oversized_backing_array", func(t *testing.T) {
		client := newMockReplicaClient()
		fx := buildLTXFixtureWithCommitAndPages(t, 0, 1, 1, 4096, 2, []uint32{1, 2}, 'a')
		client.addFixture(t, fx)

		idx, err := FetchPageIndex(t.Context(), client, fx.info)
		if err != nil {
			t.Fatalf("fetch page index: %v", err)
		}
		elem := idx[2]
		_, raw, err := FetchPage(t.Context(), client, elem.Level, elem.MinTXID, elem.MaxTXID, elem.Offset, elem.Size)
		if err != nil {
			t.Fatalf("fetch page: %v", err)
		}
		if len(raw) != 4096 {
			t.Fatalf("len(raw) = %d, want 4096", len(raw))
		}
		// Reproduce issue #1764: ltx.DecodePageData allocates a 64 KiB buffer
		// for LZ4 block decompression and returns data[:n].
		if cap(raw) != 65536 {
			t.Fatalf("cap(raw) = %d, want 65536 (reproducing ltx.DecodePageData backing array)", cap(raw))
		}
	})

	t.Run("read_at_caches_exact_capacity", func(t *testing.T) {
		for _, pageSize := range []uint32{512, 1024, 4096, 8192, 16384, 65536} {
			t.Run(fmt.Sprintf("page_%d", pageSize), func(t *testing.T) {
				client := newMockReplicaClient()
				client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, 0, 1, 1, pageSize, 2, []uint32{1, 2}, 'x'))

				f := NewVFSFile(client, fmt.Sprintf("cache-cap-%d.db", pageSize), slog.Default())
				f.PollInterval = time.Hour
				if err := f.Open(); err != nil {
					t.Fatalf("open: %v", err)
				}
				defer f.Close()

				buf := make([]byte, pageSize)
				if _, err := f.ReadAt(buf, int64(pageSize)); err != nil {
					t.Fatalf("read page 2: %v", err)
				}

				cached, ok := f.cache.Get(2)
				if !ok {
					t.Fatal("expected page 2 in cache")
				}
				if len(cached) != int(pageSize) {
					t.Fatalf("len(cached) = %d, want %d", len(cached), pageSize)
				}
				if cap(cached) != len(cached) {
					t.Fatalf("cap(cached) = %d, want %d (len=%d)", cap(cached), len(cached), len(cached))
				}
				if !bytes.Equal(cached, buf) {
					t.Fatal("cached page data does not match read data")
				}
			})
		}
	})

	t.Run("read_page_for_write_caches_exact_capacity", func(t *testing.T) {
		client := newMockReplicaClient()
		client.addFixture(t, buildLTXFixtureWithCommitAndPages(t, SnapshotLevel, 1, 1, 4096, 2, []uint32{1, 2}, 'b'))

		f := NewVFSFile(client, "write-cache-cap.db", slog.Default())
		f.PollInterval = time.Hour
		f.writeEnabled = true
		f.dirty = make(map[uint32]int64)
		f.bufferPath = filepath.Join(t.TempDir(), "write-buffer")
		if err := f.Open(); err != nil {
			t.Fatalf("open: %v", err)
		}
		defer f.Close()

		// Write to uncached page 2; WriteAt calls readPageForWrite -> FetchPage -> f.cache.Add.
		if _, err := f.WriteAt([]byte("hello"), 4096); err != nil {
			t.Fatalf("write page 2: %v", err)
		}

		cached, ok := f.cache.Get(2)
		if !ok {
			t.Fatal("expected page 2 in cache after readPageForWrite")
		}
		if len(cached) != 4096 {
			t.Fatalf("len(cached) = %d, want 4096", len(cached))
		}
		if cap(cached) != len(cached) {
			t.Fatalf("cap(cached) = %d, want %d", cap(cached), len(cached))
		}
		if cached[0] != 'b' {
			t.Fatalf("cached pre-write page was mutated: got %q, want 'b'", cached[0])
		}
	})

	t.Run("compact_page_data_zero_copy_when_exact", func(t *testing.T) {
		if got := compactPageData(nil); got != nil {
			t.Fatalf("compactPageData(nil) = %v, want nil", got)
		}

		exact := bytes.Repeat([]byte{'e'}, 4096)
		if cap(exact) != len(exact) {
			t.Fatalf("test setup: cap(exact)=%d != len(exact)=%d", cap(exact), len(exact))
		}
		got := compactPageData(exact)
		if &got[0] != &exact[0] {
			t.Fatal("expected zero-copy return when cap(data) == len(data)")
		}

		oversized := make([]byte, 4096, 65536)
		for i := range oversized {
			oversized[i] = byte(i)
		}
		shrunk := compactPageData(oversized)
		if len(shrunk) != 4096 || cap(shrunk) != 4096 {
			t.Fatalf("shrunk len=%d cap=%d, want 4096/4096", len(shrunk), cap(shrunk))
		}
		if &shrunk[0] == &oversized[0] {
			t.Fatal("expected distinct backing array when cap(data) > len(data)")
		}
		if !bytes.Equal(shrunk, oversized) {
			t.Fatal("shrunk slice contents differ from input")
		}

		emptyOversized := make([]byte, 0, 65536)
		shrunkEmpty := compactPageData(emptyOversized)
		if len(shrunkEmpty) != 0 || cap(shrunkEmpty) != 0 {
			t.Fatalf("shrunkEmpty len=%d cap=%d, want 0/0", len(shrunkEmpty), cap(shrunkEmpty))
		}
	})
}

func BenchmarkCompactPageData(b *testing.B) {
	b.Run("exact_capacity", func(b *testing.B) {
		page := make([]byte, 4096)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_ = compactPageData(page)
		}
	})

	b.Run("oversized_64k_to_4k", func(b *testing.B) {
		page := make([]byte, 4096, 65536)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_ = compactPageData(page)
		}
	})
}

type writeFaultTestVFS struct {
	*VFS
	mu         sync.Mutex
	file       *VFSFile
	afterWrite func(f *VFSFile)
	writeErrs  atomic.Int32
}

func (v *writeFaultTestVFS) Open(name string, flags sqlite3vfs.OpenFlag) (sqlite3vfs.File, sqlite3vfs.OpenFlag, error) {
	return v.OpenURI(name, nil, flags)
}

func (v *writeFaultTestVFS) OpenURI(name string, params map[string]string, flags sqlite3vfs.OpenFlag) (sqlite3vfs.File, sqlite3vfs.OpenFlag, error) {
	f, outFlags, err := v.VFS.OpenURI(name, params, flags)
	if err != nil {
		return nil, outFlags, err
	}
	if mainFile, ok := f.(*VFSFile); ok {
		v.mu.Lock()
		v.file = mainFile
		v.mu.Unlock()
		return &writeFaultTestFile{VFSFile: mainFile, parent: v}, outFlags, nil
	}
	return f, outFlags, nil
}

type writeFaultTestFile struct {
	*VFSFile
	parent *writeFaultTestVFS
}

func (f *writeFaultTestFile) WriteAt(b []byte, off int64) (int, error) {
	n, err := f.VFSFile.WriteAt(b, off)
	if err != nil {
		f.parent.writeErrs.Add(1)
		return n, err
	}
	f.parent.mu.Lock()
	hook := f.parent.afterWrite
	f.parent.mu.Unlock()
	if hook != nil {
		hook(f.VFSFile)
	}
	return n, nil
}

func seedMultiTableReplica(t *testing.T, client *writeTestReplicaClient) int {
	t.Helper()

	vfs := NewVFS(client, slog.Default())
	vfs.WriteEnabled = true
	vfs.WriteSyncInterval = time.Hour
	vfs.PollInterval = time.Hour
	vfsName := fmt.Sprintf("seed-multi-table-%d", time.Now().UnixNano())
	if err := sqlite3vfs.RegisterVFS(vfsName, vfs); err != nil {
		t.Fatalf("register seed vfs: %v", err)
	}

	db, err := sql.Open("sqlite3", "file:seed.db?vfs="+vfsName)
	if err != nil {
		t.Fatalf("open seed db: %v", err)
	}
	db.SetMaxOpenConns(1)

	if _, err := db.Exec(`
		CREATE TABLE t1 (id INTEGER PRIMARY KEY, body TEXT);
		CREATE TABLE t2 (id INTEGER PRIMARY KEY, body TEXT);
		INSERT INTO t1 VALUES (1, '` + strings.Repeat("a", 3000) + `');
		INSERT INTO t2 VALUES (1, '` + strings.Repeat("b", 3000) + `');
	`); err != nil {
		_ = db.Close()
		t.Fatalf("seed tables: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close seed db: %v", err)
	}

	client.mu.Lock()
	n := len(client.ltxFiles[0])
	client.mu.Unlock()
	if n == 0 {
		t.Fatal("expected seed database to sync at least one LTX file")
	}
	return n
}

func openReplicaReaderDB(t *testing.T, client ReplicaClient, tag string) *sql.DB {
	t.Helper()

	vfs := NewVFS(client, slog.Default())
	vfs.PollInterval = time.Hour
	vfsName := fmt.Sprintf("%s-%d", tag, time.Now().UnixNano())
	if err := sqlite3vfs.RegisterVFS(vfsName, vfs); err != nil {
		t.Fatalf("register reader vfs: %v", err)
	}
	db, err := sql.Open("sqlite3", "file:replica.db?vfs="+vfsName+"&mode=ro")
	if err != nil {
		t.Fatalf("open reader db: %v", err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func makeBufferReadOnly(t *testing.T, f *VFSFile) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.bufferFile.Close(); err != nil {
		t.Fatalf("close rw buffer file: %v", err)
	}
	ro, err := os.Open(f.bufferPath)
	if err != nil {
		t.Fatalf("reopen buffer file read-only: %v", err)
	}
	f.bufferFile = ro
}

func makeBufferReadWrite(t *testing.T, f *VFSFile) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.bufferFile.Close(); err != nil {
		t.Fatalf("close ro buffer file: %v", err)
	}
	rw, err := os.OpenFile(f.bufferPath, os.O_RDWR, 0644)
	if err != nil {
		t.Fatalf("reopen buffer file read-write: %v", err)
	}
	f.bufferFile = rw
}

func TestVFSFile_FailedTransactionAndRollbackNotPublished(t *testing.T) {
	client := newWriteTestReplicaClient()
	baselineLTX := seedMultiTableReplica(t, client)

	base := NewVFS(client, slog.Default())
	base.WriteEnabled = true
	base.WriteSyncInterval = time.Hour
	base.HydrationEnabled = true
	base.PollInterval = time.Hour

	vfs := &writeFaultTestVFS{VFS: base}
	vfsName := fmt.Sprintf("failed-txn-rollback-%d", time.Now().UnixNano())
	if err := sqlite3vfs.RegisterVFS(vfsName, vfs); err != nil {
		t.Fatalf("register vfs: %v", err)
	}

	db, err := sql.Open("sqlite3", "file:test.db?vfs="+vfsName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	db.SetMaxOpenConns(1)

	// Trigger file open and wait for hydration.
	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM t1").Scan(&count); err != nil {
		t.Fatalf("initial query: %v", err)
	}
	waitForHydration(t, vfs.file)

	// Arm fault injection: after 2 successful WriteAt calls during COMMIT,
	// swap the write buffer to read-only so both subsequent commit writes and
	// SQLite's rollback playback writes fail.
	var writes atomic.Int32
	vfs.mu.Lock()
	vfs.afterWrite = func(f *VFSFile) {
		if writes.Add(1) == 2 {
			makeBufferReadOnly(t, f)
		}
	}
	vfs.mu.Unlock()

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO t1 VALUES (2, ?)`, strings.Repeat("x", 3000)); err != nil {
		t.Fatalf("insert t1: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO t2 VALUES (2, ?)`, strings.Repeat("y", 3000)); err != nil {
		t.Fatalf("insert t2: %v", err)
	}
	if err := tx.Commit(); err == nil {
		t.Fatal("expected multi-table commit to fail after buffer write fault")
	}
	if got := vfs.writeErrs.Load(); got < 2 {
		t.Fatalf("expected both commit and rollback playback writes to fail, got %d write errors", got)
	}

	// Restore writable buffer handle so Sync(0) exercises the LTX count check rather than failing on a read-only buffer.
	vfs.mu.Lock()
	vfs.afterWrite = nil
	vfs.mu.Unlock()
	makeBufferReadWrite(t, vfs.file)

	// Periodic sync must not publish partial dirty pages.
	if err := vfs.file.Sync(0); err != nil {
		t.Fatalf("periodic sync after failed txn: %v", err)
	}
	client.mu.Lock()
	afterSyncLTX := len(client.ltxFiles[0])
	client.mu.Unlock()
	if afterSyncLTX != baselineLTX {
		t.Fatalf("periodic sync published partial transaction: LTX count = %d, want %d", afterSyncLTX, baselineLTX)
	}

	// Close() must not publish partial dirty pages either.
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}
	client.mu.Lock()
	afterCloseLTX := len(client.ltxFiles[0])
	client.mu.Unlock()
	if afterCloseLTX != baselineLTX {
		t.Fatalf("Close() published partial transaction: LTX count = %d, want %d", afterCloseLTX, baselineLTX)
	}

	// Verify replica integrity and contents from a fresh reader.
	reader := openReplicaReaderDB(t, client, "verify-no-partial")
	var integrity string
	if err := reader.QueryRow("PRAGMA integrity_check").Scan(&integrity); err != nil {
		t.Fatalf("integrity_check: %v", err)
	}
	if integrity != "ok" {
		t.Fatalf("integrity_check = %q, want ok", integrity)
	}
	for _, table := range []string{"t1", "t2"} {
		var n int
		if err := reader.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&n); err != nil {
			t.Fatalf("count %s: %v", table, err)
		}
		if n != 1 {
			t.Fatalf("table %s row count = %d, want 1", table, n)
		}
	}
}

func TestVFSFile_FailedTransactionPreservesCommittedUnsyncedTransaction(t *testing.T) {
	client := newWriteTestReplicaClient()
	baselineLTX := seedMultiTableReplica(t, client)

	base := NewVFS(client, slog.Default())
	base.WriteEnabled = true
	base.WriteSyncInterval = time.Hour
	base.HydrationEnabled = true
	base.PollInterval = time.Hour

	vfs := &writeFaultTestVFS{VFS: base}
	vfsName := fmt.Sprintf("preserve-committed-txn-%d", time.Now().UnixNano())
	if err := sqlite3vfs.RegisterVFS(vfsName, vfs); err != nil {
		t.Fatalf("register vfs: %v", err)
	}

	db, err := sql.Open("sqlite3", "file:test.db?vfs="+vfsName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	db.SetMaxOpenConns(1)

	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM t1").Scan(&count); err != nil {
		t.Fatalf("initial query: %v", err)
	}
	waitForHydration(t, vfs.file)

	// Transaction 1: commit cleanly across both tables while WriteSyncInterval
	// keeps the committed dirty pages unsynced in f.dirty.
	tx1, err := db.Begin()
	if err != nil {
		t.Fatalf("begin tx1: %v", err)
	}
	if _, err := tx1.Exec(`INSERT INTO t1 VALUES (101, ?)`, strings.Repeat("c", 3000)); err != nil {
		t.Fatalf("tx1 insert t1: %v", err)
	}
	if _, err := tx1.Exec(`INSERT INTO t2 VALUES (101, ?)`, strings.Repeat("d", 3000)); err != nil {
		t.Fatalf("tx1 insert t2: %v", err)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 commit: %v", err)
	}

	client.mu.Lock()
	afterTx1LTX := len(client.ltxFiles[0])
	client.mu.Unlock()
	if afterTx1LTX != baselineLTX {
		t.Fatalf("expected tx1 to remain unsynced before close: LTX count = %d, want %d", afterTx1LTX, baselineLTX)
	}

	// Transaction 2: fail mid-commit after dirtying 2 pages (including page 1,
	// which tx1 also dirtied) and fail rollback playback as well.
	var writes atomic.Int32
	vfs.mu.Lock()
	vfs.afterWrite = func(f *VFSFile) {
		if writes.Add(1) == 2 {
			makeBufferReadOnly(t, f)
		}
	}
	vfs.mu.Unlock()

	tx2, err := db.Begin()
	if err != nil {
		t.Fatalf("begin tx2: %v", err)
	}
	if _, err := tx2.Exec(`INSERT INTO t1 VALUES (202, ?)`, strings.Repeat("e", 3000)); err != nil {
		t.Fatalf("tx2 insert t1: %v", err)
	}
	if _, err := tx2.Exec(`INSERT INTO t2 VALUES (202, ?)`, strings.Repeat("f", 3000)); err != nil {
		t.Fatalf("tx2 insert t2: %v", err)
	}
	if err := tx2.Commit(); err == nil {
		t.Fatal("expected tx2 commit to fail after buffer write fault")
	}
	if got := vfs.writeErrs.Load(); got < 2 {
		t.Fatalf("expected both tx2 commit and rollback writes to fail, got %d write errors", got)
	}

	// Restore writable buffer handle so Close() can cleanly sync tx1 and clear buffer.
	vfs.mu.Lock()
	vfs.afterWrite = nil
	vfs.mu.Unlock()
	makeBufferReadWrite(t, vfs.file)

	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	client.mu.Lock()
	afterCloseLTX := len(client.ltxFiles[0])
	client.mu.Unlock()
	if afterCloseLTX != baselineLTX+1 {
		t.Fatalf("expected Close() to publish tx1 cleanly: LTX count = %d, want %d", afterCloseLTX, baselineLTX+1)
	}

	// Verify replica has tx1 intact and none of tx2.
	reader := openReplicaReaderDB(t, client, "verify-tx1-preserved")
	var integrity string
	if err := reader.QueryRow("PRAGMA integrity_check").Scan(&integrity); err != nil {
		t.Fatalf("integrity_check: %v", err)
	}
	if integrity != "ok" {
		t.Fatalf("integrity_check = %q, want ok", integrity)
	}

	for _, table := range []string{"t1", "t2"} {
		rows, err := reader.Query("SELECT id FROM " + table + " ORDER BY id")
		if err != nil {
			t.Fatalf("query %s: %v", table, err)
		}
		var ids []int
		for rows.Next() {
			var id int
			if err := rows.Scan(&id); err != nil {
				t.Fatalf("scan %s: %v", table, err)
			}
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows %s: %v", table, err)
		}
		rows.Close()

		want := []int{1, 101}
		if !slices.Equal(ids, want) {
			t.Fatalf("table %s ids = %v, want %v", table, ids, want)
		}
	}
}

type journalFaultTestVFS struct {
	*VFS
	mainWrites        atomic.Int32
	mainWriteErrs     atomic.Int32
	journalFaultArmed atomic.Bool
	journalFaulted    atomic.Bool
}

func (v *journalFaultTestVFS) Open(name string, flags sqlite3vfs.OpenFlag) (sqlite3vfs.File, sqlite3vfs.OpenFlag, error) {
	return v.OpenURI(name, nil, flags)
}

func (v *journalFaultTestVFS) OpenURI(name string, params map[string]string, flags sqlite3vfs.OpenFlag) (sqlite3vfs.File, sqlite3vfs.OpenFlag, error) {
	f, outFlags, err := v.VFS.OpenURI(name, params, flags)
	if err != nil {
		return nil, outFlags, err
	}
	if mainFile, ok := f.(*VFSFile); ok {
		return &journalFaultMainFile{VFSFile: mainFile, parent: v}, outFlags, nil
	}
	if flags&sqlite3vfs.OpenMainJournal != 0 {
		return &journalFaultFile{File: f, parent: v}, outFlags, nil
	}
	return f, outFlags, nil
}

type journalFaultMainFile struct {
	*VFSFile
	parent *journalFaultTestVFS
}

func (f *journalFaultMainFile) WriteAt(b []byte, off int64) (int, error) {
	n, err := f.VFSFile.WriteAt(b, off)
	if err != nil {
		f.parent.mainWriteErrs.Add(1)
		return n, err
	}
	f.parent.mainWrites.Add(1)
	return n, nil
}

type journalFaultFile struct {
	sqlite3vfs.File
	parent *journalFaultTestVFS
}

func (f *journalFaultFile) Sync(flag sqlite3vfs.SyncType) error {
	// Fail syncJournal after at least one main-DB cache-spill write has succeeded.
	// This puts SQLite's pager into PAGER_ERROR so it skips rollback playback and
	// unlocks directly to LockNone.
	if f.parent.journalFaultArmed.Load() && f.parent.mainWrites.Load() > 0 && f.parent.journalFaulted.CompareAndSwap(false, true) {
		return sqlite3vfs.IOError
	}
	return f.File.Sync(flag)
}

func TestVFSFile_CacheSpillJournalFaultNotPublished(t *testing.T) {
	client := newWriteTestReplicaClient()

	base := NewVFS(client, slog.Default())
	base.WriteEnabled = true
	base.WriteSyncInterval = time.Hour
	base.PollInterval = time.Hour

	vfs := &journalFaultTestVFS{VFS: base}
	vfsName := fmt.Sprintf("journal-fault-%d", time.Now().UnixNano())
	if err := sqlite3vfs.RegisterVFS(vfsName, vfs); err != nil {
		t.Fatalf("register vfs: %v", err)
	}

	db, err := sql.Open("sqlite3", "file:spill.db?vfs="+vfsName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	db.SetMaxOpenConns(1)

	if _, err := db.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, pad TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin seed: %v", err)
	}
	pad := strings.Repeat("p", 300)
	for i := 1; i <= 400; i++ {
		if _, err := tx.Exec(`INSERT INTO t VALUES (?, 0, ?)`, i, pad); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit seed: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close seed db: %v", err)
	}

	client.mu.Lock()
	baselineLTX := len(client.ltxFiles[0])
	client.mu.Unlock()

	// Reopen with a tiny SQLite page cache so UPDATE spills pages to the main DB
	// before a subsequent journal write fails.
	base2 := NewVFS(client, slog.Default())
	base2.WriteEnabled = true
	base2.WriteSyncInterval = time.Hour
	base2.PollInterval = time.Hour

	vfs2 := &journalFaultTestVFS{VFS: base2}
	vfsName2 := fmt.Sprintf("journal-fault-run-%d", time.Now().UnixNano())
	if err := sqlite3vfs.RegisterVFS(vfsName2, vfs2); err != nil {
		t.Fatalf("register vfs2: %v", err)
	}

	db2, err := sql.Open("sqlite3", "file:spill.db?vfs="+vfsName2)
	if err != nil {
		t.Fatalf("open db2: %v", err)
	}
	db2.SetMaxOpenConns(1)

	if _, err := db2.Exec(`PRAGMA cache_size=5`); err != nil {
		t.Fatalf("set cache_size: %v", err)
	}

	vfs2.journalFaultArmed.Store(true)
	if _, err := db2.Exec(`UPDATE t SET v = 1`); err == nil {
		t.Fatal("expected UPDATE to fail after journal write fault")
	}
	if !vfs2.journalFaulted.Load() {
		t.Fatal("expected journal write fault to trigger after main-DB spill writes")
	}
	if got := vfs2.mainWrites.Load(); got == 0 {
		t.Fatal("expected cache spill to write pages to main DB before journal fault")
	}
	if got := vfs2.mainWriteErrs.Load(); got != 0 {
		t.Fatalf("expected 0 main-DB write errors, got %d", got)
	}

	if err := db2.Close(); err != nil {
		t.Fatalf("close db2: %v", err)
	}

	client.mu.Lock()
	afterCloseLTX := len(client.ltxFiles[0])
	client.mu.Unlock()
	if afterCloseLTX != baselineLTX {
		t.Fatalf("Close() published torn transaction after journal fault: LTX count = %d, want %d", afterCloseLTX, baselineLTX)
	}

	reader := openReplicaReaderDB(t, client, "verify-journal-fault")
	var updated int
	if err := reader.QueryRow(`SELECT COUNT(*) FROM t WHERE v != 0`).Scan(&updated); err != nil {
		t.Fatalf("count updated rows: %v", err)
	}
	if updated != 0 {
		t.Fatalf("replica has %d torn updated rows, want 0", updated)
	}
}

func TestVFSFile_WritableRejectsExclusiveLockingMode(t *testing.T) {
	client := newWriteTestReplicaClient()
	seedMultiTableReplica(t, client)

	vfs := NewVFS(client, slog.Default())
	vfs.WriteEnabled = true
	vfs.WriteSyncInterval = time.Hour
	vfs.PollInterval = time.Hour
	vfsName := fmt.Sprintf("reject-exclusive-%d", time.Now().UnixNano())
	if err := sqlite3vfs.RegisterVFS(vfsName, vfs); err != nil {
		t.Fatalf("register vfs: %v", err)
	}

	db, err := sql.Open("sqlite3", "file:excl.db?vfs="+vfsName)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	if _, err := db.Exec(`PRAGMA locking_mode = EXCLUSIVE`); err == nil {
		t.Fatal("expected PRAGMA locking_mode=EXCLUSIVE to fail on writable VFS")
	}

	var mode string
	if err := db.QueryRow(`PRAGMA locking_mode`).Scan(&mode); err != nil {
		t.Fatalf("query locking_mode: %v", err)
	}
	if mode != "normal" {
		t.Fatalf("locking_mode = %q, want normal", mode)
	}

	// Normal writes must continue to work.
	if _, err := db.Exec(`INSERT INTO t1 VALUES (2, 'ok')`); err != nil {
		t.Fatalf("insert after rejected pragma: %v", err)
	}
}

func TestVFSFile_WriteBufferBoundedAcrossCommitsAndDiscards(t *testing.T) {
	client := newWriteTestReplicaClient()
	const pageSize = 4096
	createTestLTXFile(t, client, 1, pageSize, 4, map[uint32][]byte{
		1: bytes.Repeat([]byte{'a'}, pageSize),
		2: bytes.Repeat([]byte{'a'}, pageSize),
		3: bytes.Repeat([]byte{'a'}, pageSize),
		4: bytes.Repeat([]byte{'a'}, pageSize),
	})

	f := setupWriteableVFSFile(t, client)
	f.syncInterval = time.Hour
	if err := f.Open(); err != nil {
		t.Fatalf("open: %v", err)
	}
	defer f.Close()

	// 50 repeated commits updating the same 2 pages without syncing.
	for i := range 50 {
		for _, lock := range []sqlite3vfs.LockType{sqlite3vfs.LockShared, sqlite3vfs.LockReserved, sqlite3vfs.LockExclusive} {
			if err := f.Lock(lock); err != nil {
				t.Fatalf("commit %d lock %v: %v", i, lock, err)
			}
		}
		if _, err := f.WriteAt(bytes.Repeat([]byte{byte(i)}, pageSize), 0); err != nil {
			t.Fatalf("commit %d write page 1: %v", i, err)
		}
		if _, err := f.WriteAt(bytes.Repeat([]byte{byte(i + 1)}, pageSize), pageSize); err != nil {
			t.Fatalf("commit %d write page 2: %v", i, err)
		}
		if err := f.Unlock(sqlite3vfs.LockShared); err != nil {
			t.Fatalf("commit %d unlock shared: %v", i, err)
		}
		if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
			t.Fatalf("commit %d unlock none: %v", i, err)
		}
	}

	// 50 repeated discarded transactions (direct Unlock(LockNone)).
	for i := range 50 {
		for _, lock := range []sqlite3vfs.LockType{sqlite3vfs.LockShared, sqlite3vfs.LockReserved, sqlite3vfs.LockExclusive} {
			if err := f.Lock(lock); err != nil {
				t.Fatalf("discard %d lock %v: %v", i, lock, err)
			}
		}
		if _, err := f.WriteAt(bytes.Repeat([]byte{'x'}, pageSize), 0); err != nil {
			t.Fatalf("discard %d write page 1: %v", i, err)
		}
		if _, err := f.WriteAt(bytes.Repeat([]byte{'y'}, pageSize), 2*pageSize); err != nil {
			t.Fatalf("discard %d write page 3: %v", i, err)
		}
		if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
			t.Fatalf("discard %d unlock none: %v", i, err)
		}
	}

	f.mu.Lock()
	gotNextOff := f.bufferNextOff
	dirtyCount := len(f.dirty)
	f.mu.Unlock()

	if dirtyCount != 2 {
		t.Fatalf("len(f.dirty) = %d, want 2", dirtyCount)
	}
	// Bounded by at most 2 * distinct dirty pages (ping-pong between committed and staging slots).
	const maxExpectedOff = 4 * pageSize
	if gotNextOff > maxExpectedOff {
		t.Fatalf("bufferNextOff = %d, want <= %d", gotNextOff, maxExpectedOff)
	}

	// Verify committed pages still have the last committed content (49, 50), not discarded ('x', 'y').
	buf := make([]byte, pageSize)
	if _, err := f.ReadAt(buf, pageSize); err != nil {
		t.Fatalf("read page 2: %v", err)
	}
	if buf[0] != 50 {
		t.Fatalf("page 2 byte 0 = %d, want 50", buf[0])
	}
}

func TestVFSFile_StagedTruncateRollbackAndReadFileSize(t *testing.T) {
	client := newWriteTestReplicaClient()
	const pageSize = 4096
	createTestLTXFile(t, client, 1, pageSize, 4, map[uint32][]byte{
		1: bytes.Repeat([]byte{'a'}, pageSize),
		2: bytes.Repeat([]byte{'b'}, pageSize),
		3: bytes.Repeat([]byte{'c'}, pageSize),
		4: bytes.Repeat([]byte{'d'}, pageSize),
	})

	f := setupWriteableVFSFile(t, client)
	f.syncInterval = time.Hour
	if err := f.Open(); err != nil {
		t.Fatalf("open: %v", err)
	}
	defer f.Close()

	// Warm cache for all 4 pages.
	buf := make([]byte, pageSize)
	for pgno := uint32(1); pgno <= 4; pgno++ {
		if _, err := f.ReadAt(buf, int64(pgno-1)*pageSize); err != nil {
			t.Fatalf("warm page %d: %v", pgno, err)
		}
	}

	// 1. Staged truncate + read past txnMinCommit + grow + discard via LockNone.
	for _, lock := range []sqlite3vfs.LockType{sqlite3vfs.LockShared, sqlite3vfs.LockReserved, sqlite3vfs.LockExclusive} {
		if err := f.Lock(lock); err != nil {
			t.Fatalf("lock %v: %v", lock, err)
		}
	}
	if err := f.Truncate(2 * pageSize); err != nil {
		t.Fatalf("staged truncate: %v", err)
	}
	if size, err := f.FileSize(); err != nil || size != 2*pageSize {
		t.Fatalf("FileSize after staged truncate = %d, %v; want %d", size, err, 2*pageSize)
	}
	// Reading page 3 (> txnMinCommit) must return zeros, not cached 'c'.
	if _, err := f.ReadAt(buf, 2*pageSize); err != nil {
		t.Fatalf("read truncated page 3: %v", err)
	}
	if !bytes.Equal(buf, make([]byte, pageSize)) {
		t.Fatal("expected zeros when reading past staged truncate")
	}
	// Grow back to page 4 with a partial write; untouched bytes must stay zero, not old 'd'.
	if _, err := f.WriteAt([]byte{'R'}, 3*pageSize); err != nil {
		t.Fatalf("regrow page 4: %v", err)
	}
	if size, err := f.FileSize(); err != nil || size != 4*pageSize {
		t.Fatalf("FileSize after regrow = %d, %v; want %d", size, err, 4*pageSize)
	}
	if _, err := f.ReadAt(buf, 3*pageSize); err != nil {
		t.Fatalf("read regrown page 4: %v", err)
	}
	if buf[0] != 'R' || buf[1] != 0 {
		t.Fatalf("regrown page 4 = [%q, %d], want ['R', 0]", buf[0], buf[1])
	}

	// Discard transaction (direct Unlock to LockNone).
	if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
		t.Fatalf("discard unlock: %v", err)
	}

	// Committed state (4 pages, page 3 = 'c', page 4 = 'd') must be untouched.
	if size, err := f.FileSize(); err != nil || size != 4*pageSize {
		t.Fatalf("FileSize after discard = %d, %v; want %d", size, err, 4*pageSize)
	}
	if _, err := f.ReadAt(buf, 2*pageSize); err != nil {
		t.Fatalf("read page 3 after discard: %v", err)
	}
	if buf[0] != 'c' {
		t.Fatalf("page 3 after discard = %q, want 'c'", buf[0])
	}
	if _, err := f.ReadAt(buf, 3*pageSize); err != nil {
		t.Fatalf("read page 4 after discard: %v", err)
	}
	if buf[0] != 'd' {
		t.Fatalf("page 4 after discard = %q, want 'd'", buf[0])
	}

	// 2. Failed write followed by successful rollback (Unlock(LockShared)->LockNone)
	// and a subsequent commit on the same connection.
	for _, lock := range []sqlite3vfs.LockType{sqlite3vfs.LockShared, sqlite3vfs.LockReserved, sqlite3vfs.LockExclusive} {
		if err := f.Lock(lock); err != nil {
			t.Fatalf("failed txn lock %v: %v", lock, err)
		}
	}
	if _, err := f.WriteAt(bytes.Repeat([]byte{'z'}, pageSize), pageSize); err != nil {
		t.Fatalf("write page 2 before fault: %v", err)
	}
	makeBufferReadOnly(t, f)
	if _, err := f.WriteAt(bytes.Repeat([]byte{'z'}, pageSize), 2*pageSize); err == nil {
		t.Fatal("expected page 3 write to fail on read-only buffer")
	}
	// Restore buffer so rollback playback writes succeed, then unlock through LockShared->LockNone.
	makeBufferReadWrite(t, f)
	if _, err := f.WriteAt(bytes.Repeat([]byte{'b'}, pageSize), pageSize); err != nil {
		t.Fatalf("rollback playback write: %v", err)
	}
	if err := f.Unlock(sqlite3vfs.LockShared); err != nil {
		t.Fatalf("rollback unlock shared: %v", err)
	}
	if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
		t.Fatalf("rollback unlock none: %v", err)
	}

	// Next transaction on the same connection must commit and sync cleanly.
	for _, lock := range []sqlite3vfs.LockType{sqlite3vfs.LockShared, sqlite3vfs.LockReserved, sqlite3vfs.LockExclusive} {
		if err := f.Lock(lock); err != nil {
			t.Fatalf("follow-up lock %v: %v", lock, err)
		}
	}
	if _, err := f.WriteAt(bytes.Repeat([]byte{'k'}, pageSize), pageSize); err != nil {
		t.Fatalf("follow-up write page 2: %v", err)
	}
	if err := f.Unlock(sqlite3vfs.LockShared); err != nil {
		t.Fatalf("follow-up unlock shared: %v", err)
	}
	if err := f.Unlock(sqlite3vfs.LockNone); err != nil {
		t.Fatalf("follow-up unlock none: %v", err)
	}
	if err := f.Sync(0); err != nil {
		t.Fatalf("follow-up sync: %v", err)
	}
	if _, err := f.ReadAt(buf, pageSize); err != nil {
		t.Fatalf("read page 2 after follow-up commit: %v", err)
	}
	if buf[0] != 'k' {
		t.Fatalf("page 2 after follow-up commit = %q, want 'k'", buf[0])
	}
}
