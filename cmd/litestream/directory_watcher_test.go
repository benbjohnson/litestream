package main

import (
	"context"
	"database/sql"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/fsnotify/fsnotify"

	"github.com/benbjohnson/litestream"
)

func TestDirectoryMonitor_shouldSkipPath(t *testing.T) {
	dm := &DirectoryMonitor{}

	tests := []struct {
		name     string
		path     string
		expected bool
	}{
		// Should skip SQLite auxiliary files
		{"skip WAL file", "/path/to/db.sqlite-wal", true},
		{"skip SHM file", "/path/to/db.sqlite-shm", true},
		{"skip journal file", "/path/to/db.sqlite-journal", true},
		{"skip WAL file simple", "test.db-wal", true},
		{"skip SHM file simple", "test.db-shm", true},
		{"skip journal file simple", "test.db-journal", true},

		// Should not skip actual database files
		{"allow .db file", "/path/to/test.db", false},
		{"allow .sqlite file", "/path/to/test.sqlite", false},
		{"allow .sqlite3 file", "/path/to/test.sqlite3", false},
		{"allow arbitrary file", "/path/to/data.dat", false},

		// Edge cases
		{"allow file ending in wal (not -wal)", "/path/to/withdrawal", false},
		{"allow file ending in shm (not -shm)", "/path/to/rhythm", false},
		{"allow file ending in journal (not -journal)", "/path/to/myjournal", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := dm.shouldSkipPath(tt.path)
			if got != tt.expected {
				t.Errorf("shouldSkipPath(%q) = %v, want %v", tt.path, got, tt.expected)
			}
		})
	}
}

func TestDirectoryMonitor_matchesPattern(t *testing.T) {
	tests := []struct {
		name     string
		pattern  string
		path     string
		expected bool
	}{
		// *.db pattern
		{"matches .db", "*.db", "/path/to/test.db", true},
		{"no match .sqlite", "*.db", "/path/to/test.sqlite", false},
		{"no match .db.backup", "*.db", "/path/to/test.db.backup", false},

		// *.sqlite pattern
		{"matches .sqlite", "*.sqlite", "/path/to/test.sqlite", true},
		{"no match .db with sqlite pattern", "*.sqlite", "/path/to/test.db", false},

		// * (match all) pattern
		{"match all pattern", "*", "/path/to/anything.db", true},
		{"match all pattern sqlite", "*", "/path/to/anything.sqlite", true},

		// prefix patterns
		{"prefix match", "app_*.db", "/path/to/app_users.db", true},
		{"prefix no match", "app_*.db", "/path/to/users.db", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dm := &DirectoryMonitor{pattern: tt.pattern}
			got := dm.matchesPattern(tt.path)
			if got != tt.expected {
				t.Errorf("matchesPattern(%q) with pattern %q = %v, want %v", tt.path, tt.pattern, got, tt.expected)
			}
		})
	}
}

func TestDirectoryMonitor_pendingEvents(t *testing.T) {
	t.Run("coalesces multiple events for same path", func(t *testing.T) {
		dm := &DirectoryMonitor{
			pendingEvents: make(map[string]fsnotify.Op),
		}

		dm.pendingEvents["/path/to/test.db"] |= fsnotify.Create
		dm.pendingEvents["/path/to/test.db"] |= fsnotify.Write
		dm.pendingEvents["/path/to/test.db"] |= fsnotify.Write

		if len(dm.pendingEvents) != 1 {
			t.Errorf("expected 1 pending event, got %d", len(dm.pendingEvents))
		}

		op := dm.pendingEvents["/path/to/test.db"]
		if op&fsnotify.Create == 0 {
			t.Error("expected Create op to be set")
		}
		if op&fsnotify.Write == 0 {
			t.Error("expected Write op to be set")
		}
	})

	t.Run("queues different paths separately", func(t *testing.T) {
		dm := &DirectoryMonitor{
			pendingEvents: make(map[string]fsnotify.Op),
		}

		dm.pendingEvents["/path/to/db1.db"] |= fsnotify.Create
		dm.pendingEvents["/path/to/db2.db"] |= fsnotify.Create
		dm.pendingEvents["/path/to/db3.db"] |= fsnotify.Write

		if len(dm.pendingEvents) != 3 {
			t.Errorf("expected 3 pending events, got %d", len(dm.pendingEvents))
		}
	})
}

func newTestDirectoryMonitor(t *testing.T, root string, recursive bool) (*DirectoryMonitor, *litestream.Store) {
	t.Helper()

	replicaDir := t.TempDir()
	store := litestream.NewStore(nil, litestream.CompactionLevels{{Level: 0}})
	store.CompactionMonitorEnabled = false
	if err := store.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close(context.Background()) })

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = watcher.Close() })

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	dm := &DirectoryMonitor{
		store: store,
		config: &DBConfig{
			Dir:       root,
			Pattern:   "*.db",
			Recursive: recursive,
			Replica: &ReplicaConfig{
				Type: "file",
				Path: replicaDir,
			},
		},
		dirPath:       root,
		pattern:       "*.db",
		recursive:     recursive,
		watcher:       watcher,
		ctx:           ctx,
		cancel:        cancel,
		logger:        slog.New(slog.DiscardHandler),
		dbs:           make(map[string]*litestream.DB),
		watchedDirs:   make(map[string]struct{}),
		pendingEvents: make(map[string]fsnotify.Op),
	}
	if err := dm.addDirectoryWatch(root); err != nil {
		t.Fatal(err)
	}
	return dm, store
}

func createTestSQLiteFile(t *testing.T, path string) {
	t.Helper()
	sqldb, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
}

func TestDirectoryMonitor_handleEvent_DirectoryRenameIntoWatchedTree(t *testing.T) {
	root := t.TempDir()
	dm, store := newTestDirectoryMonitor(t, root, true)

	subDir := filepath.Join(root, "tenant1")
	if err := os.MkdirAll(subDir, 0o700); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(subDir, "app.db")
	createTestSQLiteFile(t, dbPath)

	// Simulate a directory containing a database being renamed into the watched tree.
	dm.handleEvent(fsnotify.Event{Name: subDir, Op: fsnotify.Rename})

	dm.mu.Lock()
	_, watched := dm.watchedDirs[subDir]
	_, tracked := dm.dbs[dbPath]
	dm.mu.Unlock()

	if !watched {
		t.Fatalf("expected renamed-in directory %q to remain in watchedDirs", subDir)
	}
	if !tracked {
		t.Fatalf("expected database %q inside renamed-in directory to remain tracked", dbPath)
	}
	if store.FindDB(dbPath) == nil {
		t.Fatalf("expected database %q to remain registered in store", dbPath)
	}
}

func TestDirectoryMonitor_handleEvent_DirectoryRemovalCleansNestedWatchesAndPending(t *testing.T) {
	root := t.TempDir()
	dm, _ := newTestDirectoryMonitor(t, root, true)

	parent := filepath.Join(root, "parent")
	child := filepath.Join(parent, "child")
	if err := os.MkdirAll(child, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := dm.addDirectoryWatch(parent); err != nil {
		t.Fatal(err)
	}
	if err := dm.addDirectoryWatch(child); err != nil {
		t.Fatal(err)
	}

	pendingDB := filepath.Join(child, "pending.db")
	dm.pendingEvents[pendingDB] = fsnotify.Create

	if err := os.RemoveAll(parent); err != nil {
		t.Fatal(err)
	}
	dm.handleEvent(fsnotify.Event{Name: parent, Op: fsnotify.Remove})

	dm.mu.Lock()
	_, parentWatched := dm.watchedDirs[parent]
	_, childWatched := dm.watchedDirs[child]
	dm.mu.Unlock()

	if parentWatched {
		t.Fatalf("expected removed directory %q to be deleted from watchedDirs", parent)
	}
	if childWatched {
		t.Fatalf("expected nested subdirectory %q to be deleted from watchedDirs", child)
	}
	if _, ok := dm.pendingEvents[pendingDB]; ok {
		t.Fatalf("expected pending event for %q under removed directory to be cleared", pendingDB)
	}
}

func TestDirectoryMonitor_handleEvent_FileRenameAndPendingCleanup(t *testing.T) {
	root := t.TempDir()
	dm, _ := newTestDirectoryMonitor(t, root, false)

	dbPath := filepath.Join(root, "app.db")
	createTestSQLiteFile(t, dbPath)

	// Rename into watched directory: file exists at destination and matches pattern.
	if queued := dm.handleEvent(fsnotify.Event{Name: dbPath, Op: fsnotify.Rename}); !queued {
		t.Fatalf("expected existing file %q on Rename event to be queued for discovery", dbPath)
	}
	if _, ok := dm.pendingEvents[dbPath]; !ok {
		t.Fatalf("expected %q to be in pendingEvents", dbPath)
	}

	// Remove before debounce flushes: pending entry must be cleared.
	if err := os.Remove(dbPath); err != nil {
		t.Fatal(err)
	}
	if queued := dm.handleEvent(fsnotify.Event{Name: dbPath, Op: fsnotify.Remove}); queued {
		t.Fatalf("expected Remove event for %q not to schedule debounce", dbPath)
	}
	if _, ok := dm.pendingEvents[dbPath]; ok {
		t.Fatalf("expected pending event for removed file %q to be cleared", dbPath)
	}
}
