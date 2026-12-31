package main

import (
	"context"
	"database/sql"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"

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

func TestDirectoryMonitor_removeDirectoryWatchRecursive(t *testing.T) {
	rootDir := t.TempDir()
	parentDir := filepath.Join(rootDir, "parent")
	childDir := filepath.Join(parentDir, "child")
	grandchildDir := filepath.Join(childDir, "grandchild")
	siblingDir := filepath.Join(rootDir, "parent2")
	siblingChildDir := filepath.Join(siblingDir, "child")

	for _, dir := range []string{grandchildDir, siblingChildDir} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		t.Fatalf("new watcher: %v", err)
	}
	defer watcher.Close()

	dm := &DirectoryMonitor{
		watcher:     watcher,
		logger:      slog.Default(),
		watchedDirs: make(map[string]struct{}),
	}

	allDirs := []string{rootDir, parentDir, childDir, grandchildDir, siblingDir, siblingChildDir}
	for _, dir := range allDirs {
		if err := dm.addDirectoryWatch(dir); err != nil {
			t.Fatalf("addDirectoryWatch(%s): %v", dir, err)
		}
	}

	// Simulate moving parent out of the watched tree before eviction.
	// Windows cannot rename a directory while fsnotify holds a watch handle on it.
	if runtime.GOOS != "windows" {
		movedDir := filepath.Join(t.TempDir(), "moved-parent")
		if err := os.Rename(parentDir, movedDir); err != nil {
			t.Fatalf("rename parent out: %v", err)
		}
	}

	if !dm.removeDirectoryWatch(parentDir) {
		t.Fatalf("expected removeDirectoryWatch(%s) to report removal", parentDir)
	}
	if dm.removeDirectoryWatch(parentDir) {
		t.Fatalf("expected second removeDirectoryWatch(%s) to report no removal", parentDir)
	}

	for _, evicted := range []string{parentDir, childDir, grandchildDir} {
		if isDirWatched(dm, evicted) {
			t.Errorf("expected %s to be evicted from watchedDirs", evicted)
		}
		if slices.Contains(watcher.WatchList(), evicted) {
			t.Errorf("expected %s to be removed from fsnotify WatchList", evicted)
		}
	}

	for _, kept := range []string{rootDir, siblingDir, siblingChildDir} {
		if !isDirWatched(dm, kept) {
			t.Errorf("expected %s to remain in watchedDirs", kept)
		}
		if !slices.Contains(watcher.WatchList(), kept) {
			t.Errorf("expected %s to remain in fsnotify WatchList", kept)
		}
	}

	// Recreate the nested directory and verify addDirectoryWatch re-watches it.
	if err := os.MkdirAll(childDir, 0755); err != nil {
		t.Fatalf("recreate childDir: %v", err)
	}
	if err := dm.addDirectoryWatch(childDir); err != nil {
		t.Fatalf("re-add watch on %s: %v", childDir, err)
	}
	if !isDirWatched(dm, childDir) || !slices.Contains(watcher.WatchList(), childDir) {
		t.Fatalf("expected recreated %s to be watched again", childDir)
	}
}

func TestDirectoryMonitor_RecursiveEvictsDescendantWatchesOnMoveOut(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("moves a watched directory with an open database, which Windows does not allow")
	}
	ctx := context.Background()
	rootDir := t.TempDir()
	replicaDir := filepath.Join(t.TempDir(), "replicas")

	parentDir := filepath.Join(rootDir, "parent")
	childDir := filepath.Join(parentDir, "child")
	siblingDir := filepath.Join(rootDir, "parent2")
	for _, dir := range []string{childDir, siblingDir} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}

	oldDBPath := filepath.Join(childDir, "old.db")
	siblingDBPath := filepath.Join(siblingDir, "sibling.db")
	createTestSQLiteDB(t, oldDBPath)
	createTestSQLiteDB(t, siblingDBPath)

	config := &DBConfig{
		Dir:       rootDir,
		Pattern:   "*.db",
		Watch:     true,
		Recursive: true,
		Replica:   &ReplicaConfig{Type: "file", Path: replicaDir},
	}

	dbs, err := NewDBsFromDirectoryConfig(config)
	if err != nil {
		t.Fatalf("NewDBsFromDirectoryConfig: %v", err)
	}

	storeConfig := DefaultConfig()
	store := litestream.NewStore(dbs, storeConfig.CompactionLevels())
	store.CompactionMonitorEnabled = false
	if err := store.Open(ctx); err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() {
		if err := store.Close(context.Background()); err != nil {
			t.Errorf("store.Close: %v", err)
		}
	}()

	dm, err := NewDirectoryMonitor(ctx, store, config, dbs)
	if err != nil {
		t.Fatalf("NewDirectoryMonitor: %v", err)
	}
	defer dm.Close()

	if store.FindDB(oldDBPath) == nil || store.FindDB(siblingDBPath) == nil {
		t.Fatalf("expected initial databases %s and %s to be registered", oldDBPath, siblingDBPath)
	}
	if !isDirWatched(dm, parentDir) || !isDirWatched(dm, childDir) || !isDirWatched(dm, siblingDir) {
		t.Fatalf("expected initial directories to be watched")
	}
	if err := store.FindDB(oldDBPath).SyncAndWait(ctx); err != nil {
		t.Fatalf("sync initial old.db: %v", err)
	}

	// Step 1: Move watched parent directory out of the watched tree.
	movedDir := filepath.Join(t.TempDir(), "moved-parent")
	if err := os.Rename(parentDir, movedDir); err != nil {
		t.Fatalf("rename parent out: %v", err)
	}

	if !waitForTestCondition(5*time.Second, func() bool {
		return store.FindDB(oldDBPath) == nil &&
			!isDirWatched(dm, parentDir) &&
			!isDirWatched(dm, childDir) &&
			!slices.Contains(dm.watcher.WatchList(), parentDir) &&
			!slices.Contains(dm.watcher.WatchList(), childDir)
	}) {
		t.Fatalf("expected old.db unregistered and descendant watches under %s evicted", parentDir)
	}

	// Sibling with shared prefix ("parent2") must remain watched and registered.
	if store.FindDB(siblingDBPath) == nil {
		t.Fatalf("expected sibling DB %s to remain registered", siblingDBPath)
	}
	if !isDirWatched(dm, siblingDir) {
		t.Fatalf("expected sibling dir %s to remain watched", siblingDir)
	}

	// Step 2: Recreate the same nested directory path (initially empty).
	if err := os.MkdirAll(childDir, 0755); err != nil {
		t.Fatalf("recreate nested dir %s: %v", childDir, err)
	}

	if !waitForTestCondition(5*time.Second, func() bool {
		return isDirWatched(dm, parentDir) &&
			isDirWatched(dm, childDir) &&
			slices.Contains(dm.watcher.WatchList(), childDir)
	}) {
		t.Fatalf("expected recreated nested dir %s to be re-watched", childDir)
	}

	// Step 3: Create a new database inside the recreated nested directory.
	newDBPath := filepath.Join(childDir, "new.db")
	createTestSQLiteDB(t, newDBPath)

	if !waitForTestCondition(5*time.Second, func() bool {
		return store.FindDB(newDBPath) != nil
	}) {
		t.Fatalf("expected new database %s in recreated nested dir to be discovered", newDBPath)
	}
}

func TestDirectoryMonitor_handleEventIgnoresOutOfTreeEvents(t *testing.T) {
	ctx := context.Background()
	ancestorDir := t.TempDir()
	rootDir := filepath.Join(ancestorDir, "tenants")
	siblingDir := filepath.Join(rootDir, "sibling")
	outsideDir := filepath.Join(ancestorDir, "outside")
	replicaDir := filepath.Join(t.TempDir(), "replicas")

	for _, dir := range []string{siblingDir, outsideDir} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}

	siblingDBPath := filepath.Join(siblingDir, "app.db")
	outsideDBPath := filepath.Join(outsideDir, "outside.db")
	pendingDBPath := filepath.Join(siblingDir, "pending.db")
	createTestSQLiteDB(t, siblingDBPath)
	createTestSQLiteDB(t, outsideDBPath)

	config := &DBConfig{
		Dir:       rootDir,
		Pattern:   "*.db",
		Watch:     true,
		Recursive: true,
		Replica:   &ReplicaConfig{Type: "file", Path: replicaDir},
	}

	dbs, err := NewDBsFromDirectoryConfig(config)
	if err != nil {
		t.Fatalf("NewDBsFromDirectoryConfig: %v", err)
	}

	storeConfig := DefaultConfig()
	store := litestream.NewStore(dbs, storeConfig.CompactionLevels())
	store.CompactionMonitorEnabled = false
	if err := store.Open(ctx); err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() {
		if err := store.Close(context.Background()); err != nil {
			t.Errorf("store.Close: %v", err)
		}
	}()

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		t.Fatalf("new watcher: %v", err)
	}
	defer watcher.Close()

	rootInfo, err := os.Stat(rootDir)
	if err != nil {
		t.Fatalf("stat rootDir: %v", err)
	}

	dm := &DirectoryMonitor{
		store:         store,
		config:        config,
		dirPath:       rootDir,
		dirInfo:       rootInfo,
		pattern:       config.Pattern,
		recursive:     true,
		watcher:       watcher,
		ctx:           ctx,
		logger:        slog.Default(),
		dbs:           make(map[string]*litestream.DB),
		watchedDirs:   make(map[string]struct{}),
		pendingEvents: map[string]fsnotify.Op{pendingDBPath: fsnotify.Create},
	}
	for _, db := range dbs {
		dm.dbs[db.Path()] = db
	}
	for _, dir := range []string{rootDir, siblingDir} {
		if err := dm.addDirectoryWatch(dir); err != nil {
			t.Fatalf("addDirectoryWatch(%s): %v", dir, err)
		}
	}

	// Empty event name must be rejected before filepath.Clean turns it into ".".
	if dm.handleEvent(fsnotify.Event{Name: "", Op: fsnotify.Remove}) {
		t.Fatal("expected empty event name to be ignored")
	}

	assertRootStateIntact := func(label string) {
		t.Helper()
		for _, kept := range []string{rootDir, siblingDir} {
			if !isDirWatched(dm, kept) {
				t.Fatalf("%s: expected %s to remain in watchedDirs", label, kept)
			}
			if !slices.Contains(watcher.WatchList(), kept) {
				t.Fatalf("%s: expected %s to remain in fsnotify WatchList", label, kept)
			}
		}
		if store.FindDB(siblingDBPath) == nil {
			t.Fatalf("%s: expected %s to remain registered in store", label, siblingDBPath)
		}
		if _, ok := dm.dbs[siblingDBPath]; !ok {
			t.Fatalf("%s: expected %s to remain tracked in dm.dbs", label, siblingDBPath)
		}
		if dm.pendingEvents[pendingDBPath] != fsnotify.Create {
			t.Fatalf("%s: expected pending event for %s to survive", label, pendingDBPath)
		}
	}

	// Existing ancestor Remove/Rename (e.g. queued Linux inotify event decoded after
	// watch descriptor eviction) must not evict root/sibling watches, DBs, or pending events.
	for _, op := range []fsnotify.Op{fsnotify.Remove, fsnotify.Rename} {
		if dm.handleEvent(fsnotify.Event{Name: ancestorDir, Op: op}) {
			t.Fatalf("expected ancestor %v event to be ignored", op)
		}
		assertRootStateIntact("after ancestor " + op.String())
	}

	// Synthetic Remove/Rename on the unchanged monitor root itself (e.g. queued Linux
	// inotify event whose bare filename matched a top-level root like /data) must also
	// be ignored while the original root directory and watch remain intact.
	for _, op := range []fsnotify.Op{fsnotify.Remove, fsnotify.Rename} {
		if dm.handleEvent(fsnotify.Event{Name: rootDir, Op: op}) {
			t.Fatalf("expected unchanged root %v event to be ignored", op)
		}
		assertRootStateIntact("after unchanged root " + op.String())
	}

	// Out-of-tree directory and file Create events must be rejected before scanning/queueing.
	if dm.handleEvent(fsnotify.Event{Name: outsideDir, Op: fsnotify.Create}) {
		t.Fatal("expected out-of-tree directory Create to be ignored")
	}
	if isDirWatched(dm, outsideDir) || slices.Contains(watcher.WatchList(), outsideDir) {
		t.Fatalf("expected out-of-tree dir %s not to be watched", outsideDir)
	}
	if store.FindDB(outsideDBPath) != nil {
		t.Fatalf("expected out-of-tree DB %s not to be registered", outsideDBPath)
	}
	if dm.handleEvent(fsnotify.Event{Name: outsideDBPath, Op: fsnotify.Create}) {
		t.Fatal("expected out-of-tree file Create to be ignored")
	}
	if _, queued := dm.pendingEvents[outsideDBPath]; queued {
		t.Fatalf("expected out-of-tree DB %s not to be queued in pendingEvents", outsideDBPath)
	}

	// Verify a subsequent DB created under the surviving watch is still discovered.
	afterDBPath := filepath.Join(siblingDir, "after.db")
	createTestSQLiteDB(t, afterDBPath)
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev := <-watcher.Events:
			if dm.handleEvent(ev) {
				dm.flushPendingEvents()
			}
		case <-deadline:
			t.Fatalf("timed out waiting for subsequent database %s to be discovered", afterDBPath)
		}
		if store.FindDB(afterDBPath) != nil {
			break
		}
	}

	// Verify genuine root removal/replacement still evicts watches and unregisters DBs.
	t.Run("GenuineRootMove", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("moves a watched directory with an open database, which Windows does not allow")
		}
		for _, path := range []string{siblingDBPath, afterDBPath} {
			if err := store.FindDB(path).SyncAndWait(ctx); err != nil {
				t.Fatalf("sync %s before root move: %v", path, err)
			}
		}
		if err := os.Rename(rootDir, filepath.Join(t.TempDir(), "moved-root")); err != nil {
			t.Fatalf("rename root out: %v", err)
		}
		if dm.handleEvent(fsnotify.Event{Name: rootDir, Op: fsnotify.Rename}) {
			t.Fatal("expected genuine root Rename not to queue pending events")
		}
		for _, evicted := range []string{rootDir, siblingDir} {
			if isDirWatched(dm, evicted) || slices.Contains(watcher.WatchList(), evicted) {
				t.Fatalf("expected %s to be evicted after genuine root move", evicted)
			}
		}
		if store.FindDB(siblingDBPath) != nil || store.FindDB(afterDBPath) != nil {
			t.Fatalf("expected DBs under moved root to be unregistered")
		}
	})
}

func TestDirectoryMonitor_RenameInBehaviorIntact(t *testing.T) {
	ctx := context.Background()
	rootDir := t.TempDir()
	replicaDir := filepath.Join(t.TempDir(), "replicas")

	config := &DBConfig{
		Dir:       rootDir,
		Pattern:   "*.db",
		Watch:     true,
		Recursive: true,
		Replica:   &ReplicaConfig{Type: "file", Path: replicaDir},
	}

	storeConfig := DefaultConfig()
	store := litestream.NewStore(nil, storeConfig.CompactionLevels())
	store.CompactionMonitorEnabled = false
	if err := store.Open(ctx); err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() {
		if err := store.Close(context.Background()); err != nil {
			t.Errorf("store.Close: %v", err)
		}
	}()

	dm, err := NewDirectoryMonitor(ctx, store, config, nil)
	if err != nil {
		t.Fatalf("NewDirectoryMonitor: %v", err)
	}
	defer dm.Close()

	// 1. Rename a single DB file into the watched root directory.
	stagedFile := filepath.Join(t.TempDir(), "renamed.db")
	createTestSQLiteDB(t, stagedFile)
	destFile := filepath.Join(rootDir, "renamed.db")
	if err := os.Rename(stagedFile, destFile); err != nil {
		t.Fatalf("rename file in: %v", err)
	}
	if !waitForTestCondition(5*time.Second, func() bool {
		return store.FindDB(destFile) != nil
	}) {
		t.Fatalf("expected renamed-in database %s to be discovered", destFile)
	}

	// 2. Rename a nested directory containing a DB into the watched tree.
	stagedDir := filepath.Join(t.TempDir(), "incoming")
	stagedNested := filepath.Join(stagedDir, "nested")
	if err := os.MkdirAll(stagedNested, 0755); err != nil {
		t.Fatalf("mkdir staged nested: %v", err)
	}
	createTestSQLiteDB(t, filepath.Join(stagedNested, "moved_in.db"))

	destDir := filepath.Join(rootDir, "incoming")
	if err := os.Rename(stagedDir, destDir); err != nil {
		t.Fatalf("rename dir in: %v", err)
	}

	movedInDB := filepath.Join(destDir, "nested", "moved_in.db")
	if !waitForTestCondition(5*time.Second, func() bool {
		return store.FindDB(movedInDB) != nil
	}) {
		t.Fatalf("expected database %s in renamed-in directory to be discovered", movedInDB)
	}

	// Subsequent DB created inside the renamed-in nested directory should also be discovered.
	afterDB := filepath.Join(destDir, "nested", "after.db")
	createTestSQLiteDB(t, afterDB)
	if !waitForTestCondition(5*time.Second, func() bool {
		return store.FindDB(afterDB) != nil
	}) {
		t.Fatalf("expected subsequent database %s in renamed-in nested dir to be discovered", afterDB)
	}
}

func createTestSQLiteDB(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatalf("mkdir for db %s: %v", path, err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open sqlite %s: %v", path, err)
	}
	defer db.Close()

	if _, err := db.Exec(`PRAGMA journal_mode=WAL; CREATE TABLE test (id INTEGER PRIMARY KEY); INSERT INTO test (id) VALUES (1);`); err != nil {
		t.Fatalf("init sqlite %s: %v", path, err)
	}
}

func isDirWatched(dm *DirectoryMonitor, path string) bool {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	_, ok := dm.watchedDirs[filepath.Clean(path)]
	return ok
}

func waitForTestCondition(timeout time.Duration, fn func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return true
		}
		time.Sleep(25 * time.Millisecond)
	}
	return fn()
}
