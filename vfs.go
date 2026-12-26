//go:build vfs

package litestream

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	_ "unsafe"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/markusmobius/go-dateparser"
	"github.com/superfly/ltx"

	"github.com/psanford/sqlite3vfs"
)

const (
	DefaultPollInterval = 1 * time.Second
	DefaultCacheSize    = 10 * 1024 * 1024 // 10MB
	DefaultPageSize     = 4096             // SQLite default page size

	idleSnapshotInterval = time.Minute

	pageFetchRetryAttempts = 6
	pageFetchRetryDelay    = 15 * time.Millisecond

	hydrationWriteBatchSize = 4 * 1024 * 1024
)

// ErrConflict is returned when the remote replica has newer transactions than expected.
var ErrConflict = errors.New("remote has newer transactions than expected")

var (
	//go:linkname sqlite3vfsFileMap github.com/psanford/sqlite3vfs.fileMap
	sqlite3vfsFileMap map[uint64]sqlite3vfs.File

	//go:linkname sqlite3vfsFileMux github.com/psanford/sqlite3vfs.fileMux
	sqlite3vfsFileMux sync.Mutex

	vfsConnectionMap sync.Map // map[uintptr]uint64
)

// VFS implements the SQLite VFS interface for Litestream.
// It is intended to be used for read replicas that read directly from S3.
// When WriteEnabled is true, also supports writes with periodic sync.
type VFS struct {
	client ReplicaClient
	logger *slog.Logger

	// PollInterval is the interval at which to poll the replica client for new
	// LTX files. The index will be fetched for the new files automatically.
	PollInterval time.Duration

	// CacheSize is the maximum size of the page cache in bytes.
	CacheSize int

	// WriteEnabled activates write support for the VFS.
	WriteEnabled bool

	// WriteSyncInterval is how often to sync dirty pages to remote storage.
	// If zero, defaults to DefaultSyncInterval (1 second).
	WriteSyncInterval time.Duration

	// WriteBufferPath is the path for local write buffer persistence.
	// If empty, uses a temp file.
	WriteBufferPath string

	// HydrationEnabled activates background hydration of the database to a local file.
	// When enabled, the VFS will restore the database in the background and serve
	// reads from the local file once complete, eliminating remote fetch latency.
	HydrationEnabled bool

	// HydrationPath is the file path for local hydration file.
	// If empty and HydrationEnabled is true, a temp file will be used.
	HydrationPath string

	// CompactionEnabled activates background compaction for the VFS.
	// Requires WriteEnabled to be true.
	CompactionEnabled bool

	// CompactionLevels defines the compaction intervals for each level.
	// If nil, uses default compaction levels.
	CompactionLevels CompactionLevels

	// SnapshotInterval is how often to create full database snapshots.
	// Set to 0 to disable automatic snapshots.
	SnapshotInterval time.Duration

	// SnapshotRetention is how long to keep old snapshots.
	// Set to 0 to keep all snapshots.
	SnapshotRetention time.Duration

	// L0Retention is how long to keep L0 files after compaction into L1.
	// Set to 0 to delete immediately after compaction.
	L0Retention time.Duration

	writeMu        sync.Mutex
	writeFile      *VFSFile // current RESERVED lock holder (nil if none)
	lastSyncedTXID map[string]ltx.TXID
	writeSeq       uint64 // atomic counter for unique buffer paths

	tempDirOnce sync.Once
	tempDir     string
	tempDirErr  error
	tempFiles   sync.Map // canonical name -> absolute path
	tempNames   sync.Map // canonical name -> struct{}{}
}

func NewVFS(client ReplicaClient, logger *slog.Logger) *VFS {
	return &VFS{
		client:         client,
		logger:         logger.With("vfs", "true"),
		PollInterval:   DefaultPollInterval,
		CacheSize:      DefaultCacheSize,
		lastSyncedTXID: make(map[string]ltx.TXID),
	}
}

func (vfs *VFS) Open(name string, flags sqlite3vfs.OpenFlag) (sqlite3vfs.File, sqlite3vfs.OpenFlag, error) {
	return vfs.open(name, nil, flags)
}

func (vfs *VFS) OpenURI(name string, params map[string]string, flags sqlite3vfs.OpenFlag) (sqlite3vfs.File, sqlite3vfs.OpenFlag, error) {
	return vfs.open(name, params, flags)
}

func (vfs *VFS) open(name string, uriParameters map[string]string, flags sqlite3vfs.OpenFlag) (sqlite3vfs.File, sqlite3vfs.OpenFlag, error) {
	slog.Debug("opening file", "name", name, "flags", flags)

	switch {
	case flags&sqlite3vfs.OpenMainDB != 0:
		return vfs.openMainDB(name, uriParameters, flags)
	case vfs.requiresTempFile(flags):
		return vfs.openTempFile(name, flags)
	default:
		return nil, flags, sqlite3vfs.CantOpenError
	}
}

func (vfs *VFS) openMainDB(name string, uriParameters map[string]string, flags sqlite3vfs.OpenFlag) (sqlite3vfs.File, sqlite3vfs.OpenFlag, error) {
	cfg, err := vfs.configForOpen(name, uriParameters)
	if err != nil {
		return nil, 0, err
	}

	client := vfs.client
	var perConnClient bool
	if cfg != nil && cfg.ReplicaURL != "" {
		client, err = NewReplicaClientFromURL(cfg.ReplicaURL)
		if err != nil {
			return nil, 0, fmt.Errorf("create per-connection replica client: %w", err)
		}
		if err := client.Init(context.Background()); err != nil {
			if closer, ok := client.(io.Closer); ok {
				if closeErr := closer.Close(); closeErr != nil {
					return nil, 0, fmt.Errorf("init per-connection replica client: %w", errors.Join(err, closeErr))
				}
			}
			return nil, 0, fmt.Errorf("init per-connection replica client: %w", err)
		}
		perConnClient = true
	}

	if client == nil {
		return nil, 0, fmt.Errorf("no replica client configured: set LITESTREAM_REPLICA_URL, use SetVFSConfig, or pass replica_url in the database URI")
	}

	f := NewVFSFile(client, name, vfs.logger.With("name", name))
	f.PollInterval = vfs.PollInterval
	f.CacheSize = vfs.CacheSize
	f.vfs = vfs
	f.perConnClient = perConnClient

	if cfg != nil {
		f.replicaURL = cfg.ReplicaURL
		if cfg.PollInterval != nil {
			f.PollInterval = *cfg.PollInterval
		}
		if cfg.CacheSize != nil {
			f.CacheSize = *cfg.CacheSize
		}
	}

	writeEnabled := vfs.WriteEnabled
	if cfg != nil && cfg.WriteEnabled != nil {
		writeEnabled = *cfg.WriteEnabled
	}

	syncInterval := vfs.WriteSyncInterval
	if cfg != nil && cfg.SyncInterval != nil {
		syncInterval = *cfg.SyncInterval
	}

	bufferPath := vfs.WriteBufferPath
	if cfg != nil && cfg.BufferPath != "" {
		bufferPath = cfg.BufferPath
	}

	hydrationEnabled := vfs.HydrationEnabled
	if cfg != nil && cfg.HydrationEnabled != nil {
		hydrationEnabled = *cfg.HydrationEnabled
	}

	hydrationPath := vfs.HydrationPath
	if cfg != nil && cfg.HydrationPath != "" {
		hydrationPath = cfg.HydrationPath
	}

	// Initialize write support if enabled
	if writeEnabled {
		f.writeEnabled = true
		f.dirty = make(map[uint32]int64)
		f.syncInterval = syncInterval
		if f.syncInterval == 0 {
			f.syncInterval = DefaultSyncInterval
		}

		writeSeq := atomic.AddUint64(&vfs.writeSeq, 1)
		if bufferPath != "" {
			if writeSeq == 1 {
				f.bufferPath = bufferPath
			} else {
				f.bufferPath = bufferPath + "." + strconv.FormatUint(writeSeq, 10)
			}
		} else {
			dir, err := vfs.ensureTempDir()
			if err != nil {
				return nil, 0, fmt.Errorf("create temp dir for write buffer: %w", err)
			}
			f.bufferPath = filepath.Join(dir, "write-buffer-"+strconv.FormatUint(writeSeq, 10))
		}

		// Initialize compaction if enabled
		if vfs.CompactionEnabled {
			f.compactor = NewCompactor(client, f.logger.With(LogKeyDB, f.name))
		}
	}

	// Initialize hydration support if enabled
	if hydrationEnabled {
		if hydrationPath != "" {
			f.hydrationPath = hydrationPath
			f.hydrationPersistent = true
		} else {
			dir, err := vfs.ensureTempDir()
			if err != nil {
				return nil, 0, fmt.Errorf("create temp dir for hydration: %w", err)
			}
			f.hydrationPath = filepath.Join(dir, "hydration.db")
		}
	}

	if err := f.Open(); err != nil {
		if perConnClient {
			if closer, ok := client.(io.Closer); ok {
				closer.Close()
			}
		}
		return nil, 0, err
	}

	if writeEnabled {
		vfs.writeMu.Lock()
		if f.expectedTXID > vfs.lastSyncedTXID[f.replicaURL] {
			vfs.lastSyncedTXID[f.replicaURL] = f.expectedTXID
		}
		vfs.writeMu.Unlock()
	}

	// When SQLite requests read-write access, always report ReadWrite in the
	// output flags so that cold enable via PRAGMA litestream_write_enabled
	// works. SQLite permanently marks databases as read-only based on the
	// output flags from xOpen (pager.c:readOnly, btree.c:BTS_READ_ONLY),
	// which would prevent write transactions even after enabling writes at
	// runtime. Read-only enforcement happens at the VFS layer (WriteAt,
	// Truncate, Lock) when writeEnabled is false.
	//
	// If the caller explicitly requested read-only, we respect that intent.
	if flags&sqlite3vfs.OpenReadOnly == 0 {
		flags &^= sqlite3vfs.OpenReadOnly
		flags |= sqlite3vfs.OpenReadWrite
	}

	return f, flags, nil
}

func (vfs *VFS) configForOpen(name string, uriParameters map[string]string) (*VFSConfig, error) {
	cfg := GetVFSConfig(name)
	uriCfg, err := ParseVFSURIConfig(uriParameters)
	if err != nil {
		return nil, err
	}
	return MergeVFSConfig(cfg, uriCfg), nil
}

func (vfs *VFS) Delete(name string, dirSync bool) error {
	slog.Debug("deleting file", "name", name, "dirSync", dirSync)
	err := vfs.deleteTempFile(name)
	if err == nil {
		return nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if errors.Is(err, errTempFileNotFound) {
		return fmt.Errorf("cannot delete vfs file")
	}
	return err
}

func (vfs *VFS) Access(name string, flag sqlite3vfs.AccessFlag) (bool, error) {
	slog.Debug("accessing file", "name", name, "flag", flag)

	if strings.HasSuffix(name, "-wal") {
		return vfs.accessWAL(name, flag)
	}
	if vfs.isTempFileName(name) {
		return vfs.accessTempFile(name, flag)
	}
	return false, nil
}

func (vfs *VFS) accessWAL(name string, flag sqlite3vfs.AccessFlag) (bool, error) {
	return false, nil
}

func (vfs *VFS) FullPathname(name string) string {
	slog.Debug("full pathname", "name", name)
	return name
}

func (vfs *VFS) requiresTempFile(flags sqlite3vfs.OpenFlag) bool {
	const tempMask = sqlite3vfs.OpenTempDB |
		sqlite3vfs.OpenTempJournal |
		sqlite3vfs.OpenSubJournal |
		sqlite3vfs.OpenSuperJournal |
		sqlite3vfs.OpenTransientDB |
		sqlite3vfs.OpenMainJournal
	if flags&tempMask != 0 {
		return true
	}
	return flags&sqlite3vfs.OpenDeleteOnClose != 0
}

func (vfs *VFS) ensureTempDir() (string, error) {
	vfs.tempDirOnce.Do(func() {
		dir, err := os.MkdirTemp("", "litestream-vfs-*")
		if err != nil {
			vfs.tempDirErr = fmt.Errorf("create temp dir: %w", err)
			return
		}
		vfs.tempDir = dir
	})
	return vfs.tempDir, vfs.tempDirErr
}

func (vfs *VFS) canonicalTempName(name string) string {
	if name == "" {
		return ""
	}
	name = filepath.Clean(name)
	if name == "." || name == string(filepath.Separator) {
		return ""
	}
	return name
}

func tempFilenameFromCanonical(canonical string) (string, error) {
	base := filepath.Base(canonical)
	if base == "." || base == string(filepath.Separator) {
		return "", fmt.Errorf("invalid temp file name: %q", canonical)
	}

	h := fnv.New64a()
	if _, err := h.Write([]byte(canonical)); err != nil {
		return "", fmt.Errorf("hash temp name: %w", err)
	}
	return fmt.Sprintf("%s-%016x", base, h.Sum64()), nil
}

func (vfs *VFS) openTempFile(name string, flags sqlite3vfs.OpenFlag) (sqlite3vfs.File, sqlite3vfs.OpenFlag, error) {
	dir, err := vfs.ensureTempDir()
	if err != nil {
		return nil, flags, err
	}
	deleteOnClose := flags&sqlite3vfs.OpenDeleteOnClose != 0 || name == ""
	var f *os.File
	var onClose func()
	if name == "" {
		f, err = os.CreateTemp(dir, "temp-*")
		if err != nil {
			return nil, flags, sqlite3vfs.CantOpenError
		}
	} else {
		canonical := vfs.canonicalTempName(name)
		if canonical == "" {
			return nil, flags, sqlite3vfs.CantOpenError
		}
		fname, err := tempFilenameFromCanonical(canonical)
		if err != nil {
			return nil, flags, sqlite3vfs.CantOpenError
		}
		path := filepath.Join(dir, fname)
		flag := openFlagToOSFlag(flags)
		if flag == 0 {
			flag = os.O_RDWR
		}
		f, err = os.OpenFile(path, flag|os.O_CREATE, 0o600)
		if err != nil {
			return nil, flags, sqlite3vfs.CantOpenError
		}
		onClose = vfs.trackTempFile(canonical, path)
	}

	return newLocalTempFile(f, deleteOnClose, onClose), flags, nil
}

func (vfs *VFS) deleteTempFile(name string) error {
	path, ok := vfs.loadTempFilePath(name)
	if !ok {
		if vfs.wasTempFileName(name) {
			vfs.unregisterTempFile(name)
			return os.ErrNotExist
		}
		return errTempFileNotFound
	}
	if err := os.Remove(path); err != nil {
		if !os.IsNotExist(err) {
			return err
		}
	}
	vfs.unregisterTempFile(name)
	return nil
}

func (vfs *VFS) isTempFileName(name string) bool {
	_, ok := vfs.loadTempFilePath(name)
	return ok
}

func (vfs *VFS) wasTempFileName(name string) bool {
	canonical := vfs.canonicalTempName(name)
	if canonical == "" {
		return false
	}
	_, ok := vfs.tempNames.Load(canonical)
	return ok
}

func (vfs *VFS) unregisterTempFile(name string) {
	canonical := vfs.canonicalTempName(name)
	if canonical == "" {
		return
	}
	vfs.tempFiles.Delete(canonical)
}

func (vfs *VFS) accessTempFile(name string, flag sqlite3vfs.AccessFlag) (bool, error) {
	path, ok := vfs.loadTempFilePath(name)
	if !ok {
		return false, nil
	}
	_, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (vfs *VFS) trackTempFile(canonical, path string) func() {
	if canonical == "" {
		return func() {}
	}
	vfs.tempFiles.Store(canonical, path)
	vfs.tempNames.Store(canonical, struct{}{})
	return func() { vfs.tempFiles.Delete(canonical) }
}

func (vfs *VFS) loadTempFilePath(name string) (string, bool) {
	canonical := vfs.canonicalTempName(name)
	if canonical == "" {
		return "", false
	}
	if path, ok := vfs.tempFiles.Load(canonical); ok {
		return path.(string), true
	}
	return "", false
}

func openFlagToOSFlag(flag sqlite3vfs.OpenFlag) int {
	var v int
	if flag&sqlite3vfs.OpenReadWrite != 0 {
		v |= os.O_RDWR
	} else if flag&sqlite3vfs.OpenReadOnly != 0 {
		v |= os.O_RDONLY
	}
	if flag&sqlite3vfs.OpenCreate != 0 {
		v |= os.O_CREATE
	}
	if flag&sqlite3vfs.OpenExclusive != 0 {
		v |= os.O_EXCL
	}
	return v
}

var errTempFileNotFound = fmt.Errorf("temp file not tracked")

// localTempFile fulfills sqlite3vfs.File solely for SQLite temp & transient files.
// These files stay on the local filesystem and optionally delete themselves
// when SQLite closes them (DeleteOnClose flag).
type localTempFile struct {
	f             *os.File
	deleteOnClose bool
	lockType      atomic.Int32
	onClose       func()
}

func newLocalTempFile(f *os.File, deleteOnClose bool, onClose func()) *localTempFile {
	return &localTempFile{f: f, deleteOnClose: deleteOnClose, onClose: onClose}
}

func (tf *localTempFile) Close() error {
	err := tf.f.Close()
	if tf.deleteOnClose {
		if removeErr := os.Remove(tf.f.Name()); removeErr != nil && !os.IsNotExist(removeErr) && err == nil {
			err = removeErr
		}
	}
	if tf.onClose != nil {
		tf.onClose()
	}
	return err
}

func (tf *localTempFile) ReadAt(p []byte, off int64) (n int, err error) {
	return tf.f.ReadAt(p, off)
}

func (tf *localTempFile) WriteAt(b []byte, off int64) (n int, err error) {
	return tf.f.WriteAt(b, off)
}

func (tf *localTempFile) Truncate(size int64) error {
	return tf.f.Truncate(size)
}

func (tf *localTempFile) Sync(flag sqlite3vfs.SyncType) error {
	return tf.f.Sync()
}

func (tf *localTempFile) FileSize() (int64, error) {
	info, err := tf.f.Stat()
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

func (tf *localTempFile) Lock(elock sqlite3vfs.LockType) error {
	if elock == sqlite3vfs.LockNone {
		return nil
	}
	tf.lockType.Store(int32(elock))
	return nil
}

func (tf *localTempFile) Unlock(elock sqlite3vfs.LockType) error {
	tf.lockType.Store(int32(elock))
	return nil
}

func (tf *localTempFile) CheckReservedLock() (bool, error) {
	return sqlite3vfs.LockType(tf.lockType.Load()) >= sqlite3vfs.LockReserved, nil
}

func (tf *localTempFile) SectorSize() int64 {
	return 0
}

func (tf *localTempFile) DeviceCharacteristics() sqlite3vfs.DeviceCharacteristic {
	return 0
}

// VFSFile implements the SQLite VFS file interface.
type VFSFile struct {
	mu         sync.Mutex
	client     ReplicaClient
	name       string
	replicaURL string

	pos                 ltx.Pos  // Last TXID read from level 0 or 1
	maxTXID1            ltx.TXID // Last TXID read from level 1
	maxTXID1Anchored    bool
	maxTXID1Covered     ltx.TXID
	index               map[uint32]ltx.PageIndexElem
	pending             map[uint32]ltx.PageIndexElem
	pendingReplace      bool
	pendingStale        bool // True when deferred pending updates advance beyond the pinned SHARED snapshot
	pendingCommit       uint32
	pendingShrinkCommit uint32
	cache               *lru.Cache[uint32, []byte] // LRU cache for page data
	targetTime          *time.Time                 // Target view time; nil means latest
	latestLTXTime       time.Time                  // Timestamp of most recent LTX file
	lastPollSuccess     time.Time                  // Time of last successful poll
	lockType            sqlite3vfs.LockType        // Current lock state
	pageSize            uint32
	commit              uint32
	remoteCommit        uint32 // Commit of the last LTX file read or written; excludes dirty pages

	nextIdleSnapshotCheck time.Time

	// Write support fields (only used when writeEnabled is true)
	writeEnabled   bool             // Whether write support is enabled
	dirty          map[uint32]int64 // Dirty pages: pgno -> offset in buffer file
	pendingTXID    ltx.TXID         // Next TXID to use for sync
	expectedTXID   ltx.TXID         // Expected remote TXID (for conflict detection)
	bufferFile     *os.File         // Temp file for durability
	bufferPath     string           // Path to buffer file
	bufferNextOff  int64            // Next write offset in buffer file
	bufferFreeOffs []int64          // Reusable buffer offsets from replaced/truncated committed pages
	syncTicker     *time.Ticker     // Ticker for periodic sync
	syncInterval   time.Duration    // Interval for periodic sync
	syncStop       chan struct{}    // Signal to stop sync loop
	inTransaction  bool             // True during active write transaction
	txnDirty       map[uint32]int64 // Uncommitted dirty pages for active transaction
	txnCommit      uint32           // Tentative page count for active transaction
	txnMinCommit   uint32           // Lowest page count reached in active transaction
	txnBufferOff   int64            // Saved bufferNextOff at transaction start for discard
	txnFreeOffs    []int64          // Free offsets popped during active transaction for discard
	txnFailed      bool             // True if a write or truncate failed in active transaction
	disabling      bool             // True when write disable is in progress
	cond           *sync.Cond       // Signals transaction state changes

	perConnClient bool // True when client was created from config registry (close on file close)

	hydrator            *Hydrator // Background hydration (nil if disabled)
	hydrationReady      bool
	hydrationPath       string // Path for hydration file (set during Open)
	hydrationPersistent bool   // True when using user-specified persistent path

	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc

	logger *slog.Logger

	PollInterval time.Duration
	CacheSize    int

	// Compaction support (only used when VFS.CompactionEnabled is true)
	vfs              *VFS       // Reference back to parent VFS for config
	compactor        *Compactor // Shared compaction logic
	compactionWg     sync.WaitGroup
	compactionCtx    context.Context
	compactionCancel context.CancelFunc
}

// Hydrator handles background hydration of the database to a local file.
type Hydrator struct {
	path            string      // Full path to hydration file
	persistent      bool        // True when file should survive across restarts
	file            *os.File    // Local database file
	complete        atomic.Bool // True when restore completes
	tainted         atomic.Bool // True once an applied LTX file failed verification; never persisted
	txid            ltx.TXID    // TXID the hydrated file is at
	pendingTXID     ltx.TXID    // Highest applied TXID awaiting deferred truncation on unlock (non-zero when deferred)
	applyMu         sync.RWMutex
	mu              sync.Mutex     // Protects hydration file writes
	metaInvalidated bool           // True once persisted .meta has been unlinked and dir-synced before mutation
	err             error          // Stores fatal hydration error
	compactor       *ltx.Compactor // Tracks compaction progress during restore
	pageSize        uint32         // Page size of the database
	client          ReplicaClient
	logger          *slog.Logger

	snapshot      *os.File
	snapshotPages map[uint32]struct{}
	snapshotPageN uint32
}

type hydrationLTXKey struct {
	level   int
	minTXID ltx.TXID
	maxTXID ltx.TXID
}

type hydrationUpdateGroup struct {
	info          *ltx.FileInfo
	pageN         int
	requestedSize int64
}

func (g *hydrationUpdateGroup) shouldFetchWholeFile() bool {
	return g.info != nil && g.info.Size > 0 && g.requestedSize >= (g.info.Size+1)/2
}

type hydrationPage struct {
	pgno uint32
	data []byte
}

type hydrationCountingReader struct {
	r io.Reader
	n int64
}

func (r *hydrationCountingReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	r.n += int64(n)
	return n, err
}

// NewHydrator creates a new Hydrator instance.
func NewHydrator(path string, persistent bool, pageSize uint32, client ReplicaClient, logger *slog.Logger) *Hydrator {
	return &Hydrator{
		path:       path,
		persistent: persistent,
		pageSize:   pageSize,
		client:     client,
		logger:     logger,
	}
}

// Init opens or creates the hydration file.
func (h *Hydrator) Init() error {
	if err := os.MkdirAll(filepath.Dir(h.path), 0755); err != nil {
		return fmt.Errorf("create hydration directory: %w", err)
	}

	if h.persistent {
		if txid, err := h.loadMeta(); err == nil {
			if _, statErr := os.Stat(h.path); statErr == nil {
				file, err := os.OpenFile(h.path, os.O_RDWR, 0600)
				if err != nil {
					return fmt.Errorf("open persistent hydration file: %w", err)
				}
				h.file = file
				h.txid = txid
				return nil
			}
		}
		if err := os.Remove(h.metaPath()); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove stale hydration meta: %w", err)
		}
	}

	file, err := os.OpenFile(h.path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return fmt.Errorf("create hydration file: %w", err)
	}
	h.file = file
	return nil
}

// Complete returns true if hydration has completed.
func (h *Hydrator) Complete() bool {
	return h.complete.Load()
}

// SetComplete marks hydration as complete unless a fatal error has been recorded.
func (h *Hydrator) SetComplete() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.err != nil {
		return
	}
	h.complete.Store(true)
}

// Disable disables hydrated reads during time travel or permanently after an apply failure.
func (h *Hydrator) Disable() {
	h.complete.Store(false)
}

// fail records a fatal hydration error, marks the file tainted so Close will
// not persist partial state, and disables hydrated reads atomically under h.mu.
func (h *Hydrator) fail(err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.err = err
	h.tainted.Store(true)
	h.complete.Store(false)
}

// invalidateMeta removes any persisted hydration metadata and syncs the
// containing directory so a crash mid-mutation cannot resume a partially
// overwritten file under a stale TXID. Caller must hold h.mu.
func (h *Hydrator) invalidateMeta() error {
	if !h.persistent || h.metaInvalidated {
		return nil
	}
	if err := os.Remove(h.metaPath()); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove hydration meta before mutating file: %w", err)
	}
	if err := syncDir(filepath.Dir(h.metaPath())); err != nil {
		return fmt.Errorf("sync hydration meta directory: %w", err)
	}
	h.metaInvalidated = true
	return nil
}

// TXID returns the current hydration TXID.
func (h *Hydrator) TXID() ltx.TXID {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.txid
}

// SetTXID sets the hydration TXID.
func (h *Hydrator) SetTXID(txid ltx.TXID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.txid = txid
}

// Err returns any fatal hydration error.
func (h *Hydrator) Err() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.err
}

// SetErr sets a fatal hydration error.
func (h *Hydrator) SetErr(err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.err = err
}

// Status returns the current compaction progress during restore.
func (h *Hydrator) Status() ltx.CompactorStatus {
	if h.compactor == nil {
		return ltx.CompactorStatus{}
	}
	return h.compactor.Status()
}

// Restore restores the database from LTX files to the hydration file.
func (h *Hydrator) Restore(ctx context.Context, infos []*ltx.FileInfo) (retErr error) {
	ctx, cancel := context.WithCancel(ctx)
	// Open all LTX files as readers
	rdrs := make([]io.Reader, 0, len(infos))
	closeInputs := func() (err error) {
		cancel()
		for _, rd := range rdrs {
			if closer, ok := rd.(io.Closer); ok {
				if closeErr := closer.Close(); closeErr != nil {
					err = errors.Join(err, fmt.Errorf("close hydration input: %w", closeErr))
				}
			}
		}
		rdrs = nil
		return err
	}
	defer func() {
		if err := closeInputs(); err != nil {
			retErr = errors.Join(retErr, err)
		}
	}()

	for _, info := range infos {
		h.logger.Debug("opening ltx file for hydration", "ltx_level", info.Level, "min", info.MinTXID, "max", info.MaxTXID)
		rc, err := h.client.OpenLTXFile(ctx, info.Level, info.MinTXID, info.MaxTXID, 0, 0)
		if err != nil {
			return fmt.Errorf("open ltx file: %w", err)
		}
		rdrs = append(rdrs, rc)
	}

	if len(rdrs) == 0 {
		return fmt.Errorf("no ltx files for hydration")
	}

	// Compact and decode using io.Pipe pattern
	pr, pw := io.Pipe()
	c, err := newRestoreCompactor(pw, rdrs, filepath.Dir(h.path))
	if err != nil {
		return fmt.Errorf("new ltx compactor: %w", err)
	}
	h.compactor = c

	compactionDone := make(chan error, 1)
	go func() {
		err := c.Compact(ctx)
		if cleanupErr := c.Cleanup(); cleanupErr != nil {
			err = errors.Join(err, fmt.Errorf("cleanup compactor: %w", cleanupErr))
		}
		_ = pw.CloseWithError(err)
		compactionDone <- err
	}()

	h.mu.Lock()
	if _, err := h.file.Seek(0, io.SeekStart); err != nil {
		h.mu.Unlock()
		_ = pr.CloseWithError(err)
		closeErr := closeInputs()
		compactErr := <-compactionDone
		return fmt.Errorf("seek hydration file: %w", errors.Join(err, compactErr, closeErr))
	}

	dec := newRestoreDecoder(pr)
	decodeErr := dec.DecodeDatabaseTo(h.file)
	_ = pr.CloseWithError(decodeErr)
	if decodeErr != nil {
		h.txid = 0
		h.tainted.Store(true)
		h.mu.Unlock()
		closeErr := closeInputs()
		compactErr := <-compactionDone
		return fmt.Errorf("decode database: %w", errors.Join(decodeErr, compactErr, closeErr))
	}
	if compactErr := <-compactionDone; compactErr != nil {
		h.txid = 0
		h.tainted.Store(true)
		h.mu.Unlock()
		return fmt.Errorf("compact hydration: %w", compactErr)
	}
	h.txid = 0
	h.mu.Unlock()

	if closeErr := closeInputs(); closeErr != nil {
		h.tainted.Store(true)
		return closeErr
	}

	h.mu.Lock()
	h.txid = infos[len(infos)-1].MaxTXID
	h.mu.Unlock()
	return nil
}

// rebuild clears the reusable TXID, truncates the hydration file, and restores
// from infos. Any failure marks the hydrator tainted so Close discards the
// incomplete file instead of certifying it under a stale TXID.
func (h *Hydrator) rebuild(ctx context.Context, infos []*ltx.FileInfo) error {
	h.applyMu.Lock()
	h.mu.Lock()
	h.txid = 0
	h.pendingTXID = 0
	err := h.truncateLocked(0)
	h.mu.Unlock()
	h.applyMu.Unlock()
	if err != nil {
		h.tainted.Store(true)
		return fmt.Errorf("truncate hydration file: %w", err)
	}
	if err := h.Restore(ctx, infos); err != nil {
		h.mu.Lock()
		h.txid = 0
		h.tainted.Store(true)
		h.mu.Unlock()
		return err
	}
	return nil
}

// CatchUp applies updates from LTX files between fromTXID and toTXID.
// If contiguous L0 files cannot reach toTXID (e.g., due to compaction or a
// snapshot-healed gap), it rebuilds the hydration file from a fresh restore
// plan through toTXID.
func (h *Hydrator) CatchUp(ctx context.Context, fromTXID, toTXID ltx.TXID) error {
	h.logger.Debug("catching up hydration", "from", fromTXID, "to", toTXID)

	// Fetch LTX files from fromTXID+1 to toTXID
	itr, err := h.client.LTXFiles(ctx, 0, fromTXID+1, false)
	if err != nil {
		return fmt.Errorf("list ltx files for catch-up: %w", err)
	}
	defer itr.Close()

	current := fromTXID
	for itr.Next() {
		info := itr.Item()
		if info.MaxTXID <= current {
			continue
		}
		if info.MinTXID > current+1 || info.MaxTXID > toTXID {
			break
		}

		if err := h.ApplyLTX(ctx, info); err != nil {
			return fmt.Errorf("apply ltx to hydrated file: %w", err)
		}

		current = info.MaxTXID
		h.mu.Lock()
		h.txid = current
		h.mu.Unlock()
	}
	if err := itr.Err(); err != nil {
		return fmt.Errorf("iterate ltx files for catch-up: %w", err)
	}
	if err := itr.Close(); err != nil {
		return fmt.Errorf("close ltx iterator for catch-up: %w", err)
	}

	if current < toTXID {
		infos, err := CalcRestorePlan(ctx, h.client, toTXID, time.Time{}, h.logger)
		if err != nil {
			return fmt.Errorf("calc restore plan for catch-up: %w", err)
		}
		if err := h.rebuild(ctx, infos); err != nil {
			return fmt.Errorf("restore hydration file for catch-up: %w", err)
		}
		if got := h.TXID(); got < toTXID {
			h.mu.Lock()
			h.txid = 0
			h.tainted.Store(true)
			h.mu.Unlock()
			return fmt.Errorf("hydration catch-up incomplete: reached txid %s, want %s", got, toTXID)
		}
	}

	return nil
}

// ApplyLTX fetches an entire LTX file and applies its pages to the hydration file.
func (h *Hydrator) ApplyLTX(ctx context.Context, info *ltx.FileInfo) (err error) {
	h.logger.Debug("applying ltx to hydration file", "ltx_level", info.Level, "min", info.MinTXID, "max", info.MaxTXID)

	// Fetch entire LTX file
	rc, err := h.client.OpenLTXFile(ctx, info.Level, info.MinTXID, info.MaxTXID, 0, 0)
	if err != nil {
		return fmt.Errorf("open ltx file: %w", err)
	}
	var mutated bool
	defer func() {
		err = errors.Join(err, rc.Close())
		if err != nil && mutated {
			h.tainted.Store(true)
		}
	}()

	dec := ltx.NewDecoder(rc)
	dec.SetRetainPageIndex(false) // pages are streamed; the index is validated, not kept
	if err := dec.DecodeHeader(); err != nil {
		return fmt.Errorf("decode header: %w", err)
	}
	if dec.Header().Commit == 0 {
		return fmt.Errorf("unsupported zero-page ltx deletion: level=%d txid=%s-%s", info.Level, info.MinTXID, info.MaxTXID)
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	if h.persistent {
		if err := os.Remove(h.metaPath()); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove hydration meta before applying ltx: %w", err)
		}
		if err := syncDir(filepath.Dir(h.metaPath())); err != nil {
			return fmt.Errorf("sync hydration meta directory: %w", err)
		}
	}

	// Apply each page to the hydration file. Pages are applied as they
	// stream, so any failure from here on leaves unverified or partial
	// content in the hydration file: mark it tainted so Close discards it
	// instead of persisting it for a resume on the next start.
	data := make([]byte, h.pageSize)
	for {
		if err := ctx.Err(); err != nil {
			h.tainted.Store(true)
			return err
		}
		var phdr ltx.PageHeader
		if err := dec.DecodePage(&phdr, data); err == io.EOF {
			break
		} else if err != nil {
			h.tainted.Store(true)
			return fmt.Errorf("decode page: %w", err)
		}

		off := int64(phdr.Pgno-1) * int64(h.pageSize)
		mutated = true
		if _, err := h.file.WriteAt(data, off); err != nil {
			h.tainted.Store(true)
			return fmt.Errorf("write page %d: %w", phdr.Pgno, err)
		}
	}

	// Read the page index and trailer so the file checksum is verified.
	if err := dec.Close(); err != nil {
		h.tainted.Store(true)
		return fmt.Errorf("verify ltx file: %w", err)
	}

	targetSize := int64(dec.Header().Commit) * int64(h.pageSize)
	fi, err := h.file.Stat()
	if err != nil {
		h.tainted.Store(true)
		return fmt.Errorf("stat hydration file: %w", err)
	}
	if fi.Size() > targetSize {
		mutated = true
		if err := h.file.Truncate(targetSize); err != nil {
			h.tainted.Store(true)
			return fmt.Errorf("truncate hydration file: %w", err)
		}
	}

	return nil
}

// ReadAt reads data from the hydrated local file.
func (h *Hydrator) ReadAt(p []byte, off int64) (int, error) {
	h.mu.Lock()
	n, err := h.readSnapshotAt(p, off)
	h.mu.Unlock()

	if err != nil && err != io.EOF {
		return n, fmt.Errorf("read hydrated file: %w", err)
	}

	// Update the first page to pretend like we are in journal mode
	if off == 0 && len(p) >= 28 {
		p[18], p[19] = 0x01, 0x01
		_, _ = rand.Read(p[24:28])
	}

	return n, nil
}

func (h *Hydrator) readSnapshotAt(p []byte, off int64) (int, error) {
	if len(h.snapshotPages) == 0 || off < 0 {
		return h.file.ReadAt(p, off)
	}
	var n int
	for n < len(p) {
		pageOffset := (off + int64(n)) % int64(h.pageSize)
		pageN := min(len(p)-n, int(h.pageSize)-int(pageOffset))
		file := h.file
		if _, ok := h.snapshotPages[uint32((off+int64(n))/int64(h.pageSize))+1]; ok {
			file = h.snapshot
		}
		readN, err := file.ReadAt(p[n:n+pageN], off+int64(n))
		n += readN
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

func (h *Hydrator) hasSnapshot() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.snapshotPages != nil
}

func (h *Hydrator) beginSnapshot(pageN uint32) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.snapshotPages = make(map[uint32]struct{})
	h.snapshotPageN = pageN
}

func (h *Hydrator) endSnapshot() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.snapshotPages = nil
	h.snapshotPageN = 0
	if h.snapshot == nil {
		return nil
	}
	file := h.snapshot
	h.snapshot = nil
	if err := errors.Join(file.Close(), os.Remove(file.Name())); err != nil {
		return fmt.Errorf("remove hydration snapshot: %w", err)
	}
	return nil
}

func (h *Hydrator) preserveSnapshotPage(pgno uint32) error {
	if h.snapshotPages == nil || pgno > h.snapshotPageN {
		return nil
	}
	if _, ok := h.snapshotPages[pgno]; ok {
		return nil
	}
	if h.snapshot == nil {
		file, err := os.CreateTemp(filepath.Dir(h.path), ".litestream-snapshot-*")
		if err != nil {
			return fmt.Errorf("create hydration snapshot: %w", err)
		}
		h.snapshot = file
	}
	data := make([]byte, h.pageSize)
	off := int64(pgno-1) * int64(h.pageSize)
	if _, err := h.file.ReadAt(data, off); err != nil {
		return fmt.Errorf("read snapshot page %d: %w", pgno, err)
	}
	if _, err := h.snapshot.WriteAt(data, off); err != nil {
		return fmt.Errorf("write snapshot page %d: %w", pgno, err)
	}
	h.snapshotPages[pgno] = struct{}{}
	return nil
}

// ApplyUpdates fetches updated pages and writes them to the hydration file.
func (h *Hydrator) ApplyUpdates(ctx context.Context, updates map[uint32]ltx.PageIndexElem) error {
	return h.applyUpdateSet(ctx, updates, nil)
}

func (h *Hydrator) applyUpdateSet(ctx context.Context, updates map[uint32]ltx.PageIndexElem, infos []*ltx.FileInfo) error {
	h.applyMu.Lock()
	defer h.applyMu.Unlock()
	return h.applyUpdates(ctx, updates, infos)
}

func (h *Hydrator) applyUpdates(ctx context.Context, updates map[uint32]ltx.PageIndexElem, infos []*ltx.FileInfo) (err error) {
	var mutated bool
	defer func() {
		if err != nil && mutated {
			h.tainted.Store(true)
		}
	}()

	infoByKey := make(map[hydrationLTXKey]*ltx.FileInfo, len(infos))
	for _, info := range infos {
		infoByKey[hydrationLTXKey{level: info.Level, minTXID: info.MinTXID, maxTXID: info.MaxTXID}] = info
	}

	groups := make(map[hydrationLTXKey]*hydrationUpdateGroup)
	for _, elem := range updates {
		key := hydrationLTXKey{level: elem.Level, minTXID: elem.MinTXID, maxTXID: elem.MaxTXID}
		group := groups[key]
		if group == nil {
			group = &hydrationUpdateGroup{
				info: infoByKey[key],
			}
			groups[key] = group
		}
		group.pageN++
		group.requestedSize += elem.Size
	}

	for key, group := range groups {
		if group.shouldFetchWholeFile() {
			if err := h.applyWholeLTX(ctx, key, group, updates, &mutated); err != nil {
				return err
			}
		}
	}

	for pgno, elem := range updates {
		key := hydrationLTXKey{level: elem.Level, minTXID: elem.MinTXID, maxTXID: elem.MaxTXID}
		if groups[key].shouldFetchWholeFile() {
			continue
		}
		_, data, err := FetchPage(ctx, h.client, elem.Level, elem.MinTXID, elem.MaxTXID, elem.Offset, elem.Size)
		if err != nil {
			return fmt.Errorf("fetch updated page %d: %w", pgno, err)
		}
		if err := h.writePages([]hydrationPage{{pgno: pgno, data: data}}, &mutated); err != nil {
			return err
		}
	}

	return nil
}

func (h *Hydrator) applyWholeLTX(ctx context.Context, key hydrationLTXKey, group *hydrationUpdateGroup, updates map[uint32]ltx.PageIndexElem, mutated *bool) (err error) {
	info := group.info
	rc, err := h.client.OpenLTXFile(ctx, info.Level, info.MinTXID, info.MaxTXID, 0, 0)
	if err != nil {
		return fmt.Errorf("open ltx file: %w", err)
	}
	defer func() { err = errors.Join(err, rc.Close()) }()

	r := &hydrationCountingReader{r: rc}
	dec := ltx.NewDecoder(r)
	dec.SetRetainPageIndex(false) // pages are streamed; the index is validated, not kept
	if err := dec.DecodeHeader(); err != nil {
		return fmt.Errorf("decode header: %w", err)
	}
	hdr := dec.Header()
	if hdr.MinTXID != info.MinTXID || hdr.MaxTXID != info.MaxTXID {
		return fmt.Errorf("ltx transaction range %s-%s does not match requested %s-%s", hdr.MinTXID, hdr.MaxTXID, info.MinTXID, info.MaxTXID)
	}
	if hdr.PageSize != h.pageSize {
		return fmt.Errorf("ltx page size %d does not match hydration page size %d", hdr.PageSize, h.pageSize)
	}

	batchPageN := hydrationWriteBatchSize / int(h.pageSize)
	if batchPageN == 0 {
		batchPageN = 1
	}
	batch := make([]hydrationPage, 0, batchPageN)
	data := make([]byte, h.pageSize)
	matchedPageN := 0

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var pageHdr ltx.PageHeader
		if err := dec.DecodePage(&pageHdr, data); err == io.EOF {
			break
		} else if err != nil {
			return fmt.Errorf("decode page: %w", err)
		}

		elem, ok := updates[pageHdr.Pgno]
		if !ok || (hydrationLTXKey{level: elem.Level, minTXID: elem.MinTXID, maxTXID: elem.MaxTXID}) != key {
			continue
		}

		batch = append(batch, hydrationPage{pgno: pageHdr.Pgno, data: data})
		matchedPageN++
		data = make([]byte, h.pageSize)

		if len(batch) == cap(batch) {
			if err := h.writePages(batch, mutated); err != nil {
				return err
			}
			clear(batch)
			batch = batch[:0]
		}
	}

	// Read the page index and trailer so Decoder.Close verifies the file checksum,
	// trailing EOF, and (for checksum-enabled snapshots) the post-apply checksum.
	if err := dec.Close(); err != nil {
		return fmt.Errorf("verify ltx file: %w", err)
	}
	var extra [1]byte
	if _, err := io.ReadFull(r, extra[:]); err == nil {
		return fmt.Errorf("unexpected data after ltx trailer")
	} else if err != io.EOF {
		return fmt.Errorf("read after ltx trailer: %w", err)
	}
	if r.n != info.Size {
		return fmt.Errorf("ltx stream size=%d, want %d", r.n, info.Size)
	}
	if matchedPageN != group.pageN {
		return fmt.Errorf("ltx file missing %d hydration pages", group.pageN-matchedPageN)
	}
	if len(batch) > 0 {
		if err := h.writePages(batch, mutated); err != nil {
			return err
		}
	}

	return nil
}

func (h *Hydrator) writePages(pages []hydrationPage, mutated *bool) error {
	if len(pages) == 0 {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()

	if err := h.invalidateMeta(); err != nil {
		return err
	}
	for _, page := range pages {
		if err := h.preserveSnapshotPage(page.pgno); err != nil {
			return err
		}
		if mutated != nil {
			*mutated = true
		}
		off := int64(page.pgno-1) * int64(h.pageSize)
		if _, err := h.file.WriteAt(page.data, off); err != nil {
			return fmt.Errorf("write updated page %d: %w", page.pgno, err)
		}
	}
	return nil
}

// WritePage writes a single page to the hydration file.
func (h *Hydrator) WritePage(pgno uint32, data []byte) error {
	h.applyMu.Lock()
	defer h.applyMu.Unlock()

	h.mu.Lock()
	defer h.mu.Unlock()

	if err := h.invalidateMeta(); err != nil {
		return err
	}

	off := int64(pgno-1) * int64(h.pageSize)
	if _, err := h.file.WriteAt(data, off); err != nil {
		h.tainted.Store(true)
		return fmt.Errorf("write page %d to hydrated file: %w", pgno, err)
	}
	delete(h.snapshotPages, pgno)
	return nil
}

// Truncate truncates the hydration file to the specified size.
func (h *Hydrator) Truncate(size int64) error {
	h.applyMu.Lock()
	defer h.applyMu.Unlock()

	return h.truncate(size)
}

func (h *Hydrator) truncate(size int64) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.truncateLocked(size)
}

func (h *Hydrator) truncateLocked(size int64) error {
	if err := h.invalidateMeta(); err != nil {
		return err
	}
	return h.file.Truncate(size)
}

// checkContinuity verifies that the hydrator's applied base TXID matches
// expectedBase before applying or certifying an incremental poll batch.
// Caller must hold h.applyMu.
func (h *Hydrator) checkContinuity(expectedBase ltx.TXID) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.tainted.Load() || h.err != nil {
		return nil
	}
	base := max(h.txid, h.pendingTXID)
	if base != expectedBase {
		return fmt.Errorf("hydration continuity gap: hydrator at txid %s, poll started at %s", base, expectedBase)
	}
	return nil
}

// recordAppliedTXID records the TXID of a successfully applied poll batch.
// Caller must hold h.applyMu.
func (h *Hydrator) recordAppliedTXID(txid ltx.TXID, deferTruncate bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.tainted.Load() || h.err != nil {
		return
	}
	if deferTruncate || h.pendingTXID != 0 {
		if txid > h.pendingTXID {
			h.pendingTXID = txid
		}
		return
	}
	if txid > h.txid {
		h.txid = txid
	}
}

// finalizeDeferredTruncate truncates the hydration file to size and publishes
// any pending applied TXID recorded while truncation was deferred.
func (h *Hydrator) finalizeDeferredTruncate(size int64) error {
	h.applyMu.Lock()
	defer h.applyMu.Unlock()

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.tainted.Load() || h.err != nil {
		return nil
	}
	if err := h.truncateLocked(size); err != nil {
		return err
	}
	if h.pendingTXID > h.txid {
		h.txid = h.pendingTXID
	}
	h.pendingTXID = 0
	return nil
}

// Close closes the hydration file. For persistent hydrators, the file and a
// companion .meta file are preserved so hydration can resume on the next open.
func (h *Hydrator) Close() (err error) {
	defer func() { err = errors.Join(err, h.endSnapshot()) }()
	if h.file == nil {
		return nil
	}

	h.mu.Lock()
	txid := h.txid
	hasPendingTruncate := h.pendingTXID != 0
	h.mu.Unlock()

	var errs []error
	if h.persistent && txid > 0 && !hasPendingTruncate && !h.tainted.Load() {
		if err := h.file.Sync(); err != nil {
			errs = append(errs, fmt.Errorf("sync hydration file: %w", err))
		} else if err := h.saveMeta(); err != nil {
			errs = append(errs, err)
		} else {
			return h.file.Close()
		}
	}

	if err := os.Remove(h.metaPath()); err != nil && !os.IsNotExist(err) {
		errs = append(errs, err)
	}
	if err := h.file.Close(); err != nil {
		errs = append(errs, err)
	}
	if err := os.Remove(h.path); err != nil && !os.IsNotExist(err) {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (h *Hydrator) metaPath() string {
	return h.path + ".meta"
}

func (h *Hydrator) loadMeta() (ltx.TXID, error) {
	data, err := os.ReadFile(h.metaPath())
	if err != nil {
		return 0, err
	}
	v, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse hydration meta: %w", err)
	}
	return ltx.TXID(v), nil
}

func (h *Hydrator) saveMeta() error {
	h.mu.Lock()
	txid := h.txid
	h.mu.Unlock()

	dir := filepath.Dir(h.metaPath())
	tmp, err := os.CreateTemp(dir, ".hydration-meta-*")
	if err != nil {
		return fmt.Errorf("create temp meta file: %w", err)
	}
	tmpPath := tmp.Name()

	if _, err := fmt.Fprintf(tmp, "%d\n", txid); err != nil {
		if closeErr := tmp.Close(); closeErr != nil {
			h.logger.Warn("failed to close temp meta file during cleanup", "error", closeErr)
		}
		if removeErr := os.Remove(tmpPath); removeErr != nil {
			h.logger.Warn("failed to remove temp meta file during cleanup", "error", removeErr)
		}
		return fmt.Errorf("write hydration meta: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		if closeErr := tmp.Close(); closeErr != nil {
			h.logger.Warn("failed to close temp meta file during cleanup", "error", closeErr)
		}
		if removeErr := os.Remove(tmpPath); removeErr != nil {
			h.logger.Warn("failed to remove temp meta file during cleanup", "error", removeErr)
		}
		return fmt.Errorf("sync temp meta file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		if removeErr := os.Remove(tmpPath); removeErr != nil {
			h.logger.Warn("failed to remove temp meta file during cleanup", "error", removeErr)
		}
		return fmt.Errorf("close temp meta file: %w", err)
	}
	if err := os.Rename(tmpPath, h.metaPath()); err != nil {
		if removeErr := os.Remove(tmpPath); removeErr != nil {
			h.logger.Warn("failed to remove temp meta file during cleanup", "error", removeErr)
		}
		return fmt.Errorf("rename hydration meta: %w", err)
	}
	if err := syncDir(filepath.Dir(h.metaPath())); err != nil {
		return fmt.Errorf("sync hydration meta directory: %w", err)
	}
	return nil
}

func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func NewVFSFile(client ReplicaClient, name string, logger *slog.Logger) *VFSFile {
	f := &VFSFile{
		client:       client,
		name:         name,
		index:        make(map[uint32]ltx.PageIndexElem),
		pending:      make(map[uint32]ltx.PageIndexElem),
		logger:       logger,
		PollInterval: DefaultPollInterval,
		CacheSize:    DefaultCacheSize,
	}
	f.ctx, f.cancel = context.WithCancel(context.Background())
	f.cond = sync.NewCond(&f.mu)
	return f
}

// Pos returns the current position of the file.
func (f *VFSFile) Pos() ltx.Pos {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pos
}

// MaxTXID1 returns the last TXID read from level 1.
func (f *VFSFile) MaxTXID1() ltx.TXID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.maxTXID1
}

// LockType returns the current lock type of the file.
func (f *VFSFile) LockType() sqlite3vfs.LockType {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lockType
}

// TargetTime returns the current target time for the VFS file (nil for latest).
func (f *VFSFile) TargetTime() *time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.targetTime == nil {
		return nil
	}
	t := *f.targetTime
	return &t
}

// LatestLTXTime returns the timestamp of the most recent LTX file.
func (f *VFSFile) LatestLTXTime() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.latestLTXTime
}

// LastPollSuccess returns the time of the last successful poll.
func (f *VFSFile) LastPollSuccess() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastPollSuccess
}

func (f *VFSFile) hasTargetTime() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.targetTime != nil
}

func (f *VFSFile) Open() error {
	f.logger.Debug("opening file")

	// Try to get restore plan. For write-enabled VFS, we can create a new database
	// if no LTX files exist yet.
	infos, err := f.waitForRestorePlan()
	if err != nil {
		// If write mode is enabled and no files exist, we can create a new database
		if f.writeEnabled && errors.Is(err, ErrTxNotAvailable) {
			f.logger.Info("no existing database found, creating new database")
			return f.openNewDatabase()
		}
		return err
	}

	pageSize, err := detectPageSizeFromInfos(f.ctx, f.client, infos)
	if err != nil {
		f.logger.Error("cannot detect page size", "error", err)
		return fmt.Errorf("detect page size: %w", err)
	}
	f.pageSize = pageSize

	// Initialize page cache. Convert byte size to number of pages.
	cacheEntries := max(f.CacheSize/int(pageSize), 1)
	cache, err := lru.New[uint32, []byte](cacheEntries)
	if err != nil {
		return fmt.Errorf("create page cache: %w", err)
	}
	f.cache = cache

	// Determine the current position based off the latest LTX file.
	var pos ltx.Pos
	if len(infos) > 0 {
		pos = ltx.Pos{TXID: infos[len(infos)-1].MaxTXID}
	}
	f.pos = pos

	// Initialize write support TXID tracking
	if f.writeEnabled {
		f.expectedTXID = pos.TXID
		f.pendingTXID = pos.TXID + 1
		f.logger.Debug("write support enabled", "expectedTXID", f.expectedTXID, "pendingTXID", f.pendingTXID)

		// Initialize write buffer file for durability (discards any existing buffer)
		if err := f.initWriteBuffer(); err != nil {
			return fmt.Errorf("initialize write buffer: %w", err)
		}
	}

	// Build the page index so we can lookup individual pages.
	if err := f.buildIndex(f.ctx, infos); err != nil {
		f.logger.Error("cannot build index", "error", err)
		return fmt.Errorf("cannot build index: %w", err)
	}

	// Start background hydration if enabled
	if f.hydrationPath != "" {
		if err := f.initHydration(infos); err != nil {
			f.logger.Warn("hydration initialization failed, continuing without hydration", "error", err)
			f.hydrationPath = ""
		}
	}

	// Continuously monitor the replica client for new LTX files.
	f.wg.Go(func() { f.monitorReplicaClient(f.ctx) })

	// Start periodic sync goroutine if write support is enabled
	if f.writeEnabled && f.syncInterval > 0 {
		f.syncTicker = time.NewTicker(f.syncInterval)
		f.syncStop = make(chan struct{})
		stopCh := f.syncStop
		tickerCh := f.syncTicker.C
		f.wg.Go(func() { f.syncLoop(stopCh, tickerCh) })
	}

	// Start compaction monitors if enabled
	if f.compactor != nil && f.vfs != nil {
		f.startCompactionMonitors()
	}

	return nil
}

// openNewDatabase initializes the VFSFile for a brand new database with no existing data.
// This is called when write mode is enabled and no LTX files exist yet.
func (f *VFSFile) openNewDatabase() error {
	f.logger.Debug("initializing new database")

	// Use default page size for new databases
	f.pageSize = DefaultPageSize

	// Initialize page cache
	cacheEntries := max(f.CacheSize/int(f.pageSize), 1)
	cache, err := lru.New[uint32, []byte](cacheEntries)
	if err != nil {
		return fmt.Errorf("create page cache: %w", err)
	}
	f.cache = cache

	// Initialize empty index - no pages exist yet
	f.index = make(map[uint32]ltx.PageIndexElem)
	f.pending = make(map[uint32]ltx.PageIndexElem)
	f.pos = ltx.Pos{TXID: 0}
	f.commit = 0
	f.remoteCommit = 0

	// Initialize write support for new database
	f.expectedTXID = 0
	f.pendingTXID = 1
	f.logger.Debug("write support enabled for new database", "expectedTXID", f.expectedTXID, "pendingTXID", f.pendingTXID)

	// Initialize write buffer file for durability
	if err := f.initWriteBuffer(); err != nil {
		f.logger.Warn("failed to initialize write buffer", "error", err)
	}

	// Start monitoring for new LTX files (in case another writer creates the database)
	f.wg.Go(func() { f.monitorReplicaClient(f.ctx) })

	// Start periodic sync goroutine
	if f.syncInterval > 0 {
		f.syncTicker = time.NewTicker(f.syncInterval)
		f.syncStop = make(chan struct{})
		stopCh := f.syncStop
		tickerCh := f.syncTicker.C
		f.wg.Go(func() { f.syncLoop(stopCh, tickerCh) })
	}

	// Start compaction monitors if enabled
	if f.compactor != nil && f.vfs != nil {
		f.startCompactionMonitors()
	}

	return nil
}

// SetTargetTime rebuilds the page index to view the database at a specific time.
func (f *VFSFile) SetTargetTime(ctx context.Context, timestamp time.Time) error {
	if timestamp.IsZero() {
		return fmt.Errorf("target time required")
	}

	infos, err := CalcRestorePlan(ctx, f.client, 0, timestamp, f.logger)
	if err != nil {
		return fmt.Errorf("cannot calc restore plan: %w", err)
	} else if len(infos) == 0 {
		return fmt.Errorf("no backup files available")
	}

	return f.rebuildIndex(ctx, infos, &timestamp)
}

// ResetTime rebuilds the page index to the latest available state.
func (f *VFSFile) ResetTime(ctx context.Context) error {
	infos, err := CalcRestorePlan(ctx, f.client, 0, time.Time{}, f.logger)
	if err != nil {
		return fmt.Errorf("cannot calc restore plan: %w", err)
	} else if len(infos) == 0 {
		return fmt.Errorf("no backup files available")
	}

	return f.rebuildIndex(ctx, infos, nil)
}

// rebuildIndex constructs a fresh page index and swaps it into the VFSFile.
func (f *VFSFile) rebuildIndex(ctx context.Context, infos []*ltx.FileInfo, target *time.Time) error {
	index, commit, err := f.buildIndexMap(ctx, infos)
	if err != nil {
		return err
	}

	var pos ltx.Pos
	if len(infos) > 0 {
		pos = ltx.Pos{TXID: infos[len(infos)-1].MaxTXID}
	}

	maxTXID1 := maxLevelTXID(infos, 1)
	maxTXID1Anchored := maxTXID1 != 0
	// Seed maxTXID1 from pos when there are no L1 files
	if maxTXID1 == 0 {
		maxTXID1 = pos.TXID
	}

	f.mu.Lock()
	f.hydrationReady = false
	f.index = index
	f.commit = commit
	f.remoteCommit = commit
	f.pending = make(map[uint32]ltx.PageIndexElem)
	f.pendingReplace = false
	f.pendingStale = false
	f.pendingCommit = 0
	f.pendingShrinkCommit = 0
	f.pos = pos
	f.maxTXID1 = maxTXID1
	f.maxTXID1Anchored = maxTXID1Anchored
	if maxTXID1Anchored {
		f.maxTXID1Covered = maxTXID1
	} else {
		f.maxTXID1Covered = 0
	}
	if len(infos) > 0 {
		f.latestLTXTime = infos[len(infos)-1].CreatedAt
	}
	if f.cache != nil {
		f.cache.Purge()
	}
	var disabledForTimeTravel bool
	if target == nil {
		f.targetTime = nil
	} else {
		t := *target
		f.targetTime = &t
		if f.hydrator != nil {
			f.hydrator.Disable()
			disabledForTimeTravel = true
		}
	}
	f.mu.Unlock()

	if disabledForTimeTravel {
		f.logger.Debug("hydration disabled for time travel", "target", *target)
	}

	return nil
}

func maxLevelTXID(infos []*ltx.FileInfo, level int) ltx.TXID {
	var maxTXID ltx.TXID
	for _, info := range infos {
		if info.Level == level && info.MaxTXID > maxTXID {
			maxTXID = info.MaxTXID
		}
	}
	return maxTXID
}

func mergePageIndexes(dst, baseline, src, applied map[uint32]ltx.PageIndexElem) {
	for pgno, elem := range src {
		current, ok := dst[pgno]
		if !ok && baseline != nil {
			current, ok = baseline[pgno]
		}
		if ok && (current.MaxTXID > elem.MaxTXID || (current.MaxTXID == elem.MaxTXID && current.Level >= elem.Level)) {
			continue
		}
		dst[pgno] = elem
		if applied != nil {
			applied[pgno] = elem
		}
	}
}

// buildIndexMap constructs a lookup of pgno to LTX file offsets and returns
// the committed page count of the final LTX file.
func (f *VFSFile) buildIndexMap(ctx context.Context, infos []*ltx.FileInfo) (map[uint32]ltx.PageIndexElem, uint32, error) {
	index := make(map[uint32]ltx.PageIndexElem)
	var commit uint32
	for _, info := range infos {
		f.logger.Debug("opening page index", "ltx_level", info.Level, "min", info.MinTXID, "max", info.MaxTXID)

		// Read page index.
		idx, err := FetchPageIndex(ctx, f.client, info)
		if err != nil {
			return nil, 0, fmt.Errorf("fetch page index: %w", err)
		}

		hdr, err := FetchLTXHeader(ctx, f.client, info)
		if err != nil {
			return nil, 0, fmt.Errorf("fetch header: %w", err)
		}

		if hdr.Commit < commit {
			prunePageIndex(index, hdr.Commit)
		}

		// Replace pages in overall index with new pages.
		for k, v := range idx {
			f.logger.Debug("adding page index", "page", k, "elem", v)
		}
		mergePageIndexes(index, nil, idx, nil)
		commit = hdr.Commit
	}

	return index, commit, nil
}

// buildIndex constructs a lookup of pgno to LTX file offsets (legacy wrapper).
func (f *VFSFile) buildIndex(ctx context.Context, infos []*ltx.FileInfo) error {
	return f.rebuildIndex(ctx, infos, nil)
}

// initHydration starts the background hydration process.
func (f *VFSFile) initHydration(infos []*ltx.FileInfo) error {
	f.hydrator = NewHydrator(f.hydrationPath, f.hydrationPersistent, f.pageSize, f.client, f.logger)
	if err := f.hydrator.Init(); err != nil {
		return err
	}

	// Start background restore
	f.wg.Add(1)
	go f.runHydration(infos)

	return nil
}

// runHydration performs the background hydration process.
func (f *VFSFile) runHydration(infos []*ltx.FileInfo) {
	defer f.wg.Done()

	hydrationTXID := f.hydrator.TXID()

	f.mu.Lock()
	currentTXID := f.pos.TXID
	f.mu.Unlock()

	if hydrationTXID > 0 && currentTXID >= hydrationTXID {
		f.logger.Debug("resuming hydration from persistent file", "txid", hydrationTXID.String())
	} else {
		var err error
		if hydrationTXID > 0 {
			f.logger.Warn("remote TXID regressed, discarding persistent hydration",
				"hydration_txid", hydrationTXID.String(),
				"current_txid", currentTXID.String())
			err = f.hydrator.rebuild(f.ctx, infos)
		} else {
			err = f.hydrator.Restore(f.ctx, infos)
		}
		if err != nil {
			f.hydrator.SetErr(err)
			f.logger.Error("hydration failed", "error", err)
			return
		}
		hydrationTXID = f.hydrator.TXID()
	}

	for {
		f.mu.Lock()
		if f.targetTime != nil {
			f.mu.Unlock()
			return
		}
		currentTXID = f.pos.TXID
		if currentTXID <= hydrationTXID {
			break
		}
		f.mu.Unlock()
		if err := f.hydrator.CatchUp(f.ctx, hydrationTXID, currentTXID); err != nil {
			f.hydrator.SetErr(err)
			f.logger.Error("hydration catch-up failed", "error", err)
			return
		}
		hydrationTXID = f.hydrator.TXID()
	}
	defer f.mu.Unlock()

	if f.lockType >= sqlite3vfs.LockShared {
		f.hydrationReady = true
	} else {
		f.hydrator.SetComplete()
	}
	f.cache.Purge()

	f.logger.Debug("hydration complete", "path", f.hydrationPath, "txid", f.hydrator.TXID().String())
}

// applySyncedPagesToHydratedFile writes synced dirty pages to the hydrated file.
// Must be called with f.mu held.
func (f *VFSFile) applySyncedPagesToHydratedFile() error {
	for pgno, bufferOff := range f.dirty {
		data := make([]byte, f.pageSize)
		if _, err := f.bufferFile.ReadAt(data, bufferOff); err != nil {
			return fmt.Errorf("read dirty page %d from buffer: %w", pgno, err)
		}

		if err := f.hydrator.WritePage(pgno, data); err != nil {
			return err
		}
	}

	f.hydrator.SetTXID(f.expectedTXID)
	return nil
}

func (f *VFSFile) Close() error {
	f.logger.Debug("closing file")

	// Stop sync loop and ticker if running (need mutex for syncStop)
	f.mu.Lock()
	if f.syncStop != nil {
		close(f.syncStop)
		f.syncStop = nil
	}
	if f.syncTicker != nil {
		f.syncTicker.Stop()
	}
	f.mu.Unlock()

	// Stop compaction monitors if running
	if f.compactionCancel != nil {
		f.compactionCancel()
		f.compactionWg.Wait()
	}

	// Final sync of dirty pages before closing
	f.mu.Lock()
	if f.writeEnabled && len(f.dirty) > 0 {
		if err := f.syncToRemoteWithLock(); err != nil {
			f.logger.Error("failed to sync on close", "error", err)
		}
	}
	f.mu.Unlock()

	f.cancel()
	f.wg.Wait()

	// Close and remove buffer file if open
	if f.bufferFile != nil {
		f.bufferFile.Close()
		os.Remove(f.bufferPath)
	}

	// Close and remove hydration file
	var hydrationErr error
	if f.hydrator != nil {
		hydrationErr = f.hydrator.Close()
	}

	if f.writeEnabled && f.vfs != nil {
		f.vfs.writeMu.Lock()
		if f.vfs.writeFile == f {
			f.vfs.writeFile = nil
		}
		f.vfs.writeMu.Unlock()
	}

	if f.perConnClient {
		if closer, ok := f.client.(io.Closer); ok {
			if err := closer.Close(); err != nil {
				f.logger.Warn("failed to close per-connection client", "error", err)
			}
		}
	}

	return hydrationErr
}

func (f *VFSFile) ReadAt(p []byte, off int64) (n int, err error) {
	f.logger.Debug("reading at", "off", off, "len", len(p))
	pageSize, err := f.pageSizeBytes()
	if err != nil {
		return 0, err
	}

	pgno := uint32(off/int64(pageSize)) + 1
	pageOffset := int(off % int64(pageSize))

	// Check dirty pages first (takes priority over cache and remote)
	f.mu.Lock()
	if f.writeEnabled {
		var bufferOff int64
		var ok bool
		if f.inTransaction {
			bufferOff, ok = f.txnDirty[pgno]
			if !ok && pgno > f.txnMinCommit {
				f.mu.Unlock()
				clear(p)
				return len(p), nil
			}
		}
		if !ok {
			bufferOff, ok = f.dirty[pgno]
		}
		if ok {
			// Read page from buffer file
			data := make([]byte, pageSize)
			if _, err := f.bufferFile.ReadAt(data, bufferOff); err != nil {
				f.mu.Unlock()
				return 0, fmt.Errorf("read dirty page from buffer: %w", err)
			}
			n = copy(p, data[pageOffset:])
			f.mu.Unlock()
			f.logger.Debug("dirty page hit", "page", pgno, "n", n)

			// Update the first page to pretend like we are in journal mode.
			if off == 0 && len(p) >= 28 {
				p[18], p[19] = 0x01, 0x01
				_, _ = rand.Read(p[24:28])
			}

			return n, nil
		}
	}
	hydrator := f.hydrator
	var useHydrator, releaseApplyRLock bool
	if hydrator != nil && hydrator.Complete() {
		if f.lockType >= sqlite3vfs.LockShared {
			useHydrator = hydrator.hasSnapshot()
		} else if len(f.pending) == 0 && !f.pendingReplace && f.pendingShrinkCommit == 0 && hydrator.applyMu.TryRLock() {
			if hydrator.Complete() {
				useHydrator = true
				releaseApplyRLock = true
			} else {
				hydrator.applyMu.RUnlock()
			}
		}
	}
	f.mu.Unlock()

	if useHydrator {
		if releaseApplyRLock {
			defer hydrator.applyMu.RUnlock()
		}
		return hydrator.ReadAt(p, off)
	}

	// Check cache (cache is thread-safe)
	if data, ok := f.cache.Get(pgno); ok {
		n = copy(p, data[pageOffset:])
		f.logger.Debug("cache hit", "page", pgno, "n", n)

		// Update the first page to pretend like we are in journal mode.
		if off == 0 {
			p[18], p[19] = 0x01, 0x01
			_, _ = rand.Read(p[24:28])
		}

		return n, nil
	}

	// Get page index element
	f.mu.Lock()
	elem, ok := f.index[pgno]
	writeEnabled := f.writeEnabled // capture while holding lock to avoid data race
	f.mu.Unlock()

	if !ok {
		// For write-enabled VFS with a new database (no existing pages),
		// return zeros to indicate empty page. SQLite will initialize the database.
		if writeEnabled {
			f.logger.Debug("page not found, returning zeros for new database", "page", pgno)
			for i := range p {
				p[i] = 0
			}
			return len(p), nil
		}
		f.logger.Error("page not found", "page", pgno)
		return 0, fmt.Errorf("page not found: %d", pgno)
	}

	var data []byte
	var lastErr error
	ctx := f.ctx
	for attempt := range pageFetchRetryAttempts {
		_, data, lastErr = FetchPage(ctx, f.client, elem.Level, elem.MinTXID, elem.MaxTXID, elem.Offset, elem.Size)
		if lastErr == nil {
			break
		}
		if !isRetryablePageError(lastErr) {
			f.logger.Error("cannot fetch page", "page", pgno, "attempt", attempt+1, "error", lastErr)
			return 0, fmt.Errorf("fetch page: %w", lastErr)
		}

		if attempt == pageFetchRetryAttempts-1 {
			f.logger.Error("cannot fetch page after retries", "page", pgno, "attempts", pageFetchRetryAttempts, "error", lastErr)
			return 0, sqlite3vfs.BusyError
		}

		delay := pageFetchRetryDelay * time.Duration(attempt+1)
		f.logger.Warn("transient page fetch error, retrying", "page", pgno, "attempt", attempt+1, "delay", delay, "error", lastErr)

		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-f.ctx.Done():
			timer.Stop()
			return 0, fmt.Errorf("fetch page: %w", lastErr)
		}
		timer.Stop()
	}

	// Only cache if the page index entry is still current (guards against
	// concurrent shrink/eviction while FetchPage was in flight).
	f.mu.Lock()
	if cur, ok := f.index[pgno]; ok && cur == elem {
		f.cache.Add(pgno, compactPageData(data))
	}
	f.mu.Unlock()

	n = copy(p, data[pageOffset:])
	f.logger.Debug("data read from storage", "page", pgno, "n", n, "data", len(data))

	// Update the first page to pretend like we are in journal mode.
	if off == 0 {
		p[18], p[19] = 0x01, 0x01
		_, _ = rand.Read(p[24:28])
	}

	return n, nil
}

func (f *VFSFile) WriteAt(b []byte, off int64) (n int, err error) {
	f.logger.Debug("write at", "off", off, "len", len(b))

	pageSize, err := f.pageSizeBytes()
	if err != nil {
		return 0, err
	}

	// Calculate page number and offset within page
	pgno := uint32(off/int64(pageSize)) + 1
	pageOffset := int(off % int64(pageSize))

	f.mu.Lock()
	defer f.mu.Unlock()
	defer func() {
		if err != nil && f.inTransaction {
			f.txnFailed = true
		}
	}()

	// Skip lock page
	if pgno == ltx.LockPgno(pageSize) {
		return 0, fmt.Errorf("cannot write to lock page")
	}

	// If write support is not enabled, return read-only error
	if !f.writeEnabled {
		return 0, sqlite3vfs.ReadOnlyError
	}

	// Get page data - check active transaction dirty pages, then committed dirty pages, then cache/remote
	page := make([]byte, pageSize)
	var bufferOff int64
	var ok bool
	truncated := f.inTransaction && pgno > f.txnMinCommit
	if f.inTransaction {
		bufferOff, ok = f.txnDirty[pgno]
	}
	if !ok && !truncated {
		bufferOff, ok = f.dirty[pgno]
	}
	if ok {
		// Page is already dirty - read from buffer file
		if _, err := f.bufferFile.ReadAt(page, bufferOff); err != nil {
			return 0, fmt.Errorf("read dirty page from buffer: %w", err)
		}
	} else if !truncated {
		// Page is not dirty - read from cache/remote
		if err := f.readPageForWrite(pgno, page); err != nil {
			// If page doesn't exist, use zero-filled page
			f.logger.Debug("page not found, using empty page", "pgno", pgno)
		}
	}

	// Apply write to page
	n = copy(page[pageOffset:], b)

	// Write to buffer for durability (stages into txnDirty during an active transaction)
	targetDirty := f.dirty
	if f.inTransaction {
		if f.txnDirty == nil {
			f.txnDirty = make(map[uint32]int64)
		}
		targetDirty = f.txnDirty
	}
	if err := f.writeToBuffer(targetDirty, pgno, page); err != nil {
		f.logger.Error("failed to write to buffer", "error", err)
		return 0, fmt.Errorf("write to buffer: %w", err)
	}

	// Update commit count only after buffer write succeeds
	if f.inTransaction {
		if pgno > f.txnCommit {
			f.txnCommit = pgno
		}
		f.logger.Debug("wrote to dirty page", "pgno", pgno, "offset", pageOffset, "len", n, "commit", f.txnCommit)
	} else {
		if pgno > f.commit {
			f.commit = pgno
		}
		f.logger.Debug("wrote to dirty page", "pgno", pgno, "offset", pageOffset, "len", n, "commit", f.commit)
	}
	return n, nil
}

// readPageForWrite reads a page into buf for modification.
// Must be called with f.mu held.
func (f *VFSFile) readPageForWrite(pgno uint32, buf []byte) error {
	pageSize := uint32(len(buf))

	// Check cache first (cache is thread-safe, but we hold the lock anyway)
	if data, ok := f.cache.Get(pgno); ok {
		copy(buf, data)
		return nil
	}

	// Get page index element
	elem, ok := f.index[pgno]
	if !ok {
		return fmt.Errorf("page not found: %d", pgno)
	}

	// Fetch from remote
	_, data, err := FetchPage(f.ctx, f.client, elem.Level, elem.MinTXID, elem.MaxTXID, elem.Offset, elem.Size)
	if err != nil {
		return err
	}

	if uint32(len(data)) != pageSize {
		return fmt.Errorf("page size mismatch: got %d, expected %d", len(data), pageSize)
	}

	copy(buf, data)
	f.cache.Add(pgno, compactPageData(data))
	return nil
}

// compactPageData returns data unchanged when cap(data) == len(data), or a
// freshly allocated exact-capacity copy so oversized backing arrays (e.g.,
// 64 KiB buffers from ltx.DecodePageData) are not pinned in the LRU cache.
func compactPageData(data []byte) []byte {
	if cap(data) == len(data) {
		return data
	}
	out := make([]byte, len(data))
	copy(out, data)
	return out
}

func (f *VFSFile) Truncate(size int64) (err error) {
	f.logger.Debug("truncating file", "size", size)

	pageSize, err := f.pageSizeBytes()
	if err != nil {
		return err
	}

	newCommit := uint32(size / int64(pageSize))

	f.mu.Lock()
	defer f.mu.Unlock()
	defer func() {
		if err != nil && f.inTransaction {
			f.txnFailed = true
		}
	}()

	// If write support is not enabled, return read-only error
	if !f.writeEnabled {
		return sqlite3vfs.ReadOnlyError
	}

	if f.inTransaction {
		for pgno := range f.txnDirty {
			if pgno > newCommit {
				delete(f.txnDirty, pgno)
			}
		}
		f.txnMinCommit = min(f.txnMinCommit, newCommit)
		f.txnCommit = newCommit
		f.logger.Debug("staged truncate", "newCommit", newCommit)
		return nil
	}

	return f.applyTruncateWithLock(newCommit, newCommit)
}

// applyTruncateWithLock applies a truncation to committed dirty pages, index,
// cache, and hydrated file. Caller must hold f.mu.
func (f *VFSFile) applyTruncateWithLock(pruneCommit, finalCommit uint32) error {
	// Remove dirty pages beyond truncated size and return their buffer slots to the free list.
	for pgno, off := range f.dirty {
		if pgno > pruneCommit {
			f.bufferFreeOffs = append(f.bufferFreeOffs, off)
			delete(f.dirty, pgno)
		}
	}
	if pruneCommit < f.commit {
		prunePageIndexAndCache(f.index, f.cache, pruneCommit)
		for pgno, elem := range f.pending {
			if pgno > pruneCommit && elem.MaxTXID <= f.expectedTXID {
				delete(f.pending, pgno)
			}
		}
		if f.pos.TXID <= f.expectedTXID && f.pendingCommit > pruneCommit {
			f.pendingCommit = pruneCommit
		}
	}

	f.commit = finalCommit
	f.logger.Debug("truncated", "newCommit", finalCommit)

	// Truncate hydrated file if hydration is complete or staged for activation.
	if f.hydrator != nil && (f.hydrator.Complete() || f.hydrationReady) {
		if err := f.hydrator.Truncate(int64(finalCommit) * int64(f.pageSize)); err != nil {
			f.hydrationReady = false
			f.hydrator.fail(err)
			return fmt.Errorf("truncate hydration file: %w", err)
		}
	}

	return nil
}

func (f *VFSFile) Sync(flag sqlite3vfs.SyncType) error {
	f.logger.Debug("syncing file", "flag", flag)

	f.mu.Lock()
	defer f.mu.Unlock()

	// If write support is not enabled, no-op
	if !f.writeEnabled {
		return nil
	}

	// Skip sync if no dirty pages
	if len(f.dirty) == 0 {
		return nil
	}
	// Skip sync during active transaction
	if f.inTransaction {
		f.logger.Debug("skipping sync during transaction")
		return nil
	}

	return f.syncToRemoteWithLock()
}

// SetWriteEnabled enables or disables write support at runtime.
// This is equivalent to SetWriteEnabledWithTimeout(enabled, 0) which waits indefinitely.
func (f *VFSFile) SetWriteEnabled(enabled bool) error {
	return f.SetWriteEnabledWithTimeout(enabled, 0)
}

// SetWriteEnabledWithTimeout enables or disables write support at runtime with an optional timeout.
//
// When disabling (enabled=false):
//   - If called during an active transaction, waits for completion
//   - If timeout > 0, returns error after timeout if transaction doesn't complete
//   - If timeout == 0, waits indefinitely (or until context cancellation)
//   - Syncs all dirty pages to replica before returning
//   - Returns error if sync fails (writes remain enabled)
//   - Stops the sync ticker if running
//
// When enabling (enabled=true):
//   - Initializes buffer file if not already present (cold enable)
//   - Starts sync ticker using DefaultSyncInterval if not configured
//   - Starts sync ticker if syncInterval > 0 and not already running
func (f *VFSFile) SetWriteEnabledWithTimeout(enabled bool, timeout time.Duration) error {
	f.mu.Lock()

	// No-op if already in the requested state
	if f.writeEnabled == enabled {
		f.mu.Unlock()
		return nil
	}

	if !enabled {
		// DISABLING writes

		// Set disabling flag to prevent new transactions from starting
		f.disabling = true

		// Start goroutine to wake us on context cancellation or timeout
		// This ensures we don't block forever if context is cancelled or timeout expires
		waitDone := make(chan struct{})
		var timeoutCh <-chan time.Time
		if timeout > 0 {
			timer := time.NewTimer(timeout)
			defer timer.Stop()
			timeoutCh = timer.C
		}
		go func() {
			select {
			case <-f.ctx.Done():
				f.cond.Broadcast() // Wake cond.Wait()
			case <-timeoutCh:
				f.cond.Broadcast() // Wake cond.Wait() on timeout
			case <-waitDone:
				// Normal completion, nothing to do
			}
		}()

		// Wait for active transaction to complete
		deadline := time.Now().Add(timeout)
		for f.inTransaction {
			// Check context before waiting
			select {
			case <-f.ctx.Done():
				close(waitDone)
				f.disabling = false
				f.cond.Broadcast() // Wake any waiting Lock() calls
				f.mu.Unlock()
				return fmt.Errorf("context cancelled while waiting for transaction: %w", f.ctx.Err())
			default:
			}
			// Check timeout if specified
			if timeout > 0 && time.Now().After(deadline) {
				close(waitDone)
				f.disabling = false
				f.cond.Broadcast() // Wake any waiting Lock() calls
				f.mu.Unlock()
				return fmt.Errorf("timeout waiting for transaction to complete (waited %v)", timeout)
			}
			f.cond.Wait() // Unlocks mu, waits for signal, relocks mu
		}
		close(waitDone) // Stop the watcher goroutine

		// Sync dirty pages if any exist
		if len(f.dirty) > 0 {
			if err := f.syncToRemoteWithLock(); err != nil {
				f.disabling = false
				f.cond.Broadcast() // Wake any waiting Lock() calls
				f.mu.Unlock()
				return fmt.Errorf("sync before disable: %w", err)
			}
		}

		// Stop sync loop and ticker if running
		if f.syncStop != nil {
			close(f.syncStop)
			f.syncStop = nil
		}
		if f.syncTicker != nil {
			f.syncTicker.Stop()
			f.syncTicker = nil
		}

		f.writeEnabled = false
		f.disabling = false
		f.cond.Broadcast() // Wake any Lock() calls waiting for disable to complete
		f.logger.Info("write support disabled")
		f.mu.Unlock()
		return nil
	}

	// ENABLING writes (cold enable supported)

	// Initialize dirty map if not present
	if f.dirty == nil {
		f.dirty = make(map[uint32]int64)
	}

	// Set sync interval from VFS config if not set, falling back to default
	// This mirrors the startup behavior where WriteSyncInterval==0 uses DefaultSyncInterval
	if f.syncInterval == 0 && f.vfs != nil {
		f.syncInterval = f.vfs.WriteSyncInterval
		if f.syncInterval == 0 {
			f.syncInterval = DefaultSyncInterval
		}
	}

	// Set buffer path if not set
	if f.bufferPath == "" {
		if f.vfs != nil && f.vfs.WriteBufferPath != "" {
			f.bufferPath = f.vfs.WriteBufferPath
		} else if f.vfs != nil {
			// Use VFS temp directory
			dir, err := f.vfs.ensureTempDir()
			if err != nil {
				f.mu.Unlock()
				return fmt.Errorf("create temp dir for write buffer: %w", err)
			}
			f.bufferPath = filepath.Join(dir, "write-buffer")
		} else {
			// Fallback to os.TempDir() for cold enable without VFS reference
			f.bufferPath = filepath.Join(os.TempDir(), "litestream-write-buffer")
		}
	}

	// Initialize buffer file if not present
	if f.bufferFile == nil {
		if err := f.initWriteBufferWithLock(); err != nil {
			f.mu.Unlock()
			return fmt.Errorf("init write buffer: %w", err)
		}
	}

	// Initialize write tracking state if this is a cold enable
	if f.pendingTXID == 0 {
		f.expectedTXID = f.pos.TXID
		f.pendingTXID = f.pos.TXID + 1
	}

	// Start sync ticker if not running and interval > 0
	// (syncInterval == 0 means no periodic sync, only manual Sync() calls)
	if f.syncTicker == nil && f.syncInterval > 0 {
		f.syncTicker = time.NewTicker(f.syncInterval)
		f.syncStop = make(chan struct{})
		stopCh := f.syncStop
		tickerCh := f.syncTicker.C
		f.wg.Go(func() { f.syncLoop(stopCh, tickerCh) })
	}

	f.writeEnabled = true
	f.logger.Info("write support enabled", "pendingTXID", f.pendingTXID)
	f.mu.Unlock()
	return nil
}

// syncLoop runs periodic sync in the background.
// The stop channel and ticker channel are passed as parameters to avoid races
// with SetWriteEnabled potentially nilling them out before this goroutine starts.
func (f *VFSFile) syncLoop(stopCh <-chan struct{}, tickerCh <-chan time.Time) {
	f.logger.Debug("starting sync loop", "interval", f.syncInterval)

	for {
		select {
		case <-f.ctx.Done():
			f.logger.Debug("sync loop stopped (context cancelled)")
			return
		case <-stopCh:
			f.logger.Debug("sync loop stopped (write disabled)")
			return
		case <-tickerCh:
			if err := f.Sync(0); err != nil {
				f.logger.Error("periodic sync failed", "error", err)
			}
		}
	}
}

// syncToRemoteWithLock syncs dirty pages to the remote replica.
// Caller must hold f.mu.
func (f *VFSFile) syncToRemoteWithLock() error {
	// Double-check dirty pages exist
	if len(f.dirty) == 0 {
		return nil
	}

	ctx := f.ctx

	// Check for conflicts
	if err := f.checkForConflict(ctx); err != nil {
		return err
	}

	// Create LTX file from dirty pages
	ltxReader, encodedCh := f.createLTXFromDirty()

	// Upload LTX file to remote
	info, err := f.client.WriteLTXFile(ctx, 0, f.pendingTXID, f.pendingTXID, ltxReader)
	if err != nil {
		_ = ltxReader.CloseWithError(err)
		return fmt.Errorf("upload LTX: %w", err)
	}
	encoded := <-encodedCh
	if encoded.err != nil {
		return fmt.Errorf("encode LTX: %w", encoded.err)
	}

	f.logger.Info("synced to remote",
		"txid", info.MaxTXID,
		"pages", len(f.dirty),
		"size", info.Size)

	f.expectedTXID = f.pendingTXID
	f.pendingTXID++
	f.pos = ltx.Pos{TXID: f.expectedTXID}
	f.remoteCommit = f.commit

	if f.vfs != nil {
		f.vfs.writeMu.Lock()
		if f.expectedTXID > f.vfs.lastSyncedTXID[f.replicaURL] {
			f.vfs.lastSyncedTXID[f.replicaURL] = f.expectedTXID
		}
		f.vfs.writeMu.Unlock()
	}

	// Keep remote pending updates deferred while SHARED is held so sync does
	// not publish another handle's pages into a pinned read snapshot. When
	// SHARED is held, overlay our locally synced pages onto f.pending so
	// Unlock(LockNone) preserves them and clear stale pending commit state
	// superseded by this sync.
	var hadPendingTruncate bool
	if f.lockType < sqlite3vfs.LockShared {
		hadPendingTruncate = f.pendingReplace || f.pendingShrinkCommit > 0
		if f.pendingReplace {
			f.index = f.pending
			f.cache.Purge()
		} else if f.pendingShrinkCommit > 0 || len(f.pending) > 0 {
			if f.pendingShrinkCommit > 0 {
				prunePageIndexAndCache(f.index, f.cache, f.pendingShrinkCommit)
			}
			mergePageIndexes(f.index, nil, f.pending, nil)
			for k := range f.pending {
				f.cache.Remove(k)
			}
		}
		f.pending = make(map[uint32]ltx.PageIndexElem)
		f.pendingReplace = false
		f.pendingStale = false
		f.pendingCommit = 0
		f.pendingShrinkCommit = 0
	} else {
		if f.pendingReplace || len(f.pending) > 0 {
			mergePageIndexes(f.pending, nil, encoded.index, nil)
		}
		f.pendingCommit = 0
		if f.pendingShrinkCommit > 0 && f.commit > f.pendingShrinkCommit {
			f.pendingShrinkCommit = 0
		}
	}

	mergePageIndexes(f.index, nil, encoded.index, nil)

	// Update cache with synced pages. If reading from the write buffer fails,
	// evict dirty pages from cache and disable hydration, but still clear
	// f.dirty so the already-committed remote upload is not retried.
	var syncErr error
	for pgno, bufferOff := range f.dirty {
		cachedData := make([]byte, f.pageSize)
		if _, err := f.bufferFile.ReadAt(cachedData, bufferOff); err != nil {
			for dirtyPgno := range f.dirty {
				f.cache.Remove(dirtyPgno)
			}
			syncErr = fmt.Errorf("read page %d from buffer for cache: %w", pgno, err)
			break
		}
		f.cache.Add(pgno, cachedData)
	}

	// Apply synced pages to hydrated file if hydration is complete or staged.
	// Must be done before clearing f.dirty since we need the page offsets.
	if f.hydrator != nil && (f.hydrator.Complete() || f.hydrationReady) {
		if syncErr != nil {
			f.hydrationReady = false
			f.hydrator.fail(syncErr)
		} else if err := f.applySyncedPagesToHydratedFile(); err != nil {
			f.hydrationReady = false
			f.hydrator.fail(err)
			syncErr = fmt.Errorf("apply synced pages to hydrated file: %w", err)
		} else if hadPendingTruncate && f.commit > 0 {
			if err := f.hydrator.Truncate(int64(f.commit) * int64(f.pageSize)); err != nil {
				f.hydrationReady = false
				f.hydrator.fail(err)
				syncErr = fmt.Errorf("truncate hydration file: %w", err)
			}
		}
	}

	// Clear dirty pages and write buffer even if local cache/hydration update
	// failed, so the already-committed remote upload is never retried.
	f.dirty = make(map[uint32]int64)
	if err := f.clearWriteBuffer(); err != nil {
		syncErr = errors.Join(syncErr, fmt.Errorf("clear write buffer: %w", err))
	}

	return syncErr
}

// checkForConflict checks if the remote has newer transactions than expected.
// Must be called with f.mu held.
func (f *VFSFile) checkForConflict(ctx context.Context) error {
	// Get latest remote position
	itr, err := f.client.LTXFiles(ctx, 0, f.expectedTXID, false)
	if err != nil {
		return fmt.Errorf("check remote position: %w", err)
	}
	defer itr.Close()

	var remoteTXID ltx.TXID
	for itr.Next() {
		info := itr.Item()
		if info.MaxTXID > remoteTXID {
			remoteTXID = info.MaxTXID
		}
	}
	if err := itr.Close(); err != nil {
		return fmt.Errorf("iterate remote files: %w", err)
	}

	// If remote has advanced beyond our expected position, we have a conflict
	if remoteTXID > f.expectedTXID {
		f.logger.Warn("conflict detected",
			"expected", f.expectedTXID,
			"remote", remoteTXID)
		return fmt.Errorf("%w: expected TXID %d but remote has %d",
			ErrConflict, f.expectedTXID, remoteTXID)
	}

	return nil
}

type encodedLTXResult struct {
	index map[uint32]ltx.PageIndexElem
	err   error
}

// createLTXFromDirty creates an LTX file from dirty pages.
// Returns a streaming reader for the LTX data using io.Pipe to avoid loading
// all data into memory at once.
// Must be called with f.mu held.
func (f *VFSFile) createLTXFromDirty() (*io.PipeReader, <-chan encodedLTXResult) {
	pr, pw := io.Pipe()
	resultCh := make(chan encodedLTXResult, 1)

	// Sort page numbers (LTX encoder requires ordered pages)
	pgnos := make([]uint32, 0, len(f.dirty))
	for pgno := range f.dirty {
		pgnos = append(pgnos, pgno)
	}
	slices.Sort(pgnos)

	// Copy dirty map offsets for goroutine access
	dirtyOffsets := make(map[uint32]int64, len(f.dirty))
	maps.Copy(dirtyOffsets, f.dirty)

	// Capture values for goroutine
	pageSize := f.pageSize
	commit := f.commit
	pendingTXID := f.pendingTXID
	bufferFile := f.bufferFile

	go func() {
		var err error
		index := make(map[uint32]ltx.PageIndexElem, len(pgnos))
		defer func() {
			resultCh <- encodedLTXResult{index: index, err: err}
			close(resultCh)
			_ = pw.CloseWithError(err)
		}()

		enc, encErr := ltx.NewEncoder(pw)
		if encErr != nil {
			err = encErr
			return
		}

		// Encode header
		if err = enc.EncodeHeader(ltx.Header{
			Version:   ltx.Version,
			Flags:     ltx.HeaderFlagNoChecksum,
			PageSize:  pageSize,
			Commit:    commit,
			MinTXID:   pendingTXID,
			MaxTXID:   pendingTXID,
			Timestamp: time.Now().UnixMilli(),
		}); err != nil {
			err = fmt.Errorf("encode header: %w", err)
			return
		}

		// Encode each dirty page
		lockPgno := ltx.LockPgno(pageSize)
		for _, pgno := range pgnos {
			if pgno == lockPgno {
				continue // Skip lock page
			}

			// Read page data from buffer file
			bufferOff := dirtyOffsets[pgno]
			data := make([]byte, pageSize)
			if _, err = bufferFile.ReadAt(data, bufferOff); err != nil {
				err = fmt.Errorf("read page %d from buffer: %w", pgno, err)
				return
			}

			offset := enc.N()
			if err = enc.EncodePage(ltx.PageHeader{Pgno: pgno}, data); err != nil {
				err = fmt.Errorf("encode page %d: %w", pgno, err)
				return
			}
			index[pgno] = ltx.PageIndexElem{
				Level:   0,
				MinTXID: pendingTXID,
				MaxTXID: pendingTXID,
				Offset:  offset,
				Size:    enc.N() - offset,
			}
		}

		// Close encoder (writes trailer and page index)
		if err = enc.Close(); err != nil {
			err = fmt.Errorf("close encoder: %w", err)
			return
		}
	}()

	return pr, resultCh
}

// initWriteBuffer initializes the write buffer file for durability.
// Any existing buffer content is discarded since unsync'd changes are lost on restart.
// This function acquires f.mu internally.
func (f *VFSFile) initWriteBuffer() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.initWriteBufferWithLock()
}

// initWriteBufferWithLock initializes the write buffer file for durability.
// Any existing buffer content is discarded since unsync'd changes are lost on restart.
// Caller must hold f.mu.
func (f *VFSFile) initWriteBufferWithLock() error {
	// Ensure parent directory exists
	if err := os.MkdirAll(filepath.Dir(f.bufferPath), 0755); err != nil {
		return fmt.Errorf("create buffer directory: %w", err)
	}

	// Open or create buffer file, truncating any existing content
	file, err := os.OpenFile(f.bufferPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return fmt.Errorf("open buffer file: %w", err)
	}
	f.bufferFile = file
	f.bufferNextOff = 0
	f.bufferFreeOffs = nil

	return nil
}

// writeToBuffer writes a dirty page to the write buffer for durability.
// If the page already exists in dirty, it overwrites at the same offset.
// Otherwise, it reuses a freed offset if available or appends to the end.
// Must be called with f.mu held.
func (f *VFSFile) writeToBuffer(dirty map[uint32]int64, pgno uint32, data []byte) error {
	writeOffset, exists := dirty[pgno]
	var poppedFree bool
	if !exists {
		if n := len(f.bufferFreeOffs); n > 0 {
			writeOffset = f.bufferFreeOffs[n-1]
			poppedFree = true
		} else {
			writeOffset = f.bufferNextOff
		}
	}

	// Write page data (no header, just raw page data)
	if _, err := f.bufferFile.WriteAt(data, writeOffset); err != nil {
		return fmt.Errorf("write page to buffer: %w", err)
	}

	if !exists {
		if poppedFree {
			f.bufferFreeOffs = f.bufferFreeOffs[:len(f.bufferFreeOffs)-1]
			if f.inTransaction {
				f.txnFreeOffs = append(f.txnFreeOffs, writeOffset)
			}
		} else {
			f.bufferNextOff += int64(len(data))
		}
	}

	// Update dirty map with offset
	dirty[pgno] = writeOffset

	return nil
}

// clearWriteBuffer clears and resets the write buffer after successful sync.
func (f *VFSFile) clearWriteBuffer() error {
	// Truncate file to zero
	if err := f.bufferFile.Truncate(0); err != nil {
		return fmt.Errorf("truncate buffer: %w", err)
	}

	// Reset next write offset and free list
	f.bufferNextOff = 0
	f.bufferFreeOffs = nil

	return nil
}

func (f *VFSFile) FileSize() (size int64, err error) {
	pageSize, err := f.pageSizeBytes()
	if err != nil {
		return 0, err
	}

	f.mu.Lock()
	pages := f.commit
	if f.inTransaction {
		pages = f.txnCommit
	}
	f.mu.Unlock()

	size = int64(pages) * int64(pageSize)
	f.logger.Debug("file size", "size", size)
	return size, nil
}

func (f *VFSFile) Lock(elock sqlite3vfs.LockType) error {
	f.logger.Debug("locking file", "lock", elock)

	f.mu.Lock()
	defer f.mu.Unlock()

	if elock < f.lockType {
		return fmt.Errorf("invalid lock downgrade: current=%s target=%s", f.lockType, elock)
	}

	if elock >= sqlite3vfs.LockReserved {
		// Wait for any disable operation to complete before allowing RESERVED lock.
		// This prevents new write transactions from starting during disable.
		for f.disabling {
			f.logger.Debug("waiting for disable to complete before acquiring RESERVED lock")
			f.cond.Wait()
		}

		// Reject write-intent locks when writes are disabled. Since we always
		// report OpenReadWrite to SQLite (to support cold enable), SQLite may
		// attempt write transactions even when writes are logically disabled.
		if !f.writeEnabled {
			return sqlite3vfs.ReadOnlyError
		}
	}

	if f.writeEnabled && elock >= sqlite3vfs.LockReserved && !f.inTransaction {
		// Reject a write upgrade when a newer remote TXID is deferred behind a
		// pinned SHARED snapshot so a writer cannot encode against a stale
		// index or pre-shrink commit size. Same-TXID compaction repoints do not
		// mark the logical snapshot stale and still permit RESERVED.
		if f.pendingStale || f.pendingCommit > 0 || f.pendingShrinkCommit > 0 {
			return sqlite3vfs.BusyError
		}
		if f.vfs != nil {
			f.vfs.writeMu.Lock()
			if f.vfs.writeFile != nil && f.vfs.writeFile != f {
				f.vfs.writeMu.Unlock()
				return sqlite3vfs.BusyError
			}
			f.vfs.writeFile = f
			if lastSyncedTXID := f.vfs.lastSyncedTXID[f.replicaURL]; lastSyncedTXID > f.expectedTXID && len(f.dirty) == 0 {
				f.expectedTXID = lastSyncedTXID
				f.pendingTXID = lastSyncedTXID + 1
				f.pos = ltx.Pos{TXID: f.expectedTXID}
			}
			f.vfs.writeMu.Unlock()
		}
		f.inTransaction = true
		f.txnDirty = nil
		f.txnCommit = f.commit
		f.txnMinCommit = f.commit
		f.txnBufferOff = f.bufferNextOff
		f.txnFreeOffs = nil
		f.txnFailed = false
		f.logger.Debug("transaction started", "expectedTXID", f.expectedTXID)
	}

	if f.lockType == sqlite3vfs.LockNone && elock >= sqlite3vfs.LockShared && f.hydrator != nil && f.hydrator.Complete() {
		if f.hydrator.applyMu.TryRLock() {
			if f.hydrator.Complete() {
				f.hydrator.beginSnapshot(f.commit)
			}
			f.hydrator.applyMu.RUnlock()
		}
	}
	f.lockType = elock
	return nil
}

func (f *VFSFile) Unlock(elock sqlite3vfs.LockType) error {
	f.logger.Debug("unlocking file", "lock", elock)

	f.mu.Lock()
	defer f.mu.Unlock()

	if elock != sqlite3vfs.LockShared && elock != sqlite3vfs.LockNone {
		return fmt.Errorf("invalid unlock target: %s", elock)
	}

	var txnErr error
	if f.writeEnabled && f.inTransaction && elock < sqlite3vfs.LockReserved {
		if f.txnFailed || elock == sqlite3vfs.LockNone {
			f.logger.Debug("discarding failed transaction dirty pages", "txnDirtyPages", len(f.txnDirty), "committedDirtyPages", len(f.dirty), "elock", elock)
			f.bufferNextOff = f.txnBufferOff
			f.bufferFreeOffs = append(f.bufferFreeOffs, f.txnFreeOffs...)
		} else {
			if f.txnMinCommit < f.commit {
				txnErr = f.applyTruncateWithLock(f.txnMinCommit, f.txnCommit)
			} else {
				f.commit = f.txnCommit
			}
			if len(f.txnDirty) > 0 {
				if f.dirty == nil {
					f.dirty = make(map[uint32]int64, len(f.txnDirty))
				}
				for pgno, off := range f.txnDirty {
					if prevOff, existed := f.dirty[pgno]; existed {
						f.bufferFreeOffs = append(f.bufferFreeOffs, prevOff)
					}
					f.dirty[pgno] = off
				}
			}
		}
		f.inTransaction = false
		f.txnDirty = nil
		f.txnFreeOffs = nil
		if f.vfs != nil {
			f.vfs.writeMu.Lock()
			if f.vfs.writeFile == f {
				f.vfs.writeFile = nil
			}
			f.vfs.writeMu.Unlock()
		}
		f.logger.Debug("transaction ended", "dirtyPages", len(f.dirty))
		f.cond.Broadcast() // Wake up SetWriteEnabledWithTimeout if waiting
	}

	f.lockType = elock
	if elock != sqlite3vfs.LockNone {
		return txnErr
	}

	hydrationErr := txnErr
	if f.hydrator != nil {
		hydrationErr = errors.Join(hydrationErr, f.hydrator.endSnapshot())
	}

	// Copy pending index to main index and invalidate affected pages in cache.
	if f.pendingCommit > 0 {
		if len(f.dirty) == 0 {
			f.commit = f.pendingCommit
		}
		f.pendingCommit = 0
	}
	if f.pendingReplace {
		// Replace entire index
		count := len(f.index)
		f.index = f.pending
		f.logger.Debug("cache invalidated all pages", "count", count)
		// Invalidate entire cache since we replaced the index
		f.cache.Purge()
		if f.hydrator != nil && (f.hydrator.Complete() || f.hydrationReady) && f.commit > 0 {
			if err := f.hydrator.finalizeDeferredTruncate(int64(f.commit) * int64(f.pageSize)); err != nil {
				f.hydrationReady = false
				f.hydrator.fail(err)
				hydrationErr = errors.Join(hydrationErr, fmt.Errorf("truncate hydration file: %w", err))
			}
		}
	} else if f.pendingShrinkCommit > 0 || len(f.pending) > 0 {
		if f.pendingShrinkCommit > 0 {
			prunePageIndexAndCache(f.index, f.cache, f.pendingShrinkCommit)
		}
		// Merge pending into index
		count := len(f.pending)
		mergePageIndexes(f.index, nil, f.pending, nil)
		for k := range f.pending {
			f.cache.Remove(k)
		}
		f.logger.Debug("cache invalidated pages", "count", count)
		if f.pendingShrinkCommit > 0 && f.hydrator != nil && (f.hydrator.Complete() || f.hydrationReady) && f.commit > 0 {
			if err := f.hydrator.finalizeDeferredTruncate(int64(f.commit) * int64(f.pageSize)); err != nil {
				f.hydrationReady = false
				f.hydrator.fail(err)
				hydrationErr = errors.Join(hydrationErr, fmt.Errorf("truncate hydration file: %w", err))
			}
		}
	}
	f.pending = make(map[uint32]ltx.PageIndexElem)
	f.pendingReplace = false
	f.pendingStale = false
	f.pendingShrinkCommit = 0

	if f.hydrationReady {
		f.hydrationReady = false
		f.hydrator.SetComplete()
	}

	return hydrationErr
}

func (f *VFSFile) CheckReservedLock() (bool, error) {
	f.logger.Debug("checking reserved lock")
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lockType >= sqlite3vfs.LockReserved {
		return true, nil
	}
	if f.vfs != nil {
		f.vfs.writeMu.Lock()
		held := f.vfs.writeFile != nil
		f.vfs.writeMu.Unlock()
		return held, nil
	}
	return false, nil
}

func (f *VFSFile) SectorSize() int64 {
	f.logger.Debug("sector size")
	return 0
}

func (f *VFSFile) DeviceCharacteristics() sqlite3vfs.DeviceCharacteristic {
	f.logger.Debug("device characteristics")
	return 0
}

// parseTimeValue parses a timestamp string, trying RFC3339 first, then relative expressions.
func parseTimeValue(value string) (time.Time, error) {
	// Try RFC3339Nano first (existing behavior)
	if t, err := time.Parse(time.RFC3339Nano, value); err == nil {
		return t, nil
	}

	// Try RFC3339 (without nanoseconds)
	if t, err := time.Parse(time.RFC3339, value); err == nil {
		return t, nil
	}

	// Fall back to dateparser for relative expressions
	cfg := &dateparser.Configuration{
		CurrentTime: time.Now().UTC(),
	}
	result, err := dateparser.Parse(cfg, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid timestamp (expected RFC3339 or relative time like '5 minutes ago'): %s", value)
	}
	if result.Time.IsZero() {
		return time.Time{}, fmt.Errorf("could not parse time: %s", value)
	}
	return result.Time.UTC(), nil
}

// FileControl handles file control operations, specifically PRAGMA commands for time travel.
func (f *VFSFile) FileControl(op int, pragmaName string, pragmaValue *string) (*string, error) {
	const SQLITE_FCNTL_PRAGMA = 14

	if op != SQLITE_FCNTL_PRAGMA {
		return nil, fmt.Errorf("unsupported file control op: %d", op)
	}

	name := strings.ToLower(pragmaName)

	f.logger.Debug("file control", "pragma", name, "value", pragmaValue)

	switch name {
	case "litestream_txid":
		if pragmaValue != nil {
			return nil, fmt.Errorf("litestream_txid is read-only")
		}
		txid := f.Pos().TXID
		result := txid.String()
		return &result, nil

	case "litestream_lag":
		if pragmaValue != nil {
			return nil, fmt.Errorf("litestream_lag is read-only")
		}
		lastPoll := f.LastPollSuccess()
		if lastPoll.IsZero() {
			result := "-1" // Never polled successfully
			return &result, nil
		}
		lag := int64(time.Since(lastPoll).Seconds())
		result := strconv.FormatInt(lag, 10)
		return &result, nil

	case "litestream_time":
		if pragmaValue == nil {
			result := f.currentTimeString()
			return &result, nil
		}

		if strings.EqualFold(*pragmaValue, "latest") {
			if err := f.ResetTime(context.Background()); err != nil {
				return nil, err
			}
			return nil, nil
		}

		t, err := parseTimeValue(*pragmaValue)
		if err != nil {
			return nil, err
		}
		if err := f.SetTargetTime(context.Background(), t); err != nil {
			return nil, err
		}
		return nil, nil

	case "litestream_hydration_progress":
		if pragmaValue != nil {
			return nil, fmt.Errorf("litestream_hydration_progress is read-only")
		}
		if f.hydrator == nil {
			result := "0"
			return &result, nil
		}
		pct := f.hydrator.Status().Pct() * 100
		result := strconv.FormatFloat(pct, 'f', 1, 64)
		return &result, nil

	case "litestream_hydration_file":
		if pragmaValue != nil {
			return nil, fmt.Errorf("litestream_hydration_file is read-only")
		}
		result := f.hydrationPath
		return &result, nil

	case "litestream_write_enabled":
		if pragmaValue == nil {
			// READ mode - return current state
			f.mu.Lock()
			enabled := f.writeEnabled
			f.mu.Unlock()
			if enabled {
				result := "1"
				return &result, nil
			}
			result := "0"
			return &result, nil
		}
		// WRITE mode - enable or disable
		switch strings.ToLower(*pragmaValue) {
		case "0", "false", "off":
			if err := f.SetWriteEnabled(false); err != nil {
				return nil, err
			}
			return nil, nil
		case "1", "true", "on":
			if err := f.SetWriteEnabled(true); err != nil {
				return nil, err
			}
			return nil, nil
		default:
			return nil, fmt.Errorf("invalid value for litestream_write_enabled: %s (use 0 or 1)", *pragmaValue)
		}

	case "locking_mode":
		if pragmaValue != nil && strings.EqualFold(*pragmaValue, "exclusive") {
			f.mu.Lock()
			writeEnabled := f.writeEnabled
			f.mu.Unlock()
			if writeEnabled {
				return nil, fmt.Errorf("locking_mode=EXCLUSIVE is not supported on writable VFS connections")
			}
		}
		return nil, sqlite3vfs.NotFoundError

	default:
		return nil, sqlite3vfs.NotFoundError
	}
}

// currentTimeString returns the current target time as a string.
func (f *VFSFile) currentTimeString() string {
	if t := f.TargetTime(); t != nil {
		return t.Format(time.RFC3339Nano)
	}
	if t := f.LatestLTXTime(); !t.IsZero() {
		return t.Format(time.RFC3339Nano)
	}
	return "latest" // Fallback if no LTX files loaded
}

func isRetryablePageError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	// Some remote clients wrap EOF in custom errors so we fall back to string matching.
	if strings.Contains(err.Error(), "unexpected EOF") {
		return true
	}
	if errors.Is(err, os.ErrNotExist) {
		return true
	}
	return false
}

func (f *VFSFile) monitorReplicaClient(ctx context.Context) {
	ticker := time.NewTicker(f.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if f.hasTargetTime() {
				continue
			}
			if err := f.pollReplicaClient(ctx); err != nil {
				// Don't log context cancellation errors during shutdown
				if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
					f.logger.Error("cannot fetch new ltx files", "error", err)
				}
			} else {
				// Track successful poll time
				f.mu.Lock()
				f.lastPollSuccess = time.Now()
				f.mu.Unlock()
			}
		}
	}
}

// pollReplicaClient fetches new LTX files from the replica client and updates
// the page index & the current position.
func (f *VFSFile) pollReplicaClient(ctx context.Context) error {
	f.mu.Lock()
	pos := f.pos
	baseCommit := f.remoteCommit
	maxTXID1Snapshot := f.maxTXID1
	maxTXID1AnchoredSnapshot := f.maxTXID1Anchored
	maxTXID1CoveredSnapshot := f.maxTXID1Covered
	f.mu.Unlock()

	f.logger.Debug("polling replica client", "txid", pos.TXID.String())
	combined := make(map[uint32]ltx.PageIndexElem)
	newCommit := baseCommit
	replaceIndex := false

	var snapshotInfo *ltx.FileInfo
	level0, err := f.pollLevel(ctx, 0, pos.TXID, baseCommit, true, 0)
	if err != nil {
		return fmt.Errorf("poll L0: %w", err)
	}
	level1, err := f.pollLevel(ctx, 1, maxTXID1Snapshot, level0.commit, maxTXID1AnchoredSnapshot, maxTXID1CoveredSnapshot)
	gapErr, ok := errors.AsType[*pollGapError](err)
	if err != nil && !ok {
		return fmt.Errorf("poll L1: %w", err)
	}
	coveredTXID := max(pos.TXID, level0.maxTXID)
	if gapErr != nil && coveredTXID > level1.maxTXID {
		level1, err = f.pollLevel(ctx, 1, coveredTXID, level0.commit, false, coveredTXID)
		gapErr, ok = errors.AsType[*pollGapError](err)
		if err != nil && !ok {
			return fmt.Errorf("poll L1: %w", err)
		}
	}
	f.mu.Lock()
	checkSnapshot := gapErr != nil || (max(level0.maxTXID, level1.maxTXID) <= pos.TXID && !time.Now().Before(f.nextIdleSnapshotCheck))
	if checkSnapshot {
		f.nextIdleSnapshotCheck = time.Now().Add(idleSnapshotInterval)
	}
	f.mu.Unlock()
	if checkSnapshot {
		snapshot, snapshotErr := NewCompactor(f.client, f.logger).MaxLTXFileInfo(ctx, SnapshotLevel)
		if snapshotErr != nil {
			return fmt.Errorf("snapshot baseline: %w", snapshotErr)
		}
		if snapshot.MaxTXID > coveredTXID {
			idx, snapshotErr := FetchPageIndex(ctx, f.client, &snapshot)
			if snapshotErr != nil {
				return fmt.Errorf("snapshot page index: %w", snapshotErr)
			}
			hdr, snapshotErr := FetchLTXHeader(ctx, f.client, &snapshot)
			if snapshotErr != nil {
				return fmt.Errorf("snapshot header: %w", snapshotErr)
			}
			if hdr.Commit == 0 {
				return fmt.Errorf("unsupported zero-page ltx deletion: level=%d txid=%s-%s", snapshot.Level, snapshot.MinTXID, snapshot.MaxTXID)
			}
			level0, err = f.pollLevel(ctx, 0, snapshot.MaxTXID, hdr.Commit, true, 0)
			if err != nil {
				return fmt.Errorf("poll L0 after snapshot: %w", err)
			}
			level1, err = f.pollLevel(ctx, 1, level0.maxTXID, level0.commit, false, level0.maxTXID)
			level0.createdAt = latestTime(level0.createdAt, snapshot.CreatedAt)
			level1.createdAt = latestTime(level1.createdAt, snapshot.CreatedAt)
			infoCopy := snapshot
			snapshotInfo = &infoCopy
			combined = idx
			newCommit = hdr.Commit
			replaceIndex = true
		}
	}
	if err != nil {
		return fmt.Errorf("poll L1: %w", err)
	}

	var shrinkCommit uint32
	if level0.replaceIndex {
		replaceIndex = true
		shrinkCommit = 0
		newCommit = level0.commit
		combined = make(map[uint32]ltx.PageIndexElem)
	} else {
		if level0.shrinkCommit > 0 {
			prunePageIndex(combined, level0.shrinkCommit)
			shrinkCommit = minNonZeroCommit(shrinkCommit, level0.shrinkCommit)
			newCommit = level0.commit
		} else if len(level0.index) > 0 && level0.commit > newCommit {
			newCommit = level0.commit
		}
	}
	mergePageIndexes(combined, nil, level0.index, nil)
	if level1.replaceIndex && level1.maxTXID >= level0.maxTXID {
		replaceIndex = true
		shrinkCommit = 0
		newCommit = level1.commit
		combined = make(map[uint32]ltx.PageIndexElem)
		mergePageIndexes(combined, nil, level1.index, nil)
	} else if !replaceIndex || level1.maxTXID >= level0.maxTXID {
		if len(level1.shrinks) > 0 {
			pruneInvalidatedByShrinks(combined, level1.shrinks)
			if level1.maxTXID >= level0.maxTXID {
				shrinkCommit = minNonZeroCommit(shrinkCommit, level1.shrinkCommit)
			}
		}
		if len(level0.shrinks) > 0 {
			pruneInvalidatedByShrinks(level1.index, level0.shrinks)
		}
		if level1.maxTXID < level0.maxTXID && newCommit > 0 {
			prunePageIndex(level1.index, newCommit)
		}
		mergePageIndexes(combined, nil, level1.index, nil)
		if level1.maxTXID >= level0.maxTXID && (level1.shrinkCommit > 0 || level1.commit > newCommit) {
			newCommit = level1.commit
		}
	}
	if newCommit > 0 {
		prunePageIndex(combined, newCommit)
	}

	// Send updates to a pending list if there are active readers.
	f.mu.Lock()

	if f.pos != pos {
		f.mu.Unlock()
		return nil
	}

	if f.targetTime != nil {
		// Skip applying updates while time travel is active to avoid
		// overwriting the historical snapshot state.
		f.mu.Unlock()
		return nil
	}

	newTXID := max(level0.maxTXID, level1.maxTXID)
	advanced := newTXID > pos.TXID

	// Preserve an unsynced local truncation against older L1 repoints.
	if f.writeEnabled && !advanced && f.commit < newCommit {
		prunePageIndex(combined, f.commit)
	}

	// Apply updates and invalidate cache entries for updated pages
	invalidateN := 0
	target := f.index
	var baseline map[uint32]ltx.PageIndexElem
	targetIsMain := true
	if f.lockType >= sqlite3vfs.LockShared {
		target = f.pending
		if !f.pendingReplace {
			baseline = f.index
		}
		targetIsMain = false
	} else {
		f.pendingReplace = false
		f.pendingStale = false
		f.pendingCommit = 0
		f.pendingShrinkCommit = 0
	}
	if replaceIndex {
		if f.lockType < sqlite3vfs.LockShared {
			f.index = make(map[uint32]ltx.PageIndexElem)
			target = f.index
			baseline = nil
			targetIsMain = true
			f.pendingReplace = false
			f.pendingStale = false
			f.pendingCommit = 0
			f.pendingShrinkCommit = 0
		} else {
			f.pending = make(map[uint32]ltx.PageIndexElem)
			target = f.pending
			baseline = nil
			targetIsMain = false
			f.pendingReplace = true
			f.pendingShrinkCommit = 0
		}
	} else if shrinkCommit > 0 {
		if targetIsMain {
			invalidateN += prunePageIndexAndCache(f.index, f.cache, shrinkCommit)
		} else {
			prunePageIndex(f.pending, shrinkCommit)
			if !f.pendingReplace {
				f.pendingShrinkCommit = minNonZeroCommit(f.pendingShrinkCommit, shrinkCommit)
			}
		}
	}
	applied := make(map[uint32]ltx.PageIndexElem)
	mergePageIndexes(target, baseline, combined, applied)
	if replaceIndex && targetIsMain {
		f.cache.Purge()
		invalidateN = len(applied)
	} else {
		for k := range applied {
			// Invalidate cache if we're updating the main index
			if targetIsMain {
				f.cache.Remove(k)
				invalidateN++
			}
		}
	}

	if invalidateN > 0 {
		f.logger.Debug("cache invalidated pages due to new ltx files", "count", invalidateN)
	}

	f.pos.TXID = newTXID
	if advanced && !targetIsMain {
		f.pendingStale = true
	}
	if advanced && (replaceIndex || shrinkCommit > 0 || len(combined) > 0) {
		if targetIsMain {
			if len(f.dirty) == 0 && (replaceIndex || shrinkCommit > 0 || newCommit > f.commit) {
				f.commit = newCommit
			}
		} else {
			f.pendingCommit = newCommit
		}
		f.remoteCommit = newCommit
	}

	if level0.maxTXID > level1.maxTXID {
		f.latestLTXTime = latestTime(f.latestLTXTime, level0.createdAt)
	} else {
		f.latestLTXTime = latestTime(f.latestLTXTime, level1.createdAt)
	}

	if f.pos.TXID > pos.TXID || level1.maxTXID > maxTXID1Snapshot {
		f.nextIdleSnapshotCheck = time.Time{}
	}
	f.maxTXID1 = level1.maxTXID
	f.maxTXID1Anchored = level1.anchored
	f.maxTXID1Covered = level1.coveredTXID
	f.logger.Debug("txid updated", "txid", f.pos.TXID.String(), "maxTXID1", f.maxTXID1.String())

	hydrator := f.hydrator
	hydratorActive := hydrator != nil && (hydrator.Complete() || f.hydrationReady)
	var truncateSize int64
	if hydratorActive && (replaceIndex || shrinkCommit > 0) && targetIsMain && newCommit > 0 {
		truncateSize = int64(newCommit) * int64(f.pageSize)
	}
	deferredTruncate := !targetIsMain && (f.pendingReplace || f.pendingShrinkCommit > 0)
	advanceHydratorTXID := advanced && (!f.writeEnabled || len(f.dirty) == 0)
	applyHydration := hydratorActive && (len(applied) > 0 || truncateSize > 0 || advanceHydratorTXID)
	if applyHydration {
		hydrator.applyMu.Lock()
	}
	f.mu.Unlock()

	if applyHydration {
		var applyErr error
		if advanceHydratorTXID && !replaceIndex {
			applyErr = hydrator.checkContinuity(pos.TXID)
		}
		if applyErr == nil && len(applied) > 0 {
			infos := make([]*ltx.FileInfo, 0, len(level0.infos)+len(level1.infos)+1)
			if snapshotInfo != nil {
				infos = append(infos, snapshotInfo)
			}
			infos = append(infos, level0.infos...)
			infos = append(infos, level1.infos...)
			applyErr = hydrator.applyUpdates(ctx, applied, infos)
		}
		var truncateErr error
		if applyErr == nil && truncateSize > 0 {
			truncateErr = hydrator.truncate(truncateSize)
		}
		if applyErr != nil {
			hydrator.fail(applyErr)
		} else if truncateErr != nil {
			hydrator.fail(truncateErr)
		} else if advanceHydratorTXID {
			hydrator.recordAppliedTXID(newTXID, deferredTruncate)
		}
		hydrator.applyMu.Unlock()
		if applyErr != nil {
			f.mu.Lock()
			f.hydrationReady = false
			f.mu.Unlock()
			return fmt.Errorf("apply hydration updates: %w", applyErr)
		}
		if truncateErr != nil {
			f.mu.Lock()
			f.hydrationReady = false
			f.mu.Unlock()
			return fmt.Errorf("truncate hydration file: %w", truncateErr)
		}
	}

	return nil
}

func latestTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

type pollGapError struct {
	level   int
	current ltx.TXID
	next    ltx.FileInfo
}

func (e *pollGapError) Error() string {
	return fmt.Sprintf("non-contiguous ltx file: level=%d, current=%s, next=%s-%s", e.level, e.current, e.next.MinTXID, e.next.MaxTXID)
}

type commitShrink struct {
	txid   ltx.TXID
	commit uint32
}

type pollLevelResult struct {
	maxTXID      ltx.TXID
	index        map[uint32]ltx.PageIndexElem
	infos        []*ltx.FileInfo
	commit       uint32
	replaceIndex bool
	shrinkCommit uint32
	shrinks      []commitShrink
	anchored     bool
	coveredTXID  ltx.TXID
	// createdAt is the CreatedAt of the newest LTX file applied; zero if none.
	createdAt time.Time
}

func pruneInvalidatedByShrinks(index map[uint32]ltx.PageIndexElem, shrinks []commitShrink) {
	for pgno, elem := range index {
		for _, s := range shrinks {
			if pgno > s.commit && elem.MaxTXID <= s.txid {
				delete(index, pgno)
				break
			}
		}
	}
}

func prunePageIndex(index map[uint32]ltx.PageIndexElem, maxPgno uint32) {
	for pgno := range index {
		if pgno > maxPgno {
			delete(index, pgno)
		}
	}
}

func prunePageIndexAndCache(index map[uint32]ltx.PageIndexElem, cache *lru.Cache[uint32, []byte], maxPgno uint32) int {
	pruned := 0
	for pgno := range index {
		if pgno > maxPgno {
			delete(index, pgno)
			if cache != nil {
				cache.Remove(pgno)
			}
			pruned++
		}
	}
	return pruned
}

func minNonZeroCommit(a, b uint32) uint32 {
	if a == 0 {
		return b
	}
	if b == 0 || a < b {
		return a
	}
	return b
}

// pollLevel fetches LTX files for a specific level and returns the highest TXID seen,
// any index updates, the latest commit value, and if the index should be replaced.
func (f *VFSFile) pollLevel(ctx context.Context, level int, prevMaxTXID ltx.TXID, baseCommit uint32, anchored bool, coveredTXID ltx.TXID) (pollLevelResult, error) {
	result := pollLevelResult{
		maxTXID:     prevMaxTXID,
		index:       make(map[uint32]ltx.PageIndexElem),
		commit:      baseCommit,
		anchored:    anchored,
		coveredTXID: coveredTXID,
	}
	lastCommit := baseCommit

	poll := func(seek ltx.TXID) (*ltx.FileInfo, bool, error) {
		itr, err := f.client.LTXFiles(ctx, level, seek, false)
		if err != nil {
			return nil, false, fmt.Errorf("ltx files: %w", err)
		}
		defer func() { _ = itr.Close() }()

		applied := false
		for itr.Next() {
			info := itr.Item()
			if level >= 1 && !result.anchored && info.MaxTXID < result.maxTXID {
				if info.MaxTXID <= result.coveredTXID {
					continue
				}
				idx, err := FetchPageIndex(ctx, f.client, info)
				if err != nil {
					return nil, applied, fmt.Errorf("fetch page index: %w", err)
				}
				if result.commit > 0 {
					prunePageIndex(idx, result.commit)
				}
				mergePageIndexes(result.index, nil, idx, nil)
				infoCopy := *info
				result.infos = append(result.infos, &infoCopy)
				result.coveredTXID = info.MaxTXID
				applied = true
				continue
			}
			sameUnanchoredBoundary := level >= 1 && !result.anchored && info.MaxTXID == result.maxTXID
			if info.MaxTXID <= result.maxTXID && !sameUnanchoredBoundary {
				continue
			}

			if !sameUnanchoredBoundary {
				nextTXID := result.maxTXID + 1
				if info.MinTXID > nextTXID {
					gap := *info
					return &gap, applied, nil
				}
			}

			f.logger.Debug("new ltx file", "ltx_level", info.Level, "min", info.MinTXID, "max", info.MaxTXID)

			idx, err := FetchPageIndex(ctx, f.client, info)
			if err != nil {
				return nil, applied, fmt.Errorf("fetch page index: %w", err)
			}
			hdr, err := FetchLTXHeader(ctx, f.client, info)
			if err != nil {
				return nil, applied, fmt.Errorf("fetch header: %w", err)
			}
			if hdr.Commit == 0 {
				return nil, applied, fmt.Errorf("unsupported zero-page ltx deletion: level=%d txid=%s-%s", info.Level, info.MinTXID, info.MaxTXID)
			}

			if hdr.IsSnapshot() {
				result.replaceIndex = true
				result.shrinkCommit = 0
				result.shrinks = nil
				result.index = make(map[uint32]ltx.PageIndexElem)
				result.infos = nil
			} else if hdr.Commit < lastCommit {
				prunePageIndex(result.index, hdr.Commit)
				result.shrinks = append(result.shrinks, commitShrink{txid: info.MaxTXID, commit: hdr.Commit})
				if !result.replaceIndex {
					result.shrinkCommit = minNonZeroCommit(result.shrinkCommit, hdr.Commit)
				}
			}
			lastCommit = hdr.Commit
			result.commit = hdr.Commit

			for k, v := range idx {
				f.logger.Debug("adding new page index", "page", k, "elem", v)
			}
			mergePageIndexes(result.index, nil, idx, nil)
			infoCopy := *info
			result.infos = append(result.infos, &infoCopy)
			result.maxTXID = info.MaxTXID
			result.createdAt = info.CreatedAt
			if level >= 1 {
				result.anchored = true
				result.coveredTXID = info.MaxTXID
			}
			applied = true
		}
		if err := itr.Err(); err != nil {
			return nil, applied, fmt.Errorf("iterate ltx files: %w", err)
		}
		return nil, applied, nil
	}

	seek := prevMaxTXID + 1
	if level >= 1 && !anchored {
		seek = 0
	}
	gap, recovered, err := poll(seek)
	if err != nil {
		return result, err
	}
	if level == 0 {
		if gap != nil {
			f.logger.Warn("ltx gap detected at L0, deferring to higher levels", "expected", result.maxTXID+1, "next", gap.MinTXID)
		}
		return result, nil
	}
	if seek == 0 {
		if gap != nil {
			return result, &pollGapError{level: level, current: result.maxTXID, next: *gap}
		}
		if !recovered {
			return result, nil
		}
		gap, _, err = poll(result.maxTXID + 1)
		if err != nil {
			return result, err
		}
		if gap != nil {
			return result, &pollGapError{level: level, current: result.maxTXID, next: *gap}
		}
		return result, nil
	}
	if gap == nil && result.anchored {
		return result, nil
	}

	normalGap := gap
	gap, recovered, err = poll(0)
	if err != nil {
		return result, err
	}
	if gap != nil {
		return result, &pollGapError{level: level, current: result.maxTXID, next: *gap}
	}
	if !recovered {
		if normalGap != nil {
			return result, &pollGapError{level: level, current: result.maxTXID, next: *normalGap}
		}
		return result, nil
	}

	gap, _, err = poll(result.maxTXID + 1)
	if err != nil {
		return result, err
	}
	if gap != nil {
		return result, &pollGapError{level: level, current: result.maxTXID, next: *gap}
	}

	return result, nil
}

func (f *VFSFile) pageSizeBytes() (uint32, error) {
	f.mu.Lock()
	pageSize := f.pageSize
	f.mu.Unlock()
	if pageSize == 0 {
		f.logger.Debug("page size not initialized", "pageSize", 0)
		return 0, &DBNotReadyError{Reason: "page size not initialized"}
	}
	return pageSize, nil
}

func detectPageSizeFromInfos(ctx context.Context, client ReplicaClient, infos []*ltx.FileInfo) (uint32, error) {
	var lastErr error
	for _, info := range slices.Backward(infos) {
		pageSize, err := readPageSizeFromInfo(ctx, client, info)
		if err != nil {
			lastErr = err
			continue
		}
		if !isSupportedPageSize(pageSize) {
			return 0, fmt.Errorf("unsupported page size: %d", pageSize)
		}
		return pageSize, nil
	}
	if lastErr != nil {
		return 0, fmt.Errorf("read ltx header: %w", lastErr)
	}
	return 0, fmt.Errorf("no ltx file available to determine page size")
}

func readPageSizeFromInfo(ctx context.Context, client ReplicaClient, info *ltx.FileInfo) (uint32, error) {
	rc, err := client.OpenLTXFile(ctx, info.Level, info.MinTXID, info.MaxTXID, 0, ltx.HeaderSize)
	if err != nil {
		return 0, fmt.Errorf("open ltx file: %w", err)
	}
	defer rc.Close()
	dec := ltx.NewDecoder(rc)
	if err := dec.DecodeHeader(); err != nil {
		return 0, fmt.Errorf("decode ltx header: %w", err)
	}
	return dec.Header().PageSize, nil
}

func isSupportedPageSize(pageSize uint32) bool {
	switch pageSize {
	case 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536:
		return true
	default:
		return false
	}
}

func (f *VFSFile) waitForRestorePlan() ([]*ltx.FileInfo, error) {
	// If write mode is enabled, don't wait - return immediately so we can
	// create a new database if no files exist.
	if f.writeEnabled {
		infos, err := CalcRestorePlan(f.ctx, f.client, 0, time.Time{}, f.logger)
		if err != nil {
			return nil, err
		}
		return infos, nil
	}

	// For read-only mode, wait for files to become available
	for {
		infos, err := CalcRestorePlan(f.ctx, f.client, 0, time.Time{}, f.logger)
		if err == nil {
			return infos, nil
		}
		if !errors.Is(err, ErrTxNotAvailable) {
			return nil, fmt.Errorf("cannot calc restore plan: %w", err)
		}

		f.logger.Debug("no backup files available yet, waiting", "interval", f.PollInterval)
		select {
		case <-time.After(f.PollInterval):
		case <-f.ctx.Done():
			return nil, fmt.Errorf("no backup files available: %w", f.ctx.Err())
		}
	}
}

// RegisterVFSConnection maps a SQLite connection handle to its VFS file ID.
func RegisterVFSConnection(dbPtr uintptr, fileID uint64) error {
	if _, ok := lookupVFSFile(fileID); !ok {
		return fmt.Errorf("vfs file not found: id=%d", fileID)
	}
	vfsConnectionMap.Store(dbPtr, fileID)
	return nil
}

// UnregisterVFSConnection removes a connection mapping.
func UnregisterVFSConnection(dbPtr uintptr) {
	vfsConnectionMap.Delete(dbPtr)
}

// SetVFSConnectionTime rebuilds the VFS index for a connection at a timestamp.
func SetVFSConnectionTime(dbPtr uintptr, timestamp string) error {
	file, err := vfsFileForConnection(dbPtr)
	if err != nil {
		return err
	}

	t, err := parseTimeValue(timestamp)
	if err != nil {
		return err
	}
	return file.SetTargetTime(context.Background(), t)
}

// ResetVFSConnectionTime rebuilds the VFS index to the latest state.
func ResetVFSConnectionTime(dbPtr uintptr) error {
	file, err := vfsFileForConnection(dbPtr)
	if err != nil {
		return err
	}
	return file.ResetTime(context.Background())
}

// GetVFSConnectionTime returns the current time for a connection.
func GetVFSConnectionTime(dbPtr uintptr) (string, error) {
	file, err := vfsFileForConnection(dbPtr)
	if err != nil {
		return "", err
	}
	return file.currentTimeString(), nil
}

// GetVFSConnectionTXID returns the current transaction ID for a connection as a hex string.
func GetVFSConnectionTXID(dbPtr uintptr) (string, error) {
	file, err := vfsFileForConnection(dbPtr)
	if err != nil {
		return "", err
	}
	return file.Pos().TXID.String(), nil
}

// GetVFSConnectionLag returns seconds since last successful poll for a connection.
func GetVFSConnectionLag(dbPtr uintptr) (int64, error) {
	file, err := vfsFileForConnection(dbPtr)
	if err != nil {
		return 0, err
	}
	lastPoll := file.LastPollSuccess()
	if lastPoll.IsZero() {
		return -1, nil
	}
	return int64(time.Since(lastPoll).Seconds()), nil
}

func vfsFileForConnection(dbPtr uintptr) (*VFSFile, error) {
	v, ok := vfsConnectionMap.Load(dbPtr)
	if !ok {
		return nil, fmt.Errorf("connection not registered")
	}
	fileID, ok := v.(uint64)
	if !ok {
		return nil, fmt.Errorf("invalid connection mapping")
	}
	file, ok := lookupVFSFile(fileID)
	if !ok {
		return nil, fmt.Errorf("vfs file not found: id=%d", fileID)
	}
	return file, nil
}

func lookupVFSFile(fileID uint64) (*VFSFile, bool) {
	sqlite3vfsFileMux.Lock()
	defer sqlite3vfsFileMux.Unlock()

	file, ok := sqlite3vfsFileMap[fileID]
	if !ok {
		return nil, false
	}

	vfsFile, ok := file.(*VFSFile)
	return vfsFile, ok
}

// startCompactionMonitors starts background goroutines for compaction and snapshots.
func (f *VFSFile) startCompactionMonitors() {
	f.compactionCtx, f.compactionCancel = context.WithCancel(f.ctx)

	// Use configured levels or defaults
	levels := f.vfs.CompactionLevels
	if levels == nil {
		levels = DefaultCompactionLevels
	}

	// Start compaction monitors for each level
	for _, lvl := range levels {
		if lvl.Level == 0 {
			continue // L0 doesn't need compaction (source level)
		}
		f.compactionWg.Add(1)
		go func(level *CompactionLevel) {
			defer f.compactionWg.Done()
			f.monitorCompaction(f.compactionCtx, level)
		}(lvl)
	}

	// Start snapshot monitor if configured
	if f.vfs.SnapshotInterval > 0 {
		f.compactionWg.Go(func() {
			f.monitorSnapshots(f.compactionCtx)
		})
	}

	// Start L0 retention monitor if configured
	if f.vfs.L0Retention > 0 {
		f.compactionWg.Go(func() {
			f.monitorL0Retention(f.compactionCtx)
		})
	}

	f.logger.Info("compaction monitors started",
		"levels", len(levels),
		"snapshotInterval", f.vfs.SnapshotInterval,
		"l0Retention", f.vfs.L0Retention)
}

// Compact compacts source level files into the destination level.
// Returns ErrNoCompaction if there are no files to compact.
func (f *VFSFile) Compact(ctx context.Context, level int) (*ltx.FileInfo, error) {
	if f.compactor == nil {
		return nil, fmt.Errorf("compaction not enabled")
	}
	return f.compactor.Compact(ctx, level)
}

// Snapshot creates a full database snapshot from remote LTX files.
// Unlike DB.Snapshot(), this reads from remote rather than local WAL.
func (f *VFSFile) Snapshot(ctx context.Context) (*ltx.FileInfo, error) {
	if f.compactor == nil {
		return nil, fmt.Errorf("compaction not enabled")
	}

	f.mu.Lock()
	pageSize := f.pageSize
	commit := f.commit
	pos := f.pos
	pages := make(map[uint32]ltx.PageIndexElem, len(f.index))
	maps.Copy(pages, f.index)
	f.mu.Unlock()

	if pageSize == 0 {
		f.logger.Debug("snapshot skipped, page size not initialized", "pageSize", 0)
		return nil, &DBNotReadyError{Reason: "page size not initialized"}
	}

	// Sort page numbers for consistent output
	pgnos := make([]uint32, 0, len(pages))
	for pgno := range pages {
		pgnos = append(pgnos, pgno)
	}
	slices.Sort(pgnos)

	// Stream snapshot creation
	pr, pw := io.Pipe()
	go func() {
		enc, err := ltx.NewEncoder(pw)
		if err != nil {
			pw.CloseWithError(err)
			return
		}

		if err := enc.EncodeHeader(ltx.Header{
			Version:   ltx.Version,
			Flags:     ltx.HeaderFlagNoChecksum,
			PageSize:  pageSize,
			Commit:    commit,
			MinTXID:   1,
			MaxTXID:   pos.TXID,
			Timestamp: time.Now().UnixMilli(),
		}); err != nil {
			pw.CloseWithError(fmt.Errorf("encode header: %w", err))
			return
		}

		for _, pgno := range pgnos {
			elem := pages[pgno]
			_, data, err := FetchPage(ctx, f.client, elem.Level, elem.MinTXID, elem.MaxTXID, elem.Offset, elem.Size)
			if err != nil {
				pw.CloseWithError(fmt.Errorf("fetch page %d: %w", pgno, err))
				return
			}
			if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, data); err != nil {
				pw.CloseWithError(fmt.Errorf("encode page %d: %w", pgno, err))
				return
			}
		}

		if err := enc.Close(); err != nil {
			pw.CloseWithError(fmt.Errorf("close encoder: %w", err))
			return
		}
		pw.Close()
	}()

	return f.client.WriteLTXFile(ctx, SnapshotLevel, 1, pos.TXID, pr)
}

// monitorCompaction runs periodic compaction for a level.
func (f *VFSFile) monitorCompaction(ctx context.Context, lvl *CompactionLevel) {
	f.logger.Info("starting VFS compaction monitor", "ltx_level", lvl.Level, "interval", lvl.Interval)

	ticker := time.NewTicker(lvl.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			info, err := f.Compact(ctx, lvl.Level)
			if err != nil {
				if !errors.Is(err, ErrNoCompaction) &&
					!errors.Is(err, context.Canceled) &&
					!errors.Is(err, context.DeadlineExceeded) {
					f.logger.Error("compaction failed", "ltx_level", lvl.Level, "error", err)
				}
			} else {
				f.logger.Debug("compaction completed",
					"ltx_level", lvl.Level,
					"minTXID", info.MinTXID,
					"maxTXID", info.MaxTXID,
					"size", info.Size)
			}
		}
	}
}

// monitorSnapshots runs periodic snapshot creation.
func (f *VFSFile) monitorSnapshots(ctx context.Context) {
	f.logger.Info("starting VFS snapshot monitor", "interval", f.vfs.SnapshotInterval)

	ticker := time.NewTicker(f.vfs.SnapshotInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			info, err := f.Snapshot(ctx)
			if err != nil {
				// DBNotReadyError is already logged at debug level in Snapshot()
				if !errors.Is(err, context.Canceled) &&
					!errors.Is(err, context.DeadlineExceeded) &&
					!errors.Is(err, ErrDBNotReady) {
					f.logger.Error("snapshot failed", "error", err)
				}
			} else {
				f.logger.Debug("snapshot created",
					"maxTXID", info.MaxTXID,
					"size", info.Size)

				// Enforce snapshot retention after creating new snapshot
				if f.vfs.SnapshotRetention > 0 {
					if _, err := f.compactor.EnforceSnapshotRetention(ctx, f.vfs.SnapshotRetention); err != nil {
						f.logger.Error("snapshot retention failed", "error", err)
					}
				}
			}
		}
	}
}

// monitorL0Retention runs periodic L0 retention enforcement.
func (f *VFSFile) monitorL0Retention(ctx context.Context) {
	f.logger.Info("starting VFS L0 retention monitor", "retention", f.vfs.L0Retention)

	// Check more frequently than the retention period
	checkInterval := max(f.vfs.L0Retention/4, time.Minute)

	ticker := time.NewTicker(checkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := f.compactor.EnforceL0Retention(ctx, f.vfs.L0Retention); err != nil {
				if !errors.Is(err, context.Canceled) &&
					!errors.Is(err, context.DeadlineExceeded) {
					f.logger.Error("L0 retention enforcement failed", "error", err)
				}
			}
		}
	}
}
