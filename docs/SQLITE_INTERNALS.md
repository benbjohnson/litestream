# SQLite internals for Litestream

Read this alongside `db.go`, `wal_reader.go`, and the SQLite sources linked below. The production driver is `modernc.org/sqlite`; its version and the supported Go version are pinned in `go.mod`.

## Database, WAL, and shared memory

The database holds checkpointed pages. The WAL can hold both committed transactions and an incomplete tail. The `-shm` file contains the wal-index and coordination state. Copying only the database while a WAL is active can omit committed data. Do not unlink a live database's sidecars to recover disk space; inspect connection ownership and the recovery path first. See [SQLite WAL](https://sqlite.org/wal.html) and [file format](https://sqlite.org/fileformat.html#walformat).

```mermaid
flowchart LR
    Writer[Write transaction] -->|Append frames and commit record| WAL[WAL file]
    WAL -->|Checkpoint eligible committed pages| DB[Main database]
    Reader[Read transaction] -->|Fix snapshot at an end mark| View[Consistent page view]
    WAL -->|Latest page version within snapshot| View
    DB -->|Page absent from snapshot's WAL frames| View
```

The wal-index helps readers locate frames. A reader's end mark stays fixed for its transaction, so later commits do not change that reader's view. Checkpoints must preserve pages still needed by active readers. See [WAL concurrency](https://sqlite.org/wal.html#concurrency).

WAL headers are 32 bytes and frame headers are 24 bytes. A nonzero database-size field marks a commit frame. Stored multibyte header fields are big-endian; the WAL magic determines the byte order used to calculate checksums. Validating length alone is insufficient: check salts, checksum continuity, commit boundaries, and the readable end of the current generation. `WALReader.ReadFrame` validates salts and checksums and returns the commit field; `WALReader.PageMap` retains only committed frames within the readable boundary. See [WAL checksums](https://sqlite.org/fileformat.html#checksum_algorithm).

```text
Increasing file offsets
+------------------------+
| WAL header             | 32 bytes
+------------------------+
| Frame 1 header         | 24 bytes
| Frame 1 page data      | pageSize bytes
+------------------------+
| Frame 2 header         | 24 bytes
| Frame 2 page data      | pageSize bytes
+------------------------+
| ...                    |
+------------------------+
```

A WAL can restart without changing its allocated file length. `DB.Sync`, `verifyAndSyncWithExecutor`, and `detectFullCheckpoint` handle generation changes; a file-size-only polling example would miss them. Inspect the wal-index helpers and fallback behavior before treating shared-memory hints as authoritative.

The WAL header fields below are four bytes each, except the two eight-byte pairs. Offsets are from the start of the WAL. See [SQLite's WAL header layout](https://sqlite.org/fileformat.html#walformat) and `WALReader.readHeader`.

| Offset | Bytes | Field |
|--------|-------|-------|
| 0 | 4 | Magic, `0x377f0682` or `0x377f0683` |
| 4 | 4 | Format version, currently 3007000 |
| 8 | 4 | Database page size |
| 12 | 4 | Checkpoint sequence number |
| 16 | 8 | Two salts |
| 24 | 8 | Two checksum words over the first 24 bytes |

Each frame contains this 24-byte header followed by one page of data. Offsets are from the start of the frame header; see `WALReader.ReadFrame`.

| Offset | Bytes | Field |
|--------|-------|-------|
| 0 | 4 | Database page number |
| 4 | 4 | Database size in pages after commit, or zero for a non-commit frame |
| 8 | 8 | Salts matching the WAL header |
| 16 | 8 | Cumulative checksum words |

## Pages and the lock byte

SQLite page numbers start at one; supported page sizes are powers of two from 512 through 65536 bytes. The page containing byte `0x40000000` is reserved. Its number is `uint32(0x40000000/pageSize) + 1`, or 262145 for 4096-byte pages. Use `ltx.LockPgno(uint32(pageSize))` and skip that page during database iteration, LTX encoding, and compaction. See [database pages](https://sqlite.org/fileformat.html#pages) and [lock-byte page](https://sqlite.org/fileformat.html#the_lock_byte_page).

B-tree page headers describe only B-tree pages; they are not a universal header for freelist, overflow, or lock pages. Page one also begins with the database header. Tests for page iteration must include databases spanning the reserved page and supported page sizes; see `tests/integration/boundary_test.go`.

The following layout applies to [B-tree pages](https://sqlite.org/fileformat.html#b_tree_pages). The cell content area can contain freeblocks and fragments; it is not necessarily packed. Cell pointers are ordered by key, while cells need not appear in that physical order.

```text
Increasing offsets within a B-tree page
+------------------------+
| Database file header   | 100 bytes, page 1 only
+------------------------+
| B-tree page header     | 8 bytes (leaf), 12 bytes (interior)
+------------------------+
| Cell pointer array     | 2 bytes per cell
+------------------------+
| Unallocated space      |
+------------------------+
| Cell content area      | Cells placed toward the end of usable space
+------------------------+
| Reserved region        | Size from database header; usually zero
+------------------------+
```

## Transactions and Litestream's read lock

`DB.acquireReadLock` begins a long-lived transaction and reads `_litestream_seq` to establish the snapshot. A constant-only query does not replace that database read. The transaction's lifetime is deliberately detached from the requesting context; statement execution still uses the caller's context. `releaseReadLock`, checkpoint coordination, and shutdown own its cleanup. This pins checkpoint progress without preventing application writes. See [WAL concurrency](https://sqlite.org/wal.html#concurrency).

Keep rollback-journal locking descriptions separate from WAL locking. In WAL mode, IMMEDIATE and EXCLUSIVE transactions have the same writer behavior; neither is a recipe for blocking all readers. See [SQLite transactions](https://sqlite.org/lang_transaction.html). Check transaction mode and busy handling against the actual driver's pinned implementation before changing them.

This WAL-mode example shows snapshot visibility, not a sequence of rollback-journal lock states. A and B are successive commit boundaries. SQLite allows multiple readers but only one writer at a time; an older reader can limit checkpoint progress while writes continue.

```mermaid
sequenceDiagram
    participant R1 as Existing reader
    participant W as Writer
    participant WAL as WAL
    participant R2 as New reader
    R1->>WAL: Establish read snapshot at commit A
    W->>WAL: Append changed pages and commit B
    Note over R1,WAL: Existing reader still sees snapshot A
    R2->>WAL: Establish read snapshot at commit B
    Note over R1,R2: Both readers retain their own end marks
    Note over R1,WAL: Checkpoint progress may be limited by the older reader
    R1->>R1: End read transaction
```

## Checkpoints

| Mode | Behavior |
|------|----------|
| PASSIVE | Makes available progress without waiting for readers or writers; it may leave frames uncheckpointed. |
| FULL | Waits through the busy handler for the writer and suitable reader snapshots, then checkpoints all frames; new readers remain allowed. |
| RESTART | Adds a wait for readers to leave the WAL so the next writer can restart it. |
| TRUNCATE | Adds truncation of the WAL to zero bytes after successful restart conditions. |

These distinctions come from [SQLite's checkpoint API](https://sqlite.org/c3ref/wal_checkpoint_v2.html). A successful SQL statement alone does not prove the checkpoint finished; inspect returned busy/frame counts.

`DB.checkpointIfNeeded` uses PASSIVE for routine thresholds and intervals. At the emergency truncate threshold it first attempts PASSIVE, then may use blocking TRUNCATE; the executor coordinates the required sync and snapshot boundary. Read that function and `checkpointWithExecutor` for current policy. The automatic policy does not use RESTART. The public `DB.Checkpoint` takes a context and mode.

## Driver and pragma scope

Production opens `database/sql` with driver name `sqlite`. `DB.init` uses repeated `_pragma` parameters for `busy_timeout(...)` and `wal_autocheckpoint(0)`, sets persistent WAL through the driver connection, enables WAL, and checks the returned mode. Tests and `litestream-test` also use the distinct mattn `sqlite3` driver. Their DSN options and error types are not interchangeable.

Connection-local pragmas must reach every connection that needs them. One pooled `Exec` does not initialize all future connections. Avoid importing mattn `_busy_timeout` or `_journal` options into a modernc DSN. Verify the pinned driver's `applyQueryParams` and transaction implementation before changing connection setup.

`PRAGMA synchronous=NORMAL` in WAL mode can lose recently committed transactions after a power failure; choose durability settings explicitly. `busy_timeout` installs a connection busy handler, while `wal_autocheckpoint` configures that connection's automatic checkpoint threshold. See [SQLite pragmas](https://sqlite.org/pragma.html#pragma_synchronous).

## Review entry points

Use the shared [litestream-review skill](../.agents/skills/litestream-review/SKILL.md) for a review. Follow `DB.Sync` through WAL verification, committed-frame selection, LTX creation, replica upload, and checkpoint coordination. Return correctness errors to callers; preserve documented best-effort fallbacks. Avoid reproducing these algorithms as unchecked illustrative code.

## WAL reset continuity and file retention

Litestream takes a full main-database-plus-WAL snapshot when a reset cannot be
proven to preserve every change since the last synced position. A retained frame
from an older WAL generation, or an earlier sync reaching EOF, does not prove
continuity: intermediate generations may have been checkpointed and overwritten.
Reset snapshots hold a writer barrier while copying pages and publishing the LTX.
This can block application writes and increase I/O for large databases.

A controlled PASSIVE checkpoint can stay incremental when its writer barrier
seals all committed frames and SQLite reports every sealed frame backfilled. The
proof is local to that checkpoint and tied to the reader acquired immediately
afterward. A reader on read mark zero permits the first WAL restart but prevents
further backfill while it remains held. That allows an application write to
replace the old frames without requiring a snapshot. Reader replacement, unknown
generations, and process restarts invalidate this optimization. A separate,
conservative sealed-frame proof checks retained source frames and their tail.

Every Litestream pooled connection sets PERSIST_WAL. Startup attaches locally
before returning from Open, and snapshots/compaction wait for successful startup
sync. Failure to attach to an existing local database is returned to the caller;
a database that does not exist yet remains eligible for later initialization.

Litestream temporarily sets journal_size_limit on the connection performing its
sequence write to the byte equivalent of truncate-page-n (including WAL headers).
This lets a successful PASSIVE restart reclaim an oversized physical WAL without
a blocking TRUNCATE and boundary snapshot. A negative truncate-page-n disables
this limit; zero uses the default truncate threshold. The setting bounds retained
space at Litestream's restart, not active WAL growth or restarts performed by an
application connection with a different policy.

The sequence connection restores journal_size_limit=-1 before returning to the
pool, even when the write fails or its caller is canceled. This is necessary for
clean restart behavior: SQLite truncates a persistent WAL to zero on last close
when that connection has any nonnegative journal_size_limit. Application limits
are connection-local and are never assumed to configure Litestream's connections.
