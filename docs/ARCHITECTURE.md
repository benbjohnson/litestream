# Litestream Architecture

Litestream captures committed SQLite writes as immutable LTX files and uploads them to one replica per database. Restore uses those files to reconstruct a database at the latest available transaction, a specified TXID, or a timestamp.

## System Layers

| Component | Responsibility | Source |
|-----------|----------------|--------|
| CLI | Parses configuration and builds database and replica objects | [`cmd/litestream/main.go`](../cmd/litestream/main.go), [`cmd/litestream/replicate.go`](../cmd/litestream/replicate.go) |
| Store | Starts and stops databases, schedules maintenance, validates replica files, and coordinates operator requests | [`store.go`](../store.go) |
| DB | Manages a SQLite connection, captures WAL changes, coordinates checkpoints, and creates snapshots | [`db.go`](../db.go) |
| Replica | Uploads local L0 files, tracks remote position, and restores databases from replica storage | [`replica.go`](../replica.go) |
| ReplicaClient | Provides storage operations for file, S3, GCS, Azure Blob, OSS, SFTP, NATS, and WebDAV | [`replica_client.go`](../replica_client.go), [Replica client guide](REPLICA_CLIENT_GUIDE.md) |
| Server | Handles runtime control over a Unix socket | [`server.go`](../server.go) |

```mermaid
graph TB
    CLI["CLI<br/>cmd/litestream"]
    Server["Server<br/>server.go"]
    Store["Store<br/>store.go"]
    DB["DB<br/>db.go"]
    Replica["Replica<br/>replica.go"]
    RC["ReplicaClient<br/>replica_client.go"]
    SQLite[("SQLite database and WAL")]
    Backends["file, s3, gs, abs, oss, sftp, nats, webdav"]
    Storage[("Replica storage")]

    CLI --> Store
    CLI --> Server
    Server --> Store
    Store --> DB
    DB <--> SQLite
    DB --> Replica
    Replica --> RC
    RC --> Backends
    Backends --> Storage
```

## Startup and Shutdown

The CLI configures each DB and its replica before creating a Store. `Store.Open(ctx)` validates compaction levels, initializes replica clients, and opens databases. Client initialization and database opening run in separate groups, each limited to 50 concurrent operations. The Store starts configured compaction, retention, heartbeat, and validation monitors. See [`cmd/litestream/replicate.go`](../cmd/litestream/replicate.go) and [`store.go`](../store.go).

`DB.Open()` checks configuration and starts the WAL monitor if `MonitorInterval` is positive. The first sync that finds the SQLite file initializes the connection. `DB.init` enables WAL, acquires a long-running read transaction, reads the page size, creates local metadata, and checks the remote L0 position before it starts the replica monitor. The remote-position check refreshes local L0 metadata if the replica is ahead. Actual database restore is handled by `Replica.Restore`. See [`db.go`](../db.go) and [`replica.go`](../replica.go).

```mermaid
sequenceDiagram
    participant CLI
    participant Store
    participant Client as ReplicaClient
    participant DB
    participant Replica

    CLI->>CLI: Build each DB and its replica from configuration
    CLI->>Store: NewStore(dbs, levels)
    CLI->>Store: Open(ctx)
    Store->>Store: Validate compaction levels
    Store->>Client: Init(ctx) for each database
    Store->>DB: Open() for each database
    opt MonitorInterval is positive
        DB->>DB: Start WAL monitor goroutine
    end
    par Remaining startup
        Store->>Store: Start configured maintenance monitors
        Store-->>CLI: Open returns
        CLI->>CLI: Start control socket, directory watchers, and metrics if configured
    and Lazy initialization on first sync with an existing SQLite file
        DB->>DB: Open connection, set persistent WAL, and open database file
        DB->>DB: Enable WAL and create internal tables
        DB->>DB: Acquire long-running read transaction
        DB->>DB: Read page size and create metadata directory
        DB->>DB: Ensure WAL has at least one frame
        DB->>Client: Compare local and remote L0 positions
        DB->>Replica: Start(ctx)
        Replica->>Replica: Start upload monitor if enabled
    end
```

The diagram shows the successful replication startup path. A configured restore of a missing database runs before DB construction. Lazy initialization can overlap the remaining startup work; `Open` returning does not mean a replica is caught up. With the WAL monitor disabled, a caller's explicit sync performs initialization.

`DB.Close(ctx)` stops the DB monitor, attempts a final sync, releases the read transaction, and closes the database and replica resources. See [`db.go`](../db.go).

## WAL Monitoring and Checkpoints

`DB.monitor` calls `DB.Sync(ctx)` on the monitor interval. Sync processes committed WAL frames in bounded chunks, emits local L0 files, updates the local position and notifies the replica. The executor semaphore serializes work on the sync state and is released between bounded chunks. WAL capture must respect committed frame boundaries and skip SQLite's reserved lock page. See [`db.go`](../db.go), [`wal_reader.go`](../wal_reader.go), and [SQLite internals](SQLITE_INTERNALS.md).

The long-running read transaction prevents outside checkpoints from invalidating WAL data Litestream still needs. Other SQLite connections can continue writing. `DB.Checkpoint(ctx, mode)` coordinates under the executor semaphore. Checkpoint work skips a pass if a snapshot holds the checkpoint lock. The checkpoint path coordinates the read transaction, captures any required WAL data, and updates the sync state when the WAL restarts. See [`db.go`](../db.go).

The optional replica monitor uploads L0 files. It waits on the DB notification channel when caught up, and uses a timer for pacing and idle checks. Replica syncs use their own semaphore. Both background monitors apply rate-limited logging and exponential backoff on failures. See [`replica.go`](../replica.go) and [`db.go`](../db.go).

## Position and Restore

`DB.Pos()` obtains the local position from L0. `Replica.Pos()` returns its tracked upload position under a mutex. The `ltx.Pos` type contains the TXID and post-apply checksum. `DB.SyncStatus(ctx)` queries storage and compares the local and remote TXIDs. `DB.SyncAndWait(ctx)` runs local capture followed by upload. With a replica configured, `DB.EnsureExists(ctx)` can restore a missing database before `Open()` and returns successfully if no backup is available. See [`db.go`](../db.go), [`replica.go`](../replica.go), and [LTX format](LTX_FORMAT.md).

The restore planner chooses a chain of LTX files that reaches the requested position. Initial restore uses resumable streams and writes the database to a temporary path before publishing it. Follow mode applies later changes and records the applied TXID in a sidecar. S3 and file replicas also support legacy v0.3.x backups. See [`replica.go`](../replica.go) and [Replica client guide](REPLICA_CLIENT_GUIDE.md#replicaclientv3-interface-v03x-restore).

## Compaction and Retention

L0 contains raw changes. The default compaction intervals are 30 seconds for L1, five minutes for L2, and one hour for L3. L9 contains full database snapshots, with a default interval and retention of 24 hours each. `Store.CompactDB` checks whether a level is due and has new data, then calls `DB.Compact` for ordinary levels or `DB.Snapshot` for L9. Routine compactions and scheduled snapshots do not invoke `Replica.AfterSync` (which fires on L0 uploads and gap-repair snapshots during sync). See [`compaction_level.go`](../compaction_level.go), [`store.go`](../store.go), and [`db.go`](../db.go).

`Compactor.Compact` enumerates source files beyond the destination level's latest TXID. It prefers a local copy if available and falls back to a resumable remote reader if the local file is missing. It streams the merged LTX to storage and caches the returned metadata. Storage clients preserve the timestamp in the merged LTX header. See [`compactor.go`](../compactor.go) and [Replica client guide](REPLICA_CLIENT_GUIDE.md#file-timestamps).

L0 retention runs after L1 compaction and on a separate monitor. Snapshot retention uses a time cutoff, and retention for intermediate levels uses the oldest retained snapshot TXID. Disabling retention delegates replica deletion to provider lifecycle rules while preserving local cleanup. See [`db.go`](../db.go), [`store.go`](../store.go), and [`compactor.go`](../compactor.go).

The L0 retention monitor wakes every `L0RetentionCheckInterval`, but each database schedules its next remote sweep independently. A successful sweep schedules another check in five minutes, or sooner when the first too-recent L0 file becomes eligible. Checks run on the first monitor tick at or after that deadline. Consequently, an idle sweep can be delayed by five minutes plus less than one monitor interval. Configuration changes are observed by the next sweep. Failed sweeps retry on the next tick, and resetting local state clears the deadline. Successful L1 compaction and explicit `EnforceL0RetentionByTime` calls bypass the delay and update the next check time. The deadline affects cleanup timing only; deletion still requires L1 coverage and the configured retention age, and preserves the newest L0 file. Sweeps and local resets serialize, and waiting callers can cancel through their contexts. Local cleanup finishes before remote deletion so a local failure leaves remote entries available for retry. Cleanup errors are returned, including errors after L1 compaction.

## IPC Server and Control Socket

The control socket is disabled by default. Its default path is `/var/run/litestream.sock` and default permissions are `0600`. Restrict access through socket permissions. Endpoint registration and full request types are in [`server.go`](../server.go).

| Method | Path | Purpose |
|--------|------|---------|
| `POST` | `/register` | Add a database at runtime |
| `POST` | `/unregister` | Remove a database at runtime |
| `POST` | `/start` | Start replication for a database |
| `POST` | `/stop` | Stop replication for a database |
| `POST` | `/sync` | Capture pending changes and optionally wait for replica upload |
| `GET` | `/txid?path=` | Get the current local TXID for a database |
| `GET` | `/list` | List managed databases |
| `GET` | `/info` | Get version, process, uptime, and database count |
| `GET` | `/monitor` | Stream real-time replication status events (NDJSON) |
| `GET` | `/debug/sync-status` | Get per-database sync diagnostics |
| `GET` | `/debug/pprof/` | Access Go profiling endpoints |

## Distributed Leasing

The `Leaser` interface exposes `AcquireLease`, `RenewLease`, and `ReleaseLease`. The S3 implementation uses `If-None-Match: *` for the first acquisition, `If-Match` for expired-lease takeover and renewal, and a conditional `PutObject` (`If-Match`) writing an immediately-expired lease record (`expires_at` at the Unix epoch) for release so S3-compatible stores that ignore `If-Match` on `DELETE` cannot clobber a successor's lease. Because `lock.json` remains present as an expired record after release, the next acquisition immediately takes it over and increments `generation` (inspect `expires_at`, not object presence alone, to check whether a lease is active). The default TTL is 30 seconds, the object name is `lock.json`, and the owner defaults to `hostname:pid`. A competing acquisition returns `LeaseExistsError`. A failed ownership check during renewal or release returns `ErrLeaseNotHeld`. The lease implementation is available for callers that need to coordinate ownership. See [`leaser.go`](../leaser.go) and [`s3/leaser.go`](../s3/leaser.go).

## Monitoring and Metrics

When configured with a metrics address, the CLI exposes Prometheus metrics at `/metrics`. DB metrics include `litestream_db_size`, `litestream_wal_size`, `litestream_total_wal_bytes`, `litestream_txid`, `litestream_sync_count`, `litestream_sync_error_count`, and `litestream_checkpoint_count`. See [`cmd/litestream/replicate.go`](../cmd/litestream/replicate.go) and [`db.go`](../db.go).

Periodic validation checks non-snapshot levels for TXID consistency. Its metrics are `litestream_validation_checks_total` with a `result` label of `success`, `invalid`, or `error`, `litestream_last_validation_success`, and `litestream_last_validation_success_timestamp_seconds`. All three carry `db` and `level` labels. See [`store.go`](../store.go).
