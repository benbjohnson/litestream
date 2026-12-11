# CLI JSON Output

Litestream commands that accept `-json` write a JSON document to stdout. Errors
are written to stderr by the top-level command handler and return a non-zero exit
status.

The fields below are the stable output contract for CLI consumers. New fields
may be added in future releases, so consumers should ignore unknown fields.

Runtime commands use `status` values that name the completed state. When a
command is already in its requested state, the status uses `already_<state>`,
such as `already_registered`, `already_running`, `already_stopped`, or
`already_unregistered`.

## `litestream databases -json`

Outputs an array of databases loaded from the selected configuration source.

```json
[
  {
    "path": "/var/lib/app.db",
    "replica": "s3"
  }
]
```

| Field | Type | Description |
| --- | --- | --- |
| `path` | string | SQLite database path. |
| `replica` | string | Replica client type configured for the database. |

## `litestream info -json`

Outputs daemon process information from the control socket.

```json
{
  "version": "v0.5.0",
  "pid": 12345,
  "uptime_seconds": 300,
  "started_at": "2026-04-24T12:00:00Z",
  "database_count": 2
}
```

| Field | Type | Description |
| --- | --- | --- |
| `version` | string | Litestream version reported by the daemon. |
| `pid` | number | Daemon process ID. |
| `uptime_seconds` | number | Daemon uptime in seconds. |
| `started_at` | string | Daemon start time in RFC 3339 format. |
| `database_count` | number | Number of databases currently managed by the daemon. |

## `litestream list -json`

Outputs databases managed by the running daemon.

```json
{
  "databases": [
    {
      "path": "/var/lib/app.db",
      "status": "replicating",
      "last_sync_at": "2026-04-24T12:00:00Z"
    }
  ]
}
```

| Field | Type | Description |
| --- | --- | --- |
| `databases` | array | Managed database summaries. |
| `databases[].path` | string | SQLite database path. |
| `databases[].status` | string | Current daemon state for the database, such as `replicating`, `open`, or `stopped`. |
| `databases[].last_sync_at` | string | Last successful replica sync time in RFC 3339 format. Omitted if the database has not synced successfully. |

## `litestream ltx -json`

Outputs LTX file metadata for the selected database or replica URL.

```json
[
  {
    "level": 0,
    "min_txid": "0000000000000001",
    "max_txid": "0000000000000004",
    "size": 8192,
    "timestamp": "2026-04-24T12:00:00Z"
  }
]
```

| Field | Type | Description |
| --- | --- | --- |
| `level` | number | LTX compaction level. |
| `min_txid` | string | Minimum transaction ID in the LTX file. |
| `max_txid` | string | Maximum transaction ID in the LTX file. |
| `size` | number | LTX file size in bytes. |
| `timestamp` | string | LTX file creation time in RFC 3339 format. |

## `litestream monitor -json`

Streams replication events from the control socket as newline-delimited JSON
(NDJSON). Each line is one JSON object; this command does not write a single
JSON document. The stream continues until the client disconnects.

`full` events are the initial snapshot. The daemon emits one `full` event per
database when the client connects. `sync` events are incremental updates emitted
when L0 files or gap-repair snapshots are uploaded during replica sync (routine
compactions and scheduled snapshots do not emit `sync` events). If a slow
subscriber overflows its bounded queue, the daemon emits a terminal `overflow`
event and closes the stream; the CLI exits with an error so callers can
resubscribe.

```ndjson
{"type":"full","timestamp":"2026-04-24T12:00:00Z","database":{"path":"/var/lib/app.db","enabled":true,"local_txid":"0000000000000004","replica_txid":"0000000000000004","last_sync_at":"2026-04-24T12:00:00Z","status":"ok"}}
{"type":"sync","timestamp":"2026-04-24T12:00:10Z","database":{"path":"/var/lib/app.db","enabled":true,"replica_txid":"0000000000000005","status":"ok"}}
```

| Field | Type | Description |
| --- | --- | --- |
| `type` | string | Event type: `full` for the initial per-database snapshot, `sync` for a replica upload, or `overflow` when the subscriber queue overflows. |
| `timestamp` | string | Event timestamp in RFC 3339 format. |
| `database` | object | Database status payload (present on `full` and `sync` events). |
| `error` | string | Error message (present on `overflow` events). |
| `database.path` | string | SQLite database path. |
| `database.enabled` | boolean | Whether replication is enabled for the database in the daemon. |
| `database.local_txid` | string | Latest local LTX transaction ID, when available. |
| `database.replica_txid` | string | Latest transaction ID uploaded to the replica, when available. |
| `database.last_sync_at` | string | Last successful replica sync time in RFC 3339 format, when available. |
| `database.status` | string | Current database status: `ok`, `disabled`, `error`, or `initializing`. |
| `database.sync_lag` | number | Difference between local and replica transaction IDs, when non-zero. |
| `database.replica_type` | string | Replica client type, when configured. |
| `database.db_size_bytes` | number | SQLite database file size in bytes, when available. |
| `database.wal_size_bytes` | number | SQLite WAL file size in bytes, when available. |

## `litestream restore -json`

Outputs a final summary object after a restore completes. Restore logs are
written to stderr so stdout remains parseable JSON.

The `-parallelism NUM` flag is deprecated and has no effect in 0.5.x. It is
still accepted for compatibility; explicitly setting it emits a WARN log
(including when set to the historical default of `8`). With `-json`, this
warning goes to stderr. Omit the flag from new commands. The MCP restore
tool also accepts the deprecated `parallelism` argument with the same behavior.

```json
{
  "db_path": "/var/lib/app.db",
  "replica": "file",
  "txid": "0000000000000004",
  "duration_ms": 125,
  "integrity_check": "quick"
}
```

| Field | Type | Description |
| --- | --- | --- |
| `db_path` | string | Restored database path. |
| `replica` | string | Replica client type used for the restore. |
| `txid` | string | Restored transaction ID, when available. |
| `duration_ms` | number | Restore duration in milliseconds. |
| `integrity_check` | string | Integrity check mode used for the restore: `none`, `quick`, or `full`. |

When `-dry-run` is combined with `-json`, `restore` outputs the restore plan
instead of the final restore summary.

```json
{
  "source": "file:///backups/app.db",
  "target_path": "/var/lib/app.db",
  "replica": "file",
  "min_txid": "0000000000000001",
  "max_txid": "0000000000000004",
  "files": [
    {
      "level": 9,
      "name": "0000000000000001-0000000000000004.ltx",
      "min_txid": "0000000000000001",
      "max_txid": "0000000000000004",
      "size": 8192,
      "timestamp": "2026-04-24T12:00:00Z"
    }
  ]
}
```

| Field | Type | Description |
| --- | --- | --- |
| `source` | string | Database path or replica URL passed to `restore`. |
| `target_path` | string | Database path that would be written by a restore. |
| `replica` | string | Replica client type used to build the plan. |
| `min_txid` | string | Minimum transaction ID included in the plan. |
| `max_txid` | string | Maximum transaction ID included in the plan. |
| `files` | array | LTX files that would be fetched. |
| `files[].level` | number | LTX compaction level. |
| `files[].name` | string | LTX file name. |
| `files[].min_txid` | string | Minimum transaction ID in the file. |
| `files[].max_txid` | string | Maximum transaction ID in the file. |
| `files[].size` | number | File size in bytes. |
| `files[].timestamp` | string | File creation time in RFC 3339 format. |

## `litestream status -json`

Outputs replication status for configured databases.

```json
[
  {
    "database": "/var/lib/app.db",
    "status": "ok",
    "local_txid": "0000000000000004",
    "wal_size": "32 kB"
  }
]
```

| Field | Type | Description |
| --- | --- | --- |
| `database` | string | SQLite database path. |
| `status` | string | Current local replication status: `ok`, `not initialized`, `no database`, or `error`. |
| `local_txid` | string | Latest local LTX transaction ID, or `-` if unavailable. |
| `wal_size` | string | Current WAL file size as human-readable text, or `-` if unavailable. |
