package litestream_test

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/internal/testingutil"
)

var testSocketCounter atomic.Uint64

func testSocketPath(t *testing.T) string {
	t.Helper()
	n := testSocketCounter.Add(1)
	path := fmt.Sprintf("/tmp/ls-test-%d.sock", n)
	t.Cleanup(func() { os.Remove(path) })
	return path
}

func TestServer_HandleInfo(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	store := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{{Level: 0}})
	store.CompactionMonitorEnabled = false
	require.NoError(t, store.Open(t.Context()))
	defer store.Close(t.Context())

	server := litestream.NewServer(store)
	server.SocketPath = testSocketPath(t)
	server.Version = "v1.0.0-test"
	require.NoError(t, server.Start())
	defer server.Close()

	client := newSocketClient(t, server.SocketPath)
	resp, err := client.Get("http://localhost/info")
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, http.StatusOK, resp.StatusCode)

	var result litestream.InfoResponse
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))

	require.Equal(t, "v1.0.0-test", result.Version)
	require.Greater(t, result.PID, 0)
	require.Equal(t, 1, result.DatabaseCount)
	require.False(t, result.StartedAt.IsZero())
	require.GreaterOrEqual(t, result.UptimeSeconds, int64(0))
}

func TestServer_HandleList(t *testing.T) {
	t.Run("EmptyStore", func(t *testing.T) {
		store := litestream.NewStore(nil, litestream.CompactionLevels{{Level: 0}})
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer store.Close(t.Context())

		server := litestream.NewServer(store)
		server.SocketPath = testSocketPath(t)
		require.NoError(t, server.Start())
		defer server.Close()

		client := newSocketClient(t, server.SocketPath)
		resp, err := client.Get("http://localhost/list")
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusOK, resp.StatusCode)

		var result litestream.ListResponse
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		require.Empty(t, result.Databases)
	})

	t.Run("WithDatabases", func(t *testing.T) {
		db1, sqldb1 := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db1, sqldb1)

		db2, sqldb2 := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db2, sqldb2)

		store := litestream.NewStore([]*litestream.DB{db1, db2}, litestream.CompactionLevels{{Level: 0}})
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer store.Close(t.Context())

		server := litestream.NewServer(store)
		server.SocketPath = testSocketPath(t)
		require.NoError(t, server.Start())
		defer server.Close()

		client := newSocketClient(t, server.SocketPath)
		resp, err := client.Get("http://localhost/list")
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusOK, resp.StatusCode)

		var result litestream.ListResponse
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		require.Len(t, result.Databases, 2)

		// Verify both databases are listed (order may vary).
		paths := make(map[string]string)
		for _, db := range result.Databases {
			paths[db.Path] = db.Status
		}
		require.Contains(t, paths, db1.Path())
		require.Contains(t, paths, db2.Path())
	})

	t.Run("StatusOpenWhenMonitorDisabled", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		// MonitorEnabled is false by default in test helper.
		require.False(t, db.Replica.MonitorEnabled)

		store := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{{Level: 0}})
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer store.Close(t.Context())

		server := litestream.NewServer(store)
		server.SocketPath = testSocketPath(t)
		require.NoError(t, server.Start())
		defer server.Close()

		client := newSocketClient(t, server.SocketPath)
		resp, err := client.Get("http://localhost/list")
		require.NoError(t, err)
		defer resp.Body.Close()

		var result litestream.ListResponse
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		require.Len(t, result.Databases, 1)

		// Since MonitorEnabled is false, status should be "open" not "replicating".
		require.Equal(t, "open", result.Databases[0].Status)
	})

	t.Run("StatusReplicatingWhenMonitorEnabled", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		// Enable the monitor to simulate active replication.
		db.Replica.MonitorEnabled = true

		store := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{{Level: 0}})
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer store.Close(t.Context())

		server := litestream.NewServer(store)
		server.SocketPath = testSocketPath(t)
		require.NoError(t, server.Start())
		defer server.Close()

		client := newSocketClient(t, server.SocketPath)
		resp, err := client.Get("http://localhost/list")
		require.NoError(t, err)
		defer resp.Body.Close()

		var result litestream.ListResponse
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		require.Len(t, result.Databases, 1)

		// Since MonitorEnabled is true, status should be "replicating".
		require.Equal(t, "replicating", result.Databases[0].Status)
	})

	t.Run("IncludesLastSyncAt", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		// Create some data and sync.
		_, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT)`)
		require.NoError(t, err)
		_, err = sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (1)`)
		require.NoError(t, err)
		require.NoError(t, db.Sync(t.Context()))
		require.NoError(t, db.Replica.Sync(t.Context()))

		store := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{{Level: 0}})
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer store.Close(t.Context())

		server := litestream.NewServer(store)
		server.SocketPath = testSocketPath(t)
		require.NoError(t, server.Start())
		defer server.Close()

		client := newSocketClient(t, server.SocketPath)
		resp, err := client.Get("http://localhost/list")
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusOK, resp.StatusCode)

		var result litestream.ListResponse
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		require.Len(t, result.Databases, 1)
		require.NotNil(t, result.Databases[0].LastSyncAt, "LastSyncAt should be set after sync")
	})
}

func TestServer_HandleStart(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	store := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{{Level: 0}})
	store.CompactionMonitorEnabled = false
	require.NoError(t, store.Open(t.Context()))
	defer store.Close(t.Context())

	server := litestream.NewServer(store)
	server.SocketPath = testSocketPath(t)
	require.NoError(t, server.Start())
	defer server.Close()

	t.Run("MissingPath", func(t *testing.T) {
		client := newSocketClient(t, server.SocketPath)
		resp, err := client.Post("http://localhost/start", "application/json", nil)
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	})

	t.Run("DatabaseNotFound", func(t *testing.T) {
		client := newSocketClient(t, server.SocketPath)
		body := `{"path": "/nonexistent/db"}`
		resp, err := client.Post("http://localhost/start", "application/json", io.NopCloser(stringReader(body)))
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	})
}

func TestServer_HandleStop(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	store := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{{Level: 0}})
	store.CompactionMonitorEnabled = false
	require.NoError(t, store.Open(t.Context()))
	defer store.Close(t.Context())

	server := litestream.NewServer(store)
	server.SocketPath = testSocketPath(t)
	require.NoError(t, server.Start())
	defer server.Close()

	t.Run("MissingPath", func(t *testing.T) {
		client := newSocketClient(t, server.SocketPath)
		resp, err := client.Post("http://localhost/stop", "application/json", nil)
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	})
}

func TestServer_HandleRegister(t *testing.T) {
	t.Run("MissingPath", func(t *testing.T) {
		store := litestream.NewStore(nil, litestream.CompactionLevels{{Level: 0}})
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer store.Close(t.Context())

		server := litestream.NewServer(store)
		server.SocketPath = testSocketPath(t)
		require.NoError(t, server.Start())
		defer server.Close()

		client := newSocketClient(t, server.SocketPath)
		body := `{"replica_url": "file:///tmp/backup"}`
		resp, err := client.Post("http://localhost/register", "application/json", io.NopCloser(stringReader(body)))
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusBadRequest, resp.StatusCode)

		var result litestream.ErrorResponse
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		require.Equal(t, "path required", result.Error)
	})

	t.Run("MissingReplicaURL", func(t *testing.T) {
		store := litestream.NewStore(nil, litestream.CompactionLevels{{Level: 0}})
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer store.Close(t.Context())

		server := litestream.NewServer(store)
		server.SocketPath = testSocketPath(t)
		require.NoError(t, server.Start())
		defer server.Close()

		client := newSocketClient(t, server.SocketPath)
		body := `{"path": "/tmp/test.db"}`
		resp, err := client.Post("http://localhost/register", "application/json", io.NopCloser(stringReader(body)))
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusBadRequest, resp.StatusCode)

		var result litestream.ErrorResponse
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		require.Equal(t, "replica_url required", result.Error)
	})

	t.Run("InvalidReplicaURL", func(t *testing.T) {
		store := litestream.NewStore(nil, litestream.CompactionLevels{{Level: 0}})
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer store.Close(t.Context())

		server := litestream.NewServer(store)
		server.SocketPath = testSocketPath(t)
		require.NoError(t, server.Start())
		defer server.Close()

		client := newSocketClient(t, server.SocketPath)
		body := `{"path": "/tmp/test.db", "replica_url": "invalid://badscheme"}`
		resp, err := client.Post("http://localhost/register", "application/json", io.NopCloser(stringReader(body)))
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusBadRequest, resp.StatusCode)

		var result litestream.ErrorResponse
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		require.Contains(t, result.Error, "invalid replica url")
	})

	t.Run("Success", func(t *testing.T) {
		store := litestream.NewStore(nil, litestream.CompactionLevels{{Level: 0}})
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer store.Close(t.Context())

		server := litestream.NewServer(store)
		server.SocketPath = testSocketPath(t)
		require.NoError(t, server.Start())
		defer server.Close()

		// Create a temporary database file.
		db, sqldb := testingutil.MustOpenDBs(t)
		testingutil.MustCloseDBs(t, db, sqldb)
		dbPath := db.Path()

		// Create a temp directory for backup.
		backupDir := t.TempDir()

		client := newSocketClient(t, server.SocketPath)
		body := fmt.Sprintf(`{"path": %q, "replica_url": "file://%s"}`, dbPath, backupDir)
		resp, err := client.Post("http://localhost/register", "application/json", io.NopCloser(stringReader(body)))
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusOK, resp.StatusCode)

		var result litestream.RegisterDatabaseResponse
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		require.Equal(t, "registered", result.Status)
		require.Equal(t, dbPath, result.Path)

		// Verify database was registered with store.
		require.Len(t, store.DBs(), 1)
		require.Equal(t, dbPath, store.DBs()[0].Path())
	})

	t.Run("AlreadyExists", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		store := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{{Level: 0}})
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer store.Close(t.Context())

		server := litestream.NewServer(store)
		server.SocketPath = testSocketPath(t)
		require.NoError(t, server.Start())
		defer server.Close()

		// Try to register the same database again.
		backupDir := t.TempDir()
		client := newSocketClient(t, server.SocketPath)
		body := fmt.Sprintf(`{"path": %q, "replica_url": "file://%s"}`, db.Path(), backupDir)
		resp, err := client.Post("http://localhost/register", "application/json", io.NopCloser(stringReader(body)))
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusOK, resp.StatusCode)

		var result litestream.RegisterDatabaseResponse
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		require.Equal(t, "already_registered", result.Status)
	})
}

func TestServer_HandleUnregister(t *testing.T) {
	t.Run("MissingPath", func(t *testing.T) {
		store := litestream.NewStore(nil, litestream.CompactionLevels{{Level: 0}})
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer store.Close(t.Context())

		server := litestream.NewServer(store)
		server.SocketPath = testSocketPath(t)
		require.NoError(t, server.Start())
		defer server.Close()

		client := newSocketClient(t, server.SocketPath)
		body := `{}`
		resp, err := client.Post("http://localhost/unregister", "application/json", io.NopCloser(stringReader(body)))
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusBadRequest, resp.StatusCode)

		var result litestream.ErrorResponse
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		require.Equal(t, "path required", result.Error)
	})

	t.Run("NotFoundIsIdempotent", func(t *testing.T) {
		store := litestream.NewStore(nil, litestream.CompactionLevels{{Level: 0}})
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer store.Close(t.Context())

		server := litestream.NewServer(store)
		server.SocketPath = testSocketPath(t)
		require.NoError(t, server.Start())
		defer server.Close()

		client := newSocketClient(t, server.SocketPath)
		body := `{"path": "/nonexistent/db"}`
		resp, err := client.Post("http://localhost/unregister", "application/json", io.NopCloser(stringReader(body)))
		require.NoError(t, err)
		defer resp.Body.Close()

		// UnregisterDB is idempotent - returns success even if DB not found.
		require.Equal(t, http.StatusOK, resp.StatusCode)

		var result litestream.UnregisterDatabaseResponse
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		require.Equal(t, "already_unregistered", result.Status)
		require.Zero(t, result.TXID)
	})

	t.Run("Success", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)
		dbPath := db.Path()

		store := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{{Level: 0}})
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer store.Close(t.Context())

		require.Len(t, store.DBs(), 1)

		server := litestream.NewServer(store)
		server.SocketPath = testSocketPath(t)
		require.NoError(t, server.Start())
		defer server.Close()

		client := newSocketClient(t, server.SocketPath)
		body := fmt.Sprintf(`{"path": %q}`, dbPath)
		resp, err := client.Post("http://localhost/unregister", "application/json", io.NopCloser(stringReader(body)))
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusOK, resp.StatusCode)

		var result litestream.UnregisterDatabaseResponse
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		require.Equal(t, "unregistered", result.Status)
		require.Equal(t, dbPath, result.Path)

		// Verify database was unregistered from store.
		require.Empty(t, store.DBs())
	})
}

// TestServer_StopUnregisterRetryAfterFailedFinalSync ensures that when the
// final sync of a stop/unregister fails (e.g. the replica is unwritable),
// the database stays open/registered so a retry re-runs the final sync
// instead of reporting already_stopped/already_unregistered while the last
// writes are missing from the backup. See issue #1782.
func TestServer_StopUnregisterRetryAfterFailedFinalSync(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("chmod does not make directories unwritable on Windows")
	}
	if os.Getuid() == 0 {
		t.Skip("test requires non-root (chmod has no effect as root)")
	}

	for _, endpoint := range []string{"stop", "unregister"} {
		t.Run(endpoint, func(t *testing.T) {
			db, sqldb := testingutil.MustOpenDBs(t)
			defer testingutil.MustCloseDBs(t, db, sqldb)

			store := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{{Level: 0}})
			store.CompactionMonitorEnabled = false
			require.NoError(t, store.Open(t.Context()))
			defer store.Close(t.Context())
			db.ShutdownSyncTimeout = 0 // fail fast instead of retrying for 30s

			server := litestream.NewServer(store)
			server.SocketPath = testSocketPath(t)
			require.NoError(t, server.Start())
			defer server.Close()

			_, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (v TEXT); INSERT INTO t VALUES ('old')`)
			require.NoError(t, err)
			require.NoError(t, db.SyncAndWait(t.Context()))

			_, err = sqldb.ExecContext(t.Context(), `INSERT INTO t VALUES ('important')`)
			require.NoError(t, err)

			replicaDir := db.Replica.Client.(*file.ReplicaClient).Path()
			chmodReplica := func(dirMode, fileMode fs.FileMode) {
				require.NoError(t, filepath.WalkDir(replicaDir, func(path string, d fs.DirEntry, err error) error {
					if err != nil {
						return err
					}
					if d.IsDir() {
						return os.Chmod(path, dirMode)
					}
					return os.Chmod(path, fileMode)
				}))
			}
			chmodReplica(0o555, 0o444)
			t.Cleanup(func() { chmodReplica(0o755, 0o644) })

			post := func() (int, map[string]any) {
				client := newSocketClient(t, server.SocketPath)
				body := fmt.Sprintf(`{"path": %q, "timeout": 5}`, db.Path())
				resp, err := client.Post("http://localhost/"+endpoint, "application/json", stringReader(body))
				require.NoError(t, err)
				defer resp.Body.Close()
				var result map[string]any
				require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
				return resp.StatusCode, result
			}

			// First attempt fails: the replica cannot be written.
			code, _ := post()
			require.Equal(t, http.StatusInternalServerError, code)
			require.True(t, db.IsOpen(), "database must stay open after a failed final sync")
			require.Len(t, store.DBs(), 1, "database must stay registered after a failed final sync")

			// Storage recovers; the retry must run the final sync for real.
			chmodReplica(0o755, 0o644)
			code, result := post()
			require.Equal(t, http.StatusOK, code)
			require.NotContains(t, fmt.Sprint(result["status"]), "already_")

			// The pending row must now be in the backup.
			restoredPath := filepath.Join(t.TempDir(), "restored.db")
			require.NoError(t, db.Replica.Restore(t.Context(), litestream.RestoreOptions{OutputPath: restoredPath}))
			restored := testingutil.MustOpenSQLDB(t, restoredPath)
			defer testingutil.MustCloseSQLDB(t, restored)
			var values []string
			rows, err := restored.QueryContext(t.Context(), `SELECT v FROM t ORDER BY rowid`)
			require.NoError(t, err)
			defer rows.Close()
			for rows.Next() {
				var v string
				require.NoError(t, rows.Scan(&v))
				values = append(values, v)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []string{"old", "important"}, values)

			// A further call is idempotent again.
			code, result = post()
			require.Equal(t, http.StatusOK, code)
			require.Contains(t, fmt.Sprint(result["status"]), "already_")
		})
	}
}

func TestServer_HandleSync(t *testing.T) {
	t.Run("MissingPath", func(t *testing.T) {
		store := litestream.NewStore(nil, litestream.CompactionLevels{{Level: 0}})
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer store.Close(t.Context())

		server := litestream.NewServer(store)
		server.SocketPath = testSocketPath(t)
		require.NoError(t, server.Start())
		defer server.Close()

		client := newSocketClient(t, server.SocketPath)
		body := `{}`
		resp, err := client.Post("http://localhost/sync", "application/json", io.NopCloser(stringReader(body)))
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusBadRequest, resp.StatusCode)

		var result litestream.ErrorResponse
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		require.Equal(t, "path required", result.Error)
	})

	t.Run("DatabaseNotFound", func(t *testing.T) {
		store := litestream.NewStore(nil, litestream.CompactionLevels{{Level: 0}})
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer store.Close(t.Context())

		server := litestream.NewServer(store)
		server.SocketPath = testSocketPath(t)
		require.NoError(t, server.Start())
		defer server.Close()

		client := newSocketClient(t, server.SocketPath)
		body := `{"path": "/nonexistent/db"}`
		resp, err := client.Post("http://localhost/sync", "application/json", io.NopCloser(stringReader(body)))
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusNotFound, resp.StatusCode)
	})

	t.Run("Success", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		_, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT)`)
		require.NoError(t, err)

		store := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{{Level: 0}})
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer store.Close(t.Context())

		server := litestream.NewServer(store)
		server.SocketPath = testSocketPath(t)
		require.NoError(t, server.Start())
		defer server.Close()

		client := newSocketClient(t, server.SocketPath)
		body := fmt.Sprintf(`{"path": %q}`, db.Path())
		resp, err := client.Post("http://localhost/sync", "application/json", io.NopCloser(stringReader(body)))
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusOK, resp.StatusCode)

		var result litestream.SyncResponse
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		require.Equal(t, "synced_local", result.Status)
		require.Equal(t, db.Path(), result.Path)
		require.Greater(t, result.TXID, uint64(0))
	})

	t.Run("SuccessWithWait", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		_, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT)`)
		require.NoError(t, err)
		_, err = sqldb.ExecContext(t.Context(), `INSERT INTO t (id) VALUES (1)`)
		require.NoError(t, err)

		store := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{{Level: 0}})
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer store.Close(t.Context())

		server := litestream.NewServer(store)
		server.SocketPath = testSocketPath(t)
		require.NoError(t, server.Start())
		defer server.Close()

		client := newSocketClient(t, server.SocketPath)
		body := fmt.Sprintf(`{"path": %q, "wait": true, "timeout": 30}`, db.Path())
		resp, err := client.Post("http://localhost/sync", "application/json", io.NopCloser(stringReader(body)))
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusOK, resp.StatusCode)

		var result litestream.SyncResponse
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		require.Equal(t, "synced", result.Status)
		require.Equal(t, db.Path(), result.Path)
		require.Greater(t, result.TXID, uint64(0))
		require.Greater(t, result.ReplicatedTXID, uint64(0))
	})

	t.Run("NoChange", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		_, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT)`)
		require.NoError(t, err)

		store := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{{Level: 0}})
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer store.Close(t.Context())

		server := litestream.NewServer(store)
		server.SocketPath = testSocketPath(t)
		require.NoError(t, server.Start())
		defer server.Close()

		client := newSocketClient(t, server.SocketPath)
		body := fmt.Sprintf(`{"path": %q}`, db.Path())

		// First sync should pick up the CREATE TABLE.
		resp1, err := client.Post("http://localhost/sync", "application/json", io.NopCloser(stringReader(body)))
		require.NoError(t, err)
		defer resp1.Body.Close()
		require.Equal(t, http.StatusOK, resp1.StatusCode)

		var result1 litestream.SyncResponse
		require.NoError(t, json.NewDecoder(resp1.Body).Decode(&result1))
		require.Equal(t, "synced_local", result1.Status)
		require.Greater(t, result1.TXID, uint64(0))

		// Second sync with no new writes should return no_change.
		resp2, err := client.Post("http://localhost/sync", "application/json", io.NopCloser(stringReader(body)))
		require.NoError(t, err)
		defer resp2.Body.Close()
		require.Equal(t, http.StatusOK, resp2.StatusCode)

		var result2 litestream.SyncResponse
		require.NoError(t, json.NewDecoder(resp2.Body).Decode(&result2))
		require.Equal(t, "no_change", result2.Status)
		require.Equal(t, result1.TXID, result2.TXID)
	})
}

func TestServer_HandleSyncStatus(t *testing.T) {
	t.Run("AllDatabases", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		store := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{{Level: 0}})
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer store.Close(t.Context())

		server := litestream.NewServer(store)
		server.SocketPath = testSocketPath(t)
		require.NoError(t, server.Start())
		defer server.Close()

		client := newSocketClient(t, server.SocketPath)
		resp, err := client.Get("http://localhost/debug/sync-status")
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusOK, resp.StatusCode)

		var result litestream.SyncDiagnosticsResponse
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		require.Len(t, result.Databases, 1)
		require.Equal(t, db.Path(), result.Databases[0].Path)
		require.False(t, result.Databases[0].Active)
	})

	t.Run("DatabaseNotFound", func(t *testing.T) {
		store := litestream.NewStore(nil, litestream.CompactionLevels{{Level: 0}})
		store.CompactionMonitorEnabled = false
		require.NoError(t, store.Open(t.Context()))
		defer store.Close(t.Context())

		server := litestream.NewServer(store)
		server.SocketPath = testSocketPath(t)
		require.NoError(t, server.Start())
		defer server.Close()

		client := newSocketClient(t, server.SocketPath)
		resp, err := client.Get("http://localhost/debug/sync-status?path=/nonexistent/db")
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusNotFound, resp.StatusCode)
	})
}

func newSocketClient(t *testing.T, socketPath string) *http.Client {
	t.Helper()
	return &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			DialContext: func(_ context.Context, _, _ string) (net.Conn, error) {
				return net.DialTimeout("unix", socketPath, 10*time.Second)
			},
		},
	}
}

type stringReaderType struct {
	s string
	i int
}

func stringReader(s string) *stringReaderType {
	return &stringReaderType{s: s}
}

func (r *stringReaderType) Read(p []byte) (n int, err error) {
	if r.i >= len(r.s) {
		return 0, io.EOF
	}
	n = copy(p, r.s[r.i:])
	r.i += n
	return n, nil
}

// shortSocketPath returns a short socket path that won't exceed Unix socket limits.
// Unix sockets have a max path length of ~104 chars on macOS.
func shortSocketPath(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "ls")
	if err != nil {
		t.Fatalf("create temp dir: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return filepath.Join(dir, "s.sock")
}

func TestServer_HandleMonitor(t *testing.T) {
	t.Run("StreamsInitialFullStatus", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		levels := litestream.CompactionLevels{{Level: 0}}
		store := litestream.NewStore([]*litestream.DB{db}, levels)
		store.CompactionMonitorEnabled = false

		if err := store.Open(t.Context()); err != nil {
			t.Fatalf("open store: %v", err)
		}
		defer store.Close(t.Context())

		// Create and sync data
		if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT)`); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := db.Replica.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		// Create server with socket (use short path to avoid Unix socket length limits)
		socketPath := shortSocketPath(t)
		server := litestream.NewServer(store)
		server.SocketPath = socketPath

		if err := server.Start(); err != nil {
			t.Fatalf("start server: %v", err)
		}
		defer server.Close()

		// Connect via Unix socket
		client := &http.Client{
			Transport: &http.Transport{
				DialContext: func(_ context.Context, _, _ string) (net.Conn, error) {
					return net.Dial("unix", socketPath)
				},
			},
		}

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		req, err := http.NewRequestWithContext(ctx, "GET", "http://localhost/monitor", nil)
		if err != nil {
			t.Fatalf("create request: %v", err)
		}

		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("request failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected status 200, got %d", resp.StatusCode)
		}

		contentType := resp.Header.Get("Content-Type")
		if contentType != "application/x-ndjson" {
			t.Errorf("expected Content-Type 'application/x-ndjson', got %q", contentType)
		}

		// Read initial full status event (one event per database)
		scanner := bufio.NewScanner(resp.Body)
		if !scanner.Scan() {
			t.Fatal("expected to read first event")
		}

		var event litestream.StatusEvent
		if err := json.Unmarshal(scanner.Bytes(), &event); err != nil {
			t.Fatalf("unmarshal event: %v", err)
		}

		if event.Type != "full" {
			t.Errorf("expected event type 'full', got %q", event.Type)
		}
		if event.Database == nil {
			t.Fatal("expected non-nil database in full event")
		}
		if event.Database.Path != db.Path() {
			t.Errorf("expected path %q, got %q", db.Path(), event.Database.Path)
		}
	})

	t.Run("StreamsSyncEvents", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		levels := litestream.CompactionLevels{{Level: 0}}
		store := litestream.NewStore([]*litestream.DB{db}, levels)
		store.CompactionMonitorEnabled = false

		// Create server and wire AfterSync before Store.Open (matches daemon startup).
		socketPath := shortSocketPath(t)
		server := litestream.NewServer(store)
		server.SocketPath = socketPath
		server.AttachDB(db)

		if err := store.Open(t.Context()); err != nil {
			t.Fatalf("open store: %v", err)
		}
		defer store.Close(t.Context())

		if err := server.Start(); err != nil {
			t.Fatalf("start server: %v", err)
		}
		defer server.Close()

		// Connect via Unix socket
		client := &http.Client{
			Transport: &http.Transport{
				DialContext: func(_ context.Context, _, _ string) (net.Conn, error) {
					return net.Dial("unix", socketPath)
				},
			},
		}

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		req, err := http.NewRequestWithContext(ctx, "GET", "http://localhost/monitor", nil)
		if err != nil {
			t.Fatalf("create request: %v", err)
		}

		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("request failed: %v", err)
		}
		defer resp.Body.Close()

		scanner := bufio.NewScanner(resp.Body)

		// Skip initial full status
		if !scanner.Scan() {
			t.Fatal("expected to read first event")
		}

		// Now trigger a sync
		if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT)`); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := db.Replica.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}

		// Read sync event
		if !scanner.Scan() {
			if err := scanner.Err(); err != nil {
				t.Fatalf("scanner error: %v", err)
			}
			t.Fatal("expected to read sync event")
		}

		rawLine := scanner.Text()
		if strings.Contains(rawLine, "last_sync_at") {
			t.Errorf("expected zero last_sync_at to be omitted in sync event, got %s", rawLine)
		}

		var event litestream.StatusEvent
		if err := json.Unmarshal([]byte(rawLine), &event); err != nil {
			t.Fatalf("unmarshal event: %v", err)
		}

		if event.Type != "sync" {
			t.Errorf("expected event type 'sync', got %q", event.Type)
		}
		if event.Database == nil {
			t.Fatal("expected non-nil database in sync event")
		}
		if !event.Database.Enabled {
			t.Error("expected enabled=true in sync event")
		}
		if event.Database.ReplicaTXID == "" {
			t.Error("expected non-empty replica_txid in sync event")
		}
	})

	t.Run("ServerShutdownExitsPromptly", func(t *testing.T) {
		levels := litestream.CompactionLevels{{Level: 0}}
		store := litestream.NewStore(nil, levels)

		socketPath := shortSocketPath(t)
		server := litestream.NewServer(store)
		server.SocketPath = socketPath

		if err := server.Start(); err != nil {
			t.Fatalf("start server: %v", err)
		}

		client := &http.Client{
			Transport: &http.Transport{
				DialContext: func(_ context.Context, _, _ string) (net.Conn, error) {
					return net.Dial("unix", socketPath)
				},
			},
		}

		req, err := http.NewRequestWithContext(t.Context(), "GET", "http://localhost/monitor", nil)
		if err != nil {
			t.Fatalf("create request: %v", err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("request failed: %v", err)
		}
		defer resp.Body.Close()

		start := time.Now()
		if err := server.Close(); err != nil {
			t.Fatalf("close server: %v", err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("server.Close() took %v with idle monitor connected, want < 1s", elapsed)
		}
	})

	t.Run("DynamicallyRegisteredDBEmitsSync", func(t *testing.T) {
		levels := litestream.CompactionLevels{{Level: 0}}
		store := litestream.NewStore(nil, levels)
		store.CompactionMonitorEnabled = false
		if err := store.Open(t.Context()); err != nil {
			t.Fatalf("open store: %v", err)
		}
		defer store.Close(t.Context())

		socketPath := shortSocketPath(t)
		server := litestream.NewServer(store)
		server.SocketPath = socketPath
		if err := server.Start(); err != nil {
			t.Fatalf("start server: %v", err)
		}
		defer server.Close()

		client := &http.Client{
			Transport: &http.Transport{
				DialContext: func(_ context.Context, _, _ string) (net.Conn, error) {
					return net.Dial("unix", socketPath)
				},
			},
		}

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		monReq, err := http.NewRequestWithContext(ctx, "GET", "http://localhost/monitor", nil)
		if err != nil {
			t.Fatal(err)
		}
		monResp, err := client.Do(monReq)
		if err != nil {
			t.Fatalf("monitor request: %v", err)
		}
		defer monResp.Body.Close()

		// Create a SQLite database on disk and register it dynamically.
		dbPath := filepath.Join(t.TempDir(), "dyn.db")
		replicaDir := filepath.Join(t.TempDir(), "replica")
		sqldb, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		defer sqldb.Close()
		if _, err := sqldb.ExecContext(ctx, `PRAGMA journal_mode = wal; CREATE TABLE t (id INT);`); err != nil {
			t.Fatal(err)
		}

		regBody, _ := json.Marshal(litestream.RegisterDatabaseRequest{
			Path:       dbPath,
			ReplicaURL: "file://" + replicaDir,
		})
		regResp, err := client.Post("http://localhost/register", "application/json", bytes.NewReader(regBody))
		if err != nil {
			t.Fatalf("register: %v", err)
		}
		regResp.Body.Close()
		if regResp.StatusCode != http.StatusOK {
			t.Fatalf("register status = %d, want 200", regResp.StatusCode)
		}

		syncBody, _ := json.Marshal(litestream.SyncRequest{Path: dbPath, Wait: true, Timeout: 5})
		syncResp, err := client.Post("http://localhost/sync", "application/json", bytes.NewReader(syncBody))
		if err != nil {
			t.Fatalf("sync: %v", err)
		}
		syncResp.Body.Close()
		if syncResp.StatusCode != http.StatusOK {
			t.Fatalf("sync status = %d, want 200", syncResp.StatusCode)
		}

		scanner := bufio.NewScanner(monResp.Body)
		if !scanner.Scan() {
			t.Fatalf("expected sync event for dynamically registered DB, err=%v", scanner.Err())
		}
		var event litestream.StatusEvent
		if err := json.Unmarshal(scanner.Bytes(), &event); err != nil {
			t.Fatalf("unmarshal event: %v", err)
		}
		if event.Type != "sync" || event.Database == nil || event.Database.Path != dbPath || !event.Database.Enabled {
			t.Fatalf("unexpected event: %+v", event)
		}
	})

	t.Run("SnapshotSuppressesCoveredUpdatesWithoutMaskingReset", func(t *testing.T) {
		db1, sqldb1 := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db1, sqldb1)
		db2, sqldb2 := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db2, sqldb2)

		enteredType := make(chan struct{})
		releaseType := make(chan struct{})
		gate := &blockingTypeClient{
			ReplicaClient: db1.Replica.Client,
			entered:       enteredType,
			release:       releaseType,
		}
		db1.Replica.Client = gate

		levels := litestream.CompactionLevels{{Level: 0}}
		store := litestream.NewStore([]*litestream.DB{db1, db2}, levels)
		store.CompactionMonitorEnabled = false

		socketPath := shortSocketPath(t)
		server := litestream.NewServer(store)
		server.SocketPath = socketPath
		server.AttachDB(db1)
		server.AttachDB(db2)

		if err := store.Open(t.Context()); err != nil {
			t.Fatalf("open store: %v", err)
		}
		defer store.Close(t.Context())
		if err := server.Start(); err != nil {
			t.Fatalf("start server: %v", err)
		}
		defer server.Close()

		client := &http.Client{
			Transport: &http.Transport{
				DialContext: func(_ context.Context, _, _ string) (net.Conn, error) {
					return net.Dial("unix", socketPath)
				},
			},
		}

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		gate.armed.Store(true)
		respCh := make(chan *http.Response, 1)
		errCh := make(chan error, 1)
		go func() {
			req, err := http.NewRequestWithContext(ctx, "GET", "http://localhost/monitor", nil)
			if err != nil {
				errCh <- err
				return
			}
			resp, err := client.Do(req)
			if err != nil {
				errCh <- err
				return
			}
			respCh <- resp
		}()

		// Wait until handleMonitor is paused collecting db1's snapshot.
		<-enteredType

		// Complete three real uploads on db2 while db1's snapshot is in progress.
		if _, err := sqldb2.ExecContext(ctx, `CREATE TABLE t (id INT)`); err != nil {
			t.Fatal(err)
		}
		if err := db2.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db2.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := sqldb2.ExecContext(ctx, `INSERT INTO t VALUES (1)`); err != nil {
			t.Fatal(err)
		}
		if err := db2.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db2.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := sqldb2.ExecContext(ctx, `INSERT INTO t VALUES (2)`); err != nil {
			t.Fatal(err)
		}
		if err := db2.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db2.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		db2Pos := db2.Replica.Pos()
		if db2Pos.TXID < 3 {
			t.Fatalf("expected db2 TXID >= 3, got %s", db2Pos.TXID)
		}

		// Release db1 so handleMonitor snapshots db2 at db2Pos and starts streaming.
		close(releaseType)

		var resp *http.Response
		select {
		case err := <-errCh:
			t.Fatalf("monitor request: %v", err)
		case resp = <-respCh:
		}
		defer resp.Body.Close()

		scanner := bufio.NewScanner(resp.Body)
		var events []litestream.StatusEvent
		for range 2 {
			if !scanner.Scan() {
				t.Fatalf("expected full event, err=%v", scanner.Err())
			}
			var ev litestream.StatusEvent
			if err := json.Unmarshal(scanner.Bytes(), &ev); err != nil {
				t.Fatal(err)
			}
			events = append(events, ev)
		}
		if events[1].Type != "full" || events[1].Database.Path != db2.Path() || events[1].Database.ReplicaTXID != db2Pos.TXID.String() {
			t.Fatalf("unexpected db2 full event: %+v (want txid %s)", events[1], db2Pos.TXID)
		}

		// Simulate a post-snapshot reset on db2 (TXID 2 < db2Pos.TXID) followed
		// by a distinct marker on db1. All earlier queued syncs (1..3) must be
		// suppressed while both post-snapshot events are delivered in order.
		server.StatusMonitor.NotifySync(db2, ltx.Pos{TXID: 2})
		server.StatusMonitor.NotifySync(db1, ltx.Pos{TXID: 99})

		var postEvents []litestream.StatusEvent
		for range 2 {
			if !scanner.Scan() {
				t.Fatalf("expected post-snapshot sync event, err=%v", scanner.Err())
			}
			var ev litestream.StatusEvent
			if err := json.Unmarshal(scanner.Bytes(), &ev); err != nil {
				t.Fatal(err)
			}
			postEvents = append(postEvents, ev)
		}
		if postEvents[0].Type != "sync" || postEvents[0].Database.Path != db2.Path() || postEvents[0].Database.ReplicaTXID != ltx.TXID(2).String() {
			t.Fatalf("expected first post-snapshot event to be reset sync TXID 2, got %+v", postEvents[0])
		}
		if postEvents[1].Type != "sync" || postEvents[1].Database.Path != db1.Path() || postEvents[1].Database.ReplicaTXID != ltx.TXID(99).String() {
			t.Fatalf("expected second post-snapshot event to be marker TXID 99 (no stale syncs), got %+v", postEvents[1])
		}
	})

	t.Run("SnapshotPreservesReplacementRegistrationSync", func(t *testing.T) {
		db1, sqldb1 := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db1, sqldb1)
		db2, sqldb2 := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db2, sqldb2)

		enteredType := make(chan struct{})
		releaseType := make(chan struct{})
		gate := &blockingTypeClient{
			ReplicaClient: db1.Replica.Client,
			entered:       enteredType,
			release:       releaseType,
		}
		db1.Replica.Client = gate

		levels := litestream.CompactionLevels{{Level: 0}}
		store := litestream.NewStore([]*litestream.DB{db1, db2}, levels)
		store.CompactionMonitorEnabled = false

		socketPath := shortSocketPath(t)
		server := litestream.NewServer(store)
		server.SocketPath = socketPath
		server.AttachDB(db1)
		server.AttachDB(db2)

		if err := store.Open(t.Context()); err != nil {
			t.Fatalf("open store: %v", err)
		}
		defer store.Close(t.Context())
		if err := server.Start(); err != nil {
			t.Fatalf("start server: %v", err)
		}
		defer server.Close()

		client := &http.Client{
			Transport: &http.Transport{
				DialContext: func(_ context.Context, _, _ string) (net.Conn, error) {
					return net.Dial("unix", socketPath)
				},
			},
		}

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		gate.armed.Store(true)
		respCh := make(chan *http.Response, 1)
		errCh := make(chan error, 1)
		go func() {
			req, err := http.NewRequestWithContext(ctx, "GET", "http://localhost/monitor", nil)
			if err != nil {
				errCh <- err
				return
			}
			resp, err := client.Do(req)
			if err != nil {
				errCh <- err
				return
			}
			respCh <- resp
		}()

		<-enteredType

		// Replace db2 at the same path while db1's snapshot is paused.
		db2Path := db2.Path()
		unregBody, _ := json.Marshal(litestream.UnregisterDatabaseRequest{Path: db2Path, Timeout: 5})
		unregResp, err := client.Post("http://localhost/unregister", "application/json", bytes.NewReader(unregBody))
		if err != nil {
			t.Fatalf("unregister: %v", err)
		}
		unregResp.Body.Close()
		if unregResp.StatusCode != http.StatusOK {
			t.Fatalf("unregister status = %d, want 200", unregResp.StatusCode)
		}

		if _, err := sqldb2.ExecContext(ctx, `CREATE TABLE t (id INT)`); err != nil {
			t.Fatal(err)
		}

		replicaDir := filepath.Join(t.TempDir(), "replica")
		regBody, _ := json.Marshal(litestream.RegisterDatabaseRequest{
			Path:       db2Path,
			ReplicaURL: "file://" + replicaDir,
		})
		regResp, err := client.Post("http://localhost/register", "application/json", bytes.NewReader(regBody))
		if err != nil {
			t.Fatalf("register: %v", err)
		}
		regResp.Body.Close()
		if regResp.StatusCode != http.StatusOK {
			t.Fatalf("register status = %d, want 200", regResp.StatusCode)
		}

		syncBody, _ := json.Marshal(litestream.SyncRequest{Path: db2Path, Wait: true, Timeout: 5})
		syncResp, err := client.Post("http://localhost/sync", "application/json", bytes.NewReader(syncBody))
		if err != nil {
			t.Fatalf("sync: %v", err)
		}
		syncResp.Body.Close()
		if syncResp.StatusCode != http.StatusOK {
			t.Fatalf("sync status = %d, want 200", syncResp.StatusCode)
		}

		close(releaseType)

		var resp *http.Response
		select {
		case err := <-errCh:
			t.Fatalf("monitor request: %v", err)
		case resp = <-respCh:
		}
		defer resp.Body.Close()

		scanner := bufio.NewScanner(resp.Body)
		for range 2 {
			if !scanner.Scan() {
				t.Fatalf("expected full event, err=%v", scanner.Err())
			}
		}

		server.StatusMonitor.NotifySync(db1, ltx.Pos{TXID: 99})

		if !scanner.Scan() {
			t.Fatalf("expected replacement DB sync event, err=%v", scanner.Err())
		}
		var ev litestream.StatusEvent
		if err := json.Unmarshal(scanner.Bytes(), &ev); err != nil {
			t.Fatal(err)
		}
		if ev.Type != "sync" || ev.Database == nil || ev.Database.Path != db2Path || !ev.Database.Enabled {
			t.Fatalf("expected replacement registration sync for %s, got %+v", db2Path, ev)
		}
	})

	t.Run("SnapshotPreservesUploadAfterPartialFailure", func(t *testing.T) {
		db1, sqldb1 := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db1, sqldb1)
		db2, sqldb2 := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db2, sqldb2)

		enteredType := make(chan struct{})
		releaseType := make(chan struct{})
		gate := &blockingTypeClient{
			ReplicaClient: db1.Replica.Client,
			entered:       enteredType,
			release:       releaseType,
		}
		db1.Replica.Client = gate

		failClient := &failOnTXIDClient{
			ReplicaClient: db2.Replica.Client,
			failTXID:      2,
		}
		db2.Replica.Client = failClient

		levels := litestream.CompactionLevels{{Level: 0}}
		store := litestream.NewStore([]*litestream.DB{db1, db2}, levels)
		store.CompactionMonitorEnabled = false

		socketPath := shortSocketPath(t)
		server := litestream.NewServer(store)
		server.SocketPath = socketPath
		server.AttachDB(db1)
		server.AttachDB(db2)

		if err := store.Open(t.Context()); err != nil {
			t.Fatalf("open store: %v", err)
		}
		defer store.Close(t.Context())
		if err := server.Start(); err != nil {
			t.Fatalf("start server: %v", err)
		}
		defer server.Close()

		client := &http.Client{
			Transport: &http.Transport{
				DialContext: func(_ context.Context, _, _ string) (net.Conn, error) {
					return net.Dial("unix", socketPath)
				},
			},
		}

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		gate.armed.Store(true)
		respCh := make(chan *http.Response, 1)
		errCh := make(chan error, 1)
		go func() {
			req, err := http.NewRequestWithContext(ctx, "GET", "http://localhost/monitor", nil)
			if err != nil {
				errCh <- err
				return
			}
			resp, err := client.Do(req)
			if err != nil {
				errCh <- err
				return
			}
			respCh <- resp
		}()

		<-enteredType

		// Produce two local L0 transactions: TXID 1 uploads, TXID 2 fails and invalidates Pos().
		if _, err := sqldb2.ExecContext(ctx, `CREATE TABLE t (id INT)`); err != nil {
			t.Fatal(err)
		}
		if err := db2.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := sqldb2.ExecContext(ctx, `INSERT INTO t VALUES (1)`); err != nil {
			t.Fatal(err)
		}
		if err := db2.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db2.Replica.Sync(ctx); err == nil {
			t.Fatal("expected partial sync failure on TXID 2")
		}
		if !db2.Replica.Pos().IsZero() {
			t.Fatalf("expected replica pos to be cleared after failure, got %s", db2.Replica.Pos())
		}

		close(releaseType)

		var resp *http.Response
		select {
		case err := <-errCh:
			t.Fatalf("monitor request: %v", err)
		case resp = <-respCh:
		}
		defer resp.Body.Close()

		scanner := bufio.NewScanner(resp.Body)
		var fullEvents []litestream.StatusEvent
		for range 2 {
			if !scanner.Scan() {
				t.Fatalf("expected full event, err=%v", scanner.Err())
			}
			var ev litestream.StatusEvent
			if err := json.Unmarshal(scanner.Bytes(), &ev); err != nil {
				t.Fatal(err)
			}
			fullEvents = append(fullEvents, ev)
		}
		if fullEvents[1].Database.ReplicaTXID != "" {
			t.Fatalf("expected empty replica_txid in full snapshot after partial failure, got %q", fullEvents[1].Database.ReplicaTXID)
		}

		server.StatusMonitor.NotifySync(db1, ltx.Pos{TXID: 99})

		if !scanner.Scan() {
			t.Fatalf("expected preserved TXID 1 sync event, err=%v", scanner.Err())
		}
		var ev litestream.StatusEvent
		if err := json.Unmarshal(scanner.Bytes(), &ev); err != nil {
			t.Fatal(err)
		}
		if ev.Type != "sync" || ev.Database == nil || ev.Database.Path != db2.Path() || ev.Database.ReplicaTXID != ltx.TXID(1).String() {
			t.Fatalf("expected preserved sync TXID 1 for %s, got %+v", db2.Path(), ev)
		}
	})

	t.Run("OverflowEmitsTerminalEvent", func(t *testing.T) {
		db, sqldb := testingutil.MustOpenDBs(t)
		defer testingutil.MustCloseDBs(t, db, sqldb)

		enteredType := make(chan struct{})
		releaseType := make(chan struct{})
		gate := &blockingTypeClient{
			ReplicaClient: db.Replica.Client,
			entered:       enteredType,
			release:       releaseType,
		}
		db.Replica.Client = gate

		levels := litestream.CompactionLevels{{Level: 0}}
		store := litestream.NewStore([]*litestream.DB{db}, levels)
		store.CompactionMonitorEnabled = false

		socketPath := shortSocketPath(t)
		server := litestream.NewServer(store)
		server.SocketPath = socketPath
		if err := store.Open(t.Context()); err != nil {
			t.Fatalf("open store: %v", err)
		}
		defer store.Close(t.Context())
		if err := server.Start(); err != nil {
			t.Fatalf("start server: %v", err)
		}
		defer server.Close()

		client := &http.Client{
			Transport: &http.Transport{
				DialContext: func(_ context.Context, _, _ string) (net.Conn, error) {
					return net.Dial("unix", socketPath)
				},
			},
		}

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		gate.armed.Store(true)
		respCh := make(chan *http.Response, 1)
		errCh := make(chan error, 1)
		go func() {
			req, err := http.NewRequestWithContext(ctx, "GET", "http://localhost/monitor", nil)
			if err != nil {
				errCh <- err
				return
			}
			resp, err := client.Do(req)
			if err != nil {
				errCh <- err
				return
			}
			respCh <- resp
		}()

		<-enteredType
		// Overflow the 64-item subscriber buffer before handleMonitor starts draining.
		for i := range 65 {
			server.StatusMonitor.NotifySync(db, ltx.Pos{TXID: ltx.TXID(i + 1)})
		}
		close(releaseType)

		var resp *http.Response
		select {
		case err := <-errCh:
			t.Fatalf("monitor request: %v", err)
		case resp = <-respCh:
		}
		defer resp.Body.Close()

		scanner := bufio.NewScanner(resp.Body)
		sawOverflow := false
		for scanner.Scan() {
			var ev litestream.StatusEvent
			if err := json.Unmarshal(scanner.Bytes(), &ev); err != nil {
				t.Fatal(err)
			}
			if ev.Type == "overflow" {
				if ev.Error == "" {
					t.Error("expected non-empty error on overflow event")
				}
				sawOverflow = true
			}
		}
		if !sawOverflow {
			t.Fatal("expected terminal overflow event before EOF")
		}
	})

	t.Run("ClientDisconnect", func(t *testing.T) {
		levels := litestream.CompactionLevels{{Level: 0}}
		store := litestream.NewStore(nil, levels)

		socketPath := shortSocketPath(t)
		server := litestream.NewServer(store)
		server.SocketPath = socketPath

		if err := server.Start(); err != nil {
			t.Fatalf("start server: %v", err)
		}
		defer server.Close()

		// Connect and immediately disconnect
		conn, err := net.Dial("unix", socketPath)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}

		// Send HTTP request
		_, err = conn.Write([]byte("GET /monitor HTTP/1.1\r\nHost: localhost\r\n\r\n"))
		if err != nil {
			t.Fatalf("write: %v", err)
		}

		// Close connection
		conn.Close()

		// Server should handle this gracefully (test passes if no panic)
	})
}

func TestServer_SocketPermissions(t *testing.T) {
	levels := litestream.CompactionLevels{{Level: 0}}
	store := litestream.NewStore(nil, levels)

	socketPath := shortSocketPath(t)
	server := litestream.NewServer(store)
	server.SocketPath = socketPath
	server.SocketPerms = 0600

	if err := server.Start(); err != nil {
		t.Fatalf("start server: %v", err)
	}
	defer server.Close()

	info, err := os.Stat(socketPath)
	if err != nil {
		t.Fatalf("stat socket: %v", err)
	}

	perm := info.Mode().Perm()
	if perm != 0600 {
		t.Errorf("expected socket permissions 0600, got %o", perm)
	}
}

type blockingTypeClient struct {
	litestream.ReplicaClient
	entered chan struct{}
	release chan struct{}
	armed   atomic.Bool
	once    atomic.Bool
}

func (c *blockingTypeClient) Type() string {
	if c.armed.Load() && c.once.CompareAndSwap(false, true) {
		close(c.entered)
		<-c.release
	}
	return c.ReplicaClient.Type()
}

type failOnTXIDClient struct {
	litestream.ReplicaClient
	failTXID ltx.TXID
}

func (c *failOnTXIDClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if level == 0 && maxTXID == c.failTXID {
		return nil, fmt.Errorf("injected write failure for txid %s", maxTXID)
	}
	return c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
}
