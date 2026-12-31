package main_test

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/benbjohnson/litestream"
	main "github.com/benbjohnson/litestream/cmd/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/internal/testingutil"
)

func TestReplicateCommand_ParseFlags_OnceFlags(t *testing.T) {
	t.Run("OnceFlag", func(t *testing.T) {
		cmd := main.NewReplicateCommand()
		args := []string{"-once", "test.db", "file:///tmp/replica"}
		err := cmd.ParseFlags(context.Background(), args)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("OnceWithForceSnapshot", func(t *testing.T) {
		cmd := main.NewReplicateCommand()
		args := []string{"-once", "-force-snapshot", "test.db", "file:///tmp/replica"}
		err := cmd.ParseFlags(context.Background(), args)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("OnceWithEnforceRetention", func(t *testing.T) {
		cmd := main.NewReplicateCommand()
		args := []string{"-once", "-enforce-retention", "test.db", "file:///tmp/replica"}
		err := cmd.ParseFlags(context.Background(), args)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("OnceWithAllFlags", func(t *testing.T) {
		cmd := main.NewReplicateCommand()
		args := []string{"-once", "-force-snapshot", "-enforce-retention", "test.db", "file:///tmp/replica"}
		err := cmd.ParseFlags(context.Background(), args)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("ForceSnapshotRequiresOnce", func(t *testing.T) {
		cmd := main.NewReplicateCommand()
		args := []string{"-force-snapshot", "test.db", "file:///tmp/replica"}
		err := cmd.ParseFlags(context.Background(), args)
		if err == nil {
			t.Fatal("expected error when -force-snapshot is used without -once")
		}
		expectedError := "cannot specify -force-snapshot flag without -once"
		if !strings.Contains(err.Error(), expectedError) {
			t.Errorf("expected error message to contain %q, got %q", expectedError, err.Error())
		}
	})

	t.Run("EnforceRetentionRequiresOnce", func(t *testing.T) {
		cmd := main.NewReplicateCommand()
		args := []string{"-enforce-retention", "test.db", "file:///tmp/replica"}
		err := cmd.ParseFlags(context.Background(), args)
		if err == nil {
			t.Fatal("expected error when -enforce-retention is used without -once")
		}
		expectedError := "cannot specify -enforce-retention flag without -once"
		if !strings.Contains(err.Error(), expectedError) {
			t.Errorf("expected error message to contain %q, got %q", expectedError, err.Error())
		}
	})

	t.Run("OnceAndExecMutuallyExclusive", func(t *testing.T) {
		cmd := main.NewReplicateCommand()
		args := []string{"-once", "-exec", "echo test", "test.db", "file:///tmp/replica"}
		err := cmd.ParseFlags(context.Background(), args)
		if err == nil {
			t.Fatal("expected error when -once and -exec are both specified")
		}
		expectedError := "cannot specify -once flag with -exec"
		if !strings.Contains(err.Error(), expectedError) {
			t.Errorf("expected error message to contain %q, got %q", expectedError, err.Error())
		}
	})
}

func TestReplicateCommand_ParseFlags_FlagPositioning(t *testing.T) {
	t.Run("ExecFlagAfterPositionalArgs", func(t *testing.T) {
		cmd := main.NewReplicateCommand()

		// Test the scenario from issue #245: -exec flag after positional arguments
		args := []string{"test.db", "s3://bucket/test.db", "-exec", "echo test"}

		err := cmd.ParseFlags(context.Background(), args)
		if err == nil {
			t.Fatal("expected error when -exec flag is positioned after positional arguments")
		}

		expectedError := `flag "-exec" must be positioned before DB_PATH and REPLICA_URL arguments`
		if !strings.Contains(err.Error(), expectedError) {
			t.Errorf("expected error message to contain %q, got %q", expectedError, err.Error())
		}
	})

	t.Run("ExecFlagBeforePositionalArgs", func(t *testing.T) {
		cmd := main.NewReplicateCommand()

		// Test the correct usage: -exec flag before positional arguments
		args := []string{"-exec", "echo test", "test.db", "s3://bucket/test.db"}

		err := cmd.ParseFlags(context.Background(), args)
		if err != nil {
			t.Fatalf("unexpected error when -exec flag is positioned correctly: %v", err)
		}

		// Verify the exec command was set correctly
		if cmd.Config.Exec != "echo test" {
			t.Errorf("expected exec command to be %q, got %q", "echo test", cmd.Config.Exec)
		}
	})

	t.Run("ConfigFlagAfterPositionalArgs", func(t *testing.T) {
		cmd := main.NewReplicateCommand()

		// Test other flags after positional arguments
		args := []string{"test.db", "s3://bucket/test.db", "-config", "/path/to/config"}

		err := cmd.ParseFlags(context.Background(), args)
		if err == nil {
			t.Fatal("expected error when -config flag is positioned after positional arguments")
		}

		expectedError := `flag "-config" must be positioned before DB_PATH and REPLICA_URL arguments`
		if !strings.Contains(err.Error(), expectedError) {
			t.Errorf("expected error message to contain %q, got %q", expectedError, err.Error())
		}
	})

	t.Run("MultipleFlags", func(t *testing.T) {
		cmd := main.NewReplicateCommand()

		// Test multiple flags in correct position
		args := []string{"-exec", "echo test", "-no-expand-env", "test.db", "s3://bucket/test.db"}

		err := cmd.ParseFlags(context.Background(), args)
		if err != nil {
			t.Fatalf("unexpected error with multiple flags positioned correctly: %v", err)
		}

		// Verify the exec command was set correctly
		if cmd.Config.Exec != "echo test" {
			t.Errorf("expected exec command to be %q, got %q", "echo test", cmd.Config.Exec)
		}
	})

	t.Run("OnlyDatabasePathProvided", func(t *testing.T) {
		cmd := main.NewReplicateCommand()

		// Test with only database path (should error but for different reason)
		args := []string{"test.db"}

		err := cmd.ParseFlags(context.Background(), args)
		if err == nil {
			t.Fatal("expected error when only database path is provided without replica URL")
		}

		// Should get the "must specify at least one replica URL" error, not the flag positioning error
		expectedError := "must specify at least one replica URL"
		if !strings.Contains(err.Error(), expectedError) {
			t.Errorf("expected error message to contain %q, got %q", expectedError, err.Error())
		}
	})
}

func TestReplicateCommand_ParseFlags_EmptyDatabasePath(t *testing.T) {
	cmd := main.NewReplicateCommand()
	err := cmd.ParseFlags(t.Context(), []string{"", "file:///tmp/replica"})
	if err == nil || err.Error() != "database path cannot be empty" {
		t.Fatalf("expected an empty database path error, got %v", err)
	}
}

func TestReplicateCommand_ParseFlags_LogLevel(t *testing.T) {
	t.Run("LogLevelWithCLIArgs", func(t *testing.T) {
		cmd := main.NewReplicateCommand()
		args := []string{"-log-level", "debug", "test.db", "file:///tmp/replica"}
		err := cmd.ParseFlags(context.Background(), args)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cmd.Config.Logging.Level != "debug" {
			t.Errorf("expected log level to be %q, got %q", "debug", cmd.Config.Logging.Level)
		}
	})

	t.Run("LogLevelTrace", func(t *testing.T) {
		cmd := main.NewReplicateCommand()
		args := []string{"-log-level", "trace", "test.db", "file:///tmp/replica"}
		err := cmd.ParseFlags(context.Background(), args)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cmd.Config.Logging.Level != "trace" {
			t.Errorf("expected log level to be %q, got %q", "trace", cmd.Config.Logging.Level)
		}
	})

	t.Run("LogLevelError", func(t *testing.T) {
		cmd := main.NewReplicateCommand()
		args := []string{"-log-level", "error", "test.db", "file:///tmp/replica"}
		err := cmd.ParseFlags(context.Background(), args)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cmd.Config.Logging.Level != "error" {
			t.Errorf("expected log level to be %q, got %q", "error", cmd.Config.Logging.Level)
		}
	})

	t.Run("LogLevelDefaultsToInfo", func(t *testing.T) {
		cmd := main.NewReplicateCommand()
		args := []string{"test.db", "file:///tmp/replica"}
		err := cmd.ParseFlags(context.Background(), args)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cmd.Config.Logging.Level != "INFO" {
			t.Errorf("expected log level to default to %q, got %q", "INFO", cmd.Config.Logging.Level)
		}
	})

	t.Run("LogLevelWithOtherFlags", func(t *testing.T) {
		cmd := main.NewReplicateCommand()
		args := []string{"-log-level", "warn", "-once", "test.db", "file:///tmp/replica"}
		err := cmd.ParseFlags(context.Background(), args)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cmd.Config.Logging.Level != "warn" {
			t.Errorf("expected log level to be %q, got %q", "warn", cmd.Config.Logging.Level)
		}
	})

	t.Run("LogLevelAfterPositionalArgs", func(t *testing.T) {
		cmd := main.NewReplicateCommand()
		args := []string{"test.db", "file:///tmp/replica", "-log-level", "debug"}
		err := cmd.ParseFlags(context.Background(), args)
		if err == nil {
			t.Fatal("expected error when -log-level flag is positioned after positional arguments")
		}
		expectedError := `flag "-log-level" must be positioned before DB_PATH and REPLICA_URL arguments`
		if !strings.Contains(err.Error(), expectedError) {
			t.Errorf("expected error message to contain %q, got %q", expectedError, err.Error())
		}
	})

	t.Run("LogLevelFlagOverridesEnvVar", func(t *testing.T) {
		// Set LOG_LEVEL env var to a different value
		oldEnv := os.Getenv("LOG_LEVEL")
		os.Setenv("LOG_LEVEL", "error")
		defer func() {
			if oldEnv == "" {
				os.Unsetenv("LOG_LEVEL")
			} else {
				os.Setenv("LOG_LEVEL", oldEnv)
			}
		}()

		cmd := main.NewReplicateCommand()
		args := []string{"-log-level", "debug", "test.db", "file:///tmp/replica"}
		err := cmd.ParseFlags(context.Background(), args)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		// CLI flag should take precedence, setting LOG_LEVEL env var to "debug"
		if got := os.Getenv("LOG_LEVEL"); got != "debug" {
			t.Errorf("expected LOG_LEVEL env var to be %q (CLI flag), got %q", "debug", got)
		}
		if cmd.Config.Logging.Level != "debug" {
			t.Errorf("expected config log level to be %q, got %q", "debug", cmd.Config.Logging.Level)
		}
	})
}

func TestReplicateCommand_Run_PathIsDirectory(t *testing.T) {
	// run parses args and runs the replicate command, closing it at the end
	// of the test if it started.
	run := func(t *testing.T, args ...string) error {
		t.Helper()
		cmd := main.NewReplicateCommand()
		if err := cmd.ParseFlags(context.Background(), args); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if err := cmd.Run(context.Background()); err != nil {
			return err
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := cmd.Close(ctx); err != nil {
				t.Errorf("close: %v", err)
			}
		})
		return nil
	}

	writeConfig := func(t *testing.T, dbPath string) string {
		t.Helper()
		dir := t.TempDir()
		configPath := filepath.Join(dir, "litestream.yml")
		config := fmt.Sprintf("dbs:\n  - path: %q\n    replica:\n      type: file\n      path: %q\n", dbPath, filepath.Join(dir, "replica"))
		if err := os.WriteFile(configPath, []byte(config), 0o600); err != nil {
			t.Fatal(err)
		}
		return configPath
	}

	expectDirectoryError := func(t *testing.T, err error, dbPath string) {
		t.Helper()
		if err == nil {
			t.Fatal("expected error when the database path is a directory")
		}
		if !strings.Contains(err.Error(), "database path is a directory, not a SQLite database file") {
			t.Fatalf("unexpected error: %v", err)
		}
		if !strings.Contains(err.Error(), dbPath) {
			t.Fatalf("expected error to contain path %s, got %v", dbPath, err)
		}
	}

	t.Run("ConfigPathIsDirectory", func(t *testing.T) {
		dbPath := t.TempDir()
		err := run(t, "-config", writeConfig(t, dbPath))
		expectDirectoryError(t, err, dbPath)
	})

	t.Run("CLIPathIsDirectory", func(t *testing.T) {
		dbPath := t.TempDir()
		replicaURL := "file://" + filepath.ToSlash(filepath.Join(t.TempDir(), "replica"))
		err := run(t, dbPath, replicaURL)
		expectDirectoryError(t, err, dbPath)
	})

	t.Run("MCPEnabled", func(t *testing.T) {
		dbPath := t.TempDir()
		cmd := main.NewReplicateCommand()
		if err := cmd.ParseFlags(t.Context(), []string{"-config", writeConfig(t, dbPath)}); err != nil {
			t.Fatal(err)
		}
		cmd.Config.MCPAddr = "127.0.0.1:0"
		expectDirectoryError(t, cmd.Run(t.Context()), dbPath)
		if cmd.MCP != nil {
			t.Fatal("initialized MCP with an invalid database path")
		}
		if err := cmd.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("ExistingFile", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "db.sqlite")
		createWALSQLiteDB(t, dbPath, "x")
		if err := run(t, "-config", writeConfig(t, dbPath)); err != nil {
			t.Fatalf("unexpected error for an existing database file: %v", err)
		}
	})

	t.Run("NonexistentPath", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "db.sqlite")
		if err := run(t, "-config", writeConfig(t, dbPath)); err != nil {
			t.Fatalf("unexpected error for a database that does not exist yet: %v", err)
		}
	})
}

func TestNewMetricsServer(t *testing.T) {
	srv := main.NewMetricsServer("127.0.0.1:9093")
	if srv.Addr != "127.0.0.1:9093" {
		t.Fatalf("Addr = %q, want %q", srv.Addr, "127.0.0.1:9093")
	}
	if srv.ReadHeaderTimeout <= 0 {
		t.Fatalf("ReadHeaderTimeout = %v, want > 0", srv.ReadHeaderTimeout)
	}

	t.Run("serves /metrics", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		srv.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /metrics status = %d, want %d", rec.Code, http.StatusOK)
		}
	})

	t.Run("does not expose /debug/pprof/", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil)
		srv.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("GET /debug/pprof/ status = %d, want %d", rec.Code, http.StatusNotFound)
		}
	})
}

func TestReplicateCommand_Run_RestoreIfDBNotExists_OrphanedSidecars(t *testing.T) {
	queryRowCount := func(t *testing.T, dbPath string) int {
		t.Helper()
		sqldb, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatalf("open sqlite %s: %v", dbPath, err)
		}
		defer func() {
			if err := sqldb.Close(); err != nil {
				t.Errorf("close sqlite %s: %v", dbPath, err)
			}
		}()

		var integrity string
		if err := sqldb.QueryRowContext(t.Context(), `PRAGMA integrity_check`).Scan(&integrity); err != nil {
			t.Fatalf("integrity_check %s: %v", dbPath, err)
		}
		if integrity != "ok" {
			t.Fatalf("integrity_check %s = %q, want %q", dbPath, integrity, "ok")
		}

		var count int
		if err := sqldb.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM t`).Scan(&count); err != nil {
			t.Fatalf("query count %s: %v", dbPath, err)
		}
		return count
	}

	restoreAndCount := func(t *testing.T, replicaDir string) int {
		t.Helper()
		checkPath := filepath.Join(t.TempDir(), "check.db")
		client := file.NewReplicaClient(replicaDir)
		r := litestream.NewReplicaWithClient(nil, client)
		opt := litestream.NewRestoreOptions()
		opt.OutputPath = checkPath
		if err := r.Restore(t.Context(), opt); err != nil {
			t.Fatalf("restore verification db: %v", err)
		}
		return queryRowCount(t, checkPath)
	}

	openFileReplicaDB := func(t *testing.T, dbPath, replicaDir string) *litestream.DB {
		t.Helper()
		lsDB := testingutil.NewDB(t, dbPath)
		lsDB.MonitorInterval = 0
		lsDB.ShutdownSyncTimeout = 0
		lsDB.Replica = litestream.NewReplicaWithClient(lsDB, file.NewReplicaClient(replicaDir))
		lsDB.Replica.MonitorEnabled = false
		if err := lsDB.Open(); err != nil {
			t.Fatal(err)
		}
		return lsDB
	}

	wantSidecarErr := func(sidecarPath string) string {
		return "cannot restore, SQLite sidecar path already exists: " + sidecarPath + "; stop writers and inspect or remove sidecars, or run 'litestream restore -force'"
	}

	// Setup reproduces issue #1766:
	// 1. Host A writes 2 rows in WAL mode and replicates to backup.
	//    A real uncheckpointed -wal file with those 2 rows is left on disk.
	// 2. Host B restores from backup, writes 3 more rows (5 total), and
	//    replicates to the same backup.
	setupIssue1766 := func(t *testing.T) (dbA, replicaDir string, walBytes []byte) {
		t.Helper()
		ctx := t.Context()
		root := t.TempDir()
		dirA := filepath.Join(root, "a")
		dirB := filepath.Join(root, "b")
		replicaDir = filepath.Join(root, "backup")
		if err := os.MkdirAll(dirA, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(dirB, 0o755); err != nil {
			t.Fatal(err)
		}

		dbA = filepath.Join(dirA, "app.db")
		lsDB := openFileReplicaDB(t, dbA, replicaDir)

		sqlA := testingutil.MustOpenSQLDB(t, dbA)
		if _, err := sqlA.ExecContext(ctx, `CREATE TABLE t (v TEXT)`); err != nil {
			t.Fatal(err)
		}
		if _, err := sqlA.ExecContext(ctx, `INSERT INTO t (v) VALUES ('old'), ('old 2')`); err != nil {
			t.Fatal(err)
		}
		if err := lsDB.SyncAndWait(ctx); err != nil {
			t.Fatal(err)
		}

		// Capture the live WAL file containing the old 2 rows before closing
		// (closing all SQLite connections may checkpoint the WAL on disk).
		var err error
		walBytes, err = os.ReadFile(dbA + "-wal")
		if err != nil {
			t.Fatalf("read host A WAL: %v", err)
		}
		if len(walBytes) == 0 {
			t.Fatal("expected non-empty WAL on host A")
		}

		if err := sqlA.Close(); err != nil {
			t.Fatal(err)
		}
		if err := lsDB.Close(ctx); err != nil {
			t.Fatal(err)
		}

		// Host B restores from backup, adds 3 more rows (5 total), and replicates.
		dbB := filepath.Join(dirB, "app.db")
		rB := litestream.NewReplicaWithClient(nil, file.NewReplicaClient(replicaDir))
		opt := litestream.NewRestoreOptions()
		opt.OutputPath = dbB
		if err := rB.Restore(ctx, opt); err != nil {
			t.Fatalf("restore host B: %v", err)
		}

		lsDBB := openFileReplicaDB(t, dbB, replicaDir)

		sqlB := testingutil.MustOpenSQLDB(t, dbB)
		if _, err := sqlB.ExecContext(ctx, `INSERT INTO t (v) VALUES ('new 1'), ('new 2'), ('new 3')`); err != nil {
			t.Fatal(err)
		}
		if err := lsDBB.SyncAndWait(ctx); err != nil {
			t.Fatal(err)
		}
		if err := sqlB.Close(); err != nil {
			t.Fatal(err)
		}
		if err := lsDBB.Close(ctx); err != nil {
			t.Fatal(err)
		}

		if got := restoreAndCount(t, replicaDir); got != 5 {
			t.Fatalf("backup row count before host A restart = %d, want 5", got)
		}
		return dbA, replicaDir, walBytes
	}

	t.Run("LeftoverWALRefusesRestoreAndPreservesBackup", func(t *testing.T) {
		dbA, replicaDir, walBytes := setupIssue1766(t)

		// Remove only app.db, leaving the stale -wal with old 2-row frames.
		if err := os.Remove(dbA); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dbA+"-wal", walBytes, 0o600); err != nil {
			t.Fatal(err)
		}

		cmd := main.NewReplicateCommand()
		replicaURL := "file://" + filepath.ToSlash(replicaDir)
		if err := cmd.ParseFlags(t.Context(), []string{"-once", "-restore-if-db-not-exists", dbA, replicaURL}); err != nil {
			t.Fatalf("parse flags: %v", err)
		}
		err := cmd.Run(t.Context())
		if err == nil {
			_ = cmd.Close(t.Context())
			t.Fatal("expected error when leftover -wal exists next to missing db")
		}
		want := wantSidecarErr(dbA + "-wal")
		if err.Error() != want {
			t.Fatalf("got error %q, want %q", err.Error(), want)
		}

		// app.db must not have been created and the stale -wal must be untouched.
		if _, statErr := os.Stat(dbA); !os.IsNotExist(statErr) {
			t.Fatalf("expected %s not to exist, stat err=%v", dbA, statErr)
		}
		gotWAL, readErr := os.ReadFile(dbA + "-wal")
		if readErr != nil || string(gotWAL) != string(walBytes) {
			t.Fatalf("expected leftover -wal to remain untouched, err=%v", readErr)
		}

		// Backup must still contain all 5 rows (stale WAL was never replayed/backed up).
		if got := restoreAndCount(t, replicaDir); got != 5 {
			t.Fatalf("backup row count after refused restore = %d, want 5", got)
		}
	})

	t.Run("OrphanedSidecarSuffixes", func(t *testing.T) {
		// Empty replica dir also verifies first-start refusal before replica access.
		replicaURL := "file://" + filepath.ToSlash(t.TempDir())

		for _, suffix := range []string{"-wal", "-shm", "-journal"} {
			t.Run(suffix, func(t *testing.T) {
				dbPath := filepath.Join(t.TempDir(), "app.db")
				sidecarPath := dbPath + suffix
				if err := os.WriteFile(sidecarPath, []byte("stale"), 0o600); err != nil {
					t.Fatal(err)
				}

				cmd := main.NewReplicateCommand()
				if err := cmd.ParseFlags(t.Context(), []string{"-once", "-restore-if-db-not-exists", dbPath, replicaURL}); err != nil {
					t.Fatalf("parse flags: %v", err)
				}
				err := cmd.Run(t.Context())
				want := wantSidecarErr(sidecarPath)
				if err == nil || err.Error() != want {
					if err == nil {
						_ = cmd.Close(t.Context())
					}
					t.Fatalf("got error %v, want %q", err, want)
				}
				if _, statErr := os.Stat(dbPath); !os.IsNotExist(statErr) {
					t.Fatalf("expected %s not to exist, stat err=%v", dbPath, statErr)
				}
				if buf, readErr := os.ReadFile(sidecarPath); readErr != nil || string(buf) != "stale" {
					t.Fatalf("sidecar modified: content=%q, err=%v", buf, readErr)
				}
			})
		}

		t.Run("DanglingSymlinkWAL", func(t *testing.T) {
			dbPath := filepath.Join(t.TempDir(), "app.db")
			sidecarPath := dbPath + "-wal"
			if err := os.Symlink(filepath.Join(t.TempDir(), "missing-target"), sidecarPath); err != nil {
				t.Fatal(err)
			}

			cmd := main.NewReplicateCommand()
			if err := cmd.ParseFlags(t.Context(), []string{"-once", "-restore-if-db-not-exists", dbPath, replicaURL}); err != nil {
				t.Fatalf("parse flags: %v", err)
			}
			err := cmd.Run(t.Context())
			want := wantSidecarErr(sidecarPath)
			if err == nil || err.Error() != want {
				if err == nil {
					_ = cmd.Close(t.Context())
				}
				t.Fatalf("got error %v, want %q", err, want)
			}
		})
	})

	t.Run("CleanSidecarsRestoresAndPreservesAllRows", func(t *testing.T) {
		dbA, replicaDir, _ := setupIssue1766(t)

		// Remove app.db and all sidecars cleanly.
		for _, p := range []string{dbA, dbA + "-wal", dbA + "-shm", dbA + "-journal"} {
			if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
		}

		cmd := main.NewReplicateCommand()
		replicaURL := "file://" + filepath.ToSlash(replicaDir)
		if err := cmd.ParseFlags(t.Context(), []string{"-restore-if-db-not-exists", dbA, replicaURL}); err != nil {
			t.Fatalf("parse flags: %v", err)
		}
		if err := cmd.Run(t.Context()); err != nil {
			t.Fatalf("unexpected error with clean sidecars: %v", err)
		}
		if err := cmd.Close(t.Context()); err != nil {
			t.Fatalf("close: %v", err)
		}

		if got := queryRowCount(t, dbA); got != 5 {
			t.Fatalf("restored db row count = %d, want 5", got)
		}
		if got := restoreAndCount(t, replicaDir); got != 5 {
			t.Fatalf("backup row count after clean restore = %d, want 5", got)
		}
	})

	t.Run("ExistingDBWithSidecarsSkipsRestore", func(t *testing.T) {
		replicaDir := t.TempDir()
		seedPath := filepath.Join(t.TempDir(), "seed.db")
		lsSeed := openFileReplicaDB(t, seedPath, replicaDir)
		sqlSeed := testingutil.MustOpenSQLDB(t, seedPath)
		if _, err := sqlSeed.ExecContext(t.Context(), `CREATE TABLE test (value TEXT); INSERT INTO test (value) VALUES ('from-backup')`); err != nil {
			t.Fatal(err)
		}
		if err := lsSeed.SyncAndWait(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := sqlSeed.Close(); err != nil {
			t.Fatal(err)
		}
		if err := lsSeed.Close(t.Context()); err != nil {
			t.Fatal(err)
		}

		dbPath := filepath.Join(t.TempDir(), "app.db")
		createWALSQLiteDB(t, dbPath, "local-only")
		// Ensure a sidecar exists alongside the existing DB.
		if err := os.WriteFile(dbPath+"-wal", []byte{}, 0o600); err != nil {
			t.Fatal(err)
		}

		cmd := main.NewReplicateCommand()
		replicaURL := "file://" + filepath.ToSlash(replicaDir)
		if err := cmd.ParseFlags(t.Context(), []string{"-restore-if-db-not-exists", dbPath, replicaURL}); err != nil {
			t.Fatalf("parse flags: %v", err)
		}
		if err := cmd.Run(t.Context()); err != nil {
			t.Fatalf("unexpected error when db already exists: %v", err)
		}
		if err := cmd.Close(t.Context()); err != nil {
			t.Fatalf("close: %v", err)
		}

		sqldb, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatalf("open sqlite %s: %v", dbPath, err)
		}
		defer func() { _ = sqldb.Close() }()
		var val string
		if err := sqldb.QueryRowContext(t.Context(), `SELECT value FROM test`).Scan(&val); err != nil {
			t.Fatalf("query local db: %v", err)
		}
		if val != "local-only" {
			t.Fatalf("existing db value = %q, want %q", val, "local-only")
		}
	})
}
