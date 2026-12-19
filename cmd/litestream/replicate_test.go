package main_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	main "github.com/benbjohnson/litestream/cmd/litestream"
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

func TestReplicateCommand_Run_WhitespaceOnlyExec(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db.sqlite")
	createWALSQLiteDB(t, dbPath, "x")
	replicaURL := "file://" + filepath.ToSlash(filepath.Join(dir, "replica"))

	cmd := main.NewReplicateCommand()
	if err := cmd.ParseFlags(t.Context(), []string{"-exec", "   ", dbPath, replicaURL}); err != nil {
		t.Fatalf("ParseFlags() error = %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = cmd.Close(ctx)
	})

	err := cmd.Run(t.Context())
	if err == nil {
		t.Fatal("expected error for whitespace-only -exec command, got nil")
	}
	if !strings.Contains(err.Error(), "empty") {
		t.Fatalf("expected empty exec command error, got: %v", err)
	}
}

func TestReplicateCommand_Run_RestoreIfNotExistsSurfacesStatError(t *testing.T) {
	dir := t.TempDir()
	// Create a regular file where a parent directory is expected so os.Stat
	// on dbPath fails with ENOTDIR rather than ErrNotExist.
	blockingFile := filepath.Join(dir, "not-a-dir")
	if err := os.WriteFile(blockingFile, []byte("file"), 0o600); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(blockingFile, "app.db")
	replicaURL := "file://" + filepath.ToSlash(filepath.Join(dir, "replica"))

	cmd := main.NewReplicateCommand()
	if err := cmd.ParseFlags(t.Context(), []string{"-restore-if-db-not-exists", dbPath, replicaURL}); err != nil {
		t.Fatalf("ParseFlags() error = %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = cmd.Close(ctx)
	})

	err := cmd.Run(t.Context())
	if err == nil {
		t.Fatal("expected error when database path cannot be stat'd, got nil")
	}
	if !strings.Contains(err.Error(), "cannot access database path") {
		t.Fatalf("expected stat error from restoreIfNeeded, got: %v", err)
	}
	if cmd.Store != nil {
		t.Fatal("expected Store not to be initialized when restoreIfNeeded encounters a stat error")
	}
}
