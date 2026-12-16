package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/superfly/ltx"

	litestream "github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/internal/testingutil"
)

func TestRestoreCommand_FollowIntervalFlag(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		wantVal time.Duration
		wantErr bool
	}{
		{
			name:    "Default",
			args:    []string{"/tmp/db"},
			wantVal: time.Second,
		},
		{
			name:    "CustomValue",
			args:    []string{"-follow-interval", "500ms", "/tmp/db"},
			wantVal: 500 * time.Millisecond,
		},
		{
			name:    "LongerInterval",
			args:    []string{"-follow-interval", "5s", "/tmp/db"},
			wantVal: 5 * time.Second,
		},
		{
			name:    "InvalidDuration",
			args:    []string{"-follow-interval", "notaduration", "/tmp/db"},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opt := litestream.NewRestoreOptions()
			fs := flag.NewFlagSet("test", flag.ContinueOnError)
			fs.DurationVar(&opt.FollowInterval, "follow-interval", opt.FollowInterval, "polling interval for follow mode")

			err := fs.Parse(tt.args)
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if opt.FollowInterval != tt.wantVal {
				t.Fatalf("FollowInterval=%v, want %v", opt.FollowInterval, tt.wantVal)
			}
		})
	}
}

func TestRestoreCommand_FollowLockTimeoutFlag(t *testing.T) {
	t.Run("RejectsNonPositiveAndInvalid", func(t *testing.T) {
		for _, tt := range []struct {
			name    string
			val     string
			wantErr string
		}{
			{name: "Zero", val: "0", wantErr: "-follow-lock-timeout must be positive"},
			{name: "Negative", val: "-1s", wantErr: "-follow-lock-timeout must be positive"},
			{name: "InvalidDuration", val: "notaduration", wantErr: "invalid value"},
		} {
			t.Run(tt.name, func(t *testing.T) {
				cmd := &RestoreCommand{}
				err := cmd.Run(context.Background(), []string{"-follow-lock-timeout", tt.val, "file:///tmp/replica"})
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error=%q, want substring %q", err.Error(), tt.wantErr)
				}
			})
		}
	})

	t.Run("AcceptsPositiveDuration", func(t *testing.T) {
		// Passes flag parsing and validation, then fails downstream on missing -o
		// for a replica URL, proving RestoreCommand.Run registers and accepts the flag.
		cmd := &RestoreCommand{}
		err := cmd.Run(context.Background(), []string{"-follow-lock-timeout", "500ms", "s3://bucket/prefix"})
		if err == nil {
			t.Fatal("expected missing output path error, got nil")
		}
		if !strings.Contains(err.Error(), "-o is required") {
			t.Fatalf("error=%q, want downstream -o required error", err.Error())
		}
	})
}

func TestRestoreCommand_RunMissingOutputPathForReplicaURL(t *testing.T) {
	cmd := &RestoreCommand{}
	err := cmd.Run(context.Background(), []string{"s3://bucket/prefix"})
	if err == nil {
		t.Fatal("expected error for missing output path")
	}
	if err.Error() != "-o is required when restoring from a replica URL" {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestNewS3ReplicaClientFromConfig_SuggestedHintExample(t *testing.T) {
	client, err := NewS3ReplicaClientFromConfig(&ReplicaConfig{URL: "s3://bucket/prefix"}, nil)
	if err == nil {
		if client.Bucket != "bucket" {
			t.Fatalf("Bucket=%q, want %q", client.Bucket, "bucket")
		}
		if client.Path != "prefix" {
			t.Fatalf("Path=%q, want %q", client.Path, "prefix")
		}
		return
	}

	t.Fatalf("unexpected error: %v", err)
}

func TestRestoreCommand_RunSuggestedOutputArgs(t *testing.T) {
	cmd := &RestoreCommand{}
	err := cmd.Run(context.Background(), []string{"-o", filepath.Join(t.TempDir(), "db.sqlite"), "file://" + t.TempDir()})
	if err == nil {
		t.Fatal("expected error for empty replica")
	}
	if !strings.HasPrefix(err.Error(), "no matching backup files available") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestRestoreCommand_RunJSONOutput(t *testing.T) {
	ctx := context.Background()
	replicaPath, restorePath := createRestoreCommandTestData(t, ctx)

	output := captureLTXCommandStdout(t, func() {
		cmd := &RestoreCommand{}
		if err := cmd.Run(ctx, []string{"-json", "-o", restorePath, "file://" + replicaPath}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	var got RestoreResult
	if err := json.Unmarshal([]byte(output), &got); err != nil {
		t.Fatalf("failed to parse output: %v\n%s", err, output)
	}
	if got.DBPath != restorePath {
		t.Fatalf("unexpected db path: %s", got.DBPath)
	}
	if got.Replica != "file" {
		t.Fatalf("unexpected replica: %s", got.Replica)
	}
	if got.TXID == "" {
		t.Fatal("expected txid")
	}
	if got.DurationMS < 0 {
		t.Fatalf("unexpected duration_ms: %d", got.DurationMS)
	}
	if got.IntegrityCheck != "none" {
		t.Fatalf("unexpected integrity check: %s", got.IntegrityCheck)
	}
	if _, err := os.Stat(restorePath); err != nil {
		t.Fatalf("expected restored database: %v", err)
	}
}

func TestRestoreCommand_RunDryRunJSONOutput(t *testing.T) {
	ctx := context.Background()
	replicaPath, restorePath := createRestoreCommandTestData(t, ctx)

	output := captureLTXCommandStdout(t, func() {
		cmd := &RestoreCommand{}
		if err := cmd.Run(ctx, []string{"-dry-run", "-json", "-o", restorePath, "file://" + replicaPath}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	var got RestorePlan
	if err := json.Unmarshal([]byte(output), &got); err != nil {
		t.Fatalf("failed to parse output: %v\n%s", err, output)
	}
	if got.Source != "file://"+replicaPath {
		t.Fatalf("unexpected source: %s", got.Source)
	}
	if got.TargetPath != restorePath {
		t.Fatalf("unexpected target path: %s", got.TargetPath)
	}
	if got.Replica != "file" {
		t.Fatalf("unexpected replica: %s", got.Replica)
	}
	if got.MinTXID == "" {
		t.Fatal("expected min txid")
	}
	if got.MaxTXID == "" {
		t.Fatal("expected max txid")
	}
	if len(got.Files) == 0 {
		t.Fatal("expected files")
	}
	if got.Files[0].Name == "" {
		t.Fatal("expected file name")
	}
	if got.Files[0].Timestamp == "" {
		t.Fatal("expected file timestamp")
	}
	if _, err := os.Stat(restorePath); !os.IsNotExist(err) {
		t.Fatalf("expected no restored database, stat err=%v", err)
	}
}

func newRestoreS3URL(t *testing.T, handler http.HandlerFunc) string {
	t.Helper()
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return fmt.Sprintf("s3://test-bucket/prefix?endpoint=%s&forcePathStyle=true&region=us-east-1", srv.URL)
}

func TestRestoreCommand_LoadFromURLWithoutTimestamp(t *testing.T) {
	replicaURL := newRestoreS3URL(t, func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected request during URL loading: %s", r.URL)
		w.WriteHeader(http.StatusForbidden)
	})
	opt := litestream.NewRestoreOptions()
	opt.OutputPath = filepath.Join(t.TempDir(), "restore.db")
	if _, err := (&RestoreCommand{}).loadFromURL(t.Context(), replicaURL, false, &opt); err != nil {
		t.Fatal(err)
	}
}

func TestRestoreCommand_PrepareOutputPathRechecksBeforeRemoval(t *testing.T) {
	outputPath := filepath.Join(t.TempDir(), "restore.db")
	if err := os.WriteFile(outputPath, nil, 0600); err != nil {
		t.Fatal(err)
	}

	cmd := &RestoreCommand{}
	err := cmd.prepareOutputPath(outputPath, false, func() error {
		return os.WriteFile(outputPath, []byte("new data"), 0600)
	})
	if err == nil || !strings.Contains(err.Error(), "not empty") {
		t.Errorf("expected non-empty output error, got %v", err)
	}
	if data, err := os.ReadFile(outputPath); err != nil || string(data) != "new data" {
		t.Fatalf("output after preflight: %q, %v", data, err)
	}
}

func TestRestoreCommand_RunForceListingError(t *testing.T) {
	replicaURL := newRestoreS3URL(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("list-type") != "2" {
			t.Errorf("unexpected request: %s", r.URL)
		}
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprint(w, `<Error><Code>AccessDenied</Code><Message>denied</Message></Error>`)
	})
	outputPath := filepath.Join(t.TempDir(), "restore.db")
	if err := os.WriteFile(outputPath, []byte("existing"), 0600); err != nil {
		t.Fatal(err)
	}

	cmd := &RestoreCommand{}
	if err := cmd.Run(t.Context(), []string{"-force", "-o", outputPath, replicaURL}); err == nil || !strings.Contains(err.Error(), "AccessDenied") {
		t.Errorf("expected listing error, got %v", err)
	}
	if data, err := os.ReadFile(outputPath); err != nil || string(data) != "existing" {
		t.Fatalf("existing output after listing error: %q, %v", data, err)
	}
}

func TestRestoreCommand_RunForceWithTimestamp(t *testing.T) {
	replicaPath, outputPath := createRestoreCommandTestData(t, t.Context())
	snapshot, err := os.ReadFile(litestream.LTXFilePath(replicaPath, litestream.SnapshotLevel, 1, 1))
	if err != nil {
		t.Fatal(err)
	}
	const timestamp = "2026-06-01T12:00:00Z"
	key := fmt.Sprintf("prefix/%04x/%s", litestream.SnapshotLevel, ltx.FormatFilename(1, 1))
	var lists atomic.Int64
	replicaURL := newRestoreS3URL(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("list-type") == "2" {
			lists.Add(1)
			fmt.Fprint(w, `<ListBucketResult>`)
			if strings.HasPrefix(key, r.URL.Query().Get("prefix")) {
				fmt.Fprintf(w, `<Contents><Key>%s</Key><Size>%d</Size><LastModified>%s</LastModified></Contents>`, key, len(snapshot), timestamp)
			}
			fmt.Fprint(w, `</ListBucketResult>`)
			return
		}
		if r.URL.Path != "/test-bucket/"+key {
			http.NotFound(w, r)
			return
		}
		// The snapshot was captured before its S3 LastModified time.
		if r.Method == http.MethodHead {
			w.Header().Set("X-Amz-Meta-Litestream-Timestamp", "2026-06-01T11:59:59Z")
			return
		}
		w.Write(snapshot)
	})

	// Timestamp validation already lists the replica. Overwriting the first
	// restore should not require another pass before removing the output.
	restore := func() int64 {
		t.Helper()
		cmd := &RestoreCommand{}
		if err := cmd.Run(t.Context(), []string{"-timestamp", timestamp, "-force", "-o", outputPath, replicaURL}); err != nil {
			t.Fatal(err)
		}
		assertRestoreCommandDB(t, outputPath)
		return lists.Swap(0)
	}
	fresh := restore()
	if overwrite := restore(); overwrite != fresh {
		t.Fatalf("LIST requests on overwrite = %d, want %d as on fresh restore", overwrite, fresh)
	}
}

func TestRestoreCommand_RunRequiresForceForExistingOutput(t *testing.T) {
	ctx := context.Background()
	replicaPath, restorePath := createRestoreCommandTestData(t, ctx)
	if err := os.WriteFile(restorePath, []byte("existing"), 0600); err != nil {
		t.Fatal(err)
	}

	cmd := &RestoreCommand{}
	err := cmd.Run(ctx, []string{"-o", restorePath, "file://" + replicaPath})
	if err == nil {
		t.Fatal("expected error")
	}
	expected := "cannot restore, output path already exists and is not empty: " + restorePath + ". Use -force to overwrite"
	if err.Error() != expected {
		t.Fatalf("unexpected error: %v", err)
	}

	buf, err := os.ReadFile(restorePath)
	if err != nil {
		t.Fatal(err)
	}
	if string(buf) != "existing" {
		t.Fatalf("existing output was modified: %q", string(buf))
	}
}

func TestRestoreCommand_RunForceOverwritesExistingOutput(t *testing.T) {
	ctx := context.Background()
	replicaPath, restorePath := createRestoreCommandTestData(t, ctx)
	for _, path := range []string{restorePath, restorePath + "-wal", restorePath + "-shm", restorePath + "-journal"} {
		if err := os.WriteFile(path, []byte("existing"), 0600); err != nil {
			t.Fatal(err)
		}
	}

	cmd := &RestoreCommand{}
	if err := cmd.Run(ctx, []string{"-force", "-o", restorePath, "file://" + replicaPath}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	assertRestoreCommandDB(t, restorePath)
}

func TestRestoreCommand_RunRequiresForceForExistingJournal(t *testing.T) {
	ctx := context.Background()
	replicaPath, restorePath := createRestoreCommandTestData(t, ctx)
	// Empty main file passes the size check; journal sidecar should still trip the guard.
	if err := os.WriteFile(restorePath, nil, 0600); err != nil {
		t.Fatal(err)
	}
	journalPath := restorePath + "-journal"
	if err := os.WriteFile(journalPath, []byte("existing"), 0600); err != nil {
		t.Fatal(err)
	}

	cmd := &RestoreCommand{}
	err := cmd.Run(ctx, []string{"-o", restorePath, "file://" + replicaPath})
	if err == nil {
		t.Fatal("expected error")
	}
	expected := "cannot restore, SQLite sidecar path already exists: " + journalPath + ". Use -force to overwrite"
	if err.Error() != expected {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestRestoreCommand_RunOrphanedSidecars(t *testing.T) {
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		t.Run(suffix, func(t *testing.T) {
			ctx := t.Context()
			replicaPath, restorePath := createRestoreCommandTestData(t, ctx)
			sidecarPath := restorePath + suffix
			if err := os.WriteFile(sidecarPath, []byte("existing"), 0600); err != nil {
				t.Fatal(err)
			}

			cmd := &RestoreCommand{}
			err := cmd.Run(ctx, []string{"-o", restorePath, "file://" + replicaPath})
			want := "cannot restore, SQLite sidecar path already exists: " + sidecarPath + ". Use -force to overwrite"
			if err == nil || err.Error() != want {
				t.Fatalf("restore without -force: got %v, want %q", err, want)
			}
			if _, err := os.Stat(restorePath); !os.IsNotExist(err) {
				t.Fatalf("expected no restored database, stat err=%v", err)
			}
			if buf, err := os.ReadFile(sidecarPath); err != nil || string(buf) != "existing" {
				t.Fatalf("sidecar was changed: content=%q, err=%v", buf, err)
			}

			if err := cmd.Run(ctx, []string{"-force", "-o", restorePath, "file://" + replicaPath}); err != nil {
				t.Fatalf("restore with -force: %v", err)
			}
			if _, err := os.Stat(sidecarPath); !os.IsNotExist(err) {
				t.Fatalf("expected orphaned sidecar to be removed, stat err=%v", err)
			}
			assertRestoreCommandDB(t, restorePath)
		})
	}
}

func TestRestoreCommand_RunAllowsEmptyOutput(t *testing.T) {
	ctx := context.Background()
	replicaPath, restorePath := createRestoreCommandTestData(t, ctx)
	if err := os.WriteFile(restorePath, nil, 0600); err != nil {
		t.Fatal(err)
	}

	cmd := &RestoreCommand{}
	if err := cmd.Run(ctx, []string{"-o", restorePath, "file://" + replicaPath}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	assertRestoreCommandDB(t, restorePath)
}

func createRestoreCommandTestData(t *testing.T, ctx context.Context) (string, string) {
	t.Helper()

	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db.sqlite")
	replicaPath := filepath.Join(dir, "replica")
	restorePath := filepath.Join(dir, "restored.sqlite")

	db := testingutil.NewDB(t, dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	client := file.NewReplicaClient(replicaPath)
	replica := litestream.NewReplicaWithClient(db, client)
	replica.MonitorEnabled = false
	db.Replica = replica

	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	sqldb := testingutil.MustOpenSQLDB(t, dbPath)
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t (id) VALUES (1)`); err != nil {
		t.Fatal(err)
	}
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	if err := sqldb.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(ctx); err != nil {
		t.Fatal(err)
	}

	return replicaPath, restorePath
}

func assertRestoreCommandDB(t *testing.T, path string) {
	t.Helper()

	sqldb := testingutil.MustOpenSQLDB(t, path)
	defer func() {
		if err := sqldb.Close(); err != nil {
			t.Fatal(err)
		}
	}()

	var count int
	if err := sqldb.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM t`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("count=%d, want 1", count)
	}
}

func TestRestoreCommand_ParallelismDeprecated(t *testing.T) {
	for _, tt := range []struct {
		name string
		args []string
		warn bool
	}{
		{name: "omitted"},
		{name: "default", args: []string{"-parallelism", "8"}, warn: true},
		{name: "custom", args: []string{"-parallelism=2"}, warn: true},
		{name: "zero", args: []string{"-parallelism", "0"}, warn: true},
		{name: "negative", args: []string{"-parallelism", "-1"}, warn: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			for _, jsonOutput := range []bool{false, true} {
				t.Run(fmt.Sprint(jsonOutput), func(t *testing.T) {
					stdout, err := os.CreateTemp(t.TempDir(), "stdout")
					if err != nil {
						t.Fatal(err)
					}
					defer stdout.Close()
					stderr, err := os.CreateTemp(t.TempDir(), "stderr")
					if err != nil {
						t.Fatal(err)
					}
					defer stderr.Close()
					oldStdout, oldStderr, oldLogger := os.Stdout, os.Stderr, slog.Default()
					defer func() { os.Stdout, os.Stderr = oldStdout, oldStderr; slog.SetDefault(oldLogger) }()
					ctx := context.Background()
					replicaPath, restorePath := createRestoreCommandTestData(t, ctx)
					os.Stdout, os.Stderr = stdout, stderr
					args := append([]string{}, tt.args...)
					if jsonOutput {
						args = append(args, "-json")
					}
					args = append(args, "-o", restorePath, "file://"+replicaPath)
					if err := (&RestoreCommand{}).Run(ctx, args); err != nil {
						t.Fatal(err)
					}
					out, err := os.ReadFile(stdout.Name())
					if err != nil {
						t.Fatal(err)
					}
					errOut, err := os.ReadFile(stderr.Name())
					if err != nil {
						t.Fatal(err)
					}
					logs := string(out)
					if jsonOutput {
						logs = string(errOut)
						var result RestoreResult
						if err := json.Unmarshal(out, &result); err != nil {
							t.Fatalf("invalid JSON: %v: %s", err, out)
						}
					}
					const warning = "-parallelism is deprecated and has no effect"
					wantWarnings := 0
					if tt.warn {
						wantWarnings = 1
					}
					if got := strings.Count(logs, warning); got != wantWarnings {
						t.Fatalf("warning count=%d, want warning=%v: %s", got, tt.warn, logs)
					}
					if tt.warn && !strings.Contains(logs, "WARN") {
						t.Fatalf("missing WARN level: %s", logs)
					}
				})
			}
		})
	}
}

func TestRestoreCommand_RunUnavailableTarget(t *testing.T) {
	for _, dryRun := range []bool{false, true} {
		t.Run(fmt.Sprint(dryRun), func(t *testing.T) {
			ctx := context.Background()
			path := t.TempDir()
			client := file.NewReplicaClient(path)
			var buf bytes.Buffer
			enc, err := ltx.NewEncoder(&buf)
			if err != nil {
				t.Fatal(err)
			}
			if err := enc.EncodeHeader(ltx.Header{Version: ltx.Version, Flags: ltx.HeaderFlagNoChecksum, PageSize: 4096, Commit: 1, MinTXID: 1, MaxTXID: 3}); err != nil {
				t.Fatal(err)
			}
			if err := enc.EncodePage(ltx.PageHeader{Pgno: 1}, make([]byte, 4096)); err != nil {
				t.Fatal(err)
			}
			if err := enc.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := client.WriteLTXFile(ctx, litestream.SnapshotLevel, 1, 3, &buf); err != nil {
				t.Fatal(err)
			}
			args := []string{"-txid", "0000000000000002", "-o", filepath.Join(t.TempDir(), "restore.db")}
			if dryRun {
				args = append(args, "-dry-run")
			}
			args = append(args, "file://"+path)
			err = (&RestoreCommand{}).Run(ctx, args)
			if !errors.Is(err, litestream.ErrTxNotAvailable) {
				t.Fatalf("error=%v, want unavailable target", err)
			}
			for _, want := range []string{"txid 0000000000000002 unavailable", "before=none", "after=0000000000000003"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error=%v, want %q", err, want)
				}
			}
		})
	}
}

func TestRestoreCommand_RunIfReplicaExists(t *testing.T) {
	err := (&RestoreCommand{}).Run(context.Background(), []string{"-if-replica-exists", "-o", filepath.Join(t.TempDir(), "restore.db"), "file://" + t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}

	timestamp := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tt := range []struct {
		name            string
		ifReplicaExists bool
		dryRun          bool
		extraArgs       []string
		hasBackup       bool
		wantErr         string
		wantIs          error
	}{
		{name: "EmptyReplicaWithTimestamp", ifReplicaExists: true},
		{name: "EmptyReplicaWithTimestampWithoutFlag", wantErr: "no backups found", wantIs: litestream.ErrTxNotAvailable},
		{name: "DryRunEmptyReplicaWithTimestamp", ifReplicaExists: true, dryRun: true, wantErr: "no backups found", wantIs: litestream.ErrTxNotAvailable},
		{name: "TimestampOutsideBackupRange", ifReplicaExists: true, hasBackup: true, wantErr: "timestamp does not exist"},
		{name: "FollowWithTimestampRejected", ifReplicaExists: true, extraArgs: []string{"-f"}, wantErr: "cannot use follow mode with -timestamp"},
		{name: "TXIDWithTimestampRejected", ifReplicaExists: true, extraArgs: []string{"-txid", "0000000000000001"}, wantErr: "cannot specify index & timestamp to restore"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			replicaPath := t.TempDir()
			outputPath := filepath.Join(t.TempDir(), "restore.db")
			if tt.hasBackup {
				client := file.NewReplicaClient(replicaPath)
				data := createLTXCommandTestData(1, 1, timestamp.Add(time.Hour), nil)
				if _, err := client.WriteLTXFile(t.Context(), litestream.SnapshotLevel, 1, 1, bytes.NewReader(data)); err != nil {
					t.Fatal(err)
				}
			}

			args := []string{"-timestamp", timestamp.Format(time.RFC3339), "-o", outputPath}
			if tt.ifReplicaExists {
				args = append(args, "-if-replica-exists")
			}
			if tt.dryRun {
				args = append(args, "-dry-run")
			}
			args = append(args, tt.extraArgs...)
			err := (&RestoreCommand{}).Run(t.Context(), append(args, "file://"+replicaPath))
			if tt.wantErr == "" {
				if err != nil {
					t.Errorf("restore: %v", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("restore error = %v, want %q", err, tt.wantErr)
			}
			if tt.wantIs != nil && !errors.Is(err, tt.wantIs) {
				t.Errorf("restore error = %v, want errors.Is(_, %v)", err, tt.wantIs)
			}
			if _, err := os.Stat(outputPath); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("output file stat error = %v, want %v", err, os.ErrNotExist)
			}
		})
	}
}

func TestRestoreCommand_RestoreReportsAdvancedTXID(t *testing.T) {
	ctx := context.Background()
	client := &advancingRestoreCommandClient{ReplicaClient: file.NewReplicaClient(t.TempDir())}
	for _, txid := range []ltx.TXID{1, 2} {
		client.writeLTX(t, ctx, 1, txid)
	}
	client.advance = func() {
		client.writeLTX(t, ctx, 1, 3)
		if err := client.DeleteLTXFiles(ctx, []*ltx.FileInfo{{Level: litestream.SnapshotLevel, MinTXID: 1, MaxTXID: 2}}); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "restore.db")
	result, err := (&RestoreCommand{}).restore(ctx, litestream.NewReplicaWithClient(nil, client), litestream.RestoreOptions{OutputPath: path}, "none")
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, bytes.Repeat([]byte{3}, 4096)) {
		t.Fatal("restored database does not contain TXID 3 data")
	}
	output, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	var got RestoreResult
	if err := json.Unmarshal(output, &got); err != nil {
		t.Fatal(err)
	}
	if got.TXID != "0000000000000003" {
		t.Fatalf("reported TXID=%s, want 0000000000000003", got.TXID)
	}
}

type advancingRestoreCommandClient struct {
	*file.ReplicaClient
	advance func()
}

func (c *advancingRestoreCommandClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	if maxTXID == 2 && c.advance != nil {
		advance := c.advance
		c.advance = nil
		advance()
		return nil, os.ErrNotExist
	}
	return c.ReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
}

func (c *advancingRestoreCommandClient) writeLTX(t *testing.T, ctx context.Context, minTXID, maxTXID ltx.TXID) {
	t.Helper()
	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.EncodeHeader(ltx.Header{Version: ltx.Version, Flags: ltx.HeaderFlagNoChecksum, PageSize: 4096, Commit: 1, MinTXID: minTXID, MaxTXID: maxTXID}); err != nil {
		t.Fatal(err)
	}
	if err := enc.EncodePage(ltx.PageHeader{Pgno: 1}, bytes.Repeat([]byte{byte(maxTXID)}, 4096)); err != nil {
		t.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.WriteLTXFile(ctx, litestream.SnapshotLevel, minTXID, maxTXID, &buf); err != nil {
		t.Fatal(err)
	}
}

func TestRestoreCommand_ExecImpliesFollow(t *testing.T) {
	t.Run("ExecWithTXID", func(t *testing.T) {
		cmd := &RestoreCommand{}
		err := cmd.Run(context.Background(), []string{"-exec", "echo test", "-txid", "0000000000000001", "/tmp/db"})
		if err == nil {
			t.Fatal("expected error")
		}
		if !strings.Contains(err.Error(), "cannot use follow mode with -txid") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("ExecWithTimestamp", func(t *testing.T) {
		cmd := &RestoreCommand{}
		err := cmd.Run(context.Background(), []string{"-exec", "echo test", "-timestamp", "2020-01-01T00:00:00Z", "/tmp/db"})
		if err == nil {
			t.Fatal("expected error")
		}
		if !strings.Contains(err.Error(), "cannot use follow mode with -timestamp") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("ExecEmptyCommand", func(t *testing.T) {
		cmd := &RestoreCommand{}
		err := cmd.Run(context.Background(), []string{"-exec", "   ", "/tmp/db"})
		if err == nil {
			t.Fatal("expected error")
		}
		if !strings.Contains(err.Error(), "exec command is empty") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("ExecParseFailure", func(t *testing.T) {
		cmd := &RestoreCommand{}
		err := cmd.Run(context.Background(), []string{"-exec", "'unterminated", "/tmp/db"})
		if err == nil {
			t.Fatal("expected error")
		}
		if !strings.Contains(err.Error(), "cannot parse exec command") {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}

func TestRestoreCommand_Exec_SignalForwarding(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires shell signal handling")
	}

	replicaURL, workDir := createRestoreExecFixture(t)
	outputPath := filepath.Join(workDir, "follower.db")
	startMarker := filepath.Join(workDir, "started")
	stopMarker := filepath.Join(workDir, "stopped")
	scriptPath := filepath.Join(workDir, "trap.sh")
	script := fmt.Sprintf("#!/bin/sh\ntrap 'touch %q; exit 0' INT TERM\ntouch %q\nwhile true; do\n  sleep 1\ndone\n", stopMarker, startMarker)
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	cmd := &RestoreCommand{}
	sigCh := make(chan os.Signal, 2)
	cmd.signalChanFn = func() <-chan os.Signal { return sigCh }
	execArg := fmt.Sprintf("sh %q", scriptPath)
	errCh := make(chan error, 1)
	go func() {
		errCh <- cmd.Run(context.Background(), []string{"-exec", execArg, "-o", outputPath, replicaURL})
	}()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(startMarker); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(startMarker); err != nil {
		t.Fatalf("exec command did not start: %v", err)
	}

	sigCh <- syscall.SIGINT

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("restore command returned error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("restore command did not shut down after interrupt")
	}

	if _, err := os.Stat(stopMarker); err != nil {
		t.Fatalf("exec command did not receive forwarded signal: %v", err)
	}
}

func TestRestoreCommand_Exec_CleanExit(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires shell")
	}

	replicaURL, workDir := createRestoreExecFixture(t)
	outputPath := filepath.Join(workDir, "follower.db")
	startMarker := filepath.Join(workDir, "started")
	scriptPath := filepath.Join(workDir, "exit0.sh")
	script := fmt.Sprintf("#!/bin/sh\ntouch %q\nexit 0\n", startMarker)
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	cmd := &RestoreCommand{}
	execArg := fmt.Sprintf("sh %q", scriptPath)
	if err := cmd.Run(context.Background(), []string{"-exec", execArg, "-o", outputPath, replicaURL}); err != nil {
		t.Fatalf("restore command returned error: %v", err)
	}

	if _, err := os.Stat(startMarker); err != nil {
		t.Fatalf("exec command did not run: %v", err)
	}
}

func TestRestoreCommand_Exec_NonZeroExit(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires shell")
	}

	replicaURL, workDir := createRestoreExecFixture(t)
	outputPath := filepath.Join(workDir, "follower.db")
	startMarker := filepath.Join(workDir, "started")
	scriptPath := filepath.Join(workDir, "exit23.sh")
	script := fmt.Sprintf("#!/bin/sh\ntouch %q\nexit 23\n", startMarker)
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	cmd := &RestoreCommand{}
	execArg := fmt.Sprintf("sh %q", scriptPath)
	err := cmd.Run(context.Background(), []string{"-exec", execArg, "-o", outputPath, replicaURL})
	if err == nil {
		t.Fatal("expected non-zero exec exit error")
	}
	if !strings.Contains(err.Error(), "exit status 23") {
		t.Fatalf("unexpected error: %v", err)
	}

	if _, statErr := os.Stat(startMarker); statErr != nil {
		t.Fatalf("exec command did not run: %v", statErr)
	}
}

func TestRestoreCommand_Exec_StartFailure(t *testing.T) {
	replicaURL, workDir := createRestoreExecFixture(t)
	outputPath := filepath.Join(workDir, "follower.db")

	cmd := &RestoreCommand{}
	err := cmd.Run(context.Background(), []string{"-exec", "command-that-does-not-exist-xyz", "-o", outputPath, replicaURL})
	if err == nil {
		t.Fatal("expected exec start failure")
	}
	if !strings.Contains(err.Error(), "cannot start exec command") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestRestoreCommand_Exec_SignalExitWithoutInterrupt(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires shell signal handling")
	}

	replicaURL, workDir := createRestoreExecFixture(t)
	outputPath := filepath.Join(workDir, "follower.db")
	startMarker := filepath.Join(workDir, "started")
	scriptPath := filepath.Join(workDir, "sigterm-self.sh")
	script := fmt.Sprintf("#!/bin/sh\ntouch %q\nkill -TERM $$\n", startMarker)
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	cmd := &RestoreCommand{}
	execArg := fmt.Sprintf("sh %q", scriptPath)
	err := cmd.Run(context.Background(), []string{"-exec", execArg, "-o", outputPath, replicaURL})
	if err == nil {
		t.Fatal("expected signal exit error")
	}
	if !strings.Contains(err.Error(), "signal:") {
		t.Fatalf("unexpected error: %v", err)
	}

	if _, statErr := os.Stat(startMarker); statErr != nil {
		t.Fatalf("exec command did not run: %v", statErr)
	}
}

func TestRestoreCommand_Exec_NotStartedOnSkip(t *testing.T) {
	t.Run("IfDBNotExistsSkip", func(t *testing.T) {
		replicaURL, workDir := createRestoreExecFixture(t)
		outputPath := filepath.Join(workDir, "existing.db")
		markerPath := filepath.Join(workDir, "started")
		scriptPath := filepath.Join(workDir, "start.sh")
		script := fmt.Sprintf("#!/bin/sh\ntouch %q\nexit 0\n", markerPath)
		if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(outputPath, []byte("existing"), 0o644); err != nil {
			t.Fatal(err)
		}

		cmd := &RestoreCommand{}
		execArg := fmt.Sprintf("sh %q", scriptPath)
		if err := cmd.Run(context.Background(), []string{"-exec", execArg, "-if-db-not-exists", "-o", outputPath, replicaURL}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if _, err := os.Stat(markerPath); !os.IsNotExist(err) {
			t.Fatalf("exec command should not have started, stat err=%v", err)
		}
	})

	t.Run("IfReplicaExistsSkip", func(t *testing.T) {
		replicaDir := t.TempDir()
		replicaURL := "file://" + replicaDir
		workDir := t.TempDir()
		outputPath := filepath.Join(workDir, "follower.db")
		markerPath := filepath.Join(workDir, "started")
		scriptPath := filepath.Join(workDir, "start.sh")
		script := fmt.Sprintf("#!/bin/sh\ntouch %q\nexit 0\n", markerPath)
		if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}

		cmd := &RestoreCommand{}
		execArg := fmt.Sprintf("sh %q", scriptPath)
		if err := cmd.Run(context.Background(), []string{"-exec", execArg, "-if-replica-exists", "-o", outputPath, replicaURL}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if _, err := os.Stat(markerPath); !os.IsNotExist(err) {
			t.Fatalf("exec command should not have started, stat err=%v", err)
		}
	})
}

func TestRestoreCommand_Exec_SecondSignalForcesShutdown(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires shell signal handling")
	}

	replicaURL, workDir := createRestoreExecFixture(t)
	outputPath := filepath.Join(workDir, "follower.db")
	startMarker := filepath.Join(workDir, "started")
	firstSigMarker := filepath.Join(workDir, "first-signal")
	scriptPath := filepath.Join(workDir, "ignore.sh")
	script := fmt.Sprintf("#!/bin/sh\ntrap 'touch %q' INT TERM\ntouch %q\nwhile true; do\n  sleep 1\ndone\n", firstSigMarker, startMarker)
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	cmd := &RestoreCommand{}
	sigCh := make(chan os.Signal, 2)
	cmd.signalChanFn = func() <-chan os.Signal { return sigCh }
	execArg := fmt.Sprintf("sh %q", scriptPath)
	errCh := make(chan error, 1)
	go func() {
		errCh <- cmd.Run(context.Background(), []string{"-exec", execArg, "-o", outputPath, replicaURL})
	}()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(startMarker); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(startMarker); err != nil {
		t.Fatalf("exec command did not start: %v", err)
	}

	sigCh <- syscall.SIGINT
	sigDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(sigDeadline) {
		if _, err := os.Stat(firstSigMarker); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(firstSigMarker); err != nil {
		t.Fatalf("child did not observe first signal: %v", err)
	}
	select {
	case err := <-errCh:
		t.Fatalf("restore command exited prematurely after first signal: %v", err)
	default:
	}

	sigCh <- syscall.SIGINT

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("restore command returned error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("restore command did not shut down after second interrupt")
	}
}

func TestRestoreCommand_FollowResumeListingError(t *testing.T) {
	replicaURL := newRestoreS3URL(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("prefix") == "prefix/0000/" {
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, `<Error><Code>AccessDenied</Code><Message>denied</Message></Error>`)
			return
		}
		fmt.Fprint(w, `<ListBucketResult/>`)
	})
	outputPath := filepath.Join(t.TempDir(), "follower.db")
	var before []byte
	cmd := &RestoreCommand{
		restoreFn: func(ctx context.Context, r *litestream.Replica, opt litestream.RestoreOptions) error {
			// The database can appear after loadFromURL checks the output path.
			testingutil.MustCloseSQLDB(t, testingutil.MustOpenSQLDB(t, outputPath))
			if err := litestream.WriteTXIDFile(outputPath, 1); err != nil {
				t.Fatal(err)
			}
			var err error
			if before, err = os.ReadFile(outputPath); err != nil {
				t.Fatal(err)
			}
			opt.OnRestored = func() error {
				t.Error("OnRestored called before validating L0 access")
				return errors.New("unexpected resume")
			}
			return r.Restore(ctx, opt)
		},
	}
	if err := cmd.Run(t.Context(), []string{"-f", "-o", outputPath, replicaURL}); err == nil || !strings.Contains(err.Error(), "AccessDenied") {
		t.Errorf("expected listing error, got %v", err)
	}
	if after, err := os.ReadFile(outputPath); err != nil {
		t.Fatal(err)
	} else if !bytes.Equal(before, after) {
		t.Error("follower database changed despite listing error")
	}
}

func TestRestoreCommand_Exec_RunsOnResumePath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires shell signal handling")
	}

	replicaURL, workDir := createRestoreExecFixture(t)
	outputPath := filepath.Join(workDir, "follower.db")

	// First run: enter follow mode and interrupt to leave a restore+txid state.
	seedCmd := &RestoreCommand{}
	seedSigCh := make(chan os.Signal, 2)
	seedCmd.signalChanFn = func() <-chan os.Signal { return seedSigCh }
	seedErrCh := make(chan error, 1)
	go func() {
		seedErrCh <- seedCmd.Run(context.Background(), []string{"-f", "-o", outputPath, replicaURL})
	}()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(outputPath + "-txid"); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(outputPath + "-txid"); err != nil {
		t.Fatalf("txid sidecar not created: %v", err)
	}

	seedSigCh <- syscall.SIGINT
	select {
	case err := <-seedErrCh:
		if err != nil {
			t.Fatalf("seed follow restore returned error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("seed follow restore did not stop")
	}

	// Second run: existing output should take resume path and still run -exec.
	markerPath := filepath.Join(workDir, "resume-exec-started")
	scriptPath := filepath.Join(workDir, "resume.sh")
	script := fmt.Sprintf("#!/bin/sh\ntouch %q\nexit 0\n", markerPath)
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	cmd := &RestoreCommand{}
	execArg := fmt.Sprintf("sh %q", scriptPath)
	if err := cmd.Run(context.Background(), []string{"-exec", execArg, "-o", outputPath, replicaURL}); err != nil {
		t.Fatalf("resume run returned error: %v", err)
	}

	if _, err := os.Stat(markerPath); err != nil {
		t.Fatalf("exec command did not run on resume path: %v", err)
	}
}

func TestRestoreCommand_Exec_FirstSignalBeforeStart(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires unix signals")
	}

	replicaURL, workDir := createRestoreExecFixture(t)
	outputPath := filepath.Join(workDir, "follower.db")
	markerPath := filepath.Join(workDir, "started")
	scriptPath := filepath.Join(workDir, "start.sh")
	script := fmt.Sprintf("#!/bin/sh\ntouch %q\nwhile true; do sleep 1; done\n", markerPath)
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	sigCh := make(chan os.Signal, 1)
	cmd := &RestoreCommand{
		signalChanFn: func() <-chan os.Signal { return sigCh },
		restoreFn: func(ctx context.Context, _ *litestream.Replica, _ litestream.RestoreOptions) error {
			<-ctx.Done()
			return nil
		},
	}

	execArg := fmt.Sprintf("sh %q", scriptPath)
	errCh := make(chan error, 1)
	go func() {
		errCh <- cmd.Run(context.Background(), []string{"-exec", execArg, "-o", outputPath, replicaURL})
	}()

	sigCh <- syscall.SIGINT

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("restore command returned error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("restore command did not stop after interrupt before start")
	}

	if _, err := os.Stat(markerPath); !os.IsNotExist(err) {
		t.Fatalf("exec command should not have started, stat err=%v", err)
	}
}

func TestRestoreCommand_Exec_RestoreErrorAfterStart(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires shell signal handling")
	}

	replicaURL, workDir := createRestoreExecFixture(t)
	outputPath := filepath.Join(workDir, "follower.db")
	scriptPath := filepath.Join(workDir, "trap.sh")
	script := "#!/bin/sh\nwhile true; do\n  sleep 1\ndone\n"
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	wantErr := errors.New("forced restore error")
	cmd := &RestoreCommand{
		restoreFn: func(_ context.Context, _ *litestream.Replica, opt litestream.RestoreOptions) error {
			if opt.OnRestored == nil {
				t.Fatal("expected OnRestored callback")
			}
			if err := opt.OnRestored(); err != nil {
				t.Fatalf("OnRestored failed: %v", err)
			}
			return wantErr
		},
	}

	execArg := fmt.Sprintf("sh %q", scriptPath)
	err := cmd.Run(context.Background(), []string{"-exec", execArg, "-o", outputPath, replicaURL})
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected restore error, got %v", err)
	}
}

func TestRestoreCommand_Exec_CanceledRestoreAfterCleanExit(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires shell")
	}

	replicaURL, workDir := createRestoreExecFixture(t)
	outputPath := filepath.Join(workDir, "follower.db")
	scriptPath := filepath.Join(workDir, "exit0.sh")
	if err := os.WriteFile(scriptPath, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	cmd := &RestoreCommand{
		restoreFn: func(ctx context.Context, _ *litestream.Replica, opt litestream.RestoreOptions) error {
			if err := opt.OnRestored(); err != nil {
				return err
			}
			<-ctx.Done()
			return fmt.Errorf("follow interrupted: %w", ctx.Err())
		},
	}

	execArg := fmt.Sprintf("sh %q", scriptPath)
	if err := cmd.Run(context.Background(), []string{"-exec", execArg, "-o", outputPath, replicaURL}); err != nil {
		t.Fatalf("expected nil error on clean exec exit with canceled follow, got %v", err)
	}
}

func TestRestoreCommand_Exec_FirstSignalDuringRestoreReturnsNil(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires unix signals")
	}

	replicaURL, workDir := createRestoreExecFixture(t)
	outputPath := filepath.Join(workDir, "follower.db")
	sigCh := make(chan os.Signal, 1)
	cmd := &RestoreCommand{
		signalChanFn: func() <-chan os.Signal { return sigCh },
		restoreFn: func(ctx context.Context, _ *litestream.Replica, _ litestream.RestoreOptions) error {
			<-ctx.Done()
			return fmt.Errorf("restore aborted: %w", ctx.Err())
		},
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- cmd.Run(context.Background(), []string{"-exec", "true", "-o", outputPath, replicaURL})
	}()

	sigCh <- syscall.SIGINT

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("expected nil error on interrupt before exec start, got %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("restore command did not stop after interrupt")
	}
}

func TestRestoreCommand_Exec_NotStartedOnResumeNonEmptyWAL(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires shell signal handling")
	}

	replicaURL, workDir := createRestoreExecFixture(t)
	outputPath := filepath.Join(workDir, "follower.db")

	// Seed a valid follower database + txid sidecar.
	seedCmd := &RestoreCommand{}
	seedSigCh := make(chan os.Signal, 1)
	seedCmd.signalChanFn = func() <-chan os.Signal { return seedSigCh }
	seedErrCh := make(chan error, 1)
	go func() {
		seedErrCh <- seedCmd.Run(context.Background(), []string{"-f", "-o", outputPath, replicaURL})
	}()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(outputPath + "-txid"); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(outputPath + "-txid"); err != nil {
		t.Fatalf("txid sidecar not created: %v", err)
	}

	seedSigCh <- syscall.SIGINT
	if err := <-seedErrCh; err != nil {
		t.Fatalf("seed follow restore returned error: %v", err)
	}

	// Create a non-empty WAL so follow validation fails on resume.
	if err := os.WriteFile(outputPath+"-wal", []byte("non-empty-wal"), 0o644); err != nil {
		t.Fatal(err)
	}

	markerPath := filepath.Join(workDir, "should-not-start")
	scriptPath := filepath.Join(workDir, "resume.sh")
	script := fmt.Sprintf("#!/bin/sh\ntouch %q\nexit 0\n", markerPath)
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	cmd := &RestoreCommand{}
	execArg := fmt.Sprintf("sh %q", scriptPath)
	err := cmd.Run(context.Background(), []string{"-exec", execArg, "-o", outputPath, replicaURL})
	if err == nil || !strings.Contains(err.Error(), "non-empty WAL") {
		t.Fatalf("expected non-empty WAL error, got %v", err)
	}
	if _, statErr := os.Stat(markerPath); !os.IsNotExist(statErr) {
		t.Fatalf("exec command should not have started when follow validation fails, stat err=%v", statErr)
	}
}

func TestRestoreCommand_Exec_MixedCancelAndRestoreErrors(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires shell")
	}

	tests := []struct {
		name    string
		makeErr func(ctxErr error) (error, error)
	}{
		{
			name: "JoinedCloseError",
			makeErr: func(ctxErr error) (error, error) {
				closeErr := errors.New("injected iterator close failure")
				return errors.Join(ctxErr, closeErr), closeErr
			},
		},
		{
			name: "JoinedTXIDWriteError",
			makeErr: func(ctxErr error) (error, error) {
				txidErr := errors.New("injected txid write failure")
				return errors.Join(
					fmt.Errorf("follow: apply updates: %w", ctxErr),
					fmt.Errorf("write txid file: %w", txidErr),
				), txidErr
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			replicaURL, workDir := createRestoreExecFixture(t)
			outputPath := filepath.Join(workDir, "follower.db")
			scriptPath := filepath.Join(workDir, "exit0.sh")
			if err := os.WriteFile(scriptPath, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
				t.Fatal(err)
			}

			var wantErr error
			cmd := &RestoreCommand{
				restoreFn: func(ctx context.Context, _ *litestream.Replica, opt litestream.RestoreOptions) error {
					if err := opt.OnRestored(); err != nil {
						return err
					}
					<-ctx.Done()
					var joined error
					joined, wantErr = tt.makeErr(ctx.Err())
					return joined
				},
			}

			execArg := fmt.Sprintf("sh %q", scriptPath)
			err := cmd.Run(context.Background(), []string{"-exec", execArg, "-o", outputPath, replicaURL})
			if !errors.Is(err, wantErr) {
				t.Fatalf("expected %v, got %v", wantErr, err)
			}
		})
	}
}

func TestRestoreCommand_Exec_UnrelatedSignalAfterInterrupt(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires shell signal handling")
	}

	replicaURL, workDir := createRestoreExecFixture(t)
	outputPath := filepath.Join(workDir, "follower.db")
	startMarker := filepath.Join(workDir, "started")
	scriptPath := filepath.Join(workDir, "hup-on-term.sh")
	script := fmt.Sprintf("#!/bin/sh\ntrap 'kill -HUP $$' TERM\ntouch %q\nwhile true; do\n  sleep 1\ndone\n", startMarker)
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	sigCh := make(chan os.Signal, 1)
	cmd := &RestoreCommand{
		signalChanFn: func() <-chan os.Signal { return sigCh },
	}
	execArg := fmt.Sprintf("sh %q", scriptPath)
	errCh := make(chan error, 1)
	go func() {
		errCh <- cmd.Run(context.Background(), []string{"-exec", execArg, "-o", outputPath, replicaURL})
	}()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(startMarker); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(startMarker); err != nil {
		t.Fatalf("exec command did not start: %v", err)
	}

	sigCh <- syscall.SIGTERM

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected error for unrelated SIGHUP termination after SIGTERM")
		}
		if !strings.Contains(err.Error(), "hangup") {
			t.Fatalf("expected hangup signal error, got %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("restore command did not exit after child SIGHUP")
	}
}

func TestRestoreCommand_Exec_InterruptDuringURLDiscovery(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires unix signals")
	}

	reqStarted := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case reqStarted <- struct{}{}:
		default:
		}
		<-r.Context().Done()
	}))
	defer srv.Close()

	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_REGION", "us-east-1")

	outputPath := filepath.Join(t.TempDir(), "follower.db")
	sigCh := make(chan os.Signal, 1)
	cmd := &RestoreCommand{
		signalChanFn: func() <-chan os.Signal { return sigCh },
	}

	replicaURL := fmt.Sprintf("s3://test-bucket/prefix?endpoint=%s&forcePathStyle=true&region=us-east-1", srv.URL)
	errCh := make(chan error, 1)
	go func() {
		errCh <- cmd.Run(context.Background(), []string{"-exec", "true", "-o", outputPath, replicaURL})
	}()

	select {
	case <-reqStarted:
	case err := <-errCh:
		t.Fatalf("restore command exited before S3 discovery request: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for S3 discovery request")
	}

	sigCh <- syscall.SIGTERM

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("expected nil error on interrupt during URL discovery, got %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("restore command did not exit after SIGTERM during URL discovery")
	}
}

func TestRestoreCommand_Exec_JSONOutputValid(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires shell")
	}

	replicaURL, workDir := createRestoreExecFixture(t)
	outputPath := filepath.Join(workDir, "follower.db")
	scriptPath := filepath.Join(workDir, "echo.sh")
	if err := os.WriteFile(scriptPath, []byte("#!/bin/sh\necho hello\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	output := captureLTXCommandStdout(t, func() {
		cmd := &RestoreCommand{}
		execArg := fmt.Sprintf("sh %q", scriptPath)
		if err := cmd.Run(context.Background(), []string{"-json", "-exec", execArg, "-o", outputPath, replicaURL}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	var got RestoreResult
	if err := json.Unmarshal([]byte(output), &got); err != nil {
		t.Fatalf("stdout is not valid JSON: %v\nstdout=%q", err, output)
	}
	if got.DBPath != outputPath {
		t.Fatalf("DBPath=%q, want %q", got.DBPath, outputPath)
	}
	if got.Replica != "file" {
		t.Fatalf("Replica=%q, want %q", got.Replica, "file")
	}
}

func createRestoreExecFixture(t *testing.T) (replicaURL, workDir string) {
	t.Helper()

	ctx := context.Background()
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE test(id INTEGER PRIMARY KEY, value TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO test VALUES (1, 'initial')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	replicaDir := t.TempDir()
	replicaClient := file.NewReplicaClient(replicaDir)
	replica := litestream.NewReplicaWithClient(db, replicaClient)
	if err := replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Snapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if err := replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	return "file://" + replicaDir, t.TempDir()
}
