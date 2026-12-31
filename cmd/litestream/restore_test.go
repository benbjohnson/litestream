package main

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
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
	"sort"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/superfly/ltx"

	litestream "github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/internal"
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
	err := cmd.Run(context.Background(), []string{"-o", filepath.Join(t.TempDir(), "db.sqlite"), testingutil.FileURL(t.TempDir())})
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
		if err := cmd.Run(ctx, []string{"-json", "-o", restorePath, testingutil.FileURL(replicaPath)}); err != nil {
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
		if err := cmd.Run(ctx, []string{"-dry-run", "-json", "-o", restorePath, testingutil.FileURL(replicaPath)}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	var got RestorePlan
	if err := json.Unmarshal([]byte(output), &got); err != nil {
		t.Fatalf("failed to parse output: %v\n%s", err, output)
	}
	if got.Source != testingutil.FileURL(replicaPath) {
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

func TestRestoreCommand_RunRequiresForceForExistingOutput(t *testing.T) {
	ctx := context.Background()
	replicaPath, restorePath := createRestoreCommandTestData(t, ctx)
	if err := os.WriteFile(restorePath, []byte("existing"), 0600); err != nil {
		t.Fatal(err)
	}

	cmd := &RestoreCommand{}
	err := cmd.Run(ctx, []string{"-o", restorePath, testingutil.FileURL(replicaPath)})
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
	if err := cmd.Run(ctx, []string{"-force", "-o", restorePath, testingutil.FileURL(replicaPath)}); err != nil {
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
	err := cmd.Run(ctx, []string{"-o", restorePath, testingutil.FileURL(replicaPath)})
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
			err := cmd.Run(ctx, []string{"-o", restorePath, testingutil.FileURL(replicaPath)})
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

			if err := cmd.Run(ctx, []string{"-force", "-o", restorePath, testingutil.FileURL(replicaPath)}); err != nil {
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
	if err := cmd.Run(ctx, []string{"-o", restorePath, testingutil.FileURL(replicaPath)}); err != nil {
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
					args = append(args, "-o", restorePath, testingutil.FileURL(replicaPath))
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
			args = append(args, testingutil.FileURL(path))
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
	err := (&RestoreCommand{}).Run(context.Background(), []string{"-if-replica-exists", "-o", filepath.Join(t.TempDir(), "restore.db"), testingutil.FileURL(t.TempDir())})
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
			err := (&RestoreCommand{}).Run(t.Context(), append(args, testingutil.FileURL(replicaPath)))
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
		replicaURL := testingutil.FileURL(replicaDir)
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

	return testingutil.FileURL(replicaDir), t.TempDir()
}

type mockS3Object struct {
	data         []byte
	lastModified time.Time
	metadata     map[string]string
}

type countingS3Server struct {
	server    *httptest.Server
	bucket    string
	prefix    string
	objects   map[string]mockS3Object
	listCount atomic.Int64
	getCount  atomic.Int64
	headCount atomic.Int64
	failList  func(prefix string) int // optional HTTP status code to return on LIST
}

func newCountingS3Server(t testing.TB, bucket, prefix string, objects map[string]mockS3Object) *countingS3Server {
	t.Helper()
	s := &countingS3Server{
		bucket:  bucket,
		prefix:  prefix,
		objects: objects,
	}

	type s3Content struct {
		Key          string `xml:"Key"`
		LastModified string `xml:"LastModified"`
		ETag         string `xml:"ETag"`
		Size         int    `xml:"Size"`
	}
	type s3CommonPrefix struct {
		Prefix string `xml:"Prefix"`
	}
	type listBucketResult struct {
		XMLName        xml.Name         `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListBucketResult"`
		Name           string           `xml:"Name"`
		Prefix         string           `xml:"Prefix"`
		KeyCount       int              `xml:"KeyCount"`
		MaxKeys        int              `xml:"MaxKeys"`
		IsTruncated    bool             `xml:"IsTruncated"`
		Contents       []s3Content      `xml:"Contents"`
		CommonPrefixes []s3CommonPrefix `xml:"CommonPrefixes"`
	}

	s.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Method == http.MethodGet && q.Get("list-type") == "2" {
			s.listCount.Add(1)
			listPrefix := q.Get("prefix")
			if s.failList != nil {
				if code := s.failList(listPrefix); code != 0 {
					w.WriteHeader(code)
					_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`)
					return
				}
			}
			delim := q.Get("delimiter")
			var keys []string
			for k := range s.objects {
				if strings.HasPrefix(k, listPrefix) {
					keys = append(keys, k)
				}
			}
			sort.Strings(keys)

			res := listBucketResult{
				Name:    s.bucket,
				Prefix:  listPrefix,
				MaxKeys: 1000,
			}
			seenPrefixes := make(map[string]struct{})
			for _, k := range keys {
				rest := strings.TrimPrefix(k, listPrefix)
				if delim != "" {
					if idx := strings.Index(rest, delim); idx >= 0 {
						cp := listPrefix + rest[:idx+len(delim)]
						if _, ok := seenPrefixes[cp]; !ok {
							seenPrefixes[cp] = struct{}{}
							res.CommonPrefixes = append(res.CommonPrefixes, s3CommonPrefix{Prefix: cp})
						}
						continue
					}
				}
				obj := s.objects[k]
				res.Contents = append(res.Contents, s3Content{
					Key:          k,
					LastModified: obj.lastModified.UTC().Format(time.RFC3339),
					ETag:         `"etag"`,
					Size:         len(obj.data),
				})
			}
			res.KeyCount = len(res.Contents) + len(res.CommonPrefixes)
			w.Header().Set("Content-Type", "application/xml")
			_ = xml.NewEncoder(w).Encode(res)
			return
		}

		// Key path in path-style URL: /<bucket>/<key>
		key := strings.TrimPrefix(r.URL.Path, "/"+s.bucket+"/")
		obj, ok := s.objects[key]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code><Message>Not Found</Message></Error>`)
			return
		}

		for mk, mv := range obj.metadata {
			w.Header().Set("x-amz-meta-"+mk, mv)
		}
		w.Header().Set("Last-Modified", obj.lastModified.UTC().Format(http.TimeFormat))
		w.Header().Set("Content-Length", fmt.Sprint(len(obj.data)))
		w.Header().Set("ETag", `"etag"`)

		switch r.Method {
		case http.MethodHead:
			s.headCount.Add(1)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			s.getCount.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(obj.data)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(s.server.Close)
	return s
}

func (s *countingS3Server) replicaURL() string {
	return fmt.Sprintf("s3://%s/%s?endpoint=%s&forcePathStyle=true&region=us-east-1", s.bucket, s.prefix, s.server.URL)
}

func (s *countingS3Server) resetCounts() {
	s.listCount.Store(0)
	s.getCount.Store(0)
	s.headCount.Store(0)
}

func buildSingleSnapshotS3Objects(t testing.TB, prefix string, snapTime time.Time) map[string]mockS3Object {
	t.Helper()
	ctx := context.Background()
	replicaDir := t.TempDir()
	db, sqldb := testingutil.MustOpenDBs(t)
	defer testingutil.MustCloseDBs(t, db, sqldb)

	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO items VALUES (1, 'hello')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	client := file.NewReplicaClient(replicaDir)
	r := litestream.NewReplicaWithClient(db, client)
	if _, err := db.Snapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Read the snapshot LTX file from L9.
	snapDir := filepath.Join(replicaDir, "ltx", "9")
	entries, err := os.ReadDir(snapDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) == 0 {
		t.Fatal("expected snapshot file in L9")
	}
	snapName := entries[len(entries)-1].Name()
	snapData, err := os.ReadFile(filepath.Join(snapDir, snapName))
	if err != nil {
		t.Fatal(err)
	}

	key := internal.LTXObjectKey(prefix+"/", litestream.SnapshotLevel, snapName)
	return map[string]mockS3Object{
		key: {
			data:         snapData,
			lastModified: snapTime,
			metadata: map[string]string{
				"litestream-timestamp": snapTime.UTC().Format(time.RFC3339Nano),
			},
		},
	}
}

func TestRestoreCommand_URLListRequestCounts(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_REGION", "us-east-1")

	snapTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	objects := buildSingleSnapshotS3Objects(t, "db", snapTime)
	srv := newCountingS3Server(t, "test-bucket", "db", objects)
	replicaURL := srv.replicaURL()

	t.Run("Latest", func(t *testing.T) {
		srv.resetCounts()
		out := filepath.Join(t.TempDir(), "restored.db")
		if err := (&RestoreCommand{}).Run(context.Background(), []string{"-o", out, replicaURL}); err != nil {
			t.Fatalf("latest restore failed: %v", err)
		}
		if got := srv.listCount.Load(); got != 11 {
			t.Fatalf("latest URL restore LIST count = %d, want 11", got)
		}
		if got := srv.getCount.Load(); got != 1 {
			t.Fatalf("latest URL restore GET count = %d, want 1", got)
		}
	})

	t.Run("ExplicitTXID", func(t *testing.T) {
		// Determine snapshot MaxTXID from the object key.
		var maxTXID ltx.TXID
		for k := range objects {
			_, maxTXID, _ = ltx.ParseFilename(filepath.Base(k))
		}
		srv.resetCounts()
		out := filepath.Join(t.TempDir(), "restored.db")
		if err := (&RestoreCommand{}).Run(context.Background(), []string{"-txid", maxTXID.String(), "-o", out, replicaURL}); err != nil {
			t.Fatalf("explicit TXID restore failed: %v", err)
		}
		if got := srv.listCount.Load(); got != 1 {
			t.Fatalf("explicit TXID URL restore LIST count = %d, want 1", got)
		}
		if got := srv.getCount.Load(); got != 1 {
			t.Fatalf("explicit TXID URL restore GET count = %d, want 1", got)
		}
	})

	t.Run("Timestamp", func(t *testing.T) {
		// Clone objects and add a second snapshot at snapTime+2h so snapTime+1h is strictly inside [createdAt, updatedAt].
		tsObjects := make(map[string]mockS3Object, len(objects)+1)
		var baseObj mockS3Object
		var baseMax ltx.TXID
		for k, v := range objects {
			tsObjects[k] = v
			baseObj = v
			_, baseMax, _ = ltx.ParseFilename(filepath.Base(k))
		}
		// Add a newer snapshot file at MaxTXID = baseMax + 1 with timestamp snapTime+2h.
		laterTime := snapTime.Add(2 * time.Hour)
		laterKey := internal.LTXObjectKey("db/", litestream.SnapshotLevel, ltx.FormatFilename(1, baseMax+1))
		tsObjects[laterKey] = mockS3Object{
			data:         baseObj.data,
			lastModified: laterTime,
			metadata: map[string]string{
				"litestream-timestamp": laterTime.UTC().Format(time.RFC3339Nano),
			},
		}
		tsSrv := newCountingS3Server(t, "test-bucket", "db", tsObjects)
		out := filepath.Join(t.TempDir(), "restored.db")
		targetTS := snapTime.Add(time.Hour).Format(time.RFC3339)
		if err := (&RestoreCommand{}).Run(context.Background(), []string{"-timestamp", targetTS, "-o", out, tsSrv.replicaURL()}); err != nil {
			t.Fatalf("timestamp restore failed: %v", err)
		}
		if got := tsSrv.listCount.Load(); got != 22 {
			t.Fatalf("timestamp URL restore LIST count = %d, want 22", got)
		}
		if got := tsSrv.getCount.Load(); got != 1 {
			t.Fatalf("timestamp URL restore GET count = %d, want 1", got)
		}
	})

	t.Run("DryRunLatest", func(t *testing.T) {
		srv.resetCounts()
		out := filepath.Join(t.TempDir(), "restored.db")
		_ = captureLTXCommandStdout(t, func() {
			if err := (&RestoreCommand{}).Run(context.Background(), []string{"-dry-run", "-o", out, replicaURL}); err != nil {
				t.Fatalf("dry-run latest failed: %v", err)
			}
		})
		if got := srv.listCount.Load(); got != 11 {
			t.Fatalf("dry-run latest URL restore LIST count = %d, want 11", got)
		}
	})

	t.Run("DryRunExplicitTXID", func(t *testing.T) {
		var maxTXID ltx.TXID
		for k := range objects {
			_, maxTXID, _ = ltx.ParseFilename(filepath.Base(k))
		}
		srv.resetCounts()
		out := filepath.Join(t.TempDir(), "restored.db")
		_ = captureLTXCommandStdout(t, func() {
			if err := (&RestoreCommand{}).Run(context.Background(), []string{"-dry-run", "-txid", maxTXID.String(), "-o", out, replicaURL}); err != nil {
				t.Fatalf("dry-run txid failed: %v", err)
			}
		})
		if got := srv.listCount.Load(); got != 1 {
			t.Fatalf("dry-run explicit TXID URL restore LIST count = %d, want 1", got)
		}
	})

	t.Run("ForcePreservesLocalFilesOnStorageError", func(t *testing.T) {
		failSrv := newCountingS3Server(t, "test-bucket", "db", objects)
		failSrv.failList = func(prefix string) int { return http.StatusForbidden }

		dir := t.TempDir()
		out := filepath.Join(dir, "existing.db")
		wal := out + "-wal"
		shm := out + "-shm"
		origDB := []byte("original-db-content")
		origWAL := []byte("original-wal-content")
		origSHM := []byte("original-shm-content")
		if err := os.WriteFile(out, origDB, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(wal, origWAL, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(shm, origSHM, 0o600); err != nil {
			t.Fatal(err)
		}

		err := (&RestoreCommand{}).Run(context.Background(), []string{"-force", "-o", out, failSrv.replicaURL()})
		if err == nil {
			t.Fatal("expected storage error, got nil")
		}

		// Local database and sidecars MUST remain intact.
		if got, err := os.ReadFile(out); err != nil || !bytes.Equal(got, origDB) {
			t.Fatalf("existing db altered on storage error: err=%v, data=%q", err, got)
		}
		if got, err := os.ReadFile(wal); err != nil || !bytes.Equal(got, origWAL) {
			t.Fatalf("existing wal altered on storage error: err=%v, data=%q", err, got)
		}
		if got, err := os.ReadFile(shm); err != nil || !bytes.Equal(got, origSHM) {
			t.Fatalf("existing shm altered on storage error: err=%v, data=%q", err, got)
		}
	})

	t.Run("ForceOverwriteUsesSinglePass", func(t *testing.T) {
		srv.resetCounts()
		dir := t.TempDir()
		out := filepath.Join(dir, "existing.db")
		wal := out + "-wal"
		if err := os.WriteFile(out, []byte("old-db"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(wal, []byte("old-wal"), 0o600); err != nil {
			t.Fatal(err)
		}

		if err := (&RestoreCommand{}).Run(context.Background(), []string{"-force", "-o", out, replicaURL}); err != nil {
			t.Fatalf("force restore failed: %v", err)
		}
		if got := srv.listCount.Load(); got != 12 {
			t.Fatalf("force URL restore LIST count = %d, want 12", got)
		}
		if _, err := os.Stat(wal); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected sidecar -wal removed after force restore, stat err=%v", err)
		}
	})

	t.Run("FollowResumeFailsOnL0StorageErrorWhenNoSnapshots", func(t *testing.T) {
		failSrv := newCountingS3Server(t, "test-bucket", "db", map[string]mockS3Object{})
		failSrv.failList = func(prefix string) int {
			if strings.Contains(prefix, "/0000/") {
				return http.StatusForbidden
			}
			return 0
		}

		dir := t.TempDir()
		out := filepath.Join(dir, "follower.db")
		origDB := make([]byte, 64)
		copy(origDB, "SQLite format 3\x00")
		origDB[18] = 0x02 // WAL journal mode bytes; must remain untouched on error.
		origDB[19] = 0x02
		if err := os.WriteFile(out, origDB, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := litestream.WriteTXIDFile(out, 1); err != nil {
			t.Fatal(err)
		}

		marker := filepath.Join(dir, "exec-ran")
		execCmd := fmt.Sprintf("touch %s", marker)
		err := (&RestoreCommand{}).Run(context.Background(), []string{"-exec", execCmd, "-o", out, failSrv.replicaURL()})
		if err == nil || !strings.Contains(err.Error(), "AccessDenied") {
			t.Fatalf("expected AccessDenied error on follow resume, got %v", err)
		}
		if got, readErr := os.ReadFile(out); readErr != nil || !bytes.Equal(got, origDB) {
			t.Fatalf("follower db modified on L0 storage error: err=%v, bytes[18:20]=%x", readErr, got[18:20])
		}
		if _, statErr := os.Stat(marker); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("exec child should not have started on L0 storage error, marker stat=%v", statErr)
		}
	})
}

func BenchmarkRestoreCommand_URLRestore(b *testing.B) {
	b.Setenv("AWS_ACCESS_KEY_ID", "test")
	b.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	b.Setenv("AWS_REGION", "us-east-1")

	snapTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	objects := buildSingleSnapshotS3Objects(b, "db", snapTime)
	var baseObj mockS3Object
	var baseMax ltx.TXID
	for k, v := range objects {
		baseObj = v
		_, baseMax, _ = ltx.ParseFilename(filepath.Base(k))
	}

	b.Run("Latest", func(b *testing.B) {
		srv := newCountingS3Server(b, "test-bucket", "db", objects)
		replicaURL := srv.replicaURL()
		b.ResetTimer()
		var totalLists int64
		for range b.N {
			srv.resetCounts()
			out := filepath.Join(b.TempDir(), "restored.db")
			if err := (&RestoreCommand{}).Run(context.Background(), []string{"-o", out, replicaURL}); err != nil {
				b.Fatal(err)
			}
			totalLists += srv.listCount.Load()
		}
		b.ReportMetric(float64(totalLists)/float64(b.N), "lists/op")
	})

	b.Run("ExplicitTXID", func(b *testing.B) {
		srv := newCountingS3Server(b, "test-bucket", "db", objects)
		replicaURL := srv.replicaURL()
		txidStr := baseMax.String()
		b.ResetTimer()
		var totalLists int64
		for range b.N {
			srv.resetCounts()
			out := filepath.Join(b.TempDir(), "restored.db")
			if err := (&RestoreCommand{}).Run(context.Background(), []string{"-txid", txidStr, "-o", out, replicaURL}); err != nil {
				b.Fatal(err)
			}
			totalLists += srv.listCount.Load()
		}
		b.ReportMetric(float64(totalLists)/float64(b.N), "lists/op")
	})

	b.Run("Timestamp", func(b *testing.B) {
		tsObjects := make(map[string]mockS3Object, len(objects)+1)
		for k, v := range objects {
			tsObjects[k] = v
		}
		laterTime := snapTime.Add(2 * time.Hour)
		laterKey := internal.LTXObjectKey("db/", litestream.SnapshotLevel, ltx.FormatFilename(1, baseMax+1))
		tsObjects[laterKey] = mockS3Object{
			data:         baseObj.data,
			lastModified: laterTime,
			metadata: map[string]string{
				"litestream-timestamp": laterTime.UTC().Format(time.RFC3339Nano),
			},
		}
		srv := newCountingS3Server(b, "test-bucket", "db", tsObjects)
		replicaURL := srv.replicaURL()
		targetTS := snapTime.Add(time.Hour).Format(time.RFC3339)
		b.ResetTimer()
		var totalLists int64
		for range b.N {
			srv.resetCounts()
			out := filepath.Join(b.TempDir(), "restored.db")
			if err := (&RestoreCommand{}).Run(context.Background(), []string{"-timestamp", targetTS, "-o", out, replicaURL}); err != nil {
				b.Fatal(err)
			}
			totalLists += srv.listCount.Load()
		}
		b.ReportMetric(float64(totalLists)/float64(b.N), "lists/op")
	})
}
