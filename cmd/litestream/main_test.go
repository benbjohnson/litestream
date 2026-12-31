package main_test

import (
	"bytes"
	"context"
	"crypto/x509"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/benbjohnson/litestream"
	main "github.com/benbjohnson/litestream/cmd/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/gs"
	"github.com/benbjohnson/litestream/nats"
	"github.com/benbjohnson/litestream/s3"
	"github.com/benbjohnson/litestream/sftp"
	"github.com/benbjohnson/litestream/webdav"
)

func TestMain_RunHelp(t *testing.T) {
	t.Run("ExplicitShortHelp", func(t *testing.T) {
		err := main.NewMain().Run(context.Background(), []string{"-h"})
		if err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
	})

	t.Run("ExplicitLongHelp", func(t *testing.T) {
		err := main.NewMain().Run(context.Background(), []string{"--help"})
		if err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
	})

	t.Run("HelpCommand", func(t *testing.T) {
		err := main.NewMain().Run(context.Background(), []string{"help"})
		if err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
	})

	t.Run("NoCommand", func(t *testing.T) {
		err := main.NewMain().Run(context.Background(), nil)
		if !errors.Is(err, flag.ErrHelp) {
			t.Fatalf("Run returned error %v, want %v", err, flag.ErrHelp)
		}
	})

	t.Run("MisplacedFlag", func(t *testing.T) {
		err := main.NewMain().Run(context.Background(), []string{"-config", "litestream.yml"})
		if err == nil || err.Error() != "flags must come after the subcommand" {
			t.Fatalf("Run returned error %v, want misplaced flag error", err)
		}
	})
}

func TestOpenConfigFile(t *testing.T) {
	t.Run("Success", func(t *testing.T) {
		// Create a temporary file with test content
		dir := t.TempDir()
		testContent := "test: content\n"
		configPath := filepath.Join(dir, "test.yml")
		if err := os.WriteFile(configPath, []byte(testContent), 0644); err != nil {
			t.Fatal(err)
		}

		// Open the file
		rc, err := main.OpenConfigFile(configPath)
		if err != nil {
			t.Fatalf("failed to open config file: %v", err)
		}
		defer rc.Close()

		// Read and verify the content
		buf := new(bytes.Buffer)
		if _, err := buf.ReadFrom(rc); err != nil {
			t.Fatalf("failed to read from config file: %v", err)
		}

		if got := buf.String(); got != testContent {
			t.Errorf("content mismatch: got %q, want %q", got, testContent)
		}
	})

	t.Run("FileNotFound", func(t *testing.T) {
		_, err := main.OpenConfigFile("/nonexistent/file.yml")
		if err == nil {
			t.Error("expected error for nonexistent file")
		} else if !errors.Is(err, main.ErrConfigFileNotFound) {
			t.Errorf("expected ErrConfigFileNotFound, got: %v", err)
		}
	})
}

func TestReadConfig(t *testing.T) {
	t.Run("ReadsFromStdin", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "db")
		t.Setenv("LITESTREAM_STDIN_DB", dbPath)
		withStdin(t, `
dbs:
  - path: $LITESTREAM_STDIN_DB
    replicas:
      - url: file:///tmp/replica
`[1:])

		config, err := main.ReadConfig("-", true)
		if err != nil {
			t.Fatal(err)
		} else if got, want := len(config.DBs), 1; got != want {
			t.Fatalf("len(DBs)=%v, want %v", got, want)
		} else if got, want := config.DBs[0].Path, dbPath; got != want {
			t.Fatalf("DB.Path=%v, want %v", got, want)
		} else if got, want := config.DBs[0].Replicas[0].URL, "file:///tmp/replica"; got != want {
			t.Fatalf("Replica.URL=%v, want %v", got, want)
		}
	})

	t.Run("ReadsFromStdinSelectedByEnv", func(t *testing.T) {
		t.Setenv("LITESTREAM_CONFIG", "-")
		withStdin(t, "dbs:\n  - path: /tmp/env-stdin-db\n")

		config, err := main.ReadConfig("", true)
		if err != nil {
			t.Fatal(err)
		} else if got, want := len(config.DBs), 1; got != want {
			t.Fatalf("len(DBs)=%v, want %v", got, want)
		} else if got, want := config.DBs[0].Path, "/tmp/env-stdin-db"; got != want {
			t.Fatalf("DB.Path=%v, want %v", got, want)
		}
	})

	t.Run("ReadsFromFile", func(t *testing.T) {
		configPath := filepath.Join(t.TempDir(), "litestream.yml")
		if err := os.WriteFile(configPath, []byte("dbs:\n  - path: /tmp/db\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfig(configPath, true)
		if err != nil {
			t.Fatal(err)
		} else if got, want := len(config.DBs), 1; got != want {
			t.Fatalf("len(DBs)=%v, want %v", got, want)
		} else if got, want := config.DBs[0].Path, "/tmp/db"; got != want {
			t.Fatalf("DB.Path=%v, want %v", got, want)
		}
	})
}

func withStdin(t *testing.T, s string) {
	t.Helper()

	oldStdin := os.Stdin
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.WriteString(s); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	os.Stdin = r
	t.Cleanup(func() {
		os.Stdin = oldStdin
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestReadConfigFile(t *testing.T) {
	// Ensure global AWS settings are propagated down to replica configurations.
	t.Run("PropagateGlobalSettings", func(t *testing.T) {
		filename := filepath.Join(t.TempDir(), "litestream.yml")
		if err := os.WriteFile(filename, []byte(`
access-key-id: XXX
secret-access-key: YYY

dbs:
  - path: /path/to/db
    replicas:
      - url: s3://foo/bar
`[1:]), 0666); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfigFile(filename, true)
		if err != nil {
			t.Fatal(err)
		} else if got, want := config.AccessKeyID, `XXX`; got != want {
			t.Fatalf("AccessKeyID=%v, want %v", got, want)
		} else if got, want := config.SecretAccessKey, `YYY`; got != want {
			t.Fatalf("SecretAccessKey=%v, want %v", got, want)
		} else if got, want := config.DBs[0].Replicas[0].AccessKeyID, `XXX`; got != want {
			t.Fatalf("Replica.AccessKeyID=%v, want %v", got, want)
		} else if got, want := config.DBs[0].Replicas[0].SecretAccessKey, `YYY`; got != want {
			t.Fatalf("Replica.SecretAccessKey=%v, want %v", got, want)
		}
	})

	// Ensure environment variables are expanded.
	t.Run("ExpandEnv", func(t *testing.T) {
		os.Setenv("LITESTREAM_TEST_0129380", "/path/to/db")
		os.Setenv("LITESTREAM_TEST_1872363", "s3://foo/bar")

		filename := filepath.Join(t.TempDir(), "litestream.yml")
		if err := os.WriteFile(filename, []byte(`
dbs:
  - path: $LITESTREAM_TEST_0129380
    replicas:
      - url: ${LITESTREAM_TEST_1872363}
      - url: ${LITESTREAM_TEST_NO_SUCH_ENV}
`[1:]), 0666); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfigFile(filename, true)
		if err != nil {
			t.Fatal(err)
		} else if got, want := config.DBs[0].Path, `/path/to/db`; got != want {
			t.Fatalf("DB.Path=%v, want %v", got, want)
		} else if got, want := config.DBs[0].Replicas[0].URL, `s3://foo/bar`; got != want {
			t.Fatalf("Replica[0].URL=%v, want %v", got, want)
		} else if got, want := config.DBs[0].Replicas[1].URL, ``; got != want {
			t.Fatalf("Replica[1].URL=%v, want %v", got, want)
		}
	})

	// ${VAR:-default} uses VAR when it is set and non-empty, like a POSIX shell.
	t.Run("ExpandEnvDefault", func(t *testing.T) {
		t.Setenv("LITESTREAM_TEST_SET_0918", "/path/to/db")
		t.Setenv("LITESTREAM_TEST_EMPTY_0918", "")
		t.Setenv("LITESTREAM_TEST_UNSET_0918", "")
		if err := os.Unsetenv("LITESTREAM_TEST_UNSET_0918"); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PID", "not-the-process-id")

		pid := strconv.Itoa(os.Getpid())
		filename := filepath.Join(t.TempDir(), "litestream.yml")
		if err := os.WriteFile(filename, []byte(`
dbs:
  - path: ${LITESTREAM_TEST_SET_0918:-/fallback/db}
    replicas:
      - url: ${LITESTREAM_TEST_UNSET_0918:-file:///fallback}
      - url: data/${LITESTREAM_TEST_UNSET_0918:-app}.db
      - url: ${LITESTREAM_TEST_EMPTY_0918:-file:///empty-fallback}
      - url: prefix/${LITESTREAM_TEST_UNSET_0918:-}/suffix
      - url: ${LITESTREAM_TEST_UNSET_0918:-a:b:-c}
      - url: file:///tmp/$PID/${PID}/${PID:-fallback}
      - url: prefix/${:-default}/suffix
`[1:]), 0666); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfigFile(filename, true)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := config.DBs[0].Path, `/path/to/db`; got != want {
			t.Errorf("DB.Path=%q, want %q", got, want)
		}
		if got, want := config.DBs[0].Replicas[0].URL, `file:///fallback`; got != want {
			t.Errorf("Replica[0].URL=%q, want %q", got, want)
		}
		if got, want := config.DBs[0].Replicas[1].URL, `data/app.db`; got != want {
			t.Errorf("Replica[1].URL=%q, want %q", got, want)
		}
		if got, want := config.DBs[0].Replicas[2].URL, `file:///empty-fallback`; got != want {
			t.Errorf("Replica[2].URL=%q, want %q", got, want)
		}
		if got, want := config.DBs[0].Replicas[3].URL, `prefix//suffix`; got != want {
			t.Errorf("Replica[3].URL=%q, want %q", got, want)
		}
		if got, want := config.DBs[0].Replicas[4].URL, `a:b:-c`; got != want {
			t.Errorf("Replica[4].URL=%q, want %q", got, want)
		}
		if got, want := config.DBs[0].Replicas[5].URL, "file:///tmp/"+pid+"/"+pid+"/"+pid; got != want {
			t.Errorf("Replica[5].URL=%q, want %q", got, want)
		}
		if got, want := config.DBs[0].Replicas[6].URL, "prefix/"+os.Getenv(":-default")+"/suffix"; got != want {
			t.Errorf("Replica[6].URL=%q, want %q", got, want)
		}
	})

	// Ensure environment variables are not expanded.
	t.Run("NoExpandEnv", func(t *testing.T) {
		os.Setenv("LITESTREAM_TEST_9847533", "s3://foo/bar")

		filename := filepath.Join(t.TempDir(), "litestream.yml")
		if err := os.WriteFile(filename, []byte(`
dbs:
  - path: /path/to/db
    replicas:
      - url: ${LITESTREAM_TEST_9847533}
`[1:]), 0666); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfigFile(filename, false)
		if err != nil {
			t.Fatal(err)
		} else if got, want := config.DBs[0].Replicas[0].URL, `${LITESTREAM_TEST_9847533}`; got != want {
			t.Fatalf("Replica.URL=%v, want %v", got, want)
		}
	})

	t.Run("DirectoryMetaDir", func(t *testing.T) {
		filename := filepath.Join(t.TempDir(), "litestream.yml")
		if err := os.WriteFile(filename, []byte(`
dbs:
  - dir: /path/to/dbs
    pattern: "*.db"
    recursive: true
    meta-dir: /path/to/litestream-state
    replica:
      url: file:///path/to/replicas
`[1:]), 0666); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfigFile(filename, false)
		if err != nil {
			t.Fatal(err)
		}
		if config.DBs[0].MetaDir == nil {
			t.Fatal("expected MetaDir to be set")
		}
		if got, want := *config.DBs[0].MetaDir, "/path/to/litestream-state"; got != want {
			t.Fatalf("DB.MetaDir=%v, want %v", got, want)
		}
	})
}

// Ensure keys the decoder cannot map to a config field, and duplicate mapping
// keys, are reported as warnings while the configuration still parses.
func TestParseConfig_StrictWarnings(t *testing.T) {
	const warnMsg = `msg="configuration contains unrecognized or duplicate key"`

	for _, tt := range []struct {
		name   string
		config string
		want   []string
	}{
		{
			name: "TopLevel",
			config: `
definitely-not-a-setting: true
dbs:
  - path: /tmp/x.db
    replica:
      path: /tmp/xrep
`,
			want: []string{"line 2: field definitely-not-a-setting not found in type main.Config"},
		},
		{
			name: "UnrecognizedKey",
			config: `
dbs:
  - path: /tmp/x.db
    replica:
      path: /tmp/xrep
      retention: 72h
`,
			want: []string{"line 6: field retention not found in type main.ReplicaConfig"},
		},
		{
			name: "LevelsRetention",
			config: `
levels:
  - interval: 5m
    retention: 1h
  - interval: 1h
dbs:
  - path: /tmp/x.db
    replica:
      path: /tmp/xrep
`,
			want: []string{"line 4: field retention not found in type main.CompactionLevelConfig"},
		},
		{
			name: "MultipleNested",
			config: `
dbs:
  - path: /tmp/x.db
    snapshot:
      intervall: 1h
    replica:
      path: /tmp/xrep
  - path: /tmp/y.db
    replicas:
      - path: /tmp/yrep
        typo-here: 1
logging:
  lvl: debug
`,
			want: []string{
				"line 5: field intervall not found in type main.SnapshotConfig",
				"line 11: field typo-here not found in type main.ReplicaConfig",
				"line 13: field lvl not found in type internal.LoggingConfig",
			},
		},
		{
			name: "DuplicateKey",
			config: `
dbs:
  - path: /tmp/x.db
    replica:
      path: /tmp/xrep
      path: /tmp/other
`,
			want: []string{"line 6: field path already set in type main.ReplicaConfig"},
		},
		{
			// Strict decoding's failure mode is warning about keys that are
			// in fact valid, so this exercises the shapes the decoder has to
			// resolve itself: an inline struct, a custom unmarshaler
			// (part-size), and a nested anonymous struct (age).
			name: "Valid",
			config: `
access-key-id: XXX
sync-interval: 5s
levels:
  - interval: 5m
snapshot:
  interval: 1h
  retention: 24h
logging:
  level: info
dbs:
  - path: /tmp/x.db
    snapshot:
      interval: 2h
    replica:
      url: s3://foo/bar
      part-size: 5MB
      age:
        identities: []
`,
			want: nil,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var config main.Config
			output := captureStdout(t, func() {
				// Unrecognized and duplicate keys warn; they are never errors.
				var err error
				if config, err = main.ParseConfig(strings.NewReader(tt.config), false); err != nil {
					t.Fatalf("ParseConfig: %v", err)
				}
			})

			// Parsing continues, so the rest of the config is still applied.
			if got, want := config.DBs[0].Path, "/tmp/x.db"; got != want {
				t.Fatalf("DBs[0].Path=%v, want %v", got, want)
			}

			var got []string
			for line := range strings.SplitSeq(output, "\n") {
				if !strings.Contains(line, warnMsg) {
					continue
				}
				_, detail, ok := strings.Cut(line, " detail=")
				if !ok {
					t.Fatalf("warning has no detail attribute: %s", line)
				}
				if unquoted, err := strconv.Unquote(detail); err == nil {
					detail = unquoted
				}
				got = append(got, detail)
			}
			if !slices.Equal(got, tt.want) {
				t.Fatalf("warned details=%q, want %q\noutput:\n%s", got, tt.want, output)
			}
		})
	}
}

func TestNewDBFromConfig_MetaPathExpansion(t *testing.T) {
	u, err := user.Current()
	if err != nil {
		t.Skipf("user.Current failed: %v", err)
	}
	if u.HomeDir == "" {
		t.Skip("no home directory available for expansion test")
	}

	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "db.sqlite")
	replicaPath := filepath.Join(tmpDir, "replica")
	if err := os.MkdirAll(replicaPath, 0o755); err != nil {
		t.Fatalf("failed to create replica directory: %v", err)
	}

	metaPath := filepath.Join("~", "litestream-meta")
	config := &main.DBConfig{
		Path:     dbPath,
		MetaPath: &metaPath,
		Replica: &main.ReplicaConfig{
			Type: "file",
			Path: replicaPath,
		},
	}

	db, err := main.NewDBFromConfig(config)
	if err != nil {
		t.Fatalf("NewDBFromConfig failed: %v", err)
	}

	expectedMetaPath := filepath.Join(u.HomeDir, "litestream-meta")
	if got := db.MetaPath(); got != expectedMetaPath {
		t.Fatalf("MetaPath not expanded: got %s, want %s", got, expectedMetaPath)
	}
	if config.MetaPath == nil || *config.MetaPath != expectedMetaPath {
		t.Fatalf("config MetaPath not updated: got %v, want %s", config.MetaPath, expectedMetaPath)
	}
}

func TestNewDBFromConfig_MetaDir(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "db.sqlite")
	metaDir := filepath.Join(tmpDir, "litestream-state")
	replicaPath := filepath.Join(tmpDir, "replica")

	config := &main.DBConfig{
		Path:    dbPath,
		MetaDir: &metaDir,
		Replica: &main.ReplicaConfig{
			Type: "file",
			Path: replicaPath,
		},
	}

	_, err := main.NewDBFromConfig(config)
	if err == nil {
		t.Fatal("expected error when meta-dir is used without dir")
	}
	if !strings.Contains(err.Error(), "'meta-dir' can only be used with a directory") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestNewFileReplicaFromConfig(t *testing.T) {
	r, err := main.NewReplicaFromConfig(&main.ReplicaConfig{Path: "/foo"}, nil)
	if err != nil {
		t.Fatal(err)
	} else if client, ok := r.Client.(*file.ReplicaClient); !ok {
		t.Fatal("unexpected replica type")
	} else if got, want := client.Path(), "/foo"; got != want {
		t.Fatalf("Path=%s, want %s", got, want)
	}
}

func TestNewFileReplicaFromConfig_LegacyEscapedURLPath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("file URLs in this test use POSIX paths")
	}

	dir := t.TempDir()
	decoded := filepath.Join(dir, "daily backup")
	legacy := filepath.Join(dir, "daily%20backup")
	if err := os.Mkdir(legacy, 0o755); err != nil {
		t.Fatal(err)
	}

	r, err := main.NewReplicaFromConfig(&main.ReplicaConfig{URL: "file://" + decoded}, nil)
	if err != nil {
		t.Fatal(err)
	} else if got := r.Client.(*file.ReplicaClient).Path(); got != legacy {
		t.Fatalf("Path=%s, want %s", got, legacy)
	}

	if err := os.Rename(legacy, decoded); err != nil {
		t.Fatal(err)
	}
	r, err = main.NewReplicaFromConfig(&main.ReplicaConfig{URL: "file://" + decoded}, nil)
	if err != nil {
		t.Fatal(err)
	} else if got := r.Client.(*file.ReplicaClient).Path(); got != decoded {
		t.Fatalf("Path=%s, want %s", got, decoded)
	}
}

func TestNewS3ReplicaFromConfig(t *testing.T) {
	t.Run("ExplicitTypeWithEndpointLikeURL", func(t *testing.T) {
		c := &main.ReplicaConfig{
			Type: "s3",
			URL:  "rook-ceph-rgw:8080",
			Path: "path",
			ReplicaSettings: main.ReplicaSettings{
				Bucket: "bucket",
			},
		}
		_, err := main.NewReplicaFromConfig(c, nil)
		if err == nil {
			t.Fatal("expected error")
		}
		if got, want := err.Error(), "cannot specify url & path for s3 replica"; got != want {
			t.Fatalf("error=%q, want %q", got, want)
		}
	})

	t.Run("URL", func(t *testing.T) {
		r, err := main.NewReplicaFromConfig(&main.ReplicaConfig{URL: "s3://foo/bar"}, nil)
		if err != nil {
			t.Fatal(err)
		} else if client, ok := r.Client.(*s3.ReplicaClient); !ok {
			t.Fatal("unexpected replica type")
		} else if got, want := client.Bucket, "foo"; got != want {
			t.Fatalf("Bucket=%s, want %s", got, want)
		} else if got, want := client.Path, "bar"; got != want {
			t.Fatalf("Path=%s, want %s", got, want)
		} else if got, want := client.Region, ""; got != want {
			t.Fatalf("Region=%s, want %s", got, want)
		} else if got, want := client.Endpoint, ""; got != want {
			t.Fatalf("Endpoint=%s, want %s", got, want)
		} else if got, want := client.ForcePathStyle, false; got != want {
			t.Fatalf("ForcePathStyle=%v, want %v", got, want)
		}
	})

	t.Run("MinIO", func(t *testing.T) {
		r, err := main.NewReplicaFromConfig(&main.ReplicaConfig{URL: "s3://foo.localhost:9000/bar"}, nil)
		if err != nil {
			t.Fatal(err)
		} else if client, ok := r.Client.(*s3.ReplicaClient); !ok {
			t.Fatal("unexpected replica type")
		} else if got, want := client.Bucket, "foo"; got != want {
			t.Fatalf("Bucket=%s, want %s", got, want)
		} else if got, want := client.Path, "bar"; got != want {
			t.Fatalf("Path=%s, want %s", got, want)
		} else if got, want := client.Region, "us-east-1"; got != want {
			t.Fatalf("Region=%s, want %s", got, want)
		} else if got, want := client.Endpoint, "http://localhost:9000"; got != want {
			t.Fatalf("Endpoint=%s, want %s", got, want)
		} else if got, want := client.ForcePathStyle, true; got != want {
			t.Fatalf("ForcePathStyle=%v, want %v", got, want)
		}
	})

	t.Run("Backblaze", func(t *testing.T) {
		r, err := main.NewReplicaFromConfig(&main.ReplicaConfig{URL: "s3://foo.s3.us-west-000.backblazeb2.com/bar"}, nil)
		if err != nil {
			t.Fatal(err)
		} else if client, ok := r.Client.(*s3.ReplicaClient); !ok {
			t.Fatal("unexpected replica type")
		} else if got, want := client.Bucket, "foo"; got != want {
			t.Fatalf("Bucket=%s, want %s", got, want)
		} else if got, want := client.Path, "bar"; got != want {
			t.Fatalf("Path=%s, want %s", got, want)
		} else if got, want := client.Region, "us-west-000"; got != want {
			t.Fatalf("Region=%s, want %s", got, want)
		} else if got, want := client.Endpoint, "https://s3.us-west-000.backblazeb2.com"; got != want {
			t.Fatalf("Endpoint=%s, want %s", got, want)
		} else if got, want := client.ForcePathStyle, true; got != want {
			t.Fatalf("ForcePathStyle=%v, want %v", got, want)
		}
	})

	t.Run("Neon", func(t *testing.T) {
		r, err := main.NewReplicaFromConfig(&main.ReplicaConfig{URL: "s3://foo.br-cool-darkness-a1b2c3d4.storage.c-6.us-east-2.aws.neon.tech/bar"}, nil)
		if err != nil {
			t.Fatal(err)
		} else if client, ok := r.Client.(*s3.ReplicaClient); !ok {
			t.Fatal("unexpected replica type")
		} else if got, want := client.Bucket, "foo"; got != want {
			t.Fatalf("Bucket=%s, want %s", got, want)
		} else if got, want := client.Path, "bar"; got != want {
			t.Fatalf("Path=%s, want %s", got, want)
		} else if got, want := client.Region, "us-east-2"; got != want {
			t.Fatalf("Region=%s, want %s", got, want)
		} else if got, want := client.Endpoint, "https://br-cool-darkness-a1b2c3d4.storage.c-6.us-east-2.aws.neon.tech"; got != want {
			t.Fatalf("Endpoint=%s, want %s", got, want)
		} else if got, want := client.ForcePathStyle, true; got != want {
			t.Fatalf("ForcePathStyle=%v, want %v", got, want)
		} else if got, want := client.SignPayload, true; got != want {
			t.Fatalf("SignPayload=%v, want %v", got, want)
		}
	})

	t.Run("AccessPointARN", func(t *testing.T) {
		url := "s3://arn:aws:s3:us-east-2:123456789012:accesspoint/stream-replica"
		r, err := main.NewReplicaFromConfig(&main.ReplicaConfig{URL: url}, nil)
		if err != nil {
			t.Fatal(err)
		}
		client, ok := r.Client.(*s3.ReplicaClient)
		if !ok {
			t.Fatal("unexpected replica type")
		}
		if got, want := client.Bucket, "arn:aws:s3:us-east-2:123456789012:accesspoint/stream-replica"; got != want {
			t.Fatalf("Bucket=%s, want %s", got, want)
		}
		if got, want := client.Path, ""; got != want {
			t.Fatalf("Path=%s, want %s", got, want)
		}
		if got, want := client.Region, "us-east-2"; got != want {
			t.Fatalf("Region=%s, want %s", got, want)
		}
		if got, want := client.Endpoint, ""; got != want {
			t.Fatalf("Endpoint=%s, want %s", got, want)
		}
		if got, want := client.ForcePathStyle, false; got != want {
			t.Fatalf("ForcePathStyle=%v, want %v", got, want)
		}
	})

	t.Run("AccessPointARNWithPrefix", func(t *testing.T) {
		url := "s3://arn:aws:s3:us-west-1:123456789012:accesspoint/stream-replica/backups/primary"
		r, err := main.NewReplicaFromConfig(&main.ReplicaConfig{URL: url}, nil)
		if err != nil {
			t.Fatal(err)
		}
		client, ok := r.Client.(*s3.ReplicaClient)
		if !ok {
			t.Fatal("unexpected replica type")
		}
		if got, want := client.Bucket, "arn:aws:s3:us-west-1:123456789012:accesspoint/stream-replica"; got != want {
			t.Fatalf("Bucket=%s, want %s", got, want)
		}
		if got, want := client.Path, "backups/primary"; got != want {
			t.Fatalf("Path=%s, want %s", got, want)
		}
		if got, want := client.Region, "us-west-1"; got != want {
			t.Fatalf("Region=%s, want %s", got, want)
		}
		if got, want := client.Endpoint, ""; got != want {
			t.Fatalf("Endpoint=%s, want %s", got, want)
		}
		if got, want := client.ForcePathStyle, false; got != want {
			t.Fatalf("ForcePathStyle=%v, want %v", got, want)
		}
	})
}

func TestNewGSReplicaFromConfig(t *testing.T) {
	r, err := main.NewReplicaFromConfig(&main.ReplicaConfig{URL: "gs://foo/bar"}, nil)
	if err != nil {
		t.Fatal(err)
	} else if client, ok := r.Client.(*gs.ReplicaClient); !ok {
		t.Fatal("unexpected replica type")
	} else if got, want := client.Bucket, "foo"; got != want {
		t.Fatalf("Bucket=%s, want %s", got, want)
	} else if got, want := client.Path, "bar"; got != want {
		t.Fatalf("Path=%s, want %s", got, want)
	}
}

func TestNewWebDAVReplicaFromConfig_Timeout(t *testing.T) {
	config, err := main.ParseConfig(strings.NewReader(`
dbs:
  - path: /tmp/db
    replica:
      url: webdavs://example.com/db
      timeout: 5m
  - path: /tmp/db-default
    replica:
      url: webdavs://example.com/db-default
`), false)
	if err != nil {
		t.Fatal(err)
	}

	for i, want := range []time.Duration{5 * time.Minute, webdav.DefaultTimeout} {
		r, err := main.NewReplicaFromConfig(config.DBs[i].Replica, nil)
		if err != nil {
			t.Fatal(err)
		} else if client, ok := r.Client.(*webdav.ReplicaClient); !ok {
			t.Fatal("unexpected replica type")
		} else if got := client.Timeout; got != want {
			t.Errorf("dbs[%d]: Timeout=%s, want %s", i, got, want)
		}
	}
}

func TestNewNATSReplicaFromConfig_TLS(t *testing.T) {
	config, err := main.ParseConfig(strings.NewReader(`
dbs:
  - path: /tmp/db
    replica:
      type: nats
      bucket: bucket
      tls: true
      root-cas: [ca.pem]
      client-cert: client.pem
      client-key: client-key.pem
`), false)
	if err != nil {
		t.Fatal(err)
	}
	r, err := main.NewReplicaFromConfig(config.DBs[0].Replica, nil)
	if err != nil {
		t.Fatal(err)
	}

	client, ok := r.Client.(*nats.ReplicaClient)
	if !ok {
		t.Fatal("unexpected replica type")
	}
	if !client.TLS {
		t.Fatal("TLS=false, want true")
	}
	if got, want := client.RootCAs, []string{"ca.pem"}; !slices.Equal(got, want) {
		t.Fatalf("RootCAs=%v, want %v", got, want)
	}
	if got, want := client.ClientCert, "client.pem"; got != want {
		t.Fatalf("ClientCert=%q, want %q", got, want)
	}
	if got, want := client.ClientKey, "client-key.pem"; got != want {
		t.Fatalf("ClientKey=%q, want %q", got, want)
	}
}

func TestNewNATSReplicaFromConfig_TLSOverridesGlobalDefault(t *testing.T) {
	config, err := main.ParseConfig(strings.NewReader(`
tls: true
dbs:
  - path: /tmp/db
    replica:
      type: nats
      bucket: bucket
      tls: false
  - path: /tmp/db-inherits
    replica:
      type: nats
      bucket: bucket
`), false)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name  string
		index int
		want  bool
	}{
		{name: "ExplicitFalse", index: 0, want: false},
		{name: "InheritedTrue", index: 1, want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r, err := main.NewReplicaFromConfig(config.DBs[test.index].Replica, nil)
			if err != nil {
				t.Fatal(err)
			}
			client, ok := r.Client.(*nats.ReplicaClient)
			if !ok {
				t.Fatal("unexpected replica type")
			}
			if client.TLS != test.want {
				t.Fatalf("TLS=%v, want %v", client.TLS, test.want)
			}
		})
	}
}

func TestNewS3ReplicaFromConfig_SignAcceptEncodingInheritance(t *testing.T) {
	config, err := main.ParseConfig(strings.NewReader(`
sign-accept-encoding: false
dbs:
  - path: /tmp/db-inherits
    replica:
      type: s3
      bucket: bucket
      path: db
  - path: /tmp/db-overrides
    replica:
      type: s3
      bucket: bucket
      path: db
      sign-accept-encoding: true
`), false)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name  string
		index int
		want  bool
	}{
		{name: "InheritedFalse", index: 0},
		{name: "ExplicitTrue", index: 1, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, err := main.NewS3ReplicaClientFromConfig(config.DBs[tt.index].Replica, nil)
			if err != nil {
				t.Fatal(err)
			}
			if client.SignAcceptEncoding != tt.want {
				t.Fatalf("SignAcceptEncoding=%v, want %v", client.SignAcceptEncoding, tt.want)
			}
		})
	}
}

func TestNewSFTPReplicaFromConfig(t *testing.T) {
	hostKey := "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAnK0+GdwOelXlAXdqLx/qvS7WHMr3rH7zW2+0DtmK5r"
	r, err := main.NewReplicaFromConfig(&main.ReplicaConfig{
		URL: "sftp://user@example.com:2222/foo",
		ReplicaSettings: main.ReplicaSettings{
			HostKey: hostKey,
		},
	}, nil)
	if err != nil {
		t.Fatal(err)
	} else if client, ok := r.Client.(*sftp.ReplicaClient); !ok {
		t.Fatal("unexpected replica type")
	} else if got, want := client.HostKey, hostKey; got != want {
		t.Fatalf("HostKey=%s, want %s", got, want)
	} else if got, want := client.Host, "example.com:2222"; got != want {
		t.Fatalf("Host=%s, want %s", got, want)
	} else if got, want := client.User, "user"; got != want {
		t.Fatalf("User=%s, want %s", got, want)
	} else if got, want := client.Path, "/foo"; got != want {
		t.Fatalf("Path=%s, want %s", got, want)
	}
}

// TestNewReplicaFromConfig_AgeEncryption verifies that age encryption configuration is rejected.
// Age encryption is currently non-functional and would silently write plaintext data.
// See: https://github.com/benbjohnson/litestream/issues/790
func TestNewReplicaFromConfig_AgeEncryption(t *testing.T) {
	t.Run("RejectIdentities", func(t *testing.T) {
		config := &main.ReplicaConfig{
			URL: "s3://foo/bar",
		}
		config.Age.Identities = []string{"AGE-SECRET-KEY-1EXAMPLE"}

		_, err := main.NewReplicaFromConfig(config, nil)
		if err == nil {
			t.Fatal("expected error when age identities are configured")
		}
		if !strings.Contains(err.Error(), "age encryption is not currently supported") {
			t.Errorf("expected age encryption error, got: %v", err)
		}
		if !strings.Contains(err.Error(), "revert back to Litestream v0.3.x") {
			t.Errorf("expected error to reference v0.3.x, got: %v", err)
		}
	})

	t.Run("RejectRecipients", func(t *testing.T) {
		config := &main.ReplicaConfig{
			URL: "s3://foo/bar",
		}
		config.Age.Recipients = []string{"age1example"}

		_, err := main.NewReplicaFromConfig(config, nil)
		if err == nil {
			t.Fatal("expected error when age recipients are configured")
		}
		if !strings.Contains(err.Error(), "age encryption is not currently supported") {
			t.Errorf("expected age encryption error, got: %v", err)
		}
		if !strings.Contains(err.Error(), "revert back to Litestream v0.3.x") {
			t.Errorf("expected error to reference v0.3.x, got: %v", err)
		}
	})

	t.Run("RejectBoth", func(t *testing.T) {
		config := &main.ReplicaConfig{
			URL: "s3://foo/bar",
		}
		config.Age.Identities = []string{"AGE-SECRET-KEY-1EXAMPLE"}
		config.Age.Recipients = []string{"age1example"}

		_, err := main.NewReplicaFromConfig(config, nil)
		if err == nil {
			t.Fatal("expected error when both age identities and recipients are configured")
		}
		if !strings.Contains(err.Error(), "age encryption is not currently supported") {
			t.Errorf("expected age encryption error, got: %v", err)
		}
		if !strings.Contains(err.Error(), "revert back to Litestream v0.3.x") {
			t.Errorf("expected error to reference v0.3.x, got: %v", err)
		}
	})

	t.Run("AllowEmpty", func(t *testing.T) {
		config := &main.ReplicaConfig{
			URL: "s3://foo/bar",
		}

		_, err := main.NewReplicaFromConfig(config, nil)
		if err != nil {
			t.Fatalf("unexpected error when age configuration is not present: %v", err)
		}
	})
}

func TestConfig_SnapshotRetentionCompactionWarnings(t *testing.T) {
	t.Setenv("LOG_LEVEL", "")
	stderr, err := os.Create(filepath.Join(t.TempDir(), "stderr"))
	if err != nil {
		t.Fatal(err)
	}
	originalStderr, originalLogger := os.Stderr, slog.Default()
	t.Cleanup(func() {
		os.Stderr = originalStderr
		slog.SetDefault(originalLogger)
		if err := stderr.Close(); err != nil {
			t.Error(err)
		}
	})
	os.Stderr = stderr

	const config = `
levels:
  - interval: 1h
  - interval: 2h
  - interval: 3h
snapshot:
  interval: 1h
  retention: 2h
dbs:
  - path: /tmp/test.db
    snapshot:
      retention: 1h
`
	if _, err := main.ParseConfig(strings.NewReader(config), false); err != nil {
		t.Fatal(err)
	}
	output, err := os.ReadFile(stderr.Name())
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(output)), "\n")
	wantFields := []string{
		"field=snapshot.retention retention=2h0m0s ltx_level=3 interval=3h0m0s",
		"field=dbs[/tmp/test.db].snapshot.retention retention=1h0m0s ltx_level=2 interval=2h0m0s",
		"field=dbs[/tmp/test.db].snapshot.retention retention=1h0m0s ltx_level=3 interval=3h0m0s",
	}
	if len(lines) != len(wantFields) {
		t.Fatalf("expected %d warnings, got %q", len(wantFields), output)
	}
	for i, fields := range wantFields {
		if !strings.Contains(lines[i], `level=WARN msg="snapshot retention is shorter than compaction level interval" `+fields) {
			t.Errorf("unexpected warning: %s", lines[i])
		}
	}
}

// TestConfig_Validate_SnapshotIntervals tests validation of snapshot intervals
func TestConfig_Validate_SnapshotIntervals(t *testing.T) {
	t.Run("ValidInterval", func(t *testing.T) {
		yaml := `
snapshot:
  interval: 1h
  retention: 24h
`
		config, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		// Verify the values were set as expected
		if config.Snapshot.Interval == nil {
			t.Fatal("expected snapshot interval to be set")
		}
		if *config.Snapshot.Interval != 1*time.Hour {
			t.Errorf("expected snapshot interval of 1h, got %v", *config.Snapshot.Interval)
		}

		if config.Snapshot.Retention == nil {
			t.Fatal("expected snapshot retention to be set")
		}
		if *config.Snapshot.Retention != 24*time.Hour {
			t.Errorf("expected snapshot retention of 24h, got %v", *config.Snapshot.Retention)
		}
	})

	t.Run("DBLevelCompatibility", func(t *testing.T) {
		yaml := `
dbs:
  - path: /tmp/test.db
    snapshot:
      interval: 10m
      retention: 2h
`
		config, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if config.DBs[0].Snapshot.Interval == nil || *config.DBs[0].Snapshot.Interval != 10*time.Minute {
			t.Fatalf("expected db snapshot interval of 10m, got %v", config.DBs[0].Snapshot.Interval)
		}
		if config.DBs[0].Snapshot.Retention == nil || *config.DBs[0].Snapshot.Retention != 2*time.Hour {
			t.Fatalf("expected db snapshot retention of 2h, got %v", config.DBs[0].Snapshot.Retention)
		}
		if config.Snapshot.Interval == nil || *config.Snapshot.Interval != 10*time.Minute {
			t.Fatalf("expected promoted snapshot interval of 10m, got %v", config.Snapshot.Interval)
		}
		if config.Snapshot.Retention == nil || *config.Snapshot.Retention != 2*time.Hour {
			t.Fatalf("expected promoted snapshot retention of 2h, got %v", config.Snapshot.Retention)
		}
	})

	t.Run("GlobalSnapshotTakesPrecedence", func(t *testing.T) {
		yaml := `
snapshot:
  interval: 1h
  retention: 24h
dbs:
  - path: /tmp/test.db
    snapshot:
      interval: 10m
      retention: 2h
`
		config, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if config.Snapshot.Interval == nil || *config.Snapshot.Interval != time.Hour {
			t.Fatalf("expected global snapshot interval of 1h, got %v", config.Snapshot.Interval)
		}
		if config.Snapshot.Retention == nil || *config.Snapshot.Retention != 24*time.Hour {
			t.Fatalf("expected global snapshot retention of 24h, got %v", config.Snapshot.Retention)
		}
	})

	t.Run("ZeroInterval", func(t *testing.T) {
		yaml := `
snapshot:
  interval: 0s
  retention: 24h
`
		_, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err == nil {
			t.Fatal("expected error for zero interval")
		}
		if !errors.Is(err, main.ErrInvalidSnapshotInterval) {
			t.Errorf("expected ErrInvalidSnapshotInterval, got %v", err)
		}
	})

	t.Run("ZeroRetention", func(t *testing.T) {
		yaml := `
snapshot:
  interval: 1h
  retention: 0s
`
		_, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err == nil {
			t.Fatal("expected error for zero retention")
		}
		if !errors.Is(err, main.ErrInvalidSnapshotRetention) {
			t.Errorf("expected ErrInvalidSnapshotRetention, got %v", err)
		}
	})

	t.Run("RetentionShorterThanInterval", func(t *testing.T) {
		t.Setenv("LOG_LEVEL", "")
		logOutput, err := os.Create(filepath.Join(t.TempDir(), "stderr"))
		if err != nil {
			t.Fatal(err)
		}
		originalStderr, originalLogger := os.Stderr, slog.Default()
		t.Cleanup(func() {
			os.Stderr = originalStderr
			slog.SetDefault(originalLogger)
			logOutput.Close()
		})
		os.Stderr = logOutput

		yaml := `
snapshot:
  interval: 1h
  retention: 30m
`
		config, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err != nil {
			t.Fatalf("unexpected config error: %v", err)
		}
		if got := *config.Snapshot.Retention; got != 30*time.Minute {
			t.Fatalf("expected retention to remain 30m, got %v", got)
		}
		output, err := os.ReadFile(logOutput.Name())
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{
			"level=WARN",
			"snapshot retention is shorter than snapshot interval",
			"field=snapshot.retention",
			"retention=30m0s",
			"interval=1h0m0s",
		} {
			if !strings.Contains(string(output), want) {
				t.Errorf("expected warning containing %q, got %q", want, string(output))
			}
		}
	})

	t.Run("DBRetentionShorterThanInterval", func(t *testing.T) {
		t.Setenv("LOG_LEVEL", "")
		logOutput, err := os.Create(filepath.Join(t.TempDir(), "stderr"))
		if err != nil {
			t.Fatal(err)
		}
		originalStderr, originalLogger := os.Stderr, slog.Default()
		t.Cleanup(func() {
			os.Stderr = originalStderr
			slog.SetDefault(originalLogger)
			logOutput.Close()
		})
		os.Stderr = logOutput

		yaml := `
 dbs:
  - path: /tmp/test.db
    snapshot:
      interval: 1h
      retention: 30m
`
		config, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err != nil {
			t.Fatalf("unexpected config error: %v", err)
		}
		if got := *config.DBs[0].Snapshot.Retention; got != 30*time.Minute {
			t.Fatalf("expected retention to remain 30m, got %v", got)
		}
		output, err := os.ReadFile(logOutput.Name())
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{
			"level=WARN",
			"snapshot retention is shorter than snapshot interval",
			"field=dbs[/tmp/test.db].snapshot.retention",
			"retention=30m0s",
			"interval=1h0m0s",
		} {
			if !strings.Contains(string(output), want) {
				t.Errorf("expected warning containing %q, got %q", want, string(output))
			}
		}
	})

	t.Run("NegativeInterval", func(t *testing.T) {
		yaml := `
snapshot:
  interval: -1h
  retention: 24h
`
		_, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err == nil {
			t.Fatal("expected error for negative interval")
		}
		if !errors.Is(err, main.ErrInvalidSnapshotInterval) {
			t.Errorf("expected ErrInvalidSnapshotInterval, got %v", err)
		}
	})

	t.Run("DBLevelZeroInterval", func(t *testing.T) {
		yaml := `
dbs:
  - path: /tmp/test.db
    snapshot:
      interval: 0s
`
		_, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err == nil {
			t.Fatal("expected error for zero database snapshot interval")
		}
		if !errors.Is(err, main.ErrInvalidSnapshotInterval) {
			t.Errorf("expected ErrInvalidSnapshotInterval, got %v", err)
		}
	})

	t.Run("DBLevelConflictingIntervals", func(t *testing.T) {
		yaml := `
dbs:
  - path: /tmp/a.db
    snapshot:
      interval: 10m
  - path: /tmp/b.db
    snapshot:
      interval: 20m
`
		_, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err == nil {
			t.Fatal("expected error for conflicting database snapshot intervals")
		}
		if !strings.Contains(err.Error(), "conflicting database snapshot intervals") {
			t.Errorf("expected conflicting interval error, got %v", err)
		}
	})

	t.Run("NotSpecified", func(t *testing.T) {
		yaml := `
# snapshot section not specified
dbs:
  - path: /tmp/test.db
`
		config, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		// When snapshot section is not specified, defaults should be applied
		if config.Snapshot.Interval == nil {
			t.Fatal("expected snapshot interval to have default value")
		}
		if *config.Snapshot.Interval != 24*time.Hour {
			t.Errorf("expected default snapshot interval of 24h, got %v", *config.Snapshot.Interval)
		}

		if config.Snapshot.Retention == nil {
			t.Fatal("expected snapshot retention to have default value")
		}
		if *config.Snapshot.Retention != 24*time.Hour {
			t.Errorf("expected default snapshot retention of 24h, got %v", *config.Snapshot.Retention)
		}
	})

	t.Run("EmptySection", func(t *testing.T) {
		yaml := `
snapshot:
`
		config, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		// When snapshot section is empty, defaults should be preserved
		if config.Snapshot.Interval == nil {
			t.Fatal("expected snapshot interval to have default value")
		}
		if *config.Snapshot.Interval != 24*time.Hour {
			t.Errorf("expected default snapshot interval of 24h, got %v", *config.Snapshot.Interval)
		}

		if config.Snapshot.Retention == nil {
			t.Fatal("expected snapshot retention to have default value")
		}
		if *config.Snapshot.Retention != 24*time.Hour {
			t.Errorf("expected default snapshot retention of 24h, got %v", *config.Snapshot.Retention)
		}
	})
}

func TestConfig_Validate_ValidationInterval(t *testing.T) {
	t.Run("ValidInterval", func(t *testing.T) {
		yaml := `
validation:
  interval: 5m
`
		config, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if config.Validation.Interval == nil {
			t.Fatal("expected validation interval to be set")
		}
		if *config.Validation.Interval != 5*time.Minute {
			t.Errorf("expected validation interval of 5m, got %v", *config.Validation.Interval)
		}
	})

	t.Run("NotSpecified", func(t *testing.T) {
		yaml := `
dbs:
  - path: /tmp/test.db
`
		config, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		// When validation section is not specified, interval should be nil (disabled)
		if config.Validation.Interval != nil {
			t.Errorf("expected validation interval to be nil, got %v", *config.Validation.Interval)
		}
	})
}

func TestParseReplicaURL_AccessPoint(t *testing.T) {
	t.Run("WithPrefix", func(t *testing.T) {
		scheme, host, urlPath, err := litestream.ParseReplicaURL("s3://arn:aws:s3:us-east-1:123456789012:accesspoint/db-access/backups/prod")
		if err != nil {
			t.Fatal(err)
		}
		if scheme != "s3" {
			t.Fatalf("scheme=%s, want s3", scheme)
		}
		if host != "arn:aws:s3:us-east-1:123456789012:accesspoint/db-access" {
			t.Fatalf("host=%s, want arn:aws:s3:us-east-1:123456789012:accesspoint/db-access", host)
		}
		if urlPath != "backups/prod" {
			t.Fatalf("path=%s, want backups/prod", urlPath)
		}
	})

	t.Run("Invalid", func(t *testing.T) {
		if _, _, _, err := litestream.ParseReplicaURL("s3://arn:aws:s3:us-east-1:123456789012:accesspoint/"); err == nil {
			t.Fatal("expected error")
		}
	})
}

func TestConfig_Validate_L0Retention(t *testing.T) {
	t.Run("ZeroRetentionDisables", func(t *testing.T) {
		yaml := `
l0-retention: 0s
dbs:
  - path: /tmp/test.db
    replica:
      url: file:///tmp/replica
`
		config, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err != nil {
			t.Fatalf("expected zero l0 retention to be accepted: %v", err)
		}
		if config.L0Retention == nil {
			t.Fatal("expected l0 retention to be set")
		}
		if *config.L0Retention != 0 {
			t.Errorf("expected l0 retention of 0, got %v", *config.L0Retention)
		}
	})

	t.Run("NegativeRetention", func(t *testing.T) {
		yaml := `
l0-retention: -1s
dbs:
  - path: /tmp/test.db
    replica:
      url: file:///tmp/replica
`
		_, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err == nil {
			t.Fatal("expected error for negative l0 retention")
		}
		if !errors.Is(err, main.ErrInvalidL0Retention) {
			t.Errorf("expected ErrInvalidL0Retention, got %v", err)
		}
	})

	t.Run("ZeroCheckInterval", func(t *testing.T) {
		yaml := `
l0-retention-check-interval: 0s
dbs:
  - path: /tmp/test.db
    replica:
      url: file:///tmp/replica
`
		_, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err == nil {
			t.Fatal("expected error for zero l0 retention check interval")
		}
		if !errors.Is(err, main.ErrInvalidL0RetentionCheckInterval) {
			t.Errorf("expected ErrInvalidL0RetentionCheckInterval, got %v", err)
		}
	})

	t.Run("DefaultsApplied", func(t *testing.T) {
		yaml := `
dbs:
  - path: /tmp/test.db
    replica:
      url: file:///tmp/replica
`
		config, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if config.L0Retention == nil {
			t.Fatal("expected default l0 retention to be set")
		}
		if *config.L0Retention != litestream.DefaultL0Retention {
			t.Errorf("expected default l0 retention %v, got %v", litestream.DefaultL0Retention, *config.L0Retention)
		}
		if config.L0RetentionCheckInterval == nil {
			t.Fatal("expected default l0 retention check interval to be set")
		}
		if *config.L0RetentionCheckInterval != litestream.DefaultL0RetentionCheckInterval {
			t.Errorf("expected default l0 retention check interval %v, got %v", litestream.DefaultL0RetentionCheckInterval, *config.L0RetentionCheckInterval)
		}
	})
}

// TestConfig_Validate_SyncIntervals tests validation of replica sync intervals
func TestConfig_Validate_SyncIntervals(t *testing.T) {
	t.Run("ValidSyncInterval", func(t *testing.T) {
		yaml := `
dbs:
  - path: /tmp/test.db
    replica:
      url: file:///tmp/replica
      sync-interval: 30s
`
		config, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		// Verify the sync interval was set correctly
		if len(config.DBs) != 1 {
			t.Fatal("expected one database")
		}
		if config.DBs[0].Replica == nil {
			t.Fatal("expected replica to be set")
		}
		if config.DBs[0].Replica.SyncInterval == nil {
			t.Fatal("expected sync interval to be set")
		}
		if *config.DBs[0].Replica.SyncInterval != 30*time.Second {
			t.Errorf("expected sync interval of 30s, got %v", *config.DBs[0].Replica.SyncInterval)
		}
	})

	t.Run("ZeroSyncInterval", func(t *testing.T) {
		yaml := `
dbs:
  - path: /tmp/test.db
    replica:
      url: file:///tmp/replica
      sync-interval: 0s
`
		_, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err == nil {
			t.Fatal("expected error for zero sync interval")
		}
		if !errors.Is(err, main.ErrInvalidSyncInterval) {
			t.Errorf("expected ErrInvalidSyncInterval, got %v", err)
		}
	})

	t.Run("NegativeSyncInterval", func(t *testing.T) {
		yaml := `
dbs:
  - path: /tmp/test.db
    replica:
      url: file:///tmp/replica
      sync-interval: -30s
`
		_, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err == nil {
			t.Fatal("expected error for negative sync interval")
		}
		if !errors.Is(err, main.ErrInvalidSyncInterval) {
			t.Errorf("expected ErrInvalidSyncInterval, got %v", err)
		}
	})

	t.Run("NotSpecifiedSyncInterval", func(t *testing.T) {
		yaml := `
dbs:
  - path: /tmp/test.db
    replica:
      url: file:///tmp/replica
`
		config, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		// When sync-interval is not specified, it should remain nil
		// The default will be applied when the replica is created
		if len(config.DBs) != 1 {
			t.Fatal("expected one database")
		}
		if config.DBs[0].Replica == nil {
			t.Fatal("expected replica to be set")
		}
		if config.DBs[0].Replica.SyncInterval != nil {
			t.Errorf("expected sync-interval to be nil when not specified, got %v", *config.DBs[0].Replica.SyncInterval)
		}
	})

	t.Run("MultipleReplicasWithZero", func(t *testing.T) {
		yaml := `
dbs:
  - path: /tmp/test.db
    replicas:
      - url: file:///tmp/replica1
        sync-interval: 30s
      - url: file:///tmp/replica2
        sync-interval: 0s
`
		_, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err == nil {
			t.Fatal("expected error for zero sync interval in second replica")
		}
		if !errors.Is(err, main.ErrInvalidSyncInterval) {
			t.Errorf("expected ErrInvalidSyncInterval, got %v", err)
		}
	})

	t.Run("ValidMultipleReplicas", func(t *testing.T) {
		yaml := `
dbs:
  - path: /tmp/test.db
    replicas:
      - url: file:///tmp/replica1
        sync-interval: 30s
      - url: file:///tmp/replica2
        sync-interval: 1m
`
		config, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		// Verify both replicas have correct intervals
		if len(config.DBs) != 1 {
			t.Fatal("expected one database")
		}
		if len(config.DBs[0].Replicas) != 2 {
			t.Fatal("expected two replicas")
		}

		// Check first replica
		if config.DBs[0].Replicas[0].SyncInterval == nil {
			t.Fatal("expected first replica sync interval to be set")
		}
		if *config.DBs[0].Replicas[0].SyncInterval != 30*time.Second {
			t.Errorf("expected first replica sync interval of 30s, got %v", *config.DBs[0].Replicas[0].SyncInterval)
		}

		// Check second replica
		if config.DBs[0].Replicas[1].SyncInterval == nil {
			t.Fatal("expected second replica sync interval to be set")
		}
		if *config.DBs[0].Replicas[1].SyncInterval != 1*time.Minute {
			t.Errorf("expected second replica sync interval of 1m, got %v", *config.DBs[0].Replicas[1].SyncInterval)
		}
	})
}

// TestReplicaConfig_MaxSyncLTXFiles tests that max-sync-ltx-files is parsed
// from YAML and applied to the replica.
func TestReplicaConfig_MaxSyncLTXFiles(t *testing.T) {
	t.Run("Specified", func(t *testing.T) {
		yaml := `
dbs:
  - path: /tmp/test.db
    replica:
      url: file:///tmp/replica
      max-sync-ltx-files: 32
`
		config, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if len(config.DBs) != 1 {
			t.Fatal("expected one database")
		}
		if config.DBs[0].Replica == nil {
			t.Fatal("expected replica to be set")
		}
		if config.DBs[0].Replica.MaxSyncLTXFiles == nil {
			t.Fatal("expected max-sync-ltx-files to be set")
		}
		if *config.DBs[0].Replica.MaxSyncLTXFiles != 32 {
			t.Errorf("expected max-sync-ltx-files of 32, got %v", *config.DBs[0].Replica.MaxSyncLTXFiles)
		}

		r, err := main.NewReplicaFromConfig(config.DBs[0].Replica, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := r.MaxSyncLTXFiles, 32; got != want {
			t.Errorf("Replica.MaxSyncLTXFiles=%v, want %v", got, want)
		}
	})

	t.Run("NotSpecified", func(t *testing.T) {
		yaml := `
dbs:
  - path: /tmp/test.db
    replica:
      url: file:///tmp/replica
`
		config, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if config.DBs[0].Replica.MaxSyncLTXFiles != nil {
			t.Errorf("expected max-sync-ltx-files to be nil when not specified, got %v", *config.DBs[0].Replica.MaxSyncLTXFiles)
		}

		r, err := main.NewReplicaFromConfig(config.DBs[0].Replica, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := r.MaxSyncLTXFiles, litestream.DefaultMaxSyncLTXFiles; got != want {
			t.Errorf("Replica.MaxSyncLTXFiles=%v, want %v", got, want)
		}
	})

	t.Run("GlobalDefault", func(t *testing.T) {
		yaml := `
max-sync-ltx-files: 16
dbs:
  - path: /tmp/test.db
    replica:
      url: file:///tmp/replica
`
		config, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if config.DBs[0].Replica.MaxSyncLTXFiles == nil {
			t.Fatal("expected max-sync-ltx-files to be inherited from global settings")
		}
		if *config.DBs[0].Replica.MaxSyncLTXFiles != 16 {
			t.Errorf("expected max-sync-ltx-files of 16, got %v", *config.DBs[0].Replica.MaxSyncLTXFiles)
		}
	})
}

// TestConfig_Validate_CompactionLevels tests validation of compaction level intervals
func TestConfig_Validate_CompactionLevels(t *testing.T) {
	t.Run("ValidLevels", func(t *testing.T) {
		yaml := `
levels:
  - interval: 5m
  - interval: 1h
`
		config, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		// Verify the levels were set correctly
		if len(config.Levels) != 2 {
			t.Fatalf("expected 2 compaction levels, got %d", len(config.Levels))
		}
		if config.Levels[0].Interval != 5*time.Minute {
			t.Errorf("expected level[0] interval of 5m, got %v", config.Levels[0].Interval)
		}
		if config.Levels[1].Interval != 1*time.Hour {
			t.Errorf("expected level[1] interval of 1h, got %v", config.Levels[1].Interval)
		}
	})

	t.Run("ZeroLevelInterval", func(t *testing.T) {
		yaml := `
levels:
  - interval: 0s
  - interval: 1h
`
		_, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err == nil {
			t.Fatal("expected error for zero level interval")
		}
		if !errors.Is(err, main.ErrInvalidCompactionInterval) {
			t.Errorf("expected ErrInvalidCompactionInterval, got %v", err)
		}
	})

	t.Run("NegativeLevelInterval", func(t *testing.T) {
		yaml := `
levels:
  - interval: 5m
  - interval: -1h
`
		_, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err == nil {
			t.Fatal("expected error for negative level interval")
		}
		if !errors.Is(err, main.ErrInvalidCompactionInterval) {
			t.Errorf("expected ErrInvalidCompactionInterval, got %v", err)
		}
	})

	t.Run("NotSpecified", func(t *testing.T) {
		yaml := `
# levels section not specified, should use defaults
dbs:
  - path: /tmp/test.db
`
		config, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		// When levels are not specified, defaults should be applied
		if len(config.Levels) != 3 {
			t.Fatalf("expected 3 default compaction levels, got %d", len(config.Levels))
		}

		// Check default intervals: 30s, 5m and 1h
		if config.Levels[0].Interval != 30*time.Second {
			t.Errorf("expected default level[0] interval of 5m, got %v", config.Levels[0].Interval)
		}
		if config.Levels[1].Interval != 5*time.Minute {
			t.Errorf("expected default level[0] interval of 5m, got %v", config.Levels[0].Interval)
		}
		if config.Levels[2].Interval != 1*time.Hour {
			t.Errorf("expected default level[1] interval of 1h, got %v", config.Levels[1].Interval)
		}
	})

	t.Run("CustomLevels", func(t *testing.T) {
		yaml := `
levels:
  - interval: 10m
  - interval: 30m
  - interval: 2h
`
		config, err := main.ParseConfig(strings.NewReader(yaml), false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		// Verify three custom levels
		if len(config.Levels) != 3 {
			t.Fatalf("expected 3 compaction levels, got %d", len(config.Levels))
		}
		if config.Levels[0].Interval != 10*time.Minute {
			t.Errorf("expected level[0] interval of 10m, got %v", config.Levels[0].Interval)
		}
		if config.Levels[1].Interval != 30*time.Minute {
			t.Errorf("expected level[1] interval of 30m, got %v", config.Levels[1].Interval)
		}
		if config.Levels[2].Interval != 2*time.Hour {
			t.Errorf("expected level[2] interval of 2h, got %v", config.Levels[2].Interval)
		}
	})
}

// TestConfig_DefaultValues tests that default values are properly set
func TestConfig_DefaultValues(t *testing.T) {
	// Test empty config
	config, err := main.ParseConfig(strings.NewReader(""), false)
	if err != nil {
		t.Fatal(err)
	}

	// Check snapshot defaults
	if config.Snapshot.Interval == nil {
		t.Error("expected snapshot interval to have default value")
	} else if *config.Snapshot.Interval != 24*time.Hour {
		t.Errorf("expected default snapshot interval of 24h, got %v", *config.Snapshot.Interval)
	}

	if config.Snapshot.Retention == nil {
		t.Error("expected snapshot retention to have default value")
	} else if *config.Snapshot.Retention != 24*time.Hour {
		t.Errorf("expected default snapshot retention of 24h, got %v", *config.Snapshot.Retention)
	}
}

// TestParseByteSize tests the ParseByteSize function with various inputs,
// including IEC units (MiB, GiB) and decimal values that require proper rounding.
func TestParseByteSize(t *testing.T) {
	tests := []struct {
		input   string
		want    int64
		wantErr bool
	}{
		// IEC units (base 1024) - the most important fix for AWS/B2 docs compatibility
		{"1MiB", 1024 * 1024, false},
		{"5MiB", 5 * 1024 * 1024, false},
		{"1GiB", 1024 * 1024 * 1024, false},
		{"1TiB", 1024 * 1024 * 1024 * 1024, false},
		{"1024KiB", 1024 * 1024, false},

		// SI units (base 1000) - traditional metric units
		{"1MB", 1000 * 1000, false},
		{"5MB", 5 * 1000 * 1000, false},
		{"1GB", 1000 * 1000 * 1000, false},
		{"1TB", 1000 * 1000 * 1000 * 1000, false},
		{"1000KB", 1000 * 1000, false},

		// Short forms (base 1000 - SI units without the 'B')
		{"1M", 1000 * 1000, false},
		{"1K", 1000, false},
		{"1G", 1000 * 1000 * 1000, false},
		{"1T", 1000 * 1000 * 1000 * 1000, false},

		// Decimal values with proper rounding (no more truncation issues)
		{"1.5MB", 1500000, false},     // 1.5 * 1000 * 1000
		{"1.5MiB", 1572864, false},    // 1.5 * 1024 * 1024
		{"0.5MB", 500000, false},      // Should round properly, not truncate
		{"2.5GiB", 2684354560, false}, // 2.5 * 1024^3
		{"100.5KB", 100500, false},    // Decimals work with any unit

		// Basic units
		{"100B", 100, false},
		{"100", 100, false}, // No unit defaults to bytes

		// Case insensitive
		{"1mib", 1024 * 1024, false},
		{"5MIB", 5 * 1024 * 1024, false},
		{"1gib", 1024 * 1024 * 1024, false},

		// With spaces (go-humanize handles this)
		{"1 MiB", 1024 * 1024, false},
		{"5 MB", 5 * 1000 * 1000, false},
		{"10 GiB", 10 * 1024 * 1024 * 1024, false},

		// Real-world examples from AWS/Backblaze documentation
		{"5MB", 5000000, false},     // AWS SDK default
		{"100MB", 100000000, false}, // B2 recommended size
		{"5MiB", 5242880, false},    // The value from the original error report
		{"1MiB", 1048576, false},    // B2 minimum (though actually they require 5MB)

		// Invalid inputs
		{"", 0, true},
		{"MB", 0, true},
		{"invalid", 0, true},
		{"1XB", 0, true},
		{"notanumber", 0, true},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			got, err := main.ParseByteSize(tt.input)
			if (err != nil) != tt.wantErr {
				t.Errorf("ParseByteSize(%q) error = %v, wantErr %v", tt.input, err, tt.wantErr)
				return
			}
			if !tt.wantErr && got != tt.want {
				t.Errorf("ParseByteSize(%q) = %d, want %d", tt.input, got, tt.want)
			}
		})
	}
}

// TestParseByteSizeOverflow tests that values larger than int64 are rejected.
func TestParseByteSizeOverflow(t *testing.T) {
	// 10 EB (exabytes) = 10,000,000,000,000,000,000 bytes, which exceeds int64 max (9,223,372,036,854,775,807)
	_, err := main.ParseByteSize("10EB")
	if err == nil {
		t.Error("expected error for value exceeding int64 max, got nil")
	}
	if !strings.Contains(err.Error(), "exceeds maximum") {
		t.Errorf("expected overflow error, got: %v", err)
	}
}

// TestS3ReplicaConfig_PartSizeAndConcurrency tests that part-size and concurrency
// configuration values are properly parsed from YAML and applied to the S3 client.
// This test addresses issue #747 where Backblaze B2's 1MB chunk size limit was
// being exceeded due to part-size not being honored.
func TestS3ReplicaConfig_PartSizeAndConcurrency(t *testing.T) {
	t.Run("WithPartSize_IEC", func(t *testing.T) {
		// Test IEC unit (MiB) - the main fix addressing PR feedback
		filename := filepath.Join(t.TempDir(), "litestream.yml")
		if err := os.WriteFile(filename, []byte(`
dbs:
  - path: /path/to/db
    replicas:
      - type: s3
        bucket: mybucket
        path: mypath
        region: us-east-1
        part-size: 5MiB
`[1:]), 0666); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfigFile(filename, false)
		if err != nil {
			t.Fatal(err)
		}

		if len(config.DBs) != 1 || len(config.DBs[0].Replicas) != 1 {
			t.Fatal("expected one database with one replica")
		}

		replicaConfig := config.DBs[0].Replicas[0]
		if replicaConfig.PartSize == nil {
			t.Fatal("expected part-size to be set")
		}
		// 5 MiB = 5 * 1024 * 1024 = 5242880 bytes
		if got, want := int64(*replicaConfig.PartSize), int64(5*1024*1024); got != want {
			t.Errorf("PartSize = %d, want %d", got, want)
		}

		// Test that the value is properly applied to the client
		r, err := main.NewReplicaFromConfig(replicaConfig, nil)
		if err != nil {
			t.Fatal(err)
		}

		client, ok := r.Client.(*s3.ReplicaClient)
		if !ok {
			t.Fatal("expected S3 replica client")
		}

		if got, want := client.PartSize, int64(5*1024*1024); got != want {
			t.Errorf("client.PartSize = %d, want %d", got, want)
		}
	})

	t.Run("WithPartSize_SI", func(t *testing.T) {
		// Test SI unit (MB) - uses base 1000
		filename := filepath.Join(t.TempDir(), "litestream.yml")
		if err := os.WriteFile(filename, []byte(`
dbs:
  - path: /path/to/db
    replicas:
      - type: s3
        bucket: mybucket
        path: mypath
        region: us-east-1
        part-size: 5MB
`[1:]), 0666); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfigFile(filename, false)
		if err != nil {
			t.Fatal(err)
		}

		if len(config.DBs) != 1 || len(config.DBs[0].Replicas) != 1 {
			t.Fatal("expected one database with one replica")
		}

		replicaConfig := config.DBs[0].Replicas[0]
		if replicaConfig.PartSize == nil {
			t.Fatal("expected part-size to be set")
		}
		// 5 MB = 5 * 1000 * 1000 = 5000000 bytes (SI units use base 1000)
		if got, want := int64(*replicaConfig.PartSize), int64(5*1000*1000); got != want {
			t.Errorf("PartSize = %d, want %d", got, want)
		}

		// Test that the value is properly applied to the client
		r, err := main.NewReplicaFromConfig(replicaConfig, nil)
		if err != nil {
			t.Fatal(err)
		}

		client, ok := r.Client.(*s3.ReplicaClient)
		if !ok {
			t.Fatal("expected S3 replica client")
		}

		if got, want := client.PartSize, int64(5*1000*1000); got != want {
			t.Errorf("client.PartSize = %d, want %d", got, want)
		}
	})

	t.Run("WithConcurrency", func(t *testing.T) {
		filename := filepath.Join(t.TempDir(), "litestream.yml")
		if err := os.WriteFile(filename, []byte(`
dbs:
  - path: /path/to/db
    replicas:
      - type: s3
        bucket: mybucket
        path: mypath
        region: us-east-1
        concurrency: 10
`[1:]), 0666); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfigFile(filename, false)
		if err != nil {
			t.Fatal(err)
		}

		if len(config.DBs) != 1 || len(config.DBs[0].Replicas) != 1 {
			t.Fatal("expected one database with one replica")
		}

		replicaConfig := config.DBs[0].Replicas[0]
		if replicaConfig.Concurrency == nil {
			t.Fatal("expected concurrency to be set")
		}
		if got, want := *replicaConfig.Concurrency, 10; got != want {
			t.Errorf("Concurrency = %d, want %d", got, want)
		}

		// Test that the value is properly applied to the client
		r, err := main.NewReplicaFromConfig(replicaConfig, nil)
		if err != nil {
			t.Fatal(err)
		}

		client, ok := r.Client.(*s3.ReplicaClient)
		if !ok {
			t.Fatal("expected S3 replica client")
		}

		if got, want := client.Concurrency, 10; got != want {
			t.Errorf("client.Concurrency = %d, want %d", got, want)
		}
	})

	t.Run("WithBoth", func(t *testing.T) {
		// Test both part-size (using IEC unit) and concurrency together
		filename := filepath.Join(t.TempDir(), "litestream.yml")
		if err := os.WriteFile(filename, []byte(`
dbs:
  - path: /path/to/db
    replicas:
      - type: s3
        bucket: mybucket
        path: mypath
        region: us-east-1
        part-size: 10MiB
        concurrency: 10
`[1:]), 0666); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfigFile(filename, false)
		if err != nil {
			t.Fatal(err)
		}

		if len(config.DBs) != 1 || len(config.DBs[0].Replicas) != 1 {
			t.Fatal("expected one database with one replica")
		}

		replicaConfig := config.DBs[0].Replicas[0]

		// Verify both values are parsed
		if replicaConfig.PartSize == nil {
			t.Fatal("expected part-size to be set")
		}
		// 10 MiB = 10 * 1024 * 1024 = 10485760 bytes
		if got, want := int64(*replicaConfig.PartSize), int64(10*1024*1024); got != want {
			t.Errorf("PartSize = %d, want %d", got, want)
		}

		if replicaConfig.Concurrency == nil {
			t.Fatal("expected concurrency to be set")
		}
		if got, want := *replicaConfig.Concurrency, 10; got != want {
			t.Errorf("Concurrency = %d, want %d", got, want)
		}

		// Test that both values are properly applied to the client
		r, err := main.NewReplicaFromConfig(replicaConfig, nil)
		if err != nil {
			t.Fatal(err)
		}

		client, ok := r.Client.(*s3.ReplicaClient)
		if !ok {
			t.Fatal("expected S3 replica client")
		}

		if got, want := client.PartSize, int64(10*1024*1024); got != want {
			t.Errorf("client.PartSize = %d, want %d", got, want)
		}
		if got, want := client.Concurrency, 10; got != want {
			t.Errorf("client.Concurrency = %d, want %d", got, want)
		}
	})

	t.Run("NotSpecified", func(t *testing.T) {
		filename := filepath.Join(t.TempDir(), "litestream.yml")
		if err := os.WriteFile(filename, []byte(`
dbs:
  - path: /path/to/db
    replicas:
      - type: s3
        bucket: mybucket
        path: mypath
        region: us-east-1
`[1:]), 0666); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfigFile(filename, false)
		if err != nil {
			t.Fatal(err)
		}

		if len(config.DBs) != 1 || len(config.DBs[0].Replicas) != 1 {
			t.Fatal("expected one database with one replica")
		}

		replicaConfig := config.DBs[0].Replicas[0]

		// When not specified, should be nil
		if replicaConfig.PartSize != nil {
			t.Errorf("expected PartSize to be nil when not specified, got %v", *replicaConfig.PartSize)
		}
		if replicaConfig.Concurrency != nil {
			t.Errorf("expected Concurrency to be nil when not specified, got %v", *replicaConfig.Concurrency)
		}

		// Test that the client is created successfully without these values
		r, err := main.NewReplicaFromConfig(replicaConfig, nil)
		if err != nil {
			t.Fatal(err)
		}

		client, ok := r.Client.(*s3.ReplicaClient)
		if !ok {
			t.Fatal("expected S3 replica client")
		}

		// When not specified, client should have default (0) values
		// The AWS SDK will use its own defaults
		if got, want := client.PartSize, int64(0); got != want {
			t.Errorf("client.PartSize = %d, want %d (AWS SDK default will be used)", got, want)
		}
		if got, want := client.Concurrency, 0; got != want {
			t.Errorf("client.Concurrency = %d, want %d (AWS SDK default will be used)", got, want)
		}
	})
}

// TestDBConfig_CheckpointFields tests that checkpoint-related configuration fields
// are properly parsed from YAML and applied to the DB instance.
func TestDBConfig_CheckpointFields(t *testing.T) {
	t.Run("MinCheckpointPageN", func(t *testing.T) {
		filename := filepath.Join(t.TempDir(), "litestream.yml")
		if err := os.WriteFile(filename, []byte(`
dbs:
  - path: /tmp/test.db
    min-checkpoint-page-count: 2000
    replica:
      url: file:///tmp/replica
`[1:]), 0666); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfigFile(filename, false)
		if err != nil {
			t.Fatal(err)
		}

		if len(config.DBs) != 1 {
			t.Fatal("expected one database config")
		}

		dbc := config.DBs[0]
		if dbc.MinCheckpointPageN == nil {
			t.Fatal("expected min-checkpoint-page-count to be set")
		}
		if got, want := *dbc.MinCheckpointPageN, 2000; got != want {
			t.Errorf("MinCheckpointPageN = %d, want %d", got, want)
		}

		// Test that the value is properly applied to the DB
		db, err := main.NewDBFromConfig(dbc)
		if err != nil {
			t.Fatal(err)
		}

		if got, want := db.MinCheckpointPageN, 2000; got != want {
			t.Errorf("db.MinCheckpointPageN = %d, want %d", got, want)
		}
	})

	t.Run("TruncatePageN", func(t *testing.T) {
		filename := filepath.Join(t.TempDir(), "litestream.yml")
		if err := os.WriteFile(filename, []byte(`
dbs:
  - path: /tmp/test.db
    truncate-page-n: 100000
    replica:
      url: file:///tmp/replica
`[1:]), 0666); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfigFile(filename, false)
		if err != nil {
			t.Fatal(err)
		}

		if len(config.DBs) != 1 {
			t.Fatal("expected one database config")
		}

		dbc := config.DBs[0]
		if dbc.TruncatePageN == nil {
			t.Fatal("expected truncate-page-n to be set")
		}
		if got, want := *dbc.TruncatePageN, 100000; got != want {
			t.Errorf("TruncatePageN = %d, want %d", got, want)
		}

		// Test that the value is properly applied to the DB
		db, err := main.NewDBFromConfig(dbc)
		if err != nil {
			t.Fatal(err)
		}

		if got, want := db.TruncatePageN, 100000; got != want {
			t.Errorf("db.TruncatePageN = %d, want %d", got, want)
		}
	})

	t.Run("BothCheckpointFields", func(t *testing.T) {
		filename := filepath.Join(t.TempDir(), "litestream.yml")
		if err := os.WriteFile(filename, []byte(`
dbs:
  - path: /tmp/test.db
    min-checkpoint-page-count: 2000
    truncate-page-n: 100000
    replica:
      url: file:///tmp/replica
`[1:]), 0666); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfigFile(filename, false)
		if err != nil {
			t.Fatal(err)
		}

		if len(config.DBs) != 1 {
			t.Fatal("expected one database config")
		}

		dbc := config.DBs[0]
		if dbc.MinCheckpointPageN == nil {
			t.Fatal("expected min-checkpoint-page-count to be set")
		}
		if got, want := *dbc.MinCheckpointPageN, 2000; got != want {
			t.Errorf("MinCheckpointPageN = %d, want %d", got, want)
		}

		if dbc.TruncatePageN == nil {
			t.Fatal("expected truncate-page-n to be set")
		}
		if got, want := *dbc.TruncatePageN, 100000; got != want {
			t.Errorf("TruncatePageN = %d, want %d", got, want)
		}

		// Test that both values are properly applied to the DB
		db, err := main.NewDBFromConfig(dbc)
		if err != nil {
			t.Fatal(err)
		}

		if got, want := db.MinCheckpointPageN, 2000; got != want {
			t.Errorf("db.MinCheckpointPageN = %d, want %d", got, want)
		}
		if got, want := db.TruncatePageN, 100000; got != want {
			t.Errorf("db.TruncatePageN = %d, want %d", got, want)
		}
	})

	t.Run("NotSpecified_UsesDefaults", func(t *testing.T) {
		filename := filepath.Join(t.TempDir(), "litestream.yml")
		if err := os.WriteFile(filename, []byte(`
dbs:
  - path: /tmp/test.db
    replica:
      url: file:///tmp/replica
`[1:]), 0666); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfigFile(filename, false)
		if err != nil {
			t.Fatal(err)
		}

		if len(config.DBs) != 1 {
			t.Fatal("expected one database config")
		}

		dbc := config.DBs[0]
		if dbc.MinCheckpointPageN != nil {
			t.Errorf("expected MinCheckpointPageN to be nil when not specified, got %v", *dbc.MinCheckpointPageN)
		}
		if dbc.TruncatePageN != nil {
			t.Errorf("expected TruncatePageN to be nil when not specified, got %v", *dbc.TruncatePageN)
		}

		// Test that the DB uses default values
		db, err := main.NewDBFromConfig(dbc)
		if err != nil {
			t.Fatal(err)
		}

		if got, want := db.MinCheckpointPageN, litestream.DefaultMinCheckpointPageN; got != want {
			t.Errorf("db.MinCheckpointPageN = %d, want default %d", got, want)
		}
		if got, want := db.TruncatePageN, litestream.DefaultTruncatePageN; got != want {
			t.Errorf("db.TruncatePageN = %d, want default %d", got, want)
		}
	})
}

// TestDBConfig_MaxSyncWALBytes tests that the max-sync-wal-bytes configuration
// field is properly parsed from YAML and applied to the DB instance.
func TestDBConfig_MaxSyncWALBytes(t *testing.T) {
	t.Run("Specified", func(t *testing.T) {
		filename := filepath.Join(t.TempDir(), "litestream.yml")
		if err := os.WriteFile(filename, []byte(`
dbs:
  - path: /tmp/test.db
    max-sync-wal-bytes: 16777216
    replica:
      url: file:///tmp/replica
`[1:]), 0666); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfigFile(filename, false)
		if err != nil {
			t.Fatal(err)
		}

		if len(config.DBs) != 1 {
			t.Fatal("expected one database config")
		}

		dbc := config.DBs[0]
		if dbc.MaxSyncWALBytes == nil {
			t.Fatal("expected max-sync-wal-bytes to be set")
		}
		if got, want := *dbc.MaxSyncWALBytes, int64(16777216); got != want {
			t.Errorf("MaxSyncWALBytes = %d, want %d", got, want)
		}

		// Test that the value is properly applied to the DB
		db, err := main.NewDBFromConfig(dbc)
		if err != nil {
			t.Fatal(err)
		}

		if got, want := db.MaxSyncWALBytes, int64(16777216); got != want {
			t.Errorf("db.MaxSyncWALBytes = %d, want %d", got, want)
		}
	})

	t.Run("NotSpecified_UsesDefault", func(t *testing.T) {
		filename := filepath.Join(t.TempDir(), "litestream.yml")
		if err := os.WriteFile(filename, []byte(`
dbs:
  - path: /tmp/test.db
    replica:
      url: file:///tmp/replica
`[1:]), 0666); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfigFile(filename, false)
		if err != nil {
			t.Fatal(err)
		}

		if len(config.DBs) != 1 {
			t.Fatal("expected one database config")
		}

		dbc := config.DBs[0]
		if dbc.MaxSyncWALBytes != nil {
			t.Errorf("expected MaxSyncWALBytes to be nil when not specified, got %v", *dbc.MaxSyncWALBytes)
		}

		// Test that the DB uses the default value
		db, err := main.NewDBFromConfig(dbc)
		if err != nil {
			t.Fatal(err)
		}

		if got, want := db.MaxSyncWALBytes, int64(litestream.DefaultMaxSyncWALBytes); got != want {
			t.Errorf("db.MaxSyncWALBytes = %d, want default %d", got, want)
		}
	})
}

func TestFindSQLiteDatabases(t *testing.T) {
	// Create a temporary directory using t.TempDir() - automatically cleaned up
	tmpDir := t.TempDir()

	// Create test files
	testFiles := []struct {
		path       string
		isSQLite   bool
		shouldFind bool
	}{
		{"test1.db", true, true},
		{"test2.sqlite", true, true},
		{"test3.db", false, false}, // Not a SQLite file
		{"test.txt", false, false},
		{"subdir/test4.db", true, true},
		{"subdir/test5.sqlite", true, true},
		{"subdir/deep/test6.db", true, true},
	}

	// Create test files
	for _, tf := range testFiles {
		fullPath := filepath.Join(tmpDir, tf.path)
		dir := filepath.Dir(fullPath)
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatal(err)
		}

		file, err := os.Create(fullPath)
		if err != nil {
			t.Fatal(err)
		}

		if tf.isSQLite {
			// Write SQLite header
			if _, err := file.Write([]byte("SQLite format 3\x00")); err != nil {
				t.Fatal(err)
			}
		} else {
			// Write non-SQLite content
			if _, err := file.Write([]byte("not a sqlite file")); err != nil {
				t.Fatal(err)
			}
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("non-recursive *.db pattern", func(t *testing.T) {
		dbs, err := main.FindSQLiteDatabases(tmpDir, "*.db", false)
		if err != nil {
			t.Fatal(err)
		}

		// Should only find test1.db in root directory
		if len(dbs) != 1 {
			t.Errorf("expected 1 database, got %d", len(dbs))
		}
	})

	t.Run("recursive *.db pattern", func(t *testing.T) {
		dbs, err := main.FindSQLiteDatabases(tmpDir, "*.db", true)
		if err != nil {
			t.Fatal(err)
		}

		// Should find test1.db, test4.db, and test6.db
		if len(dbs) != 3 {
			t.Errorf("expected 3 databases, got %d", len(dbs))
		}
	})

	t.Run("recursive *.sqlite pattern", func(t *testing.T) {
		dbs, err := main.FindSQLiteDatabases(tmpDir, "*.sqlite", true)
		if err != nil {
			t.Fatal(err)
		}

		// Should find test2.sqlite and test5.sqlite
		if len(dbs) != 2 {
			t.Errorf("expected 2 databases, got %d", len(dbs))
		}
	})

	t.Run("recursive * pattern", func(t *testing.T) {
		dbs, err := main.FindSQLiteDatabases(tmpDir, "*", true)
		if err != nil {
			t.Fatal(err)
		}

		// Should find all 5 SQLite databases
		if len(dbs) != 5 {
			t.Errorf("expected 5 databases, got %d", len(dbs))
		}
	})
}

func TestParseReplicaURLWithQuery(t *testing.T) {
	t.Run("S3WithEndpoint", func(t *testing.T) {
		url := "s3://mybucket/path/to/db?endpoint=localhost:9000&region=us-east-1&forcePathStyle=true"
		scheme, host, path, query, _, err := litestream.ParseReplicaURLWithQuery(url)
		if err != nil {
			t.Fatal(err)
		}
		if scheme != "s3" {
			t.Errorf("expected scheme 's3', got %q", scheme)
		}
		if host != "mybucket" {
			t.Errorf("expected host 'mybucket', got %q", host)
		}
		if path != "path/to/db" {
			t.Errorf("expected path 'path/to/db', got %q", path)
		}
		if query.Get("endpoint") != "localhost:9000" {
			t.Errorf("expected endpoint 'localhost:9000', got %q", query.Get("endpoint"))
		}
		if query.Get("region") != "us-east-1" {
			t.Errorf("expected region 'us-east-1', got %q", query.Get("region"))
		}
		if query.Get("forcePathStyle") != "true" {
			t.Errorf("expected forcePathStyle 'true', got %q", query.Get("forcePathStyle"))
		}
	})

	t.Run("S3WithoutQuery", func(t *testing.T) {
		url := "s3://mybucket/path/to/db"
		scheme, host, path, query, _, err := litestream.ParseReplicaURLWithQuery(url)
		if err != nil {
			t.Fatal(err)
		}
		if scheme != "s3" {
			t.Errorf("expected scheme 's3', got %q", scheme)
		}
		if host != "mybucket" {
			t.Errorf("expected host 'mybucket', got %q", host)
		}
		if path != "path/to/db" {
			t.Errorf("expected path 'path/to/db', got %q", path)
		}
		if len(query) != 0 {
			t.Errorf("expected no query parameters, got %v", query)
		}
	})

	t.Run("FileURL", func(t *testing.T) {
		url := "file:///path/to/db"
		scheme, host, path, query, _, err := litestream.ParseReplicaURLWithQuery(url)
		if err != nil {
			t.Fatal(err)
		}
		if scheme != "file" {
			t.Errorf("expected scheme 'file', got %q", scheme)
		}
		if host != "" {
			t.Errorf("expected empty host, got %q", host)
		}
		if path != "/path/to/db" {
			t.Errorf("expected path '/path/to/db', got %q", path)
		}
		if query != nil {
			t.Errorf("expected nil query for file URL, got %v", query)
		}
	})

	t.Run("BackwardCompatibility", func(t *testing.T) {
		// Test that ParseReplicaURL still works as before
		url := "s3://mybucket/path/to/db?endpoint=localhost:9000"
		scheme, host, path, err := litestream.ParseReplicaURL(url)
		if err != nil {
			t.Fatal(err)
		}
		if scheme != "s3" {
			t.Errorf("expected scheme 's3', got %q", scheme)
		}
		if host != "mybucket" {
			t.Errorf("expected host 'mybucket', got %q", host)
		}
		if path != "path/to/db" {
			t.Errorf("expected path 'path/to/db', got %q", path)
		}
	})

	t.Run("S3TigrisExample", func(t *testing.T) {
		url := "s3://mybucket/db?endpoint=fly.storage.tigris.dev&region=auto"
		scheme, host, path, query, _, err := litestream.ParseReplicaURLWithQuery(url)
		if err != nil {
			t.Fatal(err)
		}
		if scheme != "s3" {
			t.Errorf("expected scheme 's3', got %q", scheme)
		}
		if host != "mybucket" {
			t.Errorf("expected host 'mybucket', got %q", host)
		}
		if path != "db" {
			t.Errorf("expected path 'db', got %q", path)
		}
		if query.Get("endpoint") != "fly.storage.tigris.dev" {
			t.Errorf("expected endpoint 'fly.storage.tigris.dev', got %q", query.Get("endpoint"))
		}
		if query.Get("region") != "auto" {
			t.Errorf("expected region 'auto', got %q", query.Get("region"))
		}
	})

	t.Run("S3WithSkipVerify", func(t *testing.T) {
		url := "s3://mybucket/db?endpoint=self-signed.local&skipVerify=true"
		_, _, _, query, _, err := litestream.ParseReplicaURLWithQuery(url)
		if err != nil {
			t.Fatal(err)
		}
		if query.Get("skipVerify") != "true" {
			t.Errorf("expected skipVerify 'true', got %q", query.Get("skipVerify"))
		}
	})
}

func TestIsSQLiteDatabase(t *testing.T) {
	// Create temporary test files using t.TempDir() - automatically cleaned up
	tmpDir := t.TempDir()

	t.Run("valid SQLite file", func(t *testing.T) {
		path := filepath.Join(tmpDir, "valid.db")
		file, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := file.Write([]byte("SQLite format 3\x00")); err != nil {
			t.Fatal(err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}

		if !main.IsSQLiteDatabase(path) {
			t.Error("expected file to be identified as SQLite database")
		}
	})

	t.Run("invalid SQLite file", func(t *testing.T) {
		path := filepath.Join(tmpDir, "invalid.db")
		file, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := file.Write([]byte("not a sqlite file")); err != nil {
			t.Fatal(err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}

		if main.IsSQLiteDatabase(path) {
			t.Error("expected file to NOT be identified as SQLite database")
		}
	})

	t.Run("non-existent file", func(t *testing.T) {
		path := filepath.Join(tmpDir, "doesnotexist.db")
		if main.IsSQLiteDatabase(path) {
			t.Error("expected non-existent file to NOT be identified as SQLite database")
		}
	})
}

func TestDBConfigValidation(t *testing.T) {
	t.Run("both path and dir specified", func(t *testing.T) {
		config := main.Config{
			DBs: []*main.DBConfig{
				{
					Path: "/path/to/db.sqlite",
					Dir:  "/path/to/dir",
				},
			},
		}

		err := config.Validate()
		if err == nil {
			t.Error("expected validation error when both path and dir are specified")
		}
	})

	t.Run("neither path nor dir specified", func(t *testing.T) {
		config := main.Config{
			DBs: []*main.DBConfig{
				{},
			},
		}

		err := config.Validate()
		if err == nil {
			t.Error("expected validation error when neither path nor dir are specified")
		}
	})

	t.Run("dir without pattern", func(t *testing.T) {
		config := main.Config{
			DBs: []*main.DBConfig{
				{
					Dir: "/path/to/dir",
				},
			},
		}

		err := config.Validate()
		if err == nil {
			t.Error("expected validation error when dir is specified without pattern")
		}
	})

	t.Run("meta-dir with path configuration", func(t *testing.T) {
		metaDir := "/path/to/meta"
		config := main.Config{
			DBs: []*main.DBConfig{
				{
					Path:    "/path/to/db.sqlite",
					MetaDir: &metaDir,
				},
			},
		}

		err := config.Validate()
		if err == nil {
			t.Fatal("expected validation error when meta-dir is used without dir")
		}
		if !strings.Contains(err.Error(), "'meta-dir' can only be used with a directory") {
			t.Fatalf("unexpected validation error: %v", err)
		}
	})

	t.Run("meta-path and meta-dir specified", func(t *testing.T) {
		metaPath := "/path/to/meta"
		metaDir := "/path/to/meta-dir"
		config := main.Config{
			DBs: []*main.DBConfig{
				{
					Dir:      "/path/to/dir",
					Pattern:  "*.db",
					MetaPath: &metaPath,
					MetaDir:  &metaDir,
				},
			},
		}

		err := config.Validate()
		if err == nil {
			t.Fatal("expected validation error when both meta-path and meta-dir are specified")
		}
		if !strings.Contains(err.Error(), "cannot specify both 'meta-path' and 'meta-dir'") {
			t.Fatalf("unexpected validation error: %v", err)
		}
	})

	t.Run("valid path configuration", func(t *testing.T) {
		config := main.DefaultConfig()
		config.DBs = []*main.DBConfig{
			{
				Path: "/path/to/db.sqlite",
			},
		}

		err := config.Validate()
		if err != nil {
			t.Errorf("unexpected validation error for valid path config: %v", err)
		}
	})

	t.Run("duplicate path", func(t *testing.T) {
		config := main.DefaultConfig()
		config.DBs = []*main.DBConfig{
			{Path: "/path/to/db.sqlite", Replica: &main.ReplicaConfig{Path: "/path/to/rep-a"}},
			{Path: "/path/to/db.sqlite", Replica: &main.ReplicaConfig{Path: "/path/to/rep-b"}},
		}

		err := config.Validate()
		if err == nil {
			t.Fatal("expected validation error when the same path is listed twice")
		}
		if !strings.Contains(err.Error(), `database config #2: duplicate path "/path/to/db.sqlite"`) {
			t.Fatalf("unexpected validation error: %v", err)
		}
		if !strings.Contains(err.Error(), "already used by database config #1") {
			t.Fatalf("unexpected validation error: %v", err)
		}
	})

	t.Run("duplicate path after cleaning", func(t *testing.T) {
		config := main.DefaultConfig()
		config.DBs = []*main.DBConfig{
			{Path: "/path/to/db.sqlite"},
			{Path: "/path/to/../to/db.sqlite"},
		}

		err := config.Validate()
		if err == nil {
			t.Fatal("expected validation error when the same path is listed twice in different spellings")
		}
		if !strings.Contains(err.Error(), "duplicate path") {
			t.Fatalf("unexpected validation error: %v", err)
		}
	})

	t.Run("distinct paths", func(t *testing.T) {
		config := main.DefaultConfig()
		config.DBs = []*main.DBConfig{
			{Path: "/path/to/a.sqlite"},
			{Path: "/path/to/b.sqlite"},
			{Dir: "/path/to/dir", Pattern: "*.db"},
			{Dir: "/path/to/dir", Pattern: "*.sqlite"},
		}

		err := config.Validate()
		if err != nil {
			t.Errorf("unexpected validation error for distinct paths: %v", err)
		}
	})

	t.Run("valid directory configuration", func(t *testing.T) {
		config := main.DefaultConfig()
		config.DBs = []*main.DBConfig{
			{
				Dir:       "/path/to/dir",
				Pattern:   "*.db",
				Recursive: true,
			},
		}

		err := config.Validate()
		if err != nil {
			t.Errorf("unexpected validation error for valid directory config: %v", err)
		}
	})
}

// TestNewDBsFromDirectoryConfig_UniquePaths verifies that each database discovered
// in a directory gets a unique replica path to prevent data corruption.
func TestNewDBsFromDirectoryConfig_UniquePaths(t *testing.T) {
	tmpDir := t.TempDir()

	// Create multiple databases
	createSQLiteDB(t, filepath.Join(tmpDir, "db1.db"))
	createSQLiteDB(t, filepath.Join(tmpDir, "db2.db"))
	createSQLiteDB(t, filepath.Join(tmpDir, "db3.db"))

	config := &main.DBConfig{
		Dir:     tmpDir,
		Pattern: "*.db",
		Replica: &main.ReplicaConfig{
			Type: "file",
			Path: "/backup/base",
		},
	}

	dbs, err := main.NewDBsFromDirectoryConfig(config)
	if err != nil {
		t.Fatalf("NewDBsFromDirectoryConfig failed: %v", err)
	}

	if len(dbs) != 3 {
		t.Fatalf("expected 3 databases, got %d", len(dbs))
	}

	// Verify each has unique replica path
	paths := make(map[string]bool)
	for _, db := range dbs {
		if db.Replica == nil {
			t.Fatalf("database %s has no replica", db.Path())
		}
		replicaPath := db.Replica.Client.(*file.ReplicaClient).Path()
		if paths[replicaPath] {
			t.Errorf("duplicate replica path: %s", replicaPath)
		}
		paths[replicaPath] = true

		// Verify path includes database name
		dbName := filepath.Base(db.Path())
		if !strings.Contains(replicaPath, dbName) {
			t.Errorf("replica path %s does not contain database name %s", replicaPath, dbName)
		}
	}

	// Verify all paths are different
	if len(paths) != 3 {
		t.Errorf("expected 3 unique paths, got %d", len(paths))
	}
}

// TestNewDBsFromDirectoryConfig_MetaPathPerDatabase ensures that each database
// discovered via a directory config receives a unique metadata directory when a
// base meta-path is provided.
func TestNewDBsFromDirectoryConfig_MetaPathPerDatabase(t *testing.T) {
	tmpDir := t.TempDir()

	rootDB := filepath.Join(tmpDir, "primary.db")
	createSQLiteDB(t, rootDB)

	nestedDir := filepath.Join(tmpDir, "team", "nested")
	if err := os.MkdirAll(nestedDir, 0o755); err != nil {
		t.Fatalf("failed to create nested directory: %v", err)
	}
	nestedDB := filepath.Join(nestedDir, "analytics.db")
	createSQLiteDB(t, nestedDB)

	u, err := user.Current()
	if err != nil {
		t.Skipf("user.Current failed: %v", err)
	}
	if u.HomeDir == "" {
		t.Skip("no home directory available for expansion test")
	}

	metaRoot := filepath.Join("~", "meta-root")
	expandedMetaRoot := filepath.Join(u.HomeDir, "meta-root")
	replicaDir := filepath.Join(t.TempDir(), "replica")
	config := &main.DBConfig{
		Dir:       tmpDir,
		Pattern:   "*.db",
		Recursive: true,
		MetaPath:  &metaRoot,
		Replica: &main.ReplicaConfig{
			Type: "file",
			Path: replicaDir,
		},
	}

	dbs, err := main.NewDBsFromDirectoryConfig(config)
	if err != nil {
		t.Fatalf("NewDBsFromDirectoryConfig failed: %v", err)
	}
	if len(dbs) != 2 {
		t.Fatalf("expected 2 databases, got %d", len(dbs))
	}

	expectedMetaPaths := map[string]string{
		rootDB:   filepath.Join(expandedMetaRoot, ".primary.db"+litestream.MetaDirSuffix),
		nestedDB: filepath.Join(expandedMetaRoot, "team", "nested", ".analytics.db"+litestream.MetaDirSuffix),
	}

	metaSeen := make(map[string]struct{})
	for _, db := range dbs {
		metaPath := db.MetaPath()
		want, ok := expectedMetaPaths[db.Path()]
		if !ok {
			t.Fatalf("unexpected database path returned: %s", db.Path())
		}
		if metaPath != want {
			t.Fatalf("database %s meta path mismatch: got %s, want %s", db.Path(), metaPath, want)
		}
		if _, dup := metaSeen[metaPath]; dup {
			t.Fatalf("duplicate meta path detected: %s", metaPath)
		}
		metaSeen[metaPath] = struct{}{}
	}
}

// TestNewDBsFromDirectoryConfig_SubdirectoryPaths verifies that the relative
// directory structure is preserved in replica paths when using recursive scanning.
func TestNewDBsFromDirectoryConfig_SubdirectoryPaths(t *testing.T) {
	tmpDir := t.TempDir()

	// Create databases in subdirectories
	createSQLiteDB(t, filepath.Join(tmpDir, "db1.db"))
	createSQLiteDB(t, filepath.Join(tmpDir, "team-a", "db2.db"))
	createSQLiteDB(t, filepath.Join(tmpDir, "team-b", "nested", "db3.db"))

	config := &main.DBConfig{
		Dir:       tmpDir,
		Pattern:   "*.db",
		Recursive: true,
		Replica: &main.ReplicaConfig{
			Type: "file",
			Path: "/backup",
		},
	}

	dbs, err := main.NewDBsFromDirectoryConfig(config)
	if err != nil {
		t.Fatalf("NewDBsFromDirectoryConfig failed: %v", err)
	}

	if len(dbs) != 3 {
		t.Fatalf("expected 3 databases, got %d", len(dbs))
	}

	// Build expected path mappings
	expectedPaths := map[string]string{
		filepath.Join(tmpDir, "db1.db"):                     "/backup/db1.db",
		filepath.Join(tmpDir, "team-a", "db2.db"):           "/backup/team-a/db2.db",
		filepath.Join(tmpDir, "team-b", "nested", "db3.db"): "/backup/team-b/nested/db3.db",
	}

	for _, db := range dbs {
		expectedPath, ok := expectedPaths[db.Path()]
		if !ok {
			t.Errorf("unexpected database path: %s", db.Path())
			continue
		}

		replicaPath := db.Replica.Client.(*file.ReplicaClient).Path()
		if replicaPath != expectedPath {
			t.Errorf("database %s: expected replica path %s, got %s", db.Path(), expectedPath, replicaPath)
		}
	}
}

// TestNewDBsFromDirectoryConfig_DuplicateFilenames verifies that databases with
// the same filename in different subdirectories get unique replica paths.
func TestNewDBsFromDirectoryConfig_DuplicateFilenames(t *testing.T) {
	tmpDir := t.TempDir()

	// Create databases with same name in different directories
	createSQLiteDB(t, filepath.Join(tmpDir, "team-a", "db.sqlite"))
	createSQLiteDB(t, filepath.Join(tmpDir, "team-b", "db.sqlite"))

	config := &main.DBConfig{
		Dir:       tmpDir,
		Pattern:   "*.sqlite",
		Recursive: true,
		Replica: &main.ReplicaConfig{
			Type: "s3",
			Path: "backups",
			ReplicaSettings: main.ReplicaSettings{
				Bucket: "test-bucket",
				Region: "us-east-1",
			},
		},
	}

	dbs, err := main.NewDBsFromDirectoryConfig(config)
	if err != nil {
		t.Fatalf("NewDBsFromDirectoryConfig failed: %v", err)
	}

	if len(dbs) != 2 {
		t.Fatalf("expected 2 databases, got %d", len(dbs))
	}

	// Verify paths are unique despite duplicate filenames
	paths := make(map[string]bool)
	for _, db := range dbs {
		replicaPath := db.Replica.Client.(*s3.ReplicaClient).Path
		if paths[replicaPath] {
			t.Errorf("duplicate replica path found: %s", replicaPath)
		}
		paths[replicaPath] = true
	}

	if len(paths) != 2 {
		t.Errorf("expected 2 unique paths, got %d", len(paths))
	}

	// Verify paths contain subdirectory to disambiguate
	for _, db := range dbs {
		replicaPath := db.Replica.Client.(*s3.ReplicaClient).Path
		if !strings.Contains(replicaPath, "team-a") && !strings.Contains(replicaPath, "team-b") {
			t.Errorf("replica path %s does not contain team subdirectory", replicaPath)
		}
	}
}

// TestNewDBsFromDirectoryConfig_S3URL verifies that replica URLs receive a
// per-database suffix so multiple databases do not overwrite one another.
func TestNewDBsFromDirectoryConfig_S3URL(t *testing.T) {
	tmpDir := t.TempDir()

	createSQLiteDB(t, filepath.Join(tmpDir, "team-a", "db.sqlite"))
	createSQLiteDB(t, filepath.Join(tmpDir, "team-b", "nested", "db.sqlite"))

	config := &main.DBConfig{
		Dir:       tmpDir,
		Pattern:   "*.sqlite",
		Recursive: true,
		Replica: &main.ReplicaConfig{
			URL: "s3://test-bucket/backups",
		},
	}

	dbs, err := main.NewDBsFromDirectoryConfig(config)
	if err != nil {
		t.Fatalf("NewDBsFromDirectoryConfig failed: %v", err)
	}

	if len(dbs) != 2 {
		t.Fatalf("expected 2 databases, got %d", len(dbs))
	}

	expectedPaths := map[string]string{
		filepath.Join(tmpDir, "team-a", "db.sqlite"):           "backups/team-a/db.sqlite",
		filepath.Join(tmpDir, "team-b", "nested", "db.sqlite"): "backups/team-b/nested/db.sqlite",
	}

	for _, db := range dbs {
		expectedPath, ok := expectedPaths[db.Path()]
		if !ok {
			t.Errorf("unexpected database path: %s", db.Path())
			continue
		}

		client := db.Replica.Client.(*s3.ReplicaClient)
		if client.Path != expectedPath {
			t.Errorf("database %s: expected replica path %s, got %s", db.Path(), expectedPath, client.Path)
		}
	}
}

// TestNewDBsFromDirectoryConfig_ReplicasArrayURL verifies URL handling when
// using the deprecated replicas array form.
func TestNewDBsFromDirectoryConfig_ReplicasArrayURL(t *testing.T) {
	tmpDir := t.TempDir()

	createSQLiteDB(t, filepath.Join(tmpDir, "db1.sqlite"))
	createSQLiteDB(t, filepath.Join(tmpDir, "subs", "db2.sqlite"))

	config := &main.DBConfig{
		Dir:       tmpDir,
		Pattern:   "*.sqlite",
		Recursive: true,
		Replicas: []*main.ReplicaConfig{
			{
				URL: "s3://legacy-bucket/base",
			},
		},
	}

	dbs, err := main.NewDBsFromDirectoryConfig(config)
	if err != nil {
		t.Fatalf("NewDBsFromDirectoryConfig failed: %v", err)
	}

	if len(dbs) != 2 {
		t.Fatalf("expected 2 databases, got %d", len(dbs))
	}

	expectedPaths := map[string]string{
		filepath.Join(tmpDir, "db1.sqlite"):         "base/db1.sqlite",
		filepath.Join(tmpDir, "subs", "db2.sqlite"): "base/subs/db2.sqlite",
	}

	for _, db := range dbs {
		expectedPath, ok := expectedPaths[db.Path()]
		if !ok {
			t.Errorf("unexpected database path: %s", db.Path())
			continue
		}

		client := db.Replica.Client.(*s3.ReplicaClient)
		if client.Path != expectedPath {
			t.Errorf("database %s: expected replica path %s, got %s", db.Path(), expectedPath, client.Path)
		}
	}
}

func TestNewDBsFromDirectoryConfig_MetaDir(t *testing.T) {
	tmpDir := t.TempDir()
	metaDir := filepath.Join(t.TempDir(), "litestream-state")
	replicaDir := filepath.Join(t.TempDir(), "replicas")

	createSQLiteDB(t, filepath.Join(tmpDir, "tenant-a", "data.metadata"))
	createSQLiteDB(t, filepath.Join(tmpDir, "tenant-b", "nested", "data.metadata"))

	config := &main.DBConfig{
		Dir:       tmpDir,
		Pattern:   "*.metadata",
		Recursive: true,
		MetaDir:   &metaDir,
		Replica:   &main.ReplicaConfig{Type: "file", Path: replicaDir},
	}

	dbs, err := main.NewDBsFromDirectoryConfig(config)
	if err != nil {
		t.Fatalf("NewDBsFromDirectoryConfig failed: %v", err)
	}

	if len(dbs) != 2 {
		t.Fatalf("expected 2 databases, got %d", len(dbs))
	}

	expectedMetaPaths := map[string]string{
		filepath.Join(tmpDir, "tenant-a", "data.metadata"):           filepath.Join(metaDir, "tenant-a", "data.metadata"+litestream.MetaDirSuffix),
		filepath.Join(tmpDir, "tenant-b", "nested", "data.metadata"): filepath.Join(metaDir, "tenant-b", "nested", "data.metadata"+litestream.MetaDirSuffix),
	}

	for _, db := range dbs {
		expectedMetaPath, ok := expectedMetaPaths[db.Path()]
		if !ok {
			t.Errorf("unexpected database path: %s", db.Path())
			continue
		}
		if db.MetaPath() != expectedMetaPath {
			t.Errorf("database %s: expected meta path %s, got %s", db.Path(), expectedMetaPath, db.MetaPath())
		}
	}
}

func TestNewDBsFromDirectoryConfig_MetaDirAndMetaPath(t *testing.T) {
	tmpDir := t.TempDir()
	metaDir := filepath.Join(t.TempDir(), "litestream-state")
	metaPath := filepath.Join(t.TempDir(), "litestream-meta")
	replicaDir := filepath.Join(t.TempDir(), "replicas")

	createSQLiteDB(t, filepath.Join(tmpDir, "data.db"))

	config := &main.DBConfig{
		Dir:      tmpDir,
		Pattern:  "*.db",
		MetaDir:  &metaDir,
		MetaPath: &metaPath,
		Replica:  &main.ReplicaConfig{Type: "file", Path: replicaDir},
	}

	_, err := main.NewDBsFromDirectoryConfig(config)
	if err == nil {
		t.Fatal("expected error when both meta-dir and meta-path are specified")
	}
	if !strings.Contains(err.Error(), "cannot specify both 'meta-path' and 'meta-dir'") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestNewDBsFromDirectoryConfig_SpecialCharacters verifies that special characters
// in database filenames are handled correctly in replica paths.
func TestNewDBsFromDirectoryConfig_SpecialCharacters(t *testing.T) {
	tmpDir := t.TempDir()

	// Create databases with special characters
	specialNames := []string{
		"my database.db",
		"user@example.com.db",
		"tenant#1.db",
	}

	for _, name := range specialNames {
		createSQLiteDB(t, filepath.Join(tmpDir, name))
	}

	config := &main.DBConfig{
		Dir:     tmpDir,
		Pattern: "*.db",
		Replica: &main.ReplicaConfig{
			Type: "file",
			Path: "/backup",
		},
	}

	dbs, err := main.NewDBsFromDirectoryConfig(config)
	if err != nil {
		t.Fatalf("NewDBsFromDirectoryConfig failed: %v", err)
	}

	if len(dbs) != len(specialNames) {
		t.Fatalf("expected %d databases, got %d", len(specialNames), len(dbs))
	}

	// Verify each special name is in a replica path
	for _, db := range dbs {
		replicaPath := db.Replica.Client.(*file.ReplicaClient).Path()
		dbName := filepath.Base(db.Path())

		if !strings.Contains(replicaPath, dbName) {
			t.Errorf("replica path %s does not contain database name %s", replicaPath, dbName)
		}
	}
}

// TestNewDBsFromDirectoryConfig_EmptyBasePath verifies that an empty base path
// results in the database relative path being used as the entire replica path.
func TestNewDBsFromDirectoryConfig_EmptyBasePath(t *testing.T) {
	tmpDir := t.TempDir()

	createSQLiteDB(t, filepath.Join(tmpDir, "test.db"))

	config := &main.DBConfig{
		Dir:     tmpDir,
		Pattern: "*.db",
		Replica: &main.ReplicaConfig{
			Type: "file",
			Path: "", // Empty base path
		},
	}

	dbs, err := main.NewDBsFromDirectoryConfig(config)
	if err != nil {
		t.Fatalf("NewDBsFromDirectoryConfig failed: %v", err)
	}

	if len(dbs) != 1 {
		t.Fatalf("expected 1 database, got %d", len(dbs))
	}

	replicaPath := dbs[0].Replica.Client.(*file.ReplicaClient).Path()
	// When base path is empty, the relative path (just filename) is used
	// But it's still expanded to absolute path by the file backend
	if !strings.HasSuffix(replicaPath, "test.db") {
		t.Errorf("expected replica path to end with 'test.db', got %s", replicaPath)
	}
}

// TestNewDBsFromDirectoryConfig_ReplicasArray verifies that the deprecated
// 'replicas' array field is handled correctly with unique paths.
func TestNewDBsFromDirectoryConfig_ReplicasArray(t *testing.T) {
	tmpDir := t.TempDir()

	createSQLiteDB(t, filepath.Join(tmpDir, "db1.db"))
	createSQLiteDB(t, filepath.Join(tmpDir, "db2.db"))

	config := &main.DBConfig{
		Dir:     tmpDir,
		Pattern: "*.db",
		Replicas: []*main.ReplicaConfig{
			{
				Type: "file",
				Path: "/backup",
			},
		},
	}

	dbs, err := main.NewDBsFromDirectoryConfig(config)
	if err != nil {
		t.Fatalf("NewDBsFromDirectoryConfig failed: %v", err)
	}

	if len(dbs) != 2 {
		t.Fatalf("expected 2 databases, got %d", len(dbs))
	}

	// Verify each has unique replica path
	paths := make(map[string]bool)
	for _, db := range dbs {
		if db.Replica == nil {
			t.Fatalf("database %s has no replica", db.Path())
		}
		replicaPath := db.Replica.Client.(*file.ReplicaClient).Path()
		if paths[replicaPath] {
			t.Errorf("duplicate replica path: %s", replicaPath)
		}
		paths[replicaPath] = true
	}
}

func TestNewDBsFromDirectoryConfig_EmptyDirectoryRequiresDatabases(t *testing.T) {
	tmpDir := t.TempDir()
	replicaDir := filepath.Join(tmpDir, "replica")

	config := &main.DBConfig{
		Dir:     tmpDir,
		Pattern: "*.db",
		Replica: &main.ReplicaConfig{Type: "file", Path: replicaDir},
	}

	if _, err := main.NewDBsFromDirectoryConfig(config); err == nil {
		t.Fatalf("expected error for empty directory when watch disabled")
	}
}

func TestNewDBsFromDirectoryConfig_EmptyDirectoryWithWatch(t *testing.T) {
	tmpDir := t.TempDir()
	replicaDir := filepath.Join(tmpDir, "replica")

	config := &main.DBConfig{
		Dir:     tmpDir,
		Pattern: "*.db",
		Watch:   true,
		Replica: &main.ReplicaConfig{Type: "file", Path: replicaDir},
	}

	dbs, err := main.NewDBsFromDirectoryConfig(config)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(dbs) != 0 {
		t.Fatalf("expected 0 databases, got %d", len(dbs))
	}
}

func TestDirectoryMonitor_DetectsDatabaseLifecycle(t *testing.T) {
	ctx := context.Background()

	rootDir := t.TempDir()
	replicaDir := filepath.Join(t.TempDir(), "replicas")

	initialPath := filepath.Join(rootDir, "initial.db")
	createSQLiteDB(t, initialPath)

	config := &main.DBConfig{
		Dir:     rootDir,
		Pattern: "*.db",
		Replica: &main.ReplicaConfig{Type: "file", Path: replicaDir},
	}

	dbs, err := main.NewDBsFromDirectoryConfig(config)
	if err != nil {
		t.Fatalf("NewDBsFromDirectoryConfig failed: %v", err)
	}

	storeConfig := main.DefaultConfig()
	store := litestream.NewStore(dbs, storeConfig.CompactionLevels())
	store.CompactionMonitorEnabled = false

	if err := store.Open(ctx); err != nil {
		t.Fatalf("unexpected error opening store: %v", err)
	}
	defer func() {
		if err := store.Close(context.Background()); err != nil {
			t.Fatalf("unexpected error closing store: %v", err)
		}
	}()

	monitor, err := main.NewDirectoryMonitor(ctx, store, config, dbs)
	if err != nil {
		t.Fatalf("failed to initialize directory monitor: %v", err)
	}
	defer monitor.Close()

	newPath := filepath.Join(rootDir, "new.db")
	createSQLiteDB(t, newPath)

	if !waitForCondition(5*time.Second, func() bool { return hasDBPath(store.DBs(), newPath) }) {
		t.Fatalf("expected new database %s to be detected", newPath)
	}

	if err := os.Remove(newPath); err != nil {
		t.Fatalf("failed to remove database: %v", err)
	}

	if !waitForCondition(5*time.Second, func() bool { return !hasDBPath(store.DBs(), newPath) }) {
		t.Fatalf("expected database %s to be removed", newPath)
	}
}

func TestDirectoryMonitor_DetectsRecreatedDatabase(t *testing.T) {
	ctx := context.Background()
	rootDir := t.TempDir()
	replicaDir := filepath.Join(t.TempDir(), "replicas")
	metaDir := filepath.Join(t.TempDir(), "meta")
	dbPath := filepath.Join(rootDir, "app.db")
	createWALSQLiteDB(t, dbPath, "old")

	config := &main.DBConfig{
		Dir:     rootDir,
		Pattern: "*.db",
		Watch:   true,
		MetaDir: &metaDir,
		Replica: &main.ReplicaConfig{Type: "file", Path: replicaDir},
	}
	dbs, err := main.NewDBsFromDirectoryConfig(config)
	if err != nil {
		t.Fatalf("NewDBsFromDirectoryConfig failed: %v", err)
	}

	storeConfig := main.DefaultConfig()
	store := litestream.NewStore(dbs, storeConfig.CompactionLevels())
	store.CompactionMonitorEnabled = false
	if err := store.Open(ctx); err != nil {
		t.Fatalf("unexpected error opening store: %v", err)
	}
	defer func() {
		if err := store.Close(context.Background()); err != nil {
			t.Errorf("unexpected error closing store: %v", err)
		}
	}()

	monitor, err := main.NewDirectoryMonitor(ctx, store, config, dbs)
	if err != nil {
		t.Fatalf("failed to initialize directory monitor: %v", err)
	}
	defer monitor.Close()

	if err := store.FindDB(dbPath).SyncAndWait(ctx); err != nil {
		t.Fatalf("failed to replicate original database: %v", err)
	}

	// Remove the WAL first so the sync that runs inside Close must
	// recreate it through the connection to the deleted database, causing
	// close to fail.
	for _, suffix := range []string{"-wal", "-shm", ""} {
		if err := os.Remove(dbPath + suffix); err != nil {
			t.Fatalf("failed to remove database file %s: %v", dbPath+suffix, err)
		}
	}
	if !waitForCondition(5*time.Second, func() bool { return !hasDBPath(store.DBs(), dbPath) }) {
		t.Fatalf("expected deleted database %s to be removed", dbPath)
	}

	createWALSQLiteDB(t, dbPath, "new")
	if !waitForCondition(5*time.Second, func() bool { return hasDBPath(store.DBs(), dbPath) }) {
		t.Fatalf("expected recreated database %s to be detected", dbPath)
	}

	db := store.FindDB(dbPath)
	if err := db.SyncAndWait(ctx); err != nil {
		t.Fatalf("failed to replicate recreated database: %v", err)
	}
	opt := litestream.NewRestoreOptions()
	opt.OutputPath = filepath.Join(t.TempDir(), "restored.db")
	if err := litestream.NewReplicaWithClient(nil, db.Replica.Client).Restore(ctx, opt); err != nil {
		t.Fatalf("failed to restore recreated database: %v", err)
	}

	restored, err := sql.Open("sqlite", opt.OutputPath)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	var value string
	if err := restored.QueryRow("SELECT value FROM test").Scan(&value); err != nil {
		t.Fatalf("failed to query restored database: %v", err)
	}
	if value != "new" {
		t.Fatalf("restored value = %q, want %q", value, "new")
	}
}

func TestDirectoryMonitor_RecursiveDetectsReplacedDirectory(t *testing.T) {
	ctx := context.Background()
	rootDir := t.TempDir()
	replicaDir := filepath.Join(t.TempDir(), "replicas")
	metaDir := filepath.Join(t.TempDir(), "meta")
	tenantDir := filepath.Join(rootDir, "tenant")
	if err := os.Mkdir(tenantDir, 0755); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(tenantDir, "app.db")
	createWALSQLiteDB(t, dbPath, "old")

	config := &main.DBConfig{
		Dir:       rootDir,
		Pattern:   "*.db",
		Watch:     true,
		Recursive: true,
		MetaDir:   &metaDir,
		Replica:   &main.ReplicaConfig{Type: "file", Path: replicaDir},
	}
	dbs, err := main.NewDBsFromDirectoryConfig(config)
	if err != nil {
		t.Fatalf("NewDBsFromDirectoryConfig failed: %v", err)
	}

	storeConfig := main.DefaultConfig()
	store := litestream.NewStore(dbs, storeConfig.CompactionLevels())
	store.CompactionMonitorEnabled = false
	if err := store.Open(ctx); err != nil {
		t.Fatalf("unexpected error opening store: %v", err)
	}
	defer func() {
		if err := store.Close(context.Background()); err != nil {
			t.Errorf("unexpected error closing store: %v", err)
		}
	}()

	monitor, err := main.NewDirectoryMonitor(ctx, store, config, dbs)
	if err != nil {
		t.Fatalf("failed to initialize directory monitor: %v", err)
	}
	defer monitor.Close()

	if err := store.FindDB(dbPath).SyncAndWait(ctx); err != nil {
		t.Fatalf("failed to replicate original database: %v", err)
	}
	if err := os.Rename(tenantDir, filepath.Join(t.TempDir(), "moved")); err != nil {
		t.Fatalf("failed to move directory out of watched tree: %v", err)
	}
	if !waitForCondition(5*time.Second, func() bool { return !hasDBPath(store.DBs(), dbPath) }) {
		t.Fatalf("expected moved database %s to be removed", dbPath)
	}

	// Stage the replacement outside the watched tree so discovery also works
	// with fsnotify's kqueue backend when the directory path is reused.
	stagedDir := t.TempDir()
	createWALSQLiteDB(t, filepath.Join(stagedDir, "app.db"), "new")
	if err := os.Rename(stagedDir, tenantDir); err != nil {
		t.Fatalf("failed to move replacement directory into watched tree: %v", err)
	}
	if !waitForCondition(5*time.Second, func() bool { return hasDBPath(store.DBs(), dbPath) }) {
		t.Fatalf("expected database %s in replacement directory to be detected", dbPath)
	}
}

func TestDirectoryMonitor_RecursiveDetectsNestedDatabases(t *testing.T) {
	ctx := context.Background()
	rootDir := t.TempDir()
	replicaDir := filepath.Join(t.TempDir(), "replicas")

	config := &main.DBConfig{
		Dir:       rootDir,
		Pattern:   "*.db",
		Recursive: true,
		Watch:     true,
		Replica:   &main.ReplicaConfig{Type: "file", Path: replicaDir},
	}

	storeConfig := main.DefaultConfig()
	store := litestream.NewStore(nil, storeConfig.CompactionLevels())
	store.CompactionMonitorEnabled = false
	if err := store.Open(ctx); err != nil {
		t.Fatalf("unexpected error opening store: %v", err)
	}
	defer func() {
		if err := store.Close(context.Background()); err != nil {
			t.Fatalf("unexpected error closing store: %v", err)
		}
	}()

	monitor, err := main.NewDirectoryMonitor(ctx, store, config, nil)
	if err != nil {
		t.Fatalf("failed to initialize directory monitor: %v", err)
	}
	defer monitor.Close()

	deepDir := filepath.Join(rootDir, "tenant", "nested", "deeper")
	if err := os.MkdirAll(deepDir, 0755); err != nil {
		t.Fatalf("failed to create nested directories: %v", err)
	}
	deepDB := filepath.Join(deepDir, "deep.db")
	createSQLiteDB(t, deepDB)

	if !waitForCondition(5*time.Second, func() bool { return hasDBPath(store.DBs(), deepDB) }) {
		t.Fatalf("expected nested database %s to be detected", deepDB)
	}
}

func TestDirectoryMonitor_MetaDir(t *testing.T) {
	ctx := context.Background()
	rootDir := t.TempDir()
	metaDir := filepath.Join(t.TempDir(), "litestream-state")
	replicaDir := filepath.Join(t.TempDir(), "replicas")

	config := &main.DBConfig{
		Dir:       rootDir,
		Pattern:   "*.db",
		Recursive: true,
		Watch:     true,
		MetaDir:   &metaDir,
		Replica:   &main.ReplicaConfig{Type: "file", Path: replicaDir},
	}

	storeConfig := main.DefaultConfig()
	store := litestream.NewStore(nil, storeConfig.CompactionLevels())
	store.CompactionMonitorEnabled = false
	if err := store.Open(ctx); err != nil {
		t.Fatalf("unexpected error opening store: %v", err)
	}
	defer func() {
		if err := store.Close(context.Background()); err != nil {
			t.Fatalf("unexpected error closing store: %v", err)
		}
	}()

	monitor, err := main.NewDirectoryMonitor(ctx, store, config, nil)
	if err != nil {
		t.Fatalf("failed to initialize directory monitor: %v", err)
	}
	defer monitor.Close()

	dbPath := filepath.Join(rootDir, "tenant-a", "data.db")
	createSQLiteDB(t, dbPath)

	if !waitForCondition(5*time.Second, func() bool { return hasDBPath(store.DBs(), dbPath) }) {
		t.Fatalf("expected database %s to be detected", dbPath)
	}

	for _, db := range store.DBs() {
		if db.Path() != dbPath {
			continue
		}
		expectedMetaPath := filepath.Join(metaDir, "tenant-a", "data.db"+litestream.MetaDirSuffix)
		if db.MetaPath() != expectedMetaPath {
			t.Fatalf("MetaPath=%s, want %s", db.MetaPath(), expectedMetaPath)
		}
		return
	}
	t.Fatalf("database %s not found", dbPath)
}

func createWALSQLiteDB(t *testing.T, path, value string) {
	t.Helper()

	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("PRAGMA journal_mode=WAL"); err != nil {
		t.Fatalf("failed to enable WAL: %v", err)
	}
	if _, err := db.Exec("CREATE TABLE test (value TEXT)"); err != nil {
		t.Fatalf("failed to create table: %v", err)
	}
	if _, err := db.Exec("INSERT INTO test (value) VALUES (?)", value); err != nil {
		t.Fatalf("failed to insert value: %v", err)
	}
}

// createSQLiteDB creates a minimal SQLite database file for testing
func createSQLiteDB(t *testing.T, path string) {
	t.Helper()

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatalf("failed to create directory %s: %v", dir, err)
	}

	createWALSQLiteDB(t, path, "initial")
}

func TestNewS3ReplicaClientFromConfig(t *testing.T) {
	t.Run("URLWithEndpointQuery", func(t *testing.T) {
		config := &main.ReplicaConfig{
			URL: "s3://mybucket/path/to/db?endpoint=localhost:9000&region=us-west-2&forcePathStyle=true&skipVerify=true&storage-class=ONEZONE_IA",
		}

		client, err := main.NewS3ReplicaClientFromConfig(config, nil)
		if err != nil {
			t.Fatal(err)
		}

		if client.Bucket != "mybucket" {
			t.Errorf("expected bucket 'mybucket', got %q", client.Bucket)
		}
		if client.Path != "path/to/db" {
			t.Errorf("expected path 'path/to/db', got %q", client.Path)
		}
		if client.Endpoint != "http://localhost:9000" {
			t.Errorf("expected endpoint 'http://localhost:9000', got %q", client.Endpoint)
		}
		if client.Region != "us-west-2" {
			t.Errorf("expected region 'us-west-2', got %q", client.Region)
		}
		if !client.ForcePathStyle {
			t.Error("expected ForcePathStyle to be true")
		}
		if !client.SkipVerify {
			t.Error("expected SkipVerify to be true")
		}
		if client.StorageClass != "ONEZONE_IA" {
			t.Errorf("expected storage class 'ONEZONE_IA', got %q", client.StorageClass)
		}
	})

	t.Run("URLWithoutQuery", func(t *testing.T) {
		config := &main.ReplicaConfig{
			URL: "s3://mybucket.s3.amazonaws.com/path/to/db",
		}

		client, err := main.NewS3ReplicaClientFromConfig(config, nil)
		if err != nil {
			t.Fatal(err)
		}

		if client.Bucket != "mybucket" {
			t.Errorf("expected bucket 'mybucket', got %q", client.Bucket)
		}
		if client.Path != "path/to/db" {
			t.Errorf("expected path 'path/to/db', got %q", client.Path)
		}
		// Should use default AWS settings
		if client.Endpoint != "" {
			t.Errorf("expected empty endpoint for AWS S3, got %q", client.Endpoint)
		}
		if client.ForcePathStyle {
			t.Error("expected ForcePathStyle to be false for AWS S3")
		}
	})

	t.Run("ConfigOverridesQuery", func(t *testing.T) {
		config := &main.ReplicaConfig{
			URL: "s3://mybucket/path?endpoint=from-query&region=us-east-1&storage-class=ONEZONE_IA",
			ReplicaSettings: main.ReplicaSettings{
				Endpoint:     "from-config",
				Region:       "us-west-1",
				StorageClass: "GLACIER_IR",
			},
		}

		client, err := main.NewS3ReplicaClientFromConfig(config, nil)
		if err != nil {
			t.Fatal(err)
		}

		// Config values should take precedence over query params
		if client.Endpoint != "from-config" {
			t.Errorf("expected endpoint from config 'from-config', got %q", client.Endpoint)
		}
		if client.Region != "us-west-1" {
			t.Errorf("expected region from config 'us-west-1', got %q", client.Region)
		}
		if client.StorageClass != "GLACIER_IR" {
			t.Errorf("expected storage class from config 'GLACIER_IR', got %q", client.StorageClass)
		}
	})

	t.Run("TigrisExample", func(t *testing.T) {
		config := &main.ReplicaConfig{
			URL: "s3://my-tigris-bucket/db.sqlite?endpoint=fly.storage.tigris.dev&region=auto",
		}

		client, err := main.NewS3ReplicaClientFromConfig(config, nil)
		if err != nil {
			t.Fatal(err)
		}

		if client.Bucket != "my-tigris-bucket" {
			t.Errorf("expected bucket 'my-tigris-bucket', got %q", client.Bucket)
		}
		if client.Endpoint != "https://fly.storage.tigris.dev" {
			t.Errorf("expected Tigris endpoint with https scheme, got %q", client.Endpoint)
		}
		if client.Region != "auto" {
			t.Errorf("expected region 'auto' for Tigris, got %q", client.Region)
		}
		if !client.ForcePathStyle {
			t.Error("expected ForcePathStyle to be true for custom endpoint")
		}
		if !client.SignPayload {
			t.Error("expected SignPayload to be true for Tigris")
		}
		if client.RequireContentMD5 {
			t.Error("expected RequireContentMD5 to be false for Tigris")
		}
		if client.Concurrency != s3.DefaultTigrisConcurrency {
			t.Errorf("expected Tigris concurrency %d, got %d", s3.DefaultTigrisConcurrency, client.Concurrency)
		}
		if client.PartSize != s3.DefaultTigrisPartSize {
			t.Errorf("expected Tigris part size %d, got %d", s3.DefaultTigrisPartSize, client.PartSize)
		}
	})

	t.Run("TigrisConfigEndpoint", func(t *testing.T) {
		config := &main.ReplicaConfig{
			Path: "path",
			ReplicaSettings: main.ReplicaSettings{
				Bucket:   "mybucket",
				Endpoint: "https://fly.storage.tigris.dev",
			},
		}

		client, err := main.NewS3ReplicaClientFromConfig(config, nil)
		if err != nil {
			t.Fatal(err)
		}

		if !client.SignPayload {
			t.Error("expected SignPayload to be true for config-based Tigris endpoint")
		}
		if client.RequireContentMD5 {
			t.Error("expected RequireContentMD5 to be false for config-based Tigris endpoint")
		}
		if client.Concurrency != s3.DefaultTigrisConcurrency {
			t.Errorf("expected config-based Tigris concurrency %d, got %d", s3.DefaultTigrisConcurrency, client.Concurrency)
		}
		if client.PartSize != s3.DefaultTigrisPartSize {
			t.Errorf("expected config-based Tigris part size %d, got %d", s3.DefaultTigrisPartSize, client.PartSize)
		}
	})

	t.Run("HTTPSEndpoint", func(t *testing.T) {
		config := &main.ReplicaConfig{
			URL: "s3://mybucket/path?endpoint=https://secure.storage.com&region=us-east-1",
		}

		client, err := main.NewS3ReplicaClientFromConfig(config, nil)
		if err != nil {
			t.Fatal(err)
		}

		if client.Endpoint != "https://secure.storage.com" {
			t.Errorf("expected endpoint 'https://secure.storage.com', got %q", client.Endpoint)
		}
		if !client.ForcePathStyle {
			t.Error("expected ForcePathStyle to be true for custom endpoint")
		}
	})

	t.Run("QuerySigningOptions", func(t *testing.T) {
		config := &main.ReplicaConfig{
			URL: "s3://bucket/db?sign-payload=true&sign-accept-encoding=false&require-content-md5=false",
		}

		client, err := main.NewS3ReplicaClientFromConfig(config, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !client.SignPayload {
			t.Error("expected SignPayload to be true when query parameter is set")
		}
		if client.SignAcceptEncoding {
			t.Error("expected SignAcceptEncoding to be false when disabled via query")
		}
		if client.RequireContentMD5 {
			t.Error("expected RequireContentMD5 to be false when disabled via query")
		}
	})

	t.Run("QuerySignAcceptEncodingAliases", func(t *testing.T) {
		for _, param := range []string{"signAcceptEncoding", "sign-accept-encoding"} {
			t.Run(param, func(t *testing.T) {
				client, err := main.NewS3ReplicaClientFromConfig(&main.ReplicaConfig{
					URL: "s3://bucket/db?" + param + "=false",
				}, nil)
				if err != nil {
					t.Fatal(err)
				}
				if client.SignAcceptEncoding {
					t.Error("expected SignAcceptEncoding to be false")
				}
			})
		}
	})

	t.Run("ConfigOverridesQuerySigning", func(t *testing.T) {
		signTrue := true
		signAcceptEncodingTrue := true
		requireFalse := false
		config := &main.ReplicaConfig{
			URL: "s3://bucket/db?sign-payload=false&sign-accept-encoding=false&require-content-md5=true",
			ReplicaSettings: main.ReplicaSettings{
				SignPayload:        &signTrue,
				SignAcceptEncoding: &signAcceptEncodingTrue,
				RequireContentMD5:  &requireFalse,
			},
		}

		client, err := main.NewS3ReplicaClientFromConfig(config, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !client.SignPayload {
			t.Error("expected config SignPayload to override query parameter")
		}
		if !client.SignAcceptEncoding {
			t.Error("expected config SignAcceptEncoding to override query parameter")
		}
		if client.RequireContentMD5 {
			t.Error("expected config RequireContentMD5=false to override query parameter")
		}
	})

	t.Run("TigrisManualOverride", func(t *testing.T) {
		signFalse := false
		requireTrue := true
		config := &main.ReplicaConfig{
			URL: "s3://bucket/db?endpoint=fly.storage.tigris.dev&region=auto",
			ReplicaSettings: main.ReplicaSettings{
				SignPayload:       &signFalse,
				RequireContentMD5: &requireTrue,
			},
		}

		client, err := main.NewS3ReplicaClientFromConfig(config, nil)
		if err != nil {
			t.Fatal(err)
		}
		if client.SignPayload {
			t.Error("expected manual SignPayload override to take precedence")
		}
		if !client.RequireContentMD5 {
			t.Error("expected manual RequireContentMD5 override to take precedence")
		}
	})

	t.Run("ProviderDefaultsParity", func(t *testing.T) {
		tests := []struct {
			name     string
			endpoint string
		}{
			{"Tigris", "https://fly.storage.tigris.dev"},
			{"DigitalOcean", "https://nyc3.digitaloceanspaces.com"},
			{"Backblaze", "https://s3.us-west-002.backblazeb2.com"},
			{"Filebase", "https://s3.filebase.com"},
			{"Scaleway", "https://s3.fr-par.scw.cloud"},
			{"CloudflareR2", "https://accountid.r2.cloudflarestorage.com"},
			{"MinIO", "http://localhost:9000"},
			{"Supabase", "https://myproject.supabase.co/storage/v1/s3"},
			{"Neon", "https://br-cool-darkness-a1b2c3d4.storage.c-6.us-east-2.aws.neon.tech"},
			{"Hetzner", "https://fsn1.your-objectstorage.com"},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				urlClient, err := litestream.NewReplicaClientFromURL(
					"s3://mybucket/path?endpoint=" + tt.endpoint + "&region=us-east-1",
				)
				if err != nil {
					t.Fatalf("URL factory error: %v", err)
				}
				uc := urlClient.(*s3.ReplicaClient)

				cc, err := main.NewS3ReplicaClientFromConfig(&main.ReplicaConfig{
					Path: "path",
					ReplicaSettings: main.ReplicaSettings{
						Bucket:   "mybucket",
						Endpoint: tt.endpoint,
						Region:   "us-east-1",
					},
				}, nil)
				if err != nil {
					t.Fatalf("Config factory error: %v", err)
				}

				if uc.SignPayload != cc.SignPayload {
					t.Errorf("SignPayload: URL=%v, Config=%v", uc.SignPayload, cc.SignPayload)
				}
				if uc.RequireContentMD5 != cc.RequireContentMD5 {
					t.Errorf("RequireContentMD5: URL=%v, Config=%v", uc.RequireContentMD5, cc.RequireContentMD5)
				}
				if uc.ForcePathStyle != cc.ForcePathStyle {
					t.Errorf("ForcePathStyle: URL=%v, Config=%v", uc.ForcePathStyle, cc.ForcePathStyle)
				}
				if uc.Concurrency != cc.Concurrency {
					t.Errorf("Concurrency: URL=%v, Config=%v", uc.Concurrency, cc.Concurrency)
				}
			})
		}
	})

	t.Run("R2ConfigExplicitOverride", func(t *testing.T) {
		signFalse := false
		config := &main.ReplicaConfig{
			Path: "path",
			ReplicaSettings: main.ReplicaSettings{
				Bucket:      "mybucket",
				Endpoint:    "https://accountid.r2.cloudflarestorage.com",
				SignPayload: &signFalse,
			},
		}

		client, err := main.NewS3ReplicaClientFromConfig(config, nil)
		if err != nil {
			t.Fatal(err)
		}

		if client.SignPayload {
			t.Error("expected explicit SignPayload=false to override R2 default")
		}
	})

	t.Run("URLWithUploadParams", func(t *testing.T) {
		config := &main.ReplicaConfig{
			URL: "s3://mybucket/path?part-size=10485760&concurrency=4",
		}

		client, err := main.NewS3ReplicaClientFromConfig(config, nil)
		if err != nil {
			t.Fatal(err)
		}

		if client.PartSize != 10485760 {
			t.Errorf("expected PartSize 10485760, got %d", client.PartSize)
		}
		if client.Concurrency != 4 {
			t.Errorf("expected Concurrency 4, got %d", client.Concurrency)
		}
	})

	t.Run("URLWithUploadParamsCamelCase", func(t *testing.T) {
		config := &main.ReplicaConfig{
			URL: "s3://mybucket/path?partSize=8388608",
		}

		client, err := main.NewS3ReplicaClientFromConfig(config, nil)
		if err != nil {
			t.Fatal(err)
		}

		if client.PartSize != 8388608 {
			t.Errorf("expected PartSize 8388608, got %d", client.PartSize)
		}

		config = &main.ReplicaConfig{
			URL: "s3://mybucket/path?partSize=8388608&part-size=1048576",
		}

		client, err = main.NewS3ReplicaClientFromConfig(config, nil)
		if err != nil {
			t.Fatal(err)
		}

		if client.PartSize != 8388608 {
			t.Errorf("expected camelCase partSize to win, got %d", client.PartSize)
		}
	})

	t.Run("ConfigOverridesQueryUploadParams", func(t *testing.T) {
		partSize := main.ByteSize(5 * 1024 * 1024)
		concurrency := 8
		config := &main.ReplicaConfig{
			URL: "s3://mybucket/path?part-size=1048576&concurrency=2",
			ReplicaSettings: main.ReplicaSettings{
				PartSize:    &partSize,
				Concurrency: &concurrency,
			},
		}

		client, err := main.NewS3ReplicaClientFromConfig(config, nil)
		if err != nil {
			t.Fatal(err)
		}

		if client.PartSize != int64(5*1024*1024) {
			t.Errorf("expected config PartSize %d to override query, got %d", int64(5*1024*1024), client.PartSize)
		}
		if client.Concurrency != 8 {
			t.Errorf("expected config Concurrency 8 to override query, got %d", client.Concurrency)
		}
	})

	t.Run("InvalidUploadParams", func(t *testing.T) {
		tests := []struct {
			name  string
			url   string
			param string
		}{
			{"part-size_non_numeric", "s3://mybucket/path?part-size=abc", "part-size"},
			{"part-size_zero", "s3://mybucket/path?part-size=0", "part-size"},
			{"part-size_negative", "s3://mybucket/path?part-size=-1", "part-size"},
			{"concurrency_non_numeric", "s3://mybucket/path?concurrency=abc", "concurrency"},
			{"concurrency_zero", "s3://mybucket/path?concurrency=0", "concurrency"},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				_, err := main.NewS3ReplicaClientFromConfig(&main.ReplicaConfig{URL: tt.url}, nil)
				if err == nil {
					t.Fatalf("expected error for %q, got nil", tt.url)
				}
				if !strings.Contains(err.Error(), tt.param) {
					t.Errorf("expected error to name parameter %q, got %q", tt.param, err.Error())
				}
			})
		}
	})

	t.Run("R2QueryConcurrencyOverride", func(t *testing.T) {
		config := &main.ReplicaConfig{
			URL: "s3://bucket/db?endpoint=https://accountid.r2.cloudflarestorage.com&concurrency=5",
		}

		client, err := main.NewS3ReplicaClientFromConfig(config, nil)
		if err != nil {
			t.Fatal(err)
		}

		if client.Concurrency != 5 {
			t.Errorf("expected query concurrency 5 to override R2 default, got %d", client.Concurrency)
		}
	})

	t.Run("UploadParamsParity", func(t *testing.T) {
		url := "s3://mybucket/path?endpoint=http://localhost:9000&part-size=8388608&concurrency=4"

		urlClient, err := litestream.NewReplicaClientFromURL(url)
		if err != nil {
			t.Fatalf("URL factory error: %v", err)
		}
		uc := urlClient.(*s3.ReplicaClient)

		cc, err := main.NewS3ReplicaClientFromConfig(&main.ReplicaConfig{URL: url}, nil)
		if err != nil {
			t.Fatalf("Config factory error: %v", err)
		}

		if uc.PartSize != cc.PartSize {
			t.Errorf("PartSize: URL=%d, Config=%d", uc.PartSize, cc.PartSize)
		}
		if uc.Concurrency != cc.Concurrency {
			t.Errorf("Concurrency: URL=%d, Config=%d", uc.Concurrency, cc.Concurrency)
		}
	})
}

func TestGlobalDefaults(t *testing.T) {
	// Test comprehensive global defaults functionality
	t.Run("GlobalReplicaDefaults", func(t *testing.T) {
		filename := filepath.Join(t.TempDir(), "litestream.yml")
		syncInterval := "30s"
		validationInterval := "1h"

		if err := os.WriteFile(filename, []byte(`
# Global defaults for all replicas
access-key-id: GLOBAL_ACCESS_KEY
secret-access-key: GLOBAL_SECRET_KEY
region: us-west-2
endpoint: custom.s3.endpoint.com
sync-interval: `+syncInterval+`
validation-interval: `+validationInterval+`

dbs:
  # Database 1: Uses all global defaults
  - path: /tmp/db1.sqlite
    replica:
      type: s3
      bucket: my-bucket-1

  # Database 2: Overrides some defaults
  - path: /tmp/db2.sqlite
    replica:
      type: s3
      bucket: my-bucket-2
      region: us-east-1           # Override global region
      access-key-id: CUSTOM_KEY   # Override global access key

  # Database 3: Uses legacy replicas format
  - path: /tmp/db3.sqlite
    replicas:
      - type: s3
        bucket: my-bucket-3
        # Should inherit all other global settings

  # Database 4: URL region is overridden by inherited global region
  - path: /tmp/db4.sqlite
    replica:
      type: s3
      url: s3://my-bucket-4?region=eu-west-1
`[1:]), 0666); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfigFile(filename, true)
		if err != nil {
			t.Fatal(err)
		}

		// Test global settings were parsed correctly
		if got, want := config.AccessKeyID, "GLOBAL_ACCESS_KEY"; got != want {
			t.Errorf("config.AccessKeyID=%v, want %v", got, want)
		}
		if got, want := config.SecretAccessKey, "GLOBAL_SECRET_KEY"; got != want {
			t.Errorf("config.SecretAccessKey=%v, want %v", got, want)
		}
		if got, want := config.Region, "us-west-2"; got != want {
			t.Errorf("config.Region=%v, want %v", got, want)
		}
		if got, want := config.Endpoint, "custom.s3.endpoint.com"; got != want {
			t.Errorf("config.Endpoint=%v, want %v", got, want)
		}

		// Parse expected intervals
		expectedSyncInterval, err := time.ParseDuration(syncInterval)
		if err != nil {
			t.Fatal(err)
		}
		expectedValidationInterval, err := time.ParseDuration(validationInterval)
		if err != nil {
			t.Fatal(err)
		}

		if config.SyncInterval == nil || *config.SyncInterval != expectedSyncInterval {
			t.Errorf("config.SyncInterval=%v, want %v", config.SyncInterval, expectedSyncInterval)
		}
		if config.ValidationInterval == nil || *config.ValidationInterval != expectedValidationInterval {
			t.Errorf("config.ValidationInterval=%v, want %v", config.ValidationInterval, expectedValidationInterval)
		}

		// Test Database 1: Should inherit all global defaults
		db1 := config.DBs[0]
		if db1.Replica == nil {
			t.Fatal("db1.Replica is nil")
		}
		replica1 := db1.Replica

		if got, want := replica1.AccessKeyID, "GLOBAL_ACCESS_KEY"; got != want {
			t.Errorf("replica1.AccessKeyID=%v, want %v", got, want)
		}
		if got, want := replica1.SecretAccessKey, "GLOBAL_SECRET_KEY"; got != want {
			t.Errorf("replica1.SecretAccessKey=%v, want %v", got, want)
		}
		if got, want := replica1.Region, "us-west-2"; got != want {
			t.Errorf("replica1.Region=%v, want %v", got, want)
		}
		if got, want := replica1.Endpoint, "custom.s3.endpoint.com"; got != want {
			t.Errorf("replica1.Endpoint=%v, want %v", got, want)
		}
		if got, want := replica1.Bucket, "my-bucket-1"; got != want {
			t.Errorf("replica1.Bucket=%v, want %v", got, want)
		}
		if replica1.SyncInterval == nil || *replica1.SyncInterval != expectedSyncInterval {
			t.Errorf("replica1.SyncInterval=%v, want %v", replica1.SyncInterval, expectedSyncInterval)
		}
		if replica1.ValidationInterval == nil || *replica1.ValidationInterval != expectedValidationInterval {
			t.Errorf("replica1.ValidationInterval=%v, want %v", replica1.ValidationInterval, expectedValidationInterval)
		}

		// Test Database 2: Should override some defaults
		db2 := config.DBs[1]
		if db2.Replica == nil {
			t.Fatal("db2.Replica is nil")
		}
		replica2 := db2.Replica

		if got, want := replica2.AccessKeyID, "CUSTOM_KEY"; got != want {
			t.Errorf("replica2.AccessKeyID=%v, want %v", got, want)
		}
		if got, want := replica2.SecretAccessKey, "GLOBAL_SECRET_KEY"; got != want {
			t.Errorf("replica2.SecretAccessKey=%v, want %v", got, want)
		}
		if got, want := replica2.Region, "us-east-1"; got != want {
			t.Errorf("replica2.Region=%v, want %v", got, want)
		}
		if got, want := replica2.Endpoint, "custom.s3.endpoint.com"; got != want {
			t.Errorf("replica2.Endpoint=%v, want %v", got, want)
		}
		if got, want := replica2.Bucket, "my-bucket-2"; got != want {
			t.Errorf("replica2.Bucket=%v, want %v", got, want)
		}

		// Test Database 3: Legacy replicas format should work
		db3 := config.DBs[2]
		if len(db3.Replicas) != 1 {
			t.Fatalf("db3.Replicas length=%v, want 1", len(db3.Replicas))
		}
		replica3 := db3.Replicas[0]

		if got, want := replica3.AccessKeyID, "GLOBAL_ACCESS_KEY"; got != want {
			t.Errorf("replica3.AccessKeyID=%v, want %v", got, want)
		}
		if got, want := replica3.SecretAccessKey, "GLOBAL_SECRET_KEY"; got != want {
			t.Errorf("replica3.SecretAccessKey=%v, want %v", got, want)
		}
		if got, want := replica3.Region, "us-west-2"; got != want {
			t.Errorf("replica3.Region=%v, want %v", got, want)
		}
		if got, want := replica3.Endpoint, "custom.s3.endpoint.com"; got != want {
			t.Errorf("replica3.Endpoint=%v, want %v", got, want)
		}
		if got, want := replica3.Bucket, "my-bucket-3"; got != want {
			t.Errorf("replica3.Bucket=%v, want %v", got, want)
		}

		// Test Database 4: Inherited global YAML region overrides URL ?region=
		db4 := config.DBs[3]
		if db4.Replica == nil {
			t.Fatal("db4.Replica is nil")
		}
		client4, err := main.NewS3ReplicaClientFromConfig(db4.Replica, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := client4.Region, "us-west-2"; got != want {
			t.Errorf("client4.Region=%v, want %v from global config", got, want)
		}
		if got, want := client4.Bucket, "my-bucket-4"; got != want {
			t.Errorf("client4.Bucket=%v, want %v", got, want)
		}
	})

	// Test different replica types inherit appropriate defaults
	t.Run("MultipleReplicaTypes", func(t *testing.T) {
		filename := filepath.Join(t.TempDir(), "litestream.yml")

		if err := os.WriteFile(filename, []byte(`
# Global defaults that apply to all supported replica types
access-key-id: GLOBAL_S3_KEY
secret-access-key: GLOBAL_S3_SECRET
region: global-region
endpoint: global.endpoint.com
storage-class: GLACIER_IR
account-name: global-abs-account
account-key: global-abs-key
host: global.sftp.host
user: global-sftp-user
password: global-sftp-pass
sync-interval: 45s

dbs:
  - path: /tmp/s3.sqlite
    replica:
      type: s3
      bucket: s3-bucket

  - path: /tmp/abs.sqlite
    replica:
      type: abs
      bucket: abs-container

  - path: /tmp/sftp.sqlite
    replica:
      type: sftp
      path: /backup/path
`[1:]), 0666); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfigFile(filename, true)
		if err != nil {
			t.Fatal(err)
		}

		expectedSyncInterval, _ := time.ParseDuration("45s")

		// Test S3 replica inherits S3-specific defaults
		s3Replica := config.DBs[0].Replica
		if got, want := s3Replica.AccessKeyID, "GLOBAL_S3_KEY"; got != want {
			t.Errorf("s3Replica.AccessKeyID=%v, want %v", got, want)
		}
		if got, want := s3Replica.SecretAccessKey, "GLOBAL_S3_SECRET"; got != want {
			t.Errorf("s3Replica.SecretAccessKey=%v, want %v", got, want)
		}
		if got, want := s3Replica.Region, "global-region"; got != want {
			t.Errorf("s3Replica.Region=%v, want %v", got, want)
		}
		if got, want := s3Replica.Endpoint, "global.endpoint.com"; got != want {
			t.Errorf("s3Replica.Endpoint=%v, want %v", got, want)
		}
		if got, want := s3Replica.StorageClass, "GLACIER_IR"; got != want {
			t.Errorf("s3Replica.StorageClass=%v, want %v", got, want)
		}
		if s3Replica.SyncInterval == nil || *s3Replica.SyncInterval != expectedSyncInterval {
			t.Errorf("s3Replica.SyncInterval=%v, want %v", s3Replica.SyncInterval, expectedSyncInterval)
		}

		// Test ABS replica inherits ABS-specific defaults
		absReplica := config.DBs[1].Replica
		if got, want := absReplica.AccountName, "global-abs-account"; got != want {
			t.Errorf("absReplica.AccountName=%v, want %v", got, want)
		}
		if got, want := absReplica.AccountKey, "global-abs-key"; got != want {
			t.Errorf("absReplica.AccountKey=%v, want %v", got, want)
		}
		if absReplica.SyncInterval == nil || *absReplica.SyncInterval != expectedSyncInterval {
			t.Errorf("absReplica.SyncInterval=%v, want %v", absReplica.SyncInterval, expectedSyncInterval)
		}

		// Test SFTP replica inherits SFTP-specific defaults
		sftpReplica := config.DBs[2].Replica
		if got, want := sftpReplica.Host, "global.sftp.host"; got != want {
			t.Errorf("sftpReplica.Host=%v, want %v", got, want)
		}
		if got, want := sftpReplica.User, "global-sftp-user"; got != want {
			t.Errorf("sftpReplica.User=%v, want %v", got, want)
		}
		if got, want := sftpReplica.Password, "global-sftp-pass"; got != want {
			t.Errorf("sftpReplica.Password=%v, want %v", got, want)
		}
		if sftpReplica.SyncInterval == nil || *sftpReplica.SyncInterval != expectedSyncInterval {
			t.Errorf("sftpReplica.SyncInterval=%v, want %v", sftpReplica.SyncInterval, expectedSyncInterval)
		}
	})
}

func TestStripSQLitePrefix(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{"sqlite3 prefix", "sqlite3:///path/to/db.sqlite", "/path/to/db.sqlite"},
		{"sqlite prefix", "sqlite:///path/to/db.sqlite", "/path/to/db.sqlite"},
		{"sqlite3 relative path", "sqlite3://./data/db.sqlite", "./data/db.sqlite"},
		{"sqlite relative path", "sqlite://./data/db.sqlite", "./data/db.sqlite"},
		{"sqlite3 tilde path", "sqlite3://~/db.sqlite", "~/db.sqlite"},
		{"sqlite tilde path", "sqlite://~/db.sqlite", "~/db.sqlite"},
		{"no prefix", "/path/to/db.sqlite", "/path/to/db.sqlite"},
		{"relative no prefix", "./data/db.sqlite", "./data/db.sqlite"},
		{"tilde no prefix", "~/db.sqlite", "~/db.sqlite"},
		{"empty string", "", ""},
		{"sqlite3 windows path", "sqlite3://C:/data/db.sqlite", "C:/data/db.sqlite"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := main.StripSQLitePrefix(tt.input)
			if got != tt.want {
				t.Errorf("StripSQLitePrefix(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}

func TestReadConfigFile_SQLiteConnectionString(t *testing.T) {
	t.Run("ConfigWithSQLitePrefix", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "test.db")

		filename := filepath.Join(dir, "litestream.yml")
		if err := os.WriteFile(filename, []byte(`
dbs:
  - path: sqlite3://`+dbPath+`
    replicas:
      - url: file://`+filepath.Join(dir, "replica")+`
`[1:]), 0666); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfigFile(filename, true)
		if err != nil {
			t.Fatalf("ReadConfigFile failed: %v", err)
		}

		if len(config.DBs) != 1 {
			t.Fatalf("expected 1 database, got %d", len(config.DBs))
		}

		if got := config.DBs[0].Path; got != dbPath {
			t.Errorf("DBs[0].Path = %q, want %q", got, dbPath)
		}
	})

	t.Run("ConfigWithSQLite3Prefix", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "test.db")

		filename := filepath.Join(dir, "litestream.yml")
		if err := os.WriteFile(filename, []byte(`
dbs:
  - path: sqlite://`+dbPath+`
    replicas:
      - url: file://`+filepath.Join(dir, "replica")+`
`[1:]), 0666); err != nil {
			t.Fatal(err)
		}

		config, err := main.ReadConfigFile(filename, true)
		if err != nil {
			t.Fatalf("ReadConfigFile failed: %v", err)
		}

		if len(config.DBs) != 1 {
			t.Fatalf("expected 1 database, got %d", len(config.DBs))
		}

		if got := config.DBs[0].Path; got != dbPath {
			t.Errorf("DBs[0].Path = %q, want %q", got, dbPath)
		}
	})
}

func TestX509FallbackRoots(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("x509 fallback test requires Linux (macOS uses system keychain)")
	}

	if os.Getenv("GO_X509_FALLBACK_TEST") == "1" {
		pool, err := x509.SystemCertPool()
		if err != nil {
			t.Fatalf("SystemCertPool() error: %v", err)
		}
		if pool.Equal(x509.NewCertPool()) {
			t.Fatal("SystemCertPool() returned empty pool; x509roots/fallback not providing certificates")
		}
		return
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestX509FallbackRoots$", "-test.v")
	cmd.Env = []string{
		"GO_X509_FALLBACK_TEST=1",
		"SSL_CERT_FILE=/nonexistent/cert.pem",
		"SSL_CERT_DIR=/nonexistent/certs",
		"HOME=" + t.TempDir(),
	}
	out, err := cmd.CombinedOutput()
	t.Logf("subprocess output:\n%s", out)
	if err != nil {
		t.Fatalf("x509 fallback roots verification failed: %v", err)
	}
}

func hasDBPath(dbs []*litestream.DB, path string) bool {
	for _, db := range dbs {
		if db.Path() == path {
			return true
		}
	}
	return false
}

func waitForCondition(timeout time.Duration, fn func() bool) bool {
	deadline := time.Now().Add(timeout)
	for {
		if fn() {
			return true
		}
		if time.Now().After(deadline) {
			return fn()
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestNewS3ReplicaClientFromConfig_NeonExplicitOverrideParity(t *testing.T) {
	for _, key := range []string{"forcePathStyle", "force-path-style"} {
		t.Run(key, func(t *testing.T) {
			rawURL := "s3://backup/path?endpoint=https://br-demo.storage.c-6.us-east-2.aws.neon.tech&" + key + "=false"
			urlClient, err := litestream.NewReplicaClientFromURL(rawURL)
			if err != nil {
				t.Fatal(err)
			}
			configClient, err := main.NewS3ReplicaClientFromConfig(&main.ReplicaConfig{URL: rawURL}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if urlClient.(*s3.ReplicaClient).ForcePathStyle || configClient.ForcePathStyle {
				t.Fatalf("ForcePathStyle: URL=%v, config=%v, want false for both", urlClient.(*s3.ReplicaClient).ForcePathStyle, configClient.ForcePathStyle)
			}
		})
	}
}

func TestNewS3ReplicaClientFromConfig_NeonYAMLOverride(t *testing.T) {
	forcePathStyle := false
	client, err := main.NewS3ReplicaClientFromConfig(&main.ReplicaConfig{
		URL:             "s3://backup.br-demo.storage.c-6.us-east-2.aws.neon.tech/path",
		ReplicaSettings: main.ReplicaSettings{ForcePathStyle: &forcePathStyle},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if client.ForcePathStyle {
		t.Fatal("expected explicit YAML ForcePathStyle=false to override the host default")
	}
}

func TestNewS3ReplicaClientFromConfig_NeonExplicitEndpoint(t *testing.T) {
	const bucket = "backup.br-demo.storage.c-6.us-east-2.aws.neon.tech"
	const endpoint = "https://s3.us-west-2.amazonaws.com"
	for _, tt := range []struct {
		name           string
		query          string
		configEndpoint string
		region         string
	}{
		{name: "Query", query: "?endpoint=" + endpoint},
		{name: "Config", configEndpoint: endpoint},
		{name: "ExplicitRegion", query: "?endpoint=" + endpoint + "&region=us-west-2", region: "us-west-2"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client, err := main.NewS3ReplicaClientFromConfig(&main.ReplicaConfig{
				URL:             "s3://" + bucket + "/path" + tt.query,
				ReplicaSettings: main.ReplicaSettings{Endpoint: tt.configEndpoint},
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if client.Bucket != bucket || client.Endpoint != endpoint || client.Region != tt.region || client.Path != "path" || !client.ForcePathStyle {
				t.Fatalf("Bucket=%q Endpoint=%q Region=%q Path=%q ForcePathStyle=%v", client.Bucket, client.Endpoint, client.Region, client.Path, client.ForcePathStyle)
			}
		})
	}
}

func TestNewS3ReplicaFromConfig_PutObjectContentMD5(t *testing.T) {
	for _, tt := range []struct {
		name    string
		global  string
		replica string
		want    bool
	}{
		{name: "Default", replica: "url: s3://bucket/db"},
		{name: "Query", replica: "url: s3://bucket/db?put-object-content-md5=true", want: true},
		{name: "QueryAlias", replica: "url: s3://bucket/db?putObjectContentMD5=true", want: true},
		{name: "Inherited", global: "put-object-content-md5: true", replica: "url: s3://bucket/db", want: true},
		{name: "ReplicaOverridesGlobal", global: "put-object-content-md5: true", replica: "url: s3://bucket/db\n      put-object-content-md5: false"},
		{name: "ConfigOverridesQuery", replica: "url: s3://bucket/db?put-object-content-md5=true\n      put-object-content-md5: false"},
		{name: "EnabledInYAML", replica: "type: s3\n      bucket: bucket\n      put-object-content-md5: true", want: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			config, err := main.ParseConfig(strings.NewReader(tt.global+"\ndbs:\n  - path: /tmp/checksum.db\n    replica:\n      "+tt.replica+"\n"), false)
			if err != nil {
				t.Fatal(err)
			}
			client, err := main.NewS3ReplicaClientFromConfig(config.DBs[0].Replica, nil)
			if err != nil {
				t.Fatal(err)
			}
			if client.PutObjectContentMD5 != tt.want {
				t.Errorf("PutObjectContentMD5 = %v, want %v", client.PutObjectContentMD5, tt.want)
			}
		})
	}
}

func TestNewS3ReplicaClientFromConfig_DirectoryParity(t *testing.T) {
	const baseURL = "s3://test--usw2-az1--x-s3/replica"
	awsFile := filepath.Join(t.TempDir(), "aws-config")
	if err := os.WriteFile(awsFile, nil, 0600); err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{
		"AWS_CONFIG_FILE": awsFile, "AWS_SHARED_CREDENTIALS_FILE": awsFile,
		"AWS_PROFILE": "", "AWS_DEFAULT_PROFILE": "", "AWS_REGION": "", "AWS_DEFAULT_REGION": "",
		"AWS_USE_FIPS_ENDPOINT": "", "AWS_USE_DUALSTACK_ENDPOINT": "", "AWS_S3_DISABLE_EXPRESS_SESSION_AUTH": "",
		"AWS_ACCESS_KEY_ID": "test-access-key", "AWS_SECRET_ACCESS_KEY": "test-secret-key", "AWS_SESSION_TOKEN": "test-session-token",
		"AWS_EC2_METADATA_DISABLED": "true", "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "false", "LITESTREAM_S3_ENDPOINT": "",
	} {
		t.Setenv(name, value)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("explicit-region Init unexpectedly sent %s %s", r.Method, r.URL)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer server.Close()
	t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)
	for _, tt := range []struct {
		name, query, yaml, wantError string
		wantPathStyle, wantMD5       bool
	}{
		{name: "URL", yaml: "url: " + baseURL + "?region=us-west-2"},
		{name: "YAMLRegion", yaml: "url: " + baseURL + "\n      region: us-west-2"},
		{name: "CustomVirtualHost", query: "&endpoint=https://objects.example.test&force-path-style=false", yaml: "url: " + baseURL + "\n      region: us-west-2\n      endpoint: https://objects.example.test\n      force-path-style: false"},
		{name: "PathStyle", query: "&force-path-style=true", yaml: "url: " + baseURL + "\n      region: us-west-2\n      force-path-style: true", wantPathStyle: true, wantError: "path-style"},
		{name: "PutObjectMD5", query: "&put-object-content-md5=true", yaml: "url: " + baseURL + "\n      region: us-west-2\n      put-object-content-md5: true", wantMD5: true, wantError: "put-object-content-md5"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			urlClient, err := litestream.NewReplicaClientFromURL(baseURL + "?region=us-west-2" + tt.query)
			if err != nil {
				t.Fatal(err)
			}
			config, err := main.ParseConfig(strings.NewReader("dbs:\n  - path: /tmp/listing-test.db\n    replica:\n      "+tt.yaml+"\n"), false)
			if err != nil {
				t.Fatal(err)
			}
			configClient, err := main.NewS3ReplicaClientFromConfig(config.DBs[0].Replica, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, constructor := range []struct {
				name   string
				client *s3.ReplicaClient
			}{{"URL", urlClient.(*s3.ReplicaClient)}, {"YAML", configClient}} {
				t.Run(constructor.name, func(t *testing.T) {
					c := constructor.client
					if c.Bucket != "test--usw2-az1--x-s3" || c.Region != "us-west-2" || c.Path != "replica" || c.ForcePathStyle != tt.wantPathStyle || c.PutObjectContentMD5 != tt.wantMD5 {
						t.Fatalf("unexpected constructor configuration: bucket=%q region=%q path=%q pathStyle=%v MD5=%v", c.Bucket, c.Region, c.Path, c.ForcePathStyle, c.PutObjectContentMD5)
					}
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					err := c.Init(ctx)
					if tt.wantError != "" {
						if err == nil || !strings.Contains(strings.ToLower(err.Error()), "directory") || !strings.Contains(strings.ToLower(err.Error()), tt.wantError) {
							t.Fatalf("Init error = %v, want directory-bucket %s rejection", err, tt.wantError)
						}
					} else if err != nil {
						t.Fatal(err)
					}
				})
			}
		})
	}
}

func TestNewS3ReplicaClientFromConfig_SortListings(t *testing.T) {
	awsFile := filepath.Join(t.TempDir(), "aws-config")
	if err := os.WriteFile(awsFile, nil, 0600); err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{
		"AWS_CONFIG_FILE": awsFile, "AWS_SHARED_CREDENTIALS_FILE": awsFile,
		"AWS_PROFILE": "", "AWS_DEFAULT_PROFILE": "", "AWS_REGION": "", "AWS_DEFAULT_REGION": "",
		"AWS_ENDPOINT_URL": "", "AWS_ENDPOINT_URL_S3": "", "LITESTREAM_S3_ENDPOINT": "", "LITESTREAM_S3_DEBUG": "",
		"AWS_USE_FIPS_ENDPOINT": "", "AWS_USE_DUALSTACK_ENDPOINT": "", "AWS_S3_DISABLE_EXPRESS_SESSION_AUTH": "",
		"AWS_ACCESS_KEY_ID": "test-access-key", "AWS_SECRET_ACCESS_KEY": "test-secret-key", "AWS_SESSION_TOKEN": "test-session-token",
		"AWS_EC2_METADATA_DISABLED": "true", "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "true",
	} {
		t.Setenv(name, value)
	}
	for _, tt := range []struct {
		name, query, global, yaml string
		wantSorted                bool
	}{
		{name: "Default", wantSorted: true},
		{name: "QueryEnabled", query: "&sort-listings=true", wantSorted: true},
		{name: "QueryDisabled", query: "&sort-listings=false"},
		{name: "QueryAlias", query: "&sortListings=false"},
		{name: "YAMLEnabled", yaml: "sort-listings: true", wantSorted: true},
		{name: "YAMLDisabled", yaml: "sort-listings: false"},
		{name: "Inherited", global: "sort-listings: false"},
		{name: "ReplicaOverridesGlobal", global: "sort-listings: false", yaml: "sort-listings: true", wantSorted: true},
		{name: "YAMLDisablesQuery", query: "&sort-listings=true", yaml: "sort-listings: false"},
		{name: "YAMLEnablesQuery", query: "&sort-listings=false", yaml: "sort-listings: true", wantSorted: true},
		{name: "InheritedOverridesQuery", query: "&sort-listings=true", global: "sort-listings: false"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var lists atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("list-type") != "2" {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusForbidden)
					return
				}
				lists.Add(1)
				first, second := []uint64{1, 2}, []uint64{3}
				if tt.wantSorted {
					first, second = []uint64{1, 3}, []uint64{2}
				}
				ids, next := first, "page-two"
				if r.URL.Query().Get("continuation-token") == "page-two" {
					ids, next = second, ""
				}
				w.Header().Set("Content-Type", "application/xml")
				fmt.Fprintf(w, "<ListBucketResult><IsTruncated>%v</IsTruncated>", next != "")
				if next != "" {
					fmt.Fprintf(w, "<NextContinuationToken>%s</NextContinuationToken>", next)
				}
				for _, id := range ids {
					fmt.Fprintf(w, "<Contents><Key>replica/0000/%016x-%016x.ltx</Key><Size>123</Size><LastModified>2026-11-01T00:00:00Z</LastModified></Contents>", id, id)
				}
				fmt.Fprint(w, "</ListBucketResult>")
			}))
			defer server.Close()
			baseURL := "s3://test-bucket/replica?region=us-west-2&endpoint=" + server.URL
			config, err := main.ParseConfig(strings.NewReader(tt.global+"\ndbs:\n  - path: /tmp/listing-test.db\n    replica:\n      url: "+baseURL+tt.query+"\n      "+tt.yaml+"\n"), false)
			if err != nil {
				t.Fatal(err)
			}
			configClient, err := main.NewS3ReplicaClientFromConfig(config.DBs[0].Replica, nil)
			if err != nil {
				t.Fatal(err)
			}
			// Compare the YAML-resolved behavior to the equivalent library URL.
			libraryQuery := ""
			if tt.name != "Default" {
				libraryQuery = "&sort-listings=" + strconv.FormatBool(tt.wantSorted)
			}
			urlClient, err := litestream.NewReplicaClientFromURL(baseURL + libraryQuery)
			if err != nil {
				t.Fatal(err)
			}
			for _, constructor := range []struct {
				name   string
				client litestream.ReplicaClient
			}{{"URL", urlClient}, {"YAML", configClient}} {
				t.Run(constructor.name, func(t *testing.T) {
					lists.Store(0)
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					itr, err := constructor.client.LTXFiles(ctx, 0, 0, false)
					if err != nil {
						t.Fatal(err)
					}
					defer itr.Close()
					if got := lists.Load(); got != 0 {
						t.Fatalf("iterator construction fetched %d pages", got)
					}
					if !itr.Next() {
						t.Fatalf("first Next: %v", itr.Err())
					}
					wantPages := int32(1)
					if tt.wantSorted {
						wantPages = 2
					}
					if got := lists.Load(); got != wantPages {
						t.Errorf("first item fetched %d LIST pages, want %d", got, wantPages)
					}
					got := []uint64{uint64(itr.Item().MinTXID)}
					for itr.Next() {
						got = append(got, uint64(itr.Item().MinTXID))
					}
					if err := itr.Close(); err != nil {
						t.Fatal(err)
					}
					if !slices.Equal(got, []uint64{1, 2, 3}) {
						t.Errorf("transaction order = %v, want [1 2 3]", got)
					}
				})
			}
		})
	}
}

func TestNewS3ReplicaFromConfig_CAFile(t *testing.T) {
	u, err := user.Current()
	if err != nil {
		t.Fatalf("user.Current: %v", err)
	}
	homeDir := u.HomeDir

	for _, tt := range []struct {
		name    string
		global  string
		replica string
		want    string
	}{
		{name: "Default", replica: "url: s3://bucket/db"},
		{name: "ReplicaYAML", replica: "type: s3\n      bucket: bucket\n      ca-file: /etc/ssl/private-ca.pem", want: "/etc/ssl/private-ca.pem"},
		{name: "GlobalInherited", global: "ca-file: /etc/ssl/global-ca.pem", replica: "url: s3://bucket/db", want: "/etc/ssl/global-ca.pem"},
		{name: "ReplicaOverridesGlobal", global: "ca-file: /etc/ssl/global-ca.pem", replica: "url: s3://bucket/db\n      ca-file: /etc/ssl/replica-ca.pem", want: "/etc/ssl/replica-ca.pem"},
		{name: "QueryHyphenated", replica: "url: s3://bucket/db?ca-file=/etc/ssl/query-ca.pem", want: "/etc/ssl/query-ca.pem"},
		{name: "QueryCamelCase", replica: "url: s3://bucket/db?caFile=/etc/ssl/query-ca.pem", want: "/etc/ssl/query-ca.pem"},
		{name: "ConfigOverridesQuery", replica: "url: s3://bucket/db?ca-file=/etc/ssl/query-ca.pem\n      ca-file: /etc/ssl/config-ca.pem", want: "/etc/ssl/config-ca.pem"},
		{name: "HomeDirExpansion", replica: "type: s3\n      bucket: bucket\n      ca-file: ~/certs/ca.pem", want: filepath.Join(homeDir, "certs", "ca.pem")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			config, err := main.ParseConfig(strings.NewReader(tt.global+"\ndbs:\n  - path: /tmp/ca.db\n    replica:\n      "+tt.replica+"\n"), false)
			if err != nil {
				t.Fatal(err)
			}
			client, err := main.NewS3ReplicaClientFromConfig(config.DBs[0].Replica, nil)
			if err != nil {
				t.Fatal(err)
			}
			if client.CAFile != tt.want {
				t.Errorf("CAFile = %q, want %q", client.CAFile, tt.want)
			}
		})
	}
}
