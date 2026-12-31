//go:build s3only

package main_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/benbjohnson/litestream"
	main "github.com/benbjohnson/litestream/cmd/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/s3"
)

func TestS3OnlyBuild_SupportedReplicaClients(t *testing.T) {
	t.Run("File", func(t *testing.T) {
		r, err := main.NewReplicaFromConfig(&main.ReplicaConfig{Path: t.TempDir()}, nil)
		if err != nil {
			t.Fatalf("NewReplicaFromConfig(file): %v", err)
		}
		if _, ok := r.Client.(*file.ReplicaClient); !ok {
			t.Fatalf("unexpected client type %T", r.Client)
		}

		c, err := litestream.NewReplicaClientFromURL("file://" + t.TempDir())
		if err != nil {
			t.Fatalf("NewReplicaClientFromURL(file): %v", err)
		}
		if _, ok := c.(*file.ReplicaClient); !ok {
			t.Fatalf("unexpected URL client type %T", c)
		}
	})

	t.Run("S3", func(t *testing.T) {
		r, err := main.NewReplicaFromConfig(&main.ReplicaConfig{URL: "s3://mybucket/path"}, nil)
		if err != nil {
			t.Fatalf("NewReplicaFromConfig(s3): %v", err)
		}
		if _, ok := r.Client.(*s3.ReplicaClient); !ok {
			t.Fatalf("unexpected client type %T", r.Client)
		}

		c, err := litestream.NewReplicaClientFromURL("s3://mybucket/path")
		if err != nil {
			t.Fatalf("NewReplicaClientFromURL(s3): %v", err)
		}
		if _, ok := c.(*s3.ReplicaClient); !ok {
			t.Fatalf("unexpected URL client type %T", c)
		}
	})
}

func TestS3OnlyBuild_DisabledReplicaClientsReturnClearErrors(t *testing.T) {
	tests := []struct {
		name        string
		replicaType string
		url         string
	}{
		{name: "GS", replicaType: "gs", url: "gs://mybucket/path"},
		{name: "ABS", replicaType: "abs", url: "abs://myaccount@mycontainer/path"},
		{name: "SFTP", replicaType: "sftp", url: "sftp://user@example.com:2222/path"},
		{name: "WebDAV", replicaType: "webdav", url: "webdav://example.com/path"},
		{name: "WebDAVS", replicaType: "webdav", url: "webdavs://example.com/path"},
		{name: "NATS", replicaType: "nats", url: "nats://localhost:4222/mybucket"},
		{name: "OSS", replicaType: "oss", url: "oss://mybucket/path"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Run("ConfigType", func(t *testing.T) {
				_, err := main.NewReplicaFromConfig(&main.ReplicaConfig{Type: tt.replicaType}, nil)
				if err == nil {
					t.Fatalf("expected error for disabled replica type %q", tt.replicaType)
				}
				if !strings.Contains(err.Error(), tt.replicaType) || !strings.Contains(err.Error(), "s3only") {
					t.Fatalf("unexpected error for type %q: %v", tt.replicaType, err)
				}
			})

			t.Run("ConfigURL", func(t *testing.T) {
				_, err := main.NewReplicaFromConfig(&main.ReplicaConfig{URL: tt.url}, nil)
				if err == nil {
					t.Fatalf("expected error for disabled replica URL %q", tt.url)
				}
				if !strings.Contains(err.Error(), tt.replicaType) || !strings.Contains(err.Error(), "s3only") {
					t.Fatalf("unexpected error for URL %q: %v", tt.url, err)
				}
			})

			t.Run("ReplicaClientFromURL", func(t *testing.T) {
				_, err := litestream.NewReplicaClientFromURL(tt.url)
				if err == nil {
					t.Fatalf("expected error for disabled replica URL %q", tt.url)
				}
				if !strings.Contains(err.Error(), tt.replicaType) || !strings.Contains(err.Error(), "s3only") {
					t.Fatalf("unexpected error for URL %q: %v", tt.url, err)
				}
			})
		})
	}
}

func TestS3OnlyBuild_UnknownReplicaTypeStillReportsUnknown(t *testing.T) {
	t.Run("ConfigType", func(t *testing.T) {
		_, err := main.NewReplicaFromConfig(&main.ReplicaConfig{Type: "bogus"}, nil)
		if err == nil {
			t.Fatal("expected error for unknown replica type")
		}
		if !strings.Contains(err.Error(), `unknown replica type in config: "bogus"`) {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("ReplicaClientFromURL", func(t *testing.T) {
		_, err := litestream.NewReplicaClientFromURL("bogus://example.com/path")
		if err == nil {
			t.Fatal("expected error for unknown URL scheme")
		}
		if !strings.Contains(err.Error(), `unsupported replica URL scheme: "bogus"`) {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}

func TestS3OnlyBuild_EmptyWatchedDirectoryValidation(t *testing.T) {
	t.Run("DisabledReplica", func(t *testing.T) {
		for _, tt := range []struct {
			name        string
			replicaType string
			cfg         *main.ReplicaConfig
		}{
			{name: "GSURL", replicaType: "gs", cfg: &main.ReplicaConfig{URL: "gs://example/db"}},
			{name: "ABSType", replicaType: "abs", cfg: &main.ReplicaConfig{Type: "abs", ReplicaSettings: main.ReplicaSettings{Bucket: "example"}}},
			{name: "SFTPURL", replicaType: "sftp", cfg: &main.ReplicaConfig{URL: "sftp://user@example.com/db"}},
			{name: "WebDAVSURL", replicaType: "webdav", cfg: &main.ReplicaConfig{URL: "webdavs://example.com/db"}},
			{name: "NATSType", replicaType: "nats", cfg: &main.ReplicaConfig{Type: "nats", ReplicaSettings: main.ReplicaSettings{Bucket: "example"}}},
			{name: "OSSURL", replicaType: "oss", cfg: &main.ReplicaConfig{URL: "oss://example/db"}},
		} {
			t.Run(tt.name, func(t *testing.T) {
				_, err := main.NewDBsFromDirectoryConfig(&main.DBConfig{
					Dir:     t.TempDir(),
					Pattern: "*.db",
					Watch:   true,
					Replica: tt.cfg,
				})
				if err == nil {
					t.Fatalf("expected error for disabled replica %q on empty watched dir", tt.replicaType)
				}
				if !strings.Contains(err.Error(), tt.replicaType) || !strings.Contains(err.Error(), "s3only") {
					t.Fatalf("unexpected error: %v", err)
				}
			})
		}
	})

	t.Run("DisabledLegacyReplicas", func(t *testing.T) {
		_, err := main.NewDBsFromDirectoryConfig(&main.DBConfig{
			Dir:     t.TempDir(),
			Pattern: "*.db",
			Watch:   true,
			Replicas: []*main.ReplicaConfig{
				{URL: "gs://example/db"},
			},
		})
		if err == nil {
			t.Fatal("expected error for disabled legacy replicas entry on empty watched dir")
		}
		if !strings.Contains(err.Error(), "gs") || !strings.Contains(err.Error(), "s3only") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("SupportedBackendsAllowed", func(t *testing.T) {
		for _, tt := range []struct {
			name string
			cfg  *main.ReplicaConfig
		}{
			{name: "File", cfg: &main.ReplicaConfig{Path: t.TempDir()}},
			{name: "S3", cfg: &main.ReplicaConfig{URL: "s3://example/db"}},
		} {
			t.Run(tt.name, func(t *testing.T) {
				dbs, err := main.NewDBsFromDirectoryConfig(&main.DBConfig{
					Dir:     t.TempDir(),
					Pattern: "*.db",
					Watch:   true,
					Replica: tt.cfg,
				})
				if err != nil {
					t.Fatalf("NewDBsFromDirectoryConfig(%s) unexpected error: %v", tt.name, err)
				}
				if len(dbs) != 0 {
					t.Fatalf("len(dbs)=%d, want 0", len(dbs))
				}
			})
		}
	})
}

func TestS3OnlyBuild_DoctorRejectsDisabledBackend(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "litestream.yml")
	cfgYAML := `dbs:
  - path: /tmp/app.db
    replica:
      url: gs://example/db
`
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	origStdout := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	defer func() { os.Stdout = origStdout }()

	runErr := main.NewMain().Run(t.Context(), []string{"doctor", "-config", cfgPath, "-json"})
	_ = w.Close()

	var buf bytes.Buffer
	if _, err := buf.ReadFrom(r); err != nil {
		t.Fatal(err)
	}
	_ = r.Close()

	if runErr == nil {
		t.Fatal("expected doctor to return an error for disabled gs backend in s3only build")
	}

	var report main.DoctorReport
	if err := json.Unmarshal(buf.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal doctor JSON (%q): %v", buf.String(), err)
	}
	var foundErr bool
	for _, f := range report.Findings {
		if f.DBPath == "/tmp/app.db" && f.ReplicaType == "gs" && f.Status == "error" && strings.Contains(f.Message, "s3only") {
			foundErr = true
		}
	}
	if !foundErr {
		t.Fatalf("expected error finding for disabled gs replica, got: %+v", report.Findings)
	}
}
