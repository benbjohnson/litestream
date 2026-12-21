//go:build !s3only

package main_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/abs"
	main "github.com/benbjohnson/litestream/cmd/litestream"
	"github.com/benbjohnson/litestream/gs"
	"github.com/benbjohnson/litestream/nats"
	"github.com/benbjohnson/litestream/oss"
	"github.com/benbjohnson/litestream/sftp"
	"github.com/benbjohnson/litestream/webdav"
)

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

func TestDefaultBuild_OptionalReplicaClientsEnabled(t *testing.T) {
	tests := []struct {
		name     string
		url      string
		wantType string
		check    func(t *testing.T, client litestream.ReplicaClient)
	}{
		{
			name:     "GS",
			url:      "gs://mybucket/path",
			wantType: "gs",
			check: func(t *testing.T, client litestream.ReplicaClient) {
				if _, ok := client.(*gs.ReplicaClient); !ok {
					t.Fatalf("unexpected client type %T", client)
				}
			},
		},
		{
			name:     "ABS",
			url:      "abs://myaccount@mycontainer/path",
			wantType: "abs",
			check: func(t *testing.T, client litestream.ReplicaClient) {
				if _, ok := client.(*abs.ReplicaClient); !ok {
					t.Fatalf("unexpected client type %T", client)
				}
			},
		},
		{
			name:     "SFTP",
			url:      "sftp://user@example.com:2222/path",
			wantType: "sftp",
			check: func(t *testing.T, client litestream.ReplicaClient) {
				if _, ok := client.(*sftp.ReplicaClient); !ok {
					t.Fatalf("unexpected client type %T", client)
				}
			},
		},
		{
			name:     "WebDAV",
			url:      "webdav://example.com/path",
			wantType: "webdav",
			check: func(t *testing.T, client litestream.ReplicaClient) {
				if _, ok := client.(*webdav.ReplicaClient); !ok {
					t.Fatalf("unexpected client type %T", client)
				}
			},
		},
		{
			name:     "WebDAVS",
			url:      "webdavs://example.com/path",
			wantType: "webdav",
			check: func(t *testing.T, client litestream.ReplicaClient) {
				if _, ok := client.(*webdav.ReplicaClient); !ok {
					t.Fatalf("unexpected client type %T", client)
				}
			},
		},
		{
			name:     "NATS",
			url:      "nats://localhost:4222/mybucket",
			wantType: "nats",
			check: func(t *testing.T, client litestream.ReplicaClient) {
				if _, ok := client.(*nats.ReplicaClient); !ok {
					t.Fatalf("unexpected client type %T", client)
				}
			},
		},
		{
			name:     "OSS",
			url:      "oss://mybucket/path",
			wantType: "oss",
			check: func(t *testing.T, client litestream.ReplicaClient) {
				if _, ok := client.(*oss.ReplicaClient); !ok {
					t.Fatalf("unexpected client type %T", client)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, err := main.NewReplicaFromConfig(&main.ReplicaConfig{URL: tt.url}, nil)
			if err != nil {
				t.Fatalf("NewReplicaFromConfig(%q): %v", tt.url, err)
			}
			tt.check(t, r.Client)
			if got := r.Client.Type(); got != tt.wantType {
				t.Fatalf("Type()=%q, want %q", got, tt.wantType)
			}

			urlClient, err := litestream.NewReplicaClientFromURL(tt.url)
			if err != nil {
				t.Fatalf("NewReplicaClientFromURL(%q): %v", tt.url, err)
			}
			tt.check(t, urlClient)
		})
	}
}
