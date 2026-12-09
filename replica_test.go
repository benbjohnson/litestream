package litestream_test

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"filippo.io/age"
	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/mock"
	"github.com/pierrec/lz4/v4"
)

func TestReplica_Name(t *testing.T) {
	t.Run("WithName", func(t *testing.T) {
		if got, want := litestream.NewReplica(nil, "NAME").Name(), "NAME"; got != want {
			t.Fatalf("Name()=%v, want %v", got, want)
		}
	})
	t.Run("WithoutName", func(t *testing.T) {
		r := litestream.NewReplica(nil, "")
		r.Client = &mock.ReplicaClient{}
		if got, want := r.Name(), "mock"; got != want {
			t.Fatalf("Name()=%v, want %v", got, want)
		}
	})
}

func TestReplica_Sync(t *testing.T) {
	db, sqldb := MustOpenDBs(t)
	defer MustCloseDBs(t, db, sqldb)

	// Execute a query to force a write to the WAL.
	if _, err := sqldb.Exec(`CREATE TABLE foo (bar TEXT);`); err != nil {
		t.Fatal(err)
	}

	// Issue initial database sync to setup generation.
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Fetch current database position.
	dpos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}

	c := file.NewReplicaClient(t.TempDir())
	r := litestream.NewReplica(db, "")
	c.Replica, r.Client = r, c

	if err := r.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Verify client generation matches database.
	generations, err := c.Generations(context.Background())
	if err != nil {
		t.Fatal(err)
	} else if got, want := len(generations), 1; got != want {
		t.Fatalf("len(generations)=%v, want %v", got, want)
	} else if got, want := generations[0], dpos.Generation; got != want {
		t.Fatalf("generations[0]=%v, want %v", got, want)
	}

	// Verify WAL matches replica WAL.
	if b0, err := os.ReadFile(db.Path() + "-wal"); err != nil {
		t.Fatal(err)
	} else if r, err := c.WALSegmentReader(context.Background(), litestream.Pos{Generation: generations[0], Index: 0, Offset: 0}); err != nil {
		t.Fatal(err)
	} else if b1, err := io.ReadAll(lz4.NewReader(r)); err != nil {
		t.Fatal(err)
	} else if err := r.Close(); err != nil {
		t.Fatal(err)
	} else if !bytes.Equal(b0, b1) {
		t.Fatalf("wal mismatch: len(%d), len(%d)", len(b0), len(b1))
	}
}

func TestReplica_Snapshot(t *testing.T) {
	db, sqldb := MustOpenDBs(t)
	defer MustCloseDBs(t, db, sqldb)

	c := file.NewReplicaClient(t.TempDir())
	r := litestream.NewReplica(db, "")
	r.Client = c

	// Execute a query to force a write to the WAL.
	if _, err := sqldb.Exec(`CREATE TABLE foo (bar TEXT);`); err != nil {
		t.Fatal(err)
	} else if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	} else if err := r.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Fetch current database position & snapshot.
	pos0, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	} else if info, err := r.Snapshot(context.Background()); err != nil {
		t.Fatal(err)
	} else if got, want := info.Pos(), pos0.Truncate(); got != want {
		t.Fatalf("pos=%s, want %s", got, want)
	}

	// Sync database and then replica.
	if err := db.Sync(context.Background()); err != nil {
		t.Fatal(err)
	} else if err := r.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Execute a query to force a write to the WAL & truncate to start new index.
	if _, err := sqldb.Exec(`INSERT INTO foo (bar) VALUES ('baz');`); err != nil {
		t.Fatal(err)
	} else if err := db.Checkpoint(context.Background(), litestream.CheckpointModeTruncate); err != nil {
		t.Fatal(err)
	}

	// Fetch current database position & snapshot.
	pos1, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	} else if info, err := r.Snapshot(context.Background()); err != nil {
		t.Fatal(err)
	} else if got, want := info.Pos(), pos1.Truncate(); got != want {
		t.Fatalf("pos=%v, want %v", got, want)
	}

	// Verify two snapshots exist.
	if infos, err := r.Snapshots(context.Background()); err != nil {
		t.Fatal(err)
	} else if got, want := len(infos), 2; got != want {
		t.Fatalf("len=%v, want %v", got, want)
	} else if got, want := infos[0].Pos(), pos0.Truncate(); got != want {
		t.Fatalf("info[0]=%s, want %s", got, want)
	} else if got, want := infos[1].Pos(), pos1.Truncate(); got != want {
		t.Fatalf("info[1]=%s, want %s", got, want)
	}
}

func TestReplica_AgePostQuantum(t *testing.T) {
	ctx := context.Background()

	identity, err := age.GenerateHybridIdentity()
	if err != nil {
		t.Fatal(err)
	}
	identities, err := age.ParseIdentities(strings.NewReader(identity.String()))
	if err != nil {
		t.Fatal(err)
	}
	recipients, err := age.ParseRecipients(strings.NewReader(identity.Recipient().String()))
	if err != nil {
		t.Fatal(err)
	}

	db, sqldb := MustOpenDBs(t)
	defer MustCloseDBs(t, db, sqldb)

	c := file.NewReplicaClient(t.TempDir())
	r := litestream.NewReplica(db, "")
	c.Replica, r.Client = r, c
	r.AgeIdentities = identities
	r.AgeRecipients = recipients

	// Write initial rows and sync (creates initial encrypted snapshot and WAL).
	if _, err := sqldb.Exec(`CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT);`); err != nil {
		t.Fatal(err)
	} else if _, err := sqldb.Exec(`INSERT INTO items (id, name) VALUES (1, 'alpha'), (2, 'beta');`); err != nil {
		t.Fatal(err)
	} else if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	} else if err := r.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Write additional rows and sync WAL segments.
	if _, err := sqldb.Exec(`INSERT INTO items (id, name) VALUES (3, 'gamma'), (4, 'delta');`); err != nil {
		t.Fatal(err)
	} else if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	} else if err := r.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	dpos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	generation := dpos.Generation

	// Verify stored snapshot and WAL files on disk are age-encrypted with the mlkem768x25519 stanza.
	t.Run("EncryptedOnDisk", func(t *testing.T) {
		assertPQEncryptedDir := func(t *testing.T, dir string) {
			t.Helper()
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) == 0 {
				t.Fatalf("expected at least one file in %s", dir)
			}
			for _, entry := range entries {
				data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.HasPrefix(data, []byte("age-encryption.org/v1\n")) {
					t.Fatalf("file %s missing age header", entry.Name())
				}
				if !bytes.Contains(data, []byte("-> mlkem768x25519 ")) {
					t.Fatalf("file %s missing mlkem768x25519 stanza", entry.Name())
				}
			}
		}

		snapshotsDir, err := c.SnapshotsDir(generation)
		if err != nil {
			t.Fatal(err)
		}
		assertPQEncryptedDir(t, snapshotsDir)

		walDir, err := c.WALDir(generation)
		if err != nil {
			t.Fatal(err)
		}
		assertPQEncryptedDir(t, walDir)
	})

	// Restore database and verify all rows (from snapshot and WAL) are intact.
	t.Run("Restore", func(t *testing.T) {
		restorePath := filepath.Join(t.TempDir(), "restored.db")
		opt := litestream.NewRestoreOptions()
		opt.OutputPath = restorePath
		opt.Generation = generation

		if err := r.Restore(ctx, opt); err != nil {
			t.Fatal(err)
		}

		restoredDB := MustOpenSQLDB(t, restorePath)
		defer MustCloseSQLDB(t, restoredDB)

		rows, err := restoredDB.Query(`SELECT id, name FROM items ORDER BY id;`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()

		type item struct {
			id   int
			name string
		}
		var got []item
		for rows.Next() {
			var it item
			if err := rows.Scan(&it.id, &it.name); err != nil {
				t.Fatal(err)
			}
			got = append(got, it)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}

		want := []item{
			{id: 1, name: "alpha"},
			{id: 2, name: "beta"},
			{id: 3, name: "gamma"},
			{id: 4, name: "delta"},
		}
		if len(got) != len(want) {
			t.Fatalf("len(rows)=%d, want %d (got=%v)", len(got), len(want), got)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("row[%d]=%v, want %v", i, got[i], want[i])
			}
		}
	})

	// Verify restoring with a different hybrid PQ identity fails.
	t.Run("WrongIdentity", func(t *testing.T) {
		wrongIdentity, err := age.GenerateHybridIdentity()
		if err != nil {
			t.Fatal(err)
		}

		wrongReplica := litestream.NewReplica(nil, "")
		wrongReplica.Client = c
		wrongReplica.AgeIdentities = []age.Identity{wrongIdentity}

		opt := litestream.NewRestoreOptions()
		opt.OutputPath = filepath.Join(t.TempDir(), "wrong.db")
		opt.Generation = generation

		if err := wrongReplica.Restore(ctx, opt); err == nil {
			t.Fatal("expected error restoring with wrong hybrid identity, got nil")
		}
	})
}
