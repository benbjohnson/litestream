package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReplicateCommand_RestoreIfNeeded_ConcurrentFileSurvivesPreflight(t *testing.T) {
	ctx := t.Context()
	replicaPath, restorePath := createRestoreCommandTestData(t, ctx)

	var createdInfo os.FileInfo
	cmd := NewReplicateCommand()
	cmd.beforeRestorePreflightFn = func() {
		// Simulate another process creating an empty database file right after
		// restoreIfNeeded's initial os.Stat observed os.ErrNotExist.
		if err := os.WriteFile(restorePath, nil, 0o600); err != nil {
			t.Fatalf("create concurrent file: %v", err)
		}
		var err error
		createdInfo, err = os.Stat(restorePath)
		if err != nil {
			t.Fatalf("stat concurrent file: %v", err)
		}
	}

	dbConfig := &DBConfig{
		Path:                 restorePath,
		RestoreIfDBNotExists: true,
		Replica: &ReplicaConfig{
			URL: "file://" + filepath.ToSlash(replicaPath),
		},
	}

	err := cmd.restoreIfNeeded(ctx, dbConfig)
	if err == nil {
		t.Fatal("expected restoreIfNeeded to fail when output file was created concurrently")
	}
	if !strings.Contains(err.Error(), "cannot restore, output path already exists") {
		t.Fatalf("unexpected error: %v", err)
	}

	afterInfo, statErr := os.Stat(restorePath)
	if statErr != nil {
		t.Fatalf("concurrently created file did not survive preflight: %v", statErr)
	}
	if !os.SameFile(createdInfo, afterInfo) {
		t.Fatal("concurrently created file was unlinked and replaced during preflight")
	}
}
