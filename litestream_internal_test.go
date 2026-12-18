package litestream

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// TestRemoveTmpFilesWith_ContinuesAfterRemovalError covers issue #1648: a
// removal failure is reported but does not stop cleanup of later stale files.
func TestRemoveTmpFilesWith_ContinuesAfterRemovalError(t *testing.T) {
	root := t.TempDir()
	blocked := []string{
		filepath.Join(root, "a-blocked.tmp"),
		filepath.Join(root, "b-blocked.tmp"),
	}
	stale := []string{
		filepath.Join(root, "c-stale.tmp"),
		filepath.Join(root, "sub", "d-stale.tmp"),
	}
	if err := os.Mkdir(filepath.Dir(stale[1]), 0700); err != nil {
		t.Fatal(err)
	}
	for _, path := range append(blocked, stale...) {
		if err := os.WriteFile(path, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	nonTmp := filepath.Join(root, "e-keep.ltx")
	if err := os.WriteFile(nonTmp, nil, 0600); err != nil {
		t.Fatal(err)
	}

	remove := func(path string) error {
		for _, p := range blocked {
			if path == p {
				return fmt.Errorf("remove %s: file is in use", path)
			}
		}
		return os.Remove(path)
	}
	err := removeTmpFilesWith(root, remove)
	if err == nil {
		t.Fatal("expected removal errors")
	}
	for _, path := range blocked {
		if !strings.Contains(err.Error(), path) {
			t.Errorf("error does not report %s: %v", path, err)
		}
		if _, err := os.Stat(path); err != nil {
			t.Errorf("blocked tmp file removed despite failing removal: %v", err)
		}
	}
	for _, path := range stale {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("stale tmp file %s not removed: %v", path, err)
		}
	}
	if _, err := os.Stat(nonTmp); err != nil {
		t.Errorf("non-temp file removed: %v", err)
	}
}

// TestRemoveTmpFiles removes stale temp files and returns nil.
func TestRemoveTmpFiles(t *testing.T) {
	root := t.TempDir()
	stale := filepath.Join(root, "sub", "stale.tmp")
	if err := os.Mkdir(filepath.Dir(stale), 0700); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{stale, filepath.Join(root, "db")} {
		if err := os.WriteFile(path, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}

	if err := removeTmpFiles(root); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, err := os.Stat(stale); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("stale tmp file %s not removed: %v", stale, err)
	}
	if _, err := os.Stat(filepath.Join(root, "db")); err != nil {
		t.Errorf("non-temp file removed: %v", err)
	}
}

// TestRemoveTmpFiles_OpenFilePreserved verifies an active (open) temp file is
// left in place, reported, and does not block later removals. Only Windows
// refuses to unlink an open file; elsewhere the walk cannot observe it.
func TestRemoveTmpFiles_OpenFilePreserved(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("open files can be unlinked on non-Windows")
	}
	root := t.TempDir()
	active := filepath.Join(root, "a-active.tmp")
	f, err := os.Create(active)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	stale := filepath.Join(root, "z-stale.tmp")
	if err := os.WriteFile(stale, nil, 0600); err != nil {
		t.Fatal(err)
	}

	err = removeTmpFiles(root)
	if err == nil || !strings.Contains(err.Error(), active) {
		t.Fatalf("expected removal error for %s, got %v", active, err)
	}
	if _, err := os.Stat(stale); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("stale tmp file %s not removed: %v", stale, err)
	}
	if _, err := os.Stat(active); err != nil {
		t.Fatalf("active tmp file removed: %v", err)
	}
	if _, err := f.Write([]byte("x")); err != nil {
		t.Fatalf("active file handle unusable after cleanup: %v", err)
	}
}
