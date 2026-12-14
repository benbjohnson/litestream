//go:build unix

package main

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func findAlternateGID(t *testing.T, currentGID int) (int, bool) {
	t.Helper()
	groups, err := os.Getgroups()
	if err != nil {
		return 0, false
	}
	for _, g := range groups {
		if g != currentGID {
			return g, true
		}
	}
	return 0, false
}

func TestDoctorCommand_FixPreservesGroupOwnership(t *testing.T) {
	dir := isolateAWSEnv(t)
	t.Setenv("AWS_REGION", "us-east-1")

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">eu-west-1</LocationConstraint>`)
	}))
	defer server.Close()
	t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

	cfgPath := filepath.Join(dir, "litestream.yml")
	origYAML := "dbs:\n  - path: /tmp/app.db\n    replica:\n      url: s3://dr-bucket/app\n"
	if err := os.WriteFile(cfgPath, []byte(origYAML), 0o640); err != nil {
		t.Fatal(err)
	}
	// Explicitly chmod so the 0640 mode assertion holds even under umask 077.
	if err := os.Chmod(cfgPath, 0o640); err != nil {
		t.Fatal(err)
	}

	origInfo, err := os.Lstat(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	origUID, origGID, ok := getFileOwnership(origInfo)
	if !ok {
		t.Fatal("failed to read initial file ownership")
	}

	altGID, hasAlt := findAlternateGID(t, origGID)
	if !hasAlt {
		t.Skip("current user has only one group; skipping alternate-group ownership preservation test")
	}
	if err := os.Chown(cfgPath, -1, altGID); err != nil {
		t.Skipf("cannot chgrp test file to supplementary gid %d: %v", altGID, err)
	}

	var stdout, stderr bytes.Buffer
	if err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"}); err != nil {
		t.Fatalf("Run(-fix): %v", err)
	}

	afterInfo, err := os.Lstat(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	afterUID, afterGID, ok := getFileOwnership(afterInfo)
	if !ok {
		t.Fatal("failed to read post-fix file ownership")
	}
	if afterUID != origUID || afterGID != altGID {
		t.Errorf("post-fix ownership = (uid=%d, gid=%d), want (uid=%d, gid=%d)", afterUID, afterGID, origUID, altGID)
	}
	if afterInfo.Mode().Perm() != 0o640 {
		t.Errorf("post-fix mode = %o, want 0640", afterInfo.Mode().Perm())
	}
}

func TestDoctorCommand_ConcurrentOwnershipChangeAbortsFix(t *testing.T) {
	dir := isolateAWSEnv(t)
	t.Setenv("AWS_REGION", "us-east-1")

	cfgPath := filepath.Join(dir, "litestream.yml")
	origYAML := "dbs:\n  - path: /tmp/app.db\n    replica:\n      url: s3://dr-bucket/app\n"
	if err := os.WriteFile(cfgPath, []byte(origYAML), 0o640); err != nil {
		t.Fatal(err)
	}
	// Explicitly chmod so the 0640 mode assertion holds even under umask 077.
	if err := os.Chmod(cfgPath, 0o640); err != nil {
		t.Fatal(err)
	}
	origInfo, err := os.Lstat(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	_, origGID, ok := getFileOwnership(origInfo)
	if !ok {
		t.Fatal("failed to read initial file ownership")
	}
	altGID, hasAlt := findAlternateGID(t, origGID)
	if !hasAlt {
		t.Skip("current user has only one group; skipping concurrent ownership change test")
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = os.Chown(cfgPath, -1, altGID)
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">eu-west-1</LocationConstraint>`)
	}))
	defer server.Close()
	t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

	var stdout, stderr bytes.Buffer
	err = (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"})
	if err == nil || !strings.Contains(err.Error(), "ownership changed") {
		t.Fatalf("Run(-fix) error = %v, want ownership changed error", err)
	}
	// Original file content must remain intact and report should still be emitted.
	gotBytes, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotBytes) != origYAML {
		t.Errorf("config file was modified after ownership change abort:\n%s", string(gotBytes))
	}
	if !strings.Contains(stdout.String(), `"findings"`) {
		t.Errorf("expected JSON report on stdout even on ownership abort, got:\n%s", stdout.String())
	}
}

type fakeOwnedFileInfo struct {
	os.FileInfo
	uid uint32
	gid uint32
}

func (f fakeOwnedFileInfo) Sys() any {
	return &syscall.Stat_t{Uid: f.uid, Gid: f.gid}
}

func TestPreserveFileOwnership_RefusesWhenUnretainable(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as root; chown to arbitrary uid would succeed")
	}
	dir := t.TempDir()
	tmpPath := filepath.Join(dir, "tmp.yml")
	if err := os.WriteFile(tmpPath, []byte("dbs: []\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(tmpPath)
	if err != nil {
		t.Fatal(err)
	}
	// Request ownership by a different UID (root=0) while running unprivileged.
	fakeOrig := fakeOwnedFileInfo{FileInfo: info, uid: 0, gid: 0}
	if err := preserveFileOwnership(tmpPath, fakeOrig); err == nil {
		t.Fatal("expected preserveFileOwnership to fail when unable to retain target uid/gid")
	}
}
