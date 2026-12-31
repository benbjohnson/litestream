package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"

	"github.com/benbjohnson/litestream/internal/testingutil"
)

// skipWithoutSymlinks skips the test where symlinks can't be created due to
// missing privileges or filesystem support, as on Windows without Administrator
// rights or Developer Mode. Other I/O errors fail the test.
func skipWithoutSymlinks(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	err := os.Symlink(filepath.Join(dir, "target"), filepath.Join(dir, "link"))
	if err == nil {
		return
	}
	if isSymlinkUnsupportedErr(err) {
		t.Skipf("cannot create symlinks here: %v", err)
	}
	t.Fatalf("symlink probe failed: %v", err)
}

func isSymlinkUnsupportedErr(err error) bool {
	if errors.Is(err, os.ErrPermission) || errors.Is(err, errors.ErrUnsupported) {
		return true
	}
	if runtime.GOOS == "windows" {
		const (
			errInvalidFunction  = syscall.Errno(1)    // ERROR_INVALID_FUNCTION
			errNotSupported     = syscall.Errno(50)   // ERROR_NOT_SUPPORTED
			errPrivilegeNotHeld = syscall.Errno(1314) // ERROR_PRIVILEGE_NOT_HELD
		)
		return errors.Is(err, errInvalidFunction) || errors.Is(err, errNotSupported) || errors.Is(err, errPrivilegeNotHeld)
	}
	return false
}

func isolateAWSEnv(t *testing.T) string {
	t.Helper()
	for _, env := range os.Environ() {
		name, _, _ := strings.Cut(env, "=")
		if strings.HasPrefix(name, "AWS_") || name == "LITESTREAM_S3_ENDPOINT" || name == "LITESTREAM_CONFIG" ||
			name == "LITESTREAM_ACCESS_KEY_ID" || name == "LITESTREAM_SECRET_ACCESS_KEY" {
			t.Setenv(name, "")
		}
	}
	dir := t.TempDir()
	emptyConfig := filepath.Join(dir, "aws-config")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CONFIG_FILE", emptyConfig)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "aws-credentials"))
	t.Setenv("AWS_ACCESS_KEY_ID", "test-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	return dir
}

func TestDoctorCommand_StaticDiagnosis(t *testing.T) {
	dir := isolateAWSEnv(t)
	t.Setenv("AWS_REGION", "us-east-1")

	cfgPath := filepath.Join(dir, "litestream.yml")
	cfgYAML := `dbs:
  - path: /tmp/pinned.db
    replica:
      type: s3
      bucket: pinned-bucket
      region: eu-west-1

  - path: /tmp/unpinned.db
    replica:
      url: s3://unpinned-bucket/db

  - path: /tmp/custom.db
    replica:
      url: s3://r2-bucket/db?endpoint=https://acct.r2.cloudflarestorage.com

  - path: /tmp/local.db
    replica:
      type: file
      path: /tmp/replica
`
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
	if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
		t.Fatalf("DoctorCommand.Run(): %v", err)
	}

	var report DoctorReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal report: %v\noutput: %s", err, stdout.String())
	}
	if len(report.Findings) != 4 {
		t.Fatalf("findings count = %d, want 4", len(report.Findings))
	}

	if got := report.Findings[0]; got.Status != "ok" || got.EffectiveRegion != "eu-west-1" || got.RegionSource != "replica" {
		t.Errorf("finding[0] = %+v, want ok/eu-west-1/replica", got)
	}
	if got := report.Findings[1]; got.Status != "warn" || got.EffectiveRegion != "us-east-1" || got.RegionSource != "AWS_REGION" {
		t.Errorf("finding[1] = %+v, want warn/us-east-1/AWS_REGION", got)
	}
	if got := report.Findings[2]; got.Status != "ok" || got.EffectiveRegion != "us-east-1" || got.RegionSource != "custom-endpoint-default" {
		t.Errorf("finding[2] = %+v, want ok/us-east-1/custom-endpoint-default", got)
	}
	if got := report.Findings[3]; got.Status != "ok" || got.ReplicaType != "file" {
		t.Errorf("finding[3] = %+v, want ok/file", got)
	}
}

func TestDoctorCommand_GlobalRegionOverridesURLRegionWarning(t *testing.T) {
	dir := isolateAWSEnv(t)

	cfgPath := filepath.Join(dir, "litestream.yml")
	cfgYAML := `region: us-west-2
dbs:
  - path: /tmp/conflict.db
    replica:
      type: s3
      url: s3://conflict-bucket?region=eu-west-1
`
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
	if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
		t.Fatalf("DoctorCommand.Run(): %v", err)
	}

	var report DoctorReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal report: %v", err)
	}
	if len(report.Findings) != 1 {
		t.Fatalf("findings count = %d, want 1", len(report.Findings))
	}
	f := report.Findings[0]
	if f.Status != "warn" || f.EffectiveRegion != "us-west-2" || f.RegionSource != "global" {
		t.Errorf("finding = %+v, want warn/us-west-2/global", f)
	}
	if !strings.Contains(f.Message, "overrides URL region") {
		t.Errorf("message = %q, want mention of URL region override", f.Message)
	}
}

func TestDoctorCommand_CheckS3AndFix(t *testing.T) {
	dir := isolateAWSEnv(t)
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("MY_SECRET", "super-secret")

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		if r.URL.Query().Has("location") {
			fmt.Fprint(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">eu-west-1</LocationConstraint>`)
			return
		}
		if r.URL.Query().Get("list-type") == "2" {
			fmt.Fprint(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>dr-bucket</Name><KeyCount>0</KeyCount><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>`)
			return
		}
		t.Errorf("unexpected request: %s %s", r.Method, r.URL)
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()
	t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

	cfgPath := filepath.Join(dir, "litestream.yml")
	cfgYAML := `# Production backup config
dbs:
  - path: /tmp/app.db
    replica:
      # Cross-region DR bucket
      url: s3://dr-bucket/app
      secret-access-key: $MY_SECRET
`
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. -check-s3 detects the mismatch and returns an error.
	var stdout, stderr bytes.Buffer
	cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
	err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-check-s3", "-json"})
	if err == nil {
		t.Fatal("expected error for cross-region mismatch with -check-s3")
	}
	var checkReport DoctorReport
	if err := json.Unmarshal(stdout.Bytes(), &checkReport); err != nil {
		t.Fatalf("unmarshal check report: %v", err)
	}
	if len(checkReport.Findings) != 1 || checkReport.Findings[0].Status != "error" || checkReport.Findings[0].BucketRegion != "eu-west-1" {
		t.Fatalf("unexpected check findings: %+v", checkReport.Findings)
	}

	// 2. -fix pins region: eu-west-1 in place while preserving comments and $MY_SECRET.
	stdout.Reset()
	stderr.Reset()
	if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"}); err != nil {
		t.Fatalf("DoctorCommand.Run(-fix): %v", err)
	}
	var fixReport DoctorReport
	if err := json.Unmarshal(stdout.Bytes(), &fixReport); err != nil {
		t.Fatalf("unmarshal fix report: %v", err)
	}
	if !fixReport.Fixed || len(fixReport.Findings) != 1 || !fixReport.Findings[0].Fixed || fixReport.Findings[0].Status != "ok" {
		t.Fatalf("unexpected fix report: %+v", fixReport)
	}

	updatedBytes, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	updated := string(updatedBytes)
	if !strings.Contains(updated, "# Production backup config") || !strings.Contains(updated, "# Cross-region DR bucket") {
		t.Errorf("updated config lost comments:\n%s", updated)
	}
	if !strings.Contains(updated, "$MY_SECRET") {
		t.Errorf("updated config expanded $MY_SECRET instead of preserving placeholder:\n%s", updated)
	}
	if !strings.Contains(updated, "region: eu-west-1") {
		t.Errorf("updated config missing region: eu-west-1:\n%s", updated)
	}

	// 3. Re-running -check-s3 now passes cleanly with status ok.
	stdout.Reset()
	stderr.Reset()
	if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-check-s3", "-json"}); err != nil {
		t.Fatalf("DoctorCommand.Run(-check-s3 after -fix): %v", err)
	}
	var afterReport DoctorReport
	if err := json.Unmarshal(stdout.Bytes(), &afterReport); err != nil {
		t.Fatalf("unmarshal after report: %v", err)
	}
	if len(afterReport.Findings) != 1 || afterReport.Findings[0].Status != "ok" || afterReport.Findings[0].RegionSource != "replica" {
		t.Fatalf("unexpected after-fix findings: %+v", afterReport.Findings)
	}
}

func TestDoctorCommand_FixRejectsStdin(t *testing.T) {
	isolateAWSEnv(t)
	var stdout, stderr bytes.Buffer
	cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
	err := cmd.Run(t.Context(), []string{"-config", "-", "-fix"})
	if err == nil || !strings.Contains(err.Error(), "stdin") {
		t.Fatalf("expected stdin error with -fix, got %v", err)
	}
}

func TestDoctorCommand_StdinMatchesFile(t *testing.T) {
	dir := isolateAWSEnv(t)
	t.Setenv("AWS_REGION", "us-east-1")

	cfgYAML := `region: us-west-2
dbs:
  - path: /tmp/pinned.db
    replica:
      type: s3
      bucket: pinned-bucket
      region: eu-west-1

  - path: /tmp/global-conflict.db
    replica:
      type: s3
      url: s3://conflict-bucket?region=eu-west-1
`
	cfgPath := filepath.Join(dir, "litestream.yml")
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	var fileOut, stdinOut, stderr bytes.Buffer
	if err := (&DoctorCommand{stdout: &fileOut, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
		t.Fatalf("file run: %v", err)
	}
	if err := (&DoctorCommand{stdin: strings.NewReader(cfgYAML), stdout: &stdinOut, stderr: &stderr}).Run(t.Context(), []string{"-config", "-", "-json"}); err != nil {
		t.Fatalf("stdin run: %v", err)
	}

	var fileReport, stdinReport DoctorReport
	if err := json.Unmarshal(fileOut.Bytes(), &fileReport); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(stdinOut.Bytes(), &stdinReport); err != nil {
		t.Fatal(err)
	}
	if len(fileReport.Findings) != len(stdinReport.Findings) || len(fileReport.Findings) != 2 {
		t.Fatalf("findings mismatch: file=%+v stdin=%+v", fileReport.Findings, stdinReport.Findings)
	}
	for i := range fileReport.Findings {
		if fileReport.Findings[i] != stdinReport.Findings[i] {
			t.Errorf("finding[%d] mismatch:\n  file:  %+v\n  stdin: %+v", i, fileReport.Findings[i], stdinReport.Findings[i])
		}
	}

	// Unpinned stdin config must not suggest "-config - -fix".
	unpinnedYAML := `dbs:
  - path: /tmp/unpinned.db
    replica:
      url: s3://unpinned-bucket/db
`
	stdinOut.Reset()
	if err := (&DoctorCommand{stdin: strings.NewReader(unpinnedYAML), stdout: &stdinOut, stderr: &stderr}).Run(t.Context(), []string{"-config", "-", "-json"}); err != nil {
		t.Fatalf("unpinned stdin run: %v", err)
	}
	if strings.Contains(stdinOut.String(), "-config - -fix") {
		t.Errorf("stdin suggestion must not recommend -config - -fix:\n%s", stdinOut.String())
	}
}

func TestDoctorCommand_FixSafetyGuards(t *testing.T) {
	newMockLocationServer := func(t *testing.T, onLookup func()) *httptest.Server {
		t.Helper()
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if onLookup != nil {
				onLookup()
			}
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">eu-west-1</LocationConstraint>`)
		}))
	}

	for _, tc := range []struct {
		name    string
		yaml    string
		envKey  string
		envVal  string
		wantErr string
	}{
		{
			name: "MultiDocumentYAMLRejected",
			yaml: `dbs:
  - path: /tmp/app.db
    replica:
      url: s3://dr-bucket/app
---
extra: keep-me
`,
			wantErr: "multi-document",
		},
		{
			name: "AliasedReplicaRejected",
			yaml: `x-s3: &shared
  url: s3://dr-bucket/app
dbs:
  - path: /tmp/app.db
    replica: *shared
`,
			wantErr: "non-mapping replica",
		},
		{
			name: "AnchoredRegionRejected",
			yaml: `dbs:
  - path: /tmp/app.db
    replica:
      type: s3
      bucket: dr-bucket
      region: &reg us-east-1
  - path: /tmp/other.db
    replica:
      type: s3
      bucket: other-bucket
      endpoint: https://acct.r2.cloudflarestorage.com
      region: *reg
`,
			wantErr: "anchored region",
		},
		{
			name: "TemplatedRegionRejected",
			yaml: `dbs:
  - path: /tmp/app.db
    replica:
      type: s3
      bucket: dr-bucket
      region: $CUSTOM_REGION
`,
			envKey:  "CUSTOM_REGION",
			envVal:  "us-east-1",
			wantErr: "templated region",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := isolateAWSEnv(t)
			t.Setenv("AWS_REGION", "us-east-1")
			if tc.envKey != "" {
				t.Setenv(tc.envKey, tc.envVal)
			}
			server := newMockLocationServer(t, nil)
			defer server.Close()
			t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

			cfgPath := filepath.Join(dir, "litestream.yml")
			if err := os.WriteFile(cfgPath, []byte(tc.yaml), 0o600); err != nil {
				t.Fatal(err)
			}

			var stdout, stderr bytes.Buffer
			err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"})
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Run(-fix) error = %v, want substring %q", err, tc.wantErr)
			}
			// Original file must remain byte-for-byte intact.
			gotBytes, err := os.ReadFile(cfgPath)
			if err != nil {
				t.Fatal(err)
			}
			if string(gotBytes) != tc.yaml {
				t.Errorf("config file was modified on rejected -fix:\ngot:\n%s\nwant:\n%s", string(gotBytes), tc.yaml)
			}
		})
	}

	t.Run("SymlinkConfigRejected", func(t *testing.T) {
		skipWithoutSymlinks(t)
		dir := isolateAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")
		targetPath := filepath.Join(dir, "real.yml")
		linkPath := filepath.Join(dir, "link.yml")
		if err := os.WriteFile(targetPath, []byte("dbs:\n  - path: /tmp/app.db\n    replica:\n      url: s3://dr-bucket/app\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(targetPath, linkPath); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", linkPath, "-fix"})
		if err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("Run(-fix) on symlink error = %v, want symlink error", err)
		}
		info, err := os.Lstat(linkPath)
		if err != nil || info.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("symlink was not preserved: info=%v err=%v", info, err)
		}
	})

	t.Run("ConcurrentEditAbortsFix", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")
		cfgPath := filepath.Join(dir, "litestream.yml")
		origYAML := "dbs:\n  - path: /tmp/app.db\n    replica:\n      url: s3://dr-bucket/app\n"
		concurrentYAML := "dbs:\n  - path: /tmp/app.db\n    replica:\n      url: s3://other-bucket/app\n"
		if err := os.WriteFile(cfgPath, []byte(origYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		server := newMockLocationServer(t, func() {
			_ = os.WriteFile(cfgPath, []byte(concurrentYAML), 0o600)
		})
		defer server.Close()
		t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

		var stdout, stderr bytes.Buffer
		err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-fix"})
		if err == nil || !strings.Contains(err.Error(), "changed during doctor run") {
			t.Fatalf("Run(-fix) error = %v, want concurrent edit error", err)
		}
		gotBytes, err := os.ReadFile(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		if string(gotBytes) != concurrentYAML {
			t.Errorf("concurrent edit was overwritten:\ngot:\n%s\nwant:\n%s", string(gotBytes), concurrentYAML)
		}
	})

	t.Run("ConcurrentSymlinkSwapAbortsFix", func(t *testing.T) {
		skipWithoutSymlinks(t)
		dir := isolateAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")
		cfgPath := filepath.Join(dir, "litestream.yml")
		movedPath := filepath.Join(dir, "moved.yml")
		origYAML := "dbs:\n  - path: /tmp/app.db\n    replica:\n      url: s3://dr-bucket/app\n"
		if err := os.WriteFile(cfgPath, []byte(origYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		server := newMockLocationServer(t, func() {
			_ = os.Rename(cfgPath, movedPath)
			_ = os.Symlink(movedPath, cfgPath)
		})
		defer server.Close()
		t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

		var stdout, stderr bytes.Buffer
		err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-fix"})
		if err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("Run(-fix) error = %v, want symlink abort error", err)
		}
		info, err := os.Lstat(cfgPath)
		if err != nil || info.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("symlink was overwritten: info=%v err=%v", info, err)
		}
	})

	t.Run("ConcurrentChmodAbortsFix", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")
		cfgPath := filepath.Join(dir, "litestream.yml")
		origYAML := "dbs:\n  - path: /tmp/app.db\n    replica:\n      url: s3://dr-bucket/app\n"
		if err := os.WriteFile(cfgPath, []byte(origYAML), 0o640); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(cfgPath, 0o640); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(cfgPath, 0o600) })

		server := newMockLocationServer(t, func() {
			_ = os.Chmod(cfgPath, 0o400)
		})
		defer server.Close()
		t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

		var stdout, stderr bytes.Buffer
		err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-fix"})
		if err == nil || !strings.Contains(err.Error(), "permissions changed") {
			t.Fatalf("Run(-fix) error = %v, want permissions changed error", err)
		}
		info, err := os.Lstat(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm()&0o200 != 0 {
			t.Errorf("mode = %o, want read-only mode preserved", info.Mode().Perm())
		}
	})
}

func TestDoctorCommand_InvalidShapesAndEmptyConfig(t *testing.T) {
	t.Run("EmptyConfigReturnsEmptyArray", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		cfgPath := filepath.Join(dir, "empty.yml")
		if err := os.WriteFile(cfgPath, []byte("dbs: []\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		var stdout, stderr bytes.Buffer
		if err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
			t.Fatalf("Run(): %v", err)
		}
		if !strings.Contains(stdout.String(), `"findings": []`) {
			t.Errorf("expected empty findings array, got:\n%s", stdout.String())
		}
	})

	t.Run("InvalidReplicaURLReportsError", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		cfgPath := filepath.Join(dir, "bad-url.yml")
		if err := os.WriteFile(cfgPath, []byte("dbs:\n  - path: /tmp/app.db\n    replica:\n      url: s3://wrong%zz\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		var stdout, stderr bytes.Buffer
		err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-json"})
		if err == nil {
			t.Fatal("expected error for malformed replica URL")
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if len(report.Findings) != 1 || report.Findings[0].Status != "error" {
			t.Fatalf("unexpected findings: %+v", report.Findings)
		}
	})

	t.Run("MultipleReplicasAndMissingReplicaReportErrors", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		cfgPath := filepath.Join(dir, "shapes.yml")
		cfgYAML := `dbs:
  - path: /tmp/missing.db
  - path: /tmp/both.db
    replica:
      url: s3://b1/p
    replicas:
      - url: s3://b2/p
  - path: /tmp/multi.db
    replicas:
      - url: s3://b1/p
      - url: s3://b2/p
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}
		var stdout, stderr bytes.Buffer
		err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-json"})
		if err == nil {
			t.Fatal("expected error for invalid replica shapes")
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if len(report.Findings) != 3 {
			t.Fatalf("findings count = %d, want 3", len(report.Findings))
		}
		for i, f := range report.Findings {
			if f.Status != "error" {
				t.Errorf("finding[%d] = %+v, want status=error", i, f)
			}
		}
	})
}

func TestDoctorCommand_FixPreservesEscapedDollarPaths(t *testing.T) {
	dir := isolateAWSEnv(t)
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("SUFFIX", "expanded")
	t.Setenv("MY_SECRET", "top-secret")
	// UNSET_VAR intentionally unset.

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">eu-west-1</LocationConstraint>`)
	}))
	defer server.Close()
	t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

	for _, tc := range []struct {
		name string
		yaml string
	}{
		{
			name: "FlowMappingWithHexAndUnicodeDollarEscapes",
			yaml: "dbs: [{path: \"/a-\\x24SUFFIX.db\", replica: {url: \"s3://bucket-a/archive/\\x24SUFFIX\", secret-access-key: $MY_SECRET}}, {path: \"/b-\\u0024SUFFIX.db\", replica: {url: \"s3://bucket-b/archive/\\u0024UNSET_VAR\"}}]\n",
		},
		{
			name: "BlockMappingWithEscapedDollarAndPlaceholders",
			yaml: "dbs:\n  - path: \"/a-\\x24SUFFIX.db\"\n    replica:\n      url: \"s3://bucket-a/archive/\\x24SUFFIX\"\n      secret-access-key: $MY_SECRET\n  - path: \"/b-\\u0024SUFFIX.db\"\n    replica:\n      url: \"s3://bucket-b/archive/\\u0024UNSET_VAR\"\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfgPath := filepath.Join(dir, tc.name+".yml")
			if err := os.WriteFile(cfgPath, []byte(tc.yaml), 0o640); err != nil {
				t.Fatal(err)
			}

			beforeCfg, err := ParseConfigNoLog(strings.NewReader(tc.yaml), true)
			if err != nil {
				t.Fatalf("ParseConfigNoLog(before): %v", err)
			}

			var stdout, stderr bytes.Buffer
			if err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"}); err != nil {
				t.Fatalf("Run(-fix): %v", err)
			}

			updatedBytes, err := os.ReadFile(cfgPath)
			if err != nil {
				t.Fatal(err)
			}
			updated := string(updatedBytes)
			if !strings.Contains(updated, `\x24SUFFIX`) || !strings.Contains(updated, `\u0024SUFFIX`) || !strings.Contains(updated, `\u0024UNSET_VAR`) {
				t.Errorf("escaped dollar literals were rewritten:\n%s", updated)
			}
			if !strings.Contains(updated, "$MY_SECRET") {
				t.Errorf("$MY_SECRET placeholder was not preserved:\n%s", updated)
			}

			// Verify parsed semantics match under current environment.
			afterCfg, err := ParseConfigNoLog(bytes.NewReader(updatedBytes), true)
			if err != nil {
				t.Fatalf("ParseConfigNoLog(after): %v", err)
			}
			for i := range beforeCfg.DBs {
				if afterCfg.DBs[i].Path != beforeCfg.DBs[i].Path {
					t.Errorf("db[%d].Path = %q, want %q", i, afterCfg.DBs[i].Path, beforeCfg.DBs[i].Path)
				}
				beforeClient, err := NewS3ReplicaClientFromConfig(beforeCfg.DBs[i].Replica, nil)
				if err != nil {
					t.Fatal(err)
				}
				afterClient, err := NewS3ReplicaClientFromConfig(afterCfg.DBs[i].Replica, nil)
				if err != nil {
					t.Fatal(err)
				}
				if afterClient.Path != beforeClient.Path {
					t.Errorf("db[%d] client.Path = %q, want %q", i, afterClient.Path, beforeClient.Path)
				}
				if afterClient.Region != "eu-west-1" {
					t.Errorf("db[%d] client.Region = %q, want eu-west-1", i, afterClient.Region)
				}
			}

			// Reload under a second environment (changing SUFFIX and setting UNSET_VAR)
			// and verify literal paths still never expand.
			t.Setenv("SUFFIX", "changed-in-second-env")
			t.Setenv("UNSET_VAR", "now-set")
			reloadCfg, err := ParseConfigNoLog(bytes.NewReader(updatedBytes), true)
			if err != nil {
				t.Fatalf("ParseConfigNoLog(reload): %v", err)
			}
			if want := testingutil.AbsPath(t, "/a-$SUFFIX.db"); reloadCfg.DBs[0].Path != want {
				t.Errorf("reload db[0].Path = %q, want %q", reloadCfg.DBs[0].Path, want)
			}
			c0, err := NewS3ReplicaClientFromConfig(reloadCfg.DBs[0].Replica, nil)
			if err != nil {
				t.Fatal(err)
			}
			if c0.Path != "archive/$SUFFIX" {
				t.Errorf("reload db[0] client.Path = %q, want archive/$SUFFIX", c0.Path)
			}
			c1, err := NewS3ReplicaClientFromConfig(reloadCfg.DBs[1].Replica, nil)
			if err != nil {
				t.Fatal(err)
			}
			if c1.Path != "archive/$UNSET_VAR" {
				t.Errorf("reload db[1] client.Path = %q, want archive/$UNSET_VAR", c1.Path)
			}

			// Second -fix must be a no-op leaving bytes untouched.
			stdout.Reset()
			stderr.Reset()
			if err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"}); err != nil {
				t.Fatalf("second Run(-fix): %v", err)
			}
			var secondReport DoctorReport
			if err := json.Unmarshal(stdout.Bytes(), &secondReport); err != nil {
				t.Fatal(err)
			}
			if secondReport.Fixed {
				t.Errorf("second -fix unexpectedly rewrote config: %+v", secondReport)
			}
			secondBytes, err := os.ReadFile(cfgPath)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(secondBytes, updatedBytes) {
				t.Errorf("second -fix modified file bytes")
			}
		})
	}
}

func TestDoctorCommand_ARNsDirectoryBucketsAndMRAPs(t *testing.T) {
	t.Run("RegionalARNAloneSkipsLiveLookup", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")

		var requests int
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests++
			w.WriteHeader(http.StatusInternalServerError)
		}))
		defer server.Close()
		t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

		cfgPath := filepath.Join(dir, "arn.yml")
		cfgYAML := `dbs:
  - path: /tmp/ap.db
    replica:
      url: s3://arn:aws:s3:eu-west-1:123456789012:accesspoint/my-ap/db
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		if err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-check-s3", "-json"}); err != nil {
			t.Fatalf("Run(-check-s3): %v", err)
		}
		if requests != 0 {
			t.Errorf("requests = %d, want 0 (live lookup skipped for ARN)", requests)
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if len(report.Findings) != 1 {
			t.Fatalf("findings = %+v", report.Findings)
		}
		f := report.Findings[0]
		if f.Status != "ok" || f.EffectiveRegion != "eu-west-1" || f.BucketRegion != "" || f.ListAccess != "skipped" {
			t.Errorf("finding = %+v, want ok/eu-west-1 with empty BucketRegion and ListAccess=skipped", f)
		}
		if !strings.Contains(f.Message, "skipped") {
			t.Errorf("message = %q, want mention of skipped live lookup", f.Message)
		}
	})

	t.Run("RegionalARNAlongsideFixableBucketAndSpecialBuckets", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")

		var requests int
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests++
			if !strings.Contains(r.URL.Path, "ordinary-bucket") {
				t.Errorf("unexpected request for non-ordinary bucket: %s %s", r.Method, r.URL)
			}
			w.Header().Set("Content-Type", "application/xml")
			if r.URL.Query().Get("list-type") == "2" {
				fmt.Fprint(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>ordinary-bucket</Name><KeyCount>0</KeyCount><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>`)
				return
			}
			fmt.Fprint(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">eu-west-1</LocationConstraint>`)
		}))
		defer server.Close()
		t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

		cfgPath := filepath.Join(dir, "mixed-special.yml")
		cfgYAML := `dbs:
  - path: /tmp/ap-url.db
    replica:
      url: s3://arn:aws:s3:eu-west-1:123456789012:accesspoint/my-ap/db
  - path: /tmp/ap-bucket.db
    replica:
      type: s3
      bucket: arn:aws:s3:eu-west-1:123456789012:accesspoint/my-ap
      region: eu-west-1
  - path: /tmp/dir-bucket.db
    replica:
      type: s3
      bucket: fast-bucket--use1-az4--x-s3
      region: us-east-1
  - path: /tmp/mrap-url.db
    replica:
      url: s3://arn:aws:s3::123456789012:accesspoint/mfzwi23gnjvgw.mrap/db
  - path: /tmp/mrap-bucket.db
    replica:
      type: s3
      bucket: arn:aws:s3::123456789012:accesspoint/mfzwi23gnjvgw.mrap
  - path: /tmp/ordinary.db
    replica:
      url: s3://ordinary-bucket/db
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		if err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"}); err != nil {
			t.Fatalf("Run(-fix): %v\nstdout: %s", err, stdout.String())
		}
		if requests != 3 {
			t.Errorf("requests = %d, want 3 (only ordinary bucket queried for GetBucketLocation + effective/target ListObjectsV2)", requests)
		}

		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if !report.Fixed || len(report.Findings) != 6 {
			t.Fatalf("unexpected report: %+v", report)
		}
		// Special targets must not claim live verification or be fixed with a made-up region.
		for i := 0; i < 5; i++ {
			f := report.Findings[i]
			if f.BucketRegion != "" {
				t.Errorf("finding[%d].BucketRegion = %q, want empty", i, f.BucketRegion)
			}
			if f.ListAccess != "skipped" {
				t.Errorf("finding[%d].ListAccess = %q, want skipped", i, f.ListAccess)
			}
			if f.Fixed {
				t.Errorf("finding[%d].Fixed = true, want false", i)
			}
		}
		// Ordinary bucket must be pinned.
		if f := report.Findings[5]; !f.Fixed || f.Status != "ok" || f.EffectiveRegion != "eu-west-1" || f.BucketRegion != "eu-west-1" {
			t.Errorf("finding[5] = %+v, want fixed ok/eu-west-1", f)
		}
	})
}

func TestDoctorCommand_StaticCredsBypassWebIdentityInMixedConfig(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml string
	}{
		{
			name: "StaticOnlySucceeds",
			yaml: `dbs:
  - path: /tmp/static.db
    replica:
      type: s3
      bucket: my-bucket
      access-key-id: static-key
      secret-access-key: static-secret
`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := isolateAWSEnv(t)
			t.Setenv("AWS_ACCESS_KEY_ID", "")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "")
			tokenFile := filepath.Join(dir, "token")
			if err := os.WriteFile(tokenFile, []byte("jwt"), 0o600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("AWS_REGION", "us-west-2")
			t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", tokenFile)
			// AWS_ROLE_ARN intentionally unset.

			cfgPath := filepath.Join(dir, "litestream.yml")
			if err := os.WriteFile(cfgPath, []byte(tc.yaml), 0o600); err != nil {
				t.Fatal(err)
			}

			var stdout, stderr bytes.Buffer
			if err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
				t.Fatalf("Run(): %v\nstdout: %s", err, stdout.String())
			}
			var report DoctorReport
			if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
				t.Fatal(err)
			}
			if len(report.Findings) != 1 || report.Findings[0].Status != "warn" || report.Findings[0].EffectiveRegion != "us-west-2" || report.Findings[0].RegionSource != "AWS_REGION" {
				t.Fatalf("unexpected findings: %+v", report.Findings)
			}
		})
	}

	// Mixed credential sources in both orders: static-cred DB succeeds while
	// ambient-cred DB reports the SDK error, regardless of DB order.
	for _, tc := range []struct {
		name       string
		yaml       string
		staticIdx  int
		ambientIdx int
	}{
		{
			name: "StaticFirstThenAmbient",
			yaml: `dbs:
  - path: /tmp/static.db
    replica:
      type: s3
      bucket: b1
      access-key-id: k1
      secret-access-key: s1
  - path: /tmp/ambient.db
    replica:
      type: s3
      bucket: b2
`,
			staticIdx:  0,
			ambientIdx: 1,
		},
		{
			name: "AmbientFirstThenStatic",
			yaml: `dbs:
  - path: /tmp/ambient.db
    replica:
      type: s3
      bucket: b2
  - path: /tmp/static.db
    replica:
      type: s3
      bucket: b1
      access-key-id: k1
      secret-access-key: s1
`,
			staticIdx:  1,
			ambientIdx: 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := isolateAWSEnv(t)
			t.Setenv("AWS_ACCESS_KEY_ID", "")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "")
			tokenFile := filepath.Join(dir, "token")
			if err := os.WriteFile(tokenFile, []byte("jwt"), 0o600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("AWS_REGION", "us-west-2")
			t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", tokenFile)

			cfgPath := filepath.Join(dir, "litestream.yml")
			if err := os.WriteFile(cfgPath, []byte(tc.yaml), 0o600); err != nil {
				t.Fatal(err)
			}

			var stdout, stderr bytes.Buffer
			err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-json"})
			if err == nil {
				t.Fatal("expected error for ambient DB with missing AWS_ROLE_ARN")
			}
			var report DoctorReport
			if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
				t.Fatal(err)
			}
			if got := report.Findings[tc.staticIdx]; got.Status != "warn" || got.EffectiveRegion != "us-west-2" {
				t.Errorf("static finding = %+v, want warn/us-west-2", got)
			}
			if got := report.Findings[tc.ambientIdx]; got.Status != "error" {
				t.Errorf("ambient finding = %+v, want error", got)
			}
		})
	}
}

func TestDoctorCommand_LegacyReplicasPartialFailureAndCustomEndpoints(t *testing.T) {
	t.Run("LegacyPluralReplicasBlockAndFlowWithCommentsAndDoubleFix", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")

		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">eu-west-1</LocationConstraint>`)
		}))
		defer server.Close()
		t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

		cfgPath := filepath.Join(dir, "legacy.yml")
		cfgYAML := `# Legacy plural replicas config
dbs:
  - path: /tmp/block.db
    replicas:
      # Block-style legacy replica
      - url: s3://legacy-block/db
  - path: /tmp/flow.db
    replicas: [{url: s3://legacy-flow/db}]
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o640); err != nil {
			t.Fatal(err)
		}
		origInfo, err := os.Lstat(cfgPath)
		if err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"}); err != nil {
			t.Fatalf("first Run(-fix): %v", err)
		}

		firstBytes, err := os.ReadFile(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		firstInfo, err := os.Lstat(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		if firstInfo.Mode().Perm() != origInfo.Mode().Perm() {
			t.Errorf("mode = %o, want %o preserved", firstInfo.Mode().Perm(), origInfo.Mode().Perm())
		}
		if !strings.Contains(string(firstBytes), "# Legacy plural replicas config") || !strings.Contains(string(firstBytes), "# Block-style legacy replica") {
			t.Errorf("comments lost:\n%s", string(firstBytes))
		}

		// Idempotent double -fix leaves inode and bytes untouched.
		stdout.Reset()
		stderr.Reset()
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"}); err != nil {
			t.Fatalf("second Run(-fix): %v", err)
		}
		var secondReport DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &secondReport); err != nil {
			t.Fatal(err)
		}
		if secondReport.Fixed {
			t.Errorf("second -fix set Fixed=true")
		}
		secondInfo, err := os.Lstat(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		if !os.SameFile(firstInfo, secondInfo) {
			t.Errorf("second -fix replaced file inode")
		}
	})

	t.Run("MixedPartialFailure403SCPAbortsFixAtomically", func(t *testing.T) {
		for _, reverse := range []bool{false, true} {
			name := "FixableThenDenied"
			if reverse {
				name = "DeniedThenFixable"
			}
			t.Run(name, func(t *testing.T) {
				dir := isolateAWSEnv(t)
				t.Setenv("AWS_REGION", "us-east-1")

				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if strings.Contains(r.URL.Path, "denied-bucket") {
						w.WriteHeader(http.StatusForbidden)
						fmt.Fprint(w, `<Error><Code>AccessDenied</Code><Message>denied by SCP</Message></Error>`)
						return
					}
					w.Header().Set("Content-Type", "application/xml")
					fmt.Fprint(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">eu-west-1</LocationConstraint>`)
				}))
				defer server.Close()
				t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

				var cfgYAML string
				if !reverse {
					cfgYAML = "dbs:\n  - path: /tmp/ok.db\n    replica:\n      url: s3://fixable-bucket/db\n  - path: /tmp/denied.db\n    replica:\n      url: s3://denied-bucket/db\n"
				} else {
					cfgYAML = "dbs:\n  - path: /tmp/denied.db\n    replica:\n      url: s3://denied-bucket/db\n  - path: /tmp/ok.db\n    replica:\n      url: s3://fixable-bucket/db\n"
				}
				cfgPath := filepath.Join(dir, "partial.yml")
				if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
					t.Fatal(err)
				}

				var stdout, stderr bytes.Buffer
				err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"})
				if err == nil {
					t.Fatal("expected error when one bucket returns 403 AccessDenied")
				}
				gotBytes, err := os.ReadFile(cfgPath)
				if err != nil {
					t.Fatal(err)
				}
				if string(gotBytes) != cfgYAML {
					t.Errorf("config file was modified despite partial failure:\n%s", string(gotBytes))
				}
				var report DoctorReport
				if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
					t.Fatalf("unmarshal report: %v\nstdout: %s", err, stdout.String())
				}
				if report.Fixed || len(report.Findings) != 2 {
					t.Fatalf("unexpected report: %+v", report)
				}
				for _, f := range report.Findings {
					if f.Bucket == "denied-bucket" && f.Suggestion != "" {
						t.Errorf("denied finding kept stale suggestion %q", f.Suggestion)
					}
				}
			})
		}
	})

	t.Run("CustomEndpointsSkipLookupAndNeonOverrideNoFalseWarning", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		var requests int
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests++
			w.WriteHeader(http.StatusInternalServerError)
		}))
		defer server.Close()
		t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

		cfgPath := filepath.Join(dir, "endpoints.yml")
		cfgYAML := `region: us-west-2
dbs:
  - path: /tmp/r2.db
    replica:
      type: s3
      bucket: r2-bucket
      endpoint: https://acct.r2.cloudflarestorage.com
  - path: /tmp/minio.db
    replica:
      url: s3://minio-bucket.localhost:9000/db
  - path: /tmp/tigris.db
    replica:
      type: s3
      bucket: tigris-bucket
      endpoint: https://fly.storage.tigris.dev
  - path: /tmp/b2.db
    replica:
      url: s3://b2-bucket.s3.us-west-004.backblazeb2.com/db
      region: us-west-004
  - path: /tmp/neon-override.db
    replica:
      url: s3://bucket-a.br-abc.storage.c-1.eu-west-1.aws.neon.tech/db
      endpoint: https://custom.example.com
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		if err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-check-s3", "-json"}); err != nil {
			t.Fatalf("Run(-check-s3): %v", err)
		}
		if requests != 0 {
			t.Errorf("requests = %d, want 0 (all custom endpoints skip lookup)", requests)
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		// All custom endpoints report list_access=skipped under -check-s3.
		for i, f := range report.Findings {
			if f.ListAccess != "skipped" {
				t.Errorf("finding[%d].ListAccess = %q, want skipped", i, f.ListAccess)
			}
		}
		// Neon override must not emit false inherited-conflict warning.
		if f := report.Findings[4]; f.Status != "ok" {
			t.Errorf("neon-override finding = %+v, want status=ok", f)
		}
	})

	t.Run("DuplicateRegionKeyRejectedWithJSONOutput", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")

		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">eu-west-1</LocationConstraint>`)
		}))
		defer server.Close()
		t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

		cfgPath := filepath.Join(dir, "dup.yml")
		cfgYAML := "dbs:\n  - path: /tmp/app.db\n    replica:\n      type: s3\n      bucket: dr-bucket\n      region: us-east-1\n      region: us-west-2\n"
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"})
		if err == nil || !strings.Contains(err.Error(), "duplicate") {
			t.Fatalf("Run(-fix) error = %v, want duplicate key error", err)
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatalf("expected valid JSON report on stdout even when -fix fails: %v\nstdout: %s", err, stdout.String())
		}
		if report.Fixed {
			t.Errorf("report.Fixed = true, want false")
		}
	})
}

func TestDoctorCommand_FixYAMLTrickySyntaxEdgeCases(t *testing.T) {
	dir := isolateAWSEnv(t)
	t.Setenv("AWS_REGION", "us-east-1")

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">eu-west-1</LocationConstraint>`)
	}))
	defer server.Close()
	t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

	for _, tc := range []struct {
		name           string
		yaml           string
		wantSubstrings []string
	}{
		{
			name:           "MultibyteFlowInsert",
			yaml:           "dbs: [{path: /café.db, replica: {url: \"s3://bucket-a/db\"}}]\n",
			wantSubstrings: []string{"/café.db", `"s3://bucket-a/db"`, "region: eu-west-1"},
		},
		{
			name:           "LeadingBOMAndMultibytePlainRegionReplace",
			yaml:           "\xef\xbb\xbfdbs: [{path: /café.db, replica: {url: \"s3://bucket-a/café/db\", region: us-east-1}}]\n",
			wantSubstrings: []string{"\xef\xbb\xbfdbs:", "/café.db", `"s3://bucket-a/café/db"`, "region: eu-west-1"},
		},
		{
			name: "LiteralStripBlockScalar",
			yaml: `dbs:
  - path: /a.db
    replica:
      url: |-
        s3://bucket-a/db
`,
			wantSubstrings: []string{"url: |-\n        s3://bucket-a/db", "region: eu-west-1"},
		},
		{
			name: "FoldedStripBlockScalarCompactLegacyList",
			yaml: `dbs:
  - path: /a.db
    replicas:
      - url: >-
          s3://bucket-a/db
`,
			wantSubstrings: []string{"url: >-\n          s3://bucket-a/db", "region: eu-west-1"},
		},
		{
			name: "FlowTrailingCommaHiddenByComment",
			yaml: `dbs:
  - path: /a.db
    replica: {url: "s3://bucket-a/db", # keep
    }
`,
			wantSubstrings: []string{`"s3://bucket-a/db", # keep`, "region: eu-west-1"},
		},
		{
			name:           "FlowPlainURLWithApostrophe",
			yaml:           "dbs: [{path: /a.db, replica: {url: s3://bucket-a/o'connor}}]\n",
			wantSubstrings: []string{"s3://bucket-a/o'connor", "region: eu-west-1"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfgPath := filepath.Join(dir, tc.name+".yml")
			if err := os.WriteFile(cfgPath, []byte(tc.yaml), 0o600); err != nil {
				t.Fatal(err)
			}

			var stdout, stderr bytes.Buffer
			cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
			if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"}); err != nil {
				t.Fatalf("first Run(-fix): %v\nstdout: %s", err, stdout.String())
			}

			var firstReport DoctorReport
			if err := json.Unmarshal(stdout.Bytes(), &firstReport); err != nil {
				t.Fatalf("unmarshal first report: %v", err)
			}
			if !firstReport.Fixed || len(firstReport.Findings) == 0 {
				t.Fatalf("unexpected first report: %+v", firstReport)
			}
			var foundPinned bool
			for _, f := range firstReport.Findings {
				if !f.Fixed || f.Status != "ok" {
					t.Fatalf("unexpected unfixed finding in first report: %+v", firstReport)
				}
				if f.EffectiveRegion == "eu-west-1" {
					foundPinned = true
				}
			}
			if !foundPinned {
				t.Fatalf("expected pinned eu-west-1 finding in first report: %+v", firstReport)
			}

			firstBytes, err := os.ReadFile(cfgPath)
			if err != nil {
				t.Fatal(err)
			}
			for _, sub := range tc.wantSubstrings {
				if !strings.Contains(string(firstBytes), sub) {
					t.Errorf("updated config missing %q:\n%s", sub, string(firstBytes))
				}
			}

			// Second -fix must be idempotent and leave file untouched.
			firstInfo, err := os.Lstat(cfgPath)
			if err != nil {
				t.Fatal(err)
			}
			stdout.Reset()
			stderr.Reset()
			if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"}); err != nil {
				t.Fatalf("second Run(-fix): %v\nstdout: %s", err, stdout.String())
			}
			var secondReport DoctorReport
			if err := json.Unmarshal(stdout.Bytes(), &secondReport); err != nil {
				t.Fatal(err)
			}
			if secondReport.Fixed {
				t.Errorf("second -fix unexpectedly rewrote config: %+v", secondReport)
			}
			secondInfo, err := os.Lstat(cfgPath)
			if err != nil {
				t.Fatal(err)
			}
			if !os.SameFile(firstInfo, secondInfo) {
				t.Errorf("second -fix replaced file inode")
			}
		})
	}
}

func TestDoctorCommand_CheckS3ListAccess(t *testing.T) {
	t.Run("SCPDeniedGetBucketLocationListSucceedsPinned", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")

		var gotLocation, gotList bool
		var gotPrefix, gotMaxKeys, gotAuth string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Has("location") || r.Method == http.MethodHead {
				gotLocation = true
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusForbidden)
				fmt.Fprint(w, `<Error><Code>AccessDenied</Code><Message>GetBucketLocation denied by SCP</Message></Error>`)
				return
			}
			if r.URL.Query().Get("list-type") == "2" {
				gotList = true
				gotPrefix = r.URL.Query().Get("prefix")
				gotMaxKeys = r.URL.Query().Get("max-keys")
				gotAuth = r.Header.Get("Authorization")
				w.Header().Set("Content-Type", "application/xml")
				fmt.Fprint(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>scp-bucket</Name><KeyCount>0</KeyCount><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>`)
				return
			}
			w.WriteHeader(http.StatusBadRequest)
		}))
		defer server.Close()
		t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

		cfgPath := filepath.Join(dir, "scp.yml")
		cfgYAML := `dbs:
  - path: /tmp/app.db
    replica:
      type: s3
      bucket: scp-bucket
      path: prod/app
      region: eu-west-1
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		// JSON output
		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-check-s3", "-json"}); err != nil {
			t.Fatalf("Run(-check-s3 -json): %v\nstdout: %s", err, stdout.String())
		}
		if !gotLocation || !gotList {
			t.Fatalf("expected both location (%v) and list (%v) requests", gotLocation, gotList)
		}
		if gotMaxKeys != "1" || gotPrefix != "prod/app/" {
			t.Errorf("ListObjectsV2 max-keys=%q prefix=%q, want 1 and prod/app/", gotMaxKeys, gotPrefix)
		}
		if !strings.Contains(gotAuth, "/eu-west-1/s3/aws4_request") {
			t.Errorf("ListObjectsV2 Authorization = %q, want eu-west-1 signing scope", gotAuth)
		}

		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatalf("unmarshal report: %v\nstdout: %s", err, stdout.String())
		}
		if len(report.Findings) != 1 {
			t.Fatalf("findings = %+v", report.Findings)
		}
		f := report.Findings[0]
		if f.Status != "ok" || f.ListAccess != "ok" || f.EffectiveRegion != "eu-west-1" {
			t.Errorf("finding = %+v, want status=ok list_access=ok effective_region=eu-west-1", f)
		}
		if !strings.Contains(f.Message, "GetBucketLocation denied") || !strings.Contains(f.Message, "ListObjectsV2 succeeded") {
			t.Errorf("message = %q, want SCP GetBucketLocation denied + ListObjectsV2 succeeded note", f.Message)
		}

		// Static table output omits the list_access column.
		stdout.Reset()
		stderr.Reset()
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath}); err != nil {
			t.Fatalf("Run(static table): %v", err)
		}
		staticTable := stdout.String()
		if strings.Contains(staticTable, "list_access") {
			t.Errorf("static table output unexpectedly included list_access column:\n%s", staticTable)
		}

		// -check-s3 table output includes the list_access column.
		stdout.Reset()
		stderr.Reset()
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-check-s3"}); err != nil {
			t.Fatalf("Run(-check-s3 table): %v", err)
		}
		table := stdout.String()
		if !strings.Contains(table, "list_access") || !strings.Contains(table, "OK") || !strings.Contains(table, "ok") {
			t.Errorf("table output missing list_access column or ok status:\n%s", table)
		}
	})

	t.Run("SCPDeniedGetBucketLocationListSucceedsUnpinnedStaysWarn", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		t.Setenv("AWS_REGION", "eu-west-1")

		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Has("location") || r.Method == http.MethodHead {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusForbidden)
				fmt.Fprint(w, `<Error><Code>AccessDenied</Code><Message>denied</Message></Error>`)
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>scp-bucket</Name><KeyCount>0</KeyCount><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>`)
		}))
		defer server.Close()
		t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

		cfgPath := filepath.Join(dir, "scp-unpinned.yml")
		cfgYAML := "dbs:\n  - path: /tmp/app.db\n    replica:\n      url: s3://scp-bucket/app\n"
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		if err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-check-s3", "-json"}); err != nil {
			t.Fatalf("Run(-check-s3): %v\nstdout: %s", err, stdout.String())
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		f := report.Findings[0]
		if f.Status != "warn" || f.ListAccess != "ok" {
			t.Errorf("finding = %+v, want status=warn list_access=ok", f)
		}
	})

	t.Run("ActualFailuresReportErrorAndListAccessError", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			locStatus    int
			locBody      string
			listStatus   int
			listBody     string
			wantSubstr   string
			wantFixable  bool
			bucketRegion string
		}{
			{
				name:       "403AccessDeniedOnBoth",
				locStatus:  http.StatusForbidden,
				locBody:    `<Error><Code>AccessDenied</Code><Message>denied</Message></Error>`,
				listStatus: http.StatusForbidden,
				listBody:   `<Error><Code>AccessDenied</Code><Message>denied</Message></Error>`,
				wantSubstr: "AccessDenied (HTTP 403)",
			},
			{
				name:       "404NoSuchBucket",
				locStatus:  http.StatusNotFound,
				locBody:    `<Error><Code>NoSuchBucket</Code><Message>missing</Message></Error>`,
				listStatus: http.StatusNotFound,
				listBody:   `<Error><Code>NoSuchBucket</Code><Message>missing</Message></Error>`,
				wantSubstr: "NoSuchBucket (HTTP 404)",
			},
			{
				name:       "IncorrectEndpoint400",
				locStatus:  http.StatusForbidden,
				locBody:    `<Error><Code>AccessDenied</Code><Message>denied</Message></Error>`,
				listStatus: http.StatusBadRequest,
				listBody:   `<Error><Code>IncorrectEndpoint</Code><Message>wrong endpoint</Message></Error>`,
				wantSubstr: "IncorrectEndpoint (HTTP 400)",
			},
			{
				name:       "GetBucketLocationOKButList403",
				locStatus:  http.StatusOK,
				locBody:    `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">eu-west-1</LocationConstraint>`,
				listStatus: http.StatusForbidden,
				listBody:   `<Error><Code>AccessDenied</Code><Message>no list perm</Message></Error>`,
				wantSubstr: "AccessDenied (HTTP 403)",
			},
			{
				name:         "LocationDeniedListRedirectRevealsRegion",
				locStatus:    http.StatusForbidden,
				locBody:      `<Error><Code>AccessDenied</Code><Message>denied</Message></Error>`,
				listStatus:   http.StatusMovedPermanently,
				listBody:     `<Error><Code>PermanentRedirect</Code><Message>use eu-central-1</Message></Error>`,
				bucketRegion: "eu-central-1",
				wantSubstr:   "region mismatch",
				wantFixable:  true,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := isolateAWSEnv(t)
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/xml")
					if r.URL.Query().Has("location") || r.Method == http.MethodHead {
						w.WriteHeader(tc.locStatus)
						fmt.Fprint(w, tc.locBody)
						return
					}
					if tc.bucketRegion != "" {
						w.Header().Set("X-Amz-Bucket-Region", tc.bucketRegion)
					}
					w.WriteHeader(tc.listStatus)
					fmt.Fprint(w, tc.listBody)
				}))
				defer server.Close()
				t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

				cfgPath := filepath.Join(dir, "fail.yml")
				cfgYAML := "dbs:\n  - path: /tmp/app.db\n    replica:\n      type: s3\n      bucket: my-bucket\n      region: eu-west-1\n"
				if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
					t.Fatal(err)
				}

				var stdout, stderr bytes.Buffer
				err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-check-s3", "-json"})
				if err == nil {
					t.Fatalf("expected error for %s, stdout:\n%s", tc.name, stdout.String())
				}
				var report DoctorReport
				if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
					t.Fatalf("unmarshal report: %v\nstdout: %s", err, stdout.String())
				}
				f := report.Findings[0]
				if f.Status != "error" || f.ListAccess != "error" {
					t.Errorf("finding = %+v, want status=error list_access=error", f)
				}
				if !strings.Contains(f.Message, tc.wantSubstr) {
					t.Errorf("message = %q, want substring %q", f.Message, tc.wantSubstr)
				}
				if tc.bucketRegion != "" && f.BucketRegion != tc.bucketRegion {
					t.Errorf("BucketRegion = %q, want %q", f.BucketRegion, tc.bucketRegion)
				}
				if tc.wantFixable {
					// Redirect-only server also returns 301 for target region, so
					// -fix should abort unless target region listing succeeds.
					stdout.Reset()
					stderr.Reset()
					if err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"}); err == nil {
						t.Fatalf("expected -fix to abort when target region ListObjectsV2 also fails, stdout:\n%s", stdout.String())
					}
					gotBytes, err := os.ReadFile(cfgPath)
					if err != nil {
						t.Fatal(err)
					}
					if string(gotBytes) != cfgYAML {
						t.Errorf("config file was modified despite target region list failure:\n%s", string(gotBytes))
					}
				}
			})
		}
	})

	t.Run("CrossRegionMismatchWithListRedirectStillAllowsFix", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")

		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			if r.URL.Query().Has("location") {
				fmt.Fprint(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">eu-west-1</LocationConstraint>`)
				return
			}
			if r.URL.Query().Get("list-type") == "2" {
				if strings.Contains(r.Header.Get("Authorization"), "/us-east-1/s3/aws4_request") {
					w.Header().Set("X-Amz-Bucket-Region", "eu-west-1")
					w.WriteHeader(http.StatusMovedPermanently)
					fmt.Fprint(w, `<Error><Code>PermanentRedirect</Code><Message>wrong region</Message></Error>`)
					return
				}
				fmt.Fprint(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>dr-bucket</Name><KeyCount>0</KeyCount><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>`)
				return
			}
			w.WriteHeader(http.StatusBadRequest)
		}))
		defer server.Close()
		t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

		cfgPath := filepath.Join(dir, "mismatch.yml")
		cfgYAML := "dbs:\n  - path: /tmp/app.db\n    replica:\n      url: s3://dr-bucket/app\n"
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		// -check-s3 reports both mismatch and list_access error
		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-check-s3", "-json"}); err == nil {
			t.Fatal("expected error for cross-region mismatch")
		}
		var checkReport DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &checkReport); err != nil {
			t.Fatal(err)
		}
		f := checkReport.Findings[0]
		if f.Status != "error" || f.BucketRegion != "eu-west-1" || f.ListAccess != "error" {
			t.Fatalf("unexpected check finding: %+v", f)
		}

		// -fix pins eu-west-1 cleanly
		stdout.Reset()
		stderr.Reset()
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"}); err != nil {
			t.Fatalf("Run(-fix): %v\nstdout: %s", err, stdout.String())
		}
		var fixReport DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &fixReport); err != nil {
			t.Fatal(err)
		}
		if !fixReport.Fixed || fixReport.Findings[0].Status != "ok" || fixReport.Findings[0].ListAccess != "ok" {
			t.Fatalf("unexpected fix report: %+v", fixReport)
		}

		// Re-running -check-s3 now succeeds with list_access=ok
		stdout.Reset()
		stderr.Reset()
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-check-s3", "-json"}); err != nil {
			t.Fatalf("Run(-check-s3 after fix): %v\nstdout: %s", err, stdout.String())
		}
		var afterReport DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &afterReport); err != nil {
			t.Fatal(err)
		}
		if afterReport.Findings[0].Status != "ok" || afterReport.Findings[0].ListAccess != "ok" {
			t.Fatalf("unexpected after-fix finding: %+v", afterReport.Findings[0])
		}
	})

	t.Run("FixAbortsWhenTargetRegionListReturns403", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")

		var listedUSEast1, listedEUWest1 bool
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			if r.URL.Query().Has("location") {
				fmt.Fprint(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">eu-west-1</LocationConstraint>`)
				return
			}
			if r.URL.Query().Get("list-type") == "2" {
				auth := r.Header.Get("Authorization")
				if strings.Contains(auth, "/us-east-1/s3/aws4_request") {
					listedUSEast1 = true
					w.Header().Set("X-Amz-Bucket-Region", "eu-west-1")
					w.WriteHeader(http.StatusMovedPermanently)
					fmt.Fprint(w, `<Error><Code>PermanentRedirect</Code><Message>wrong region</Message></Error>`)
					return
				}
				if strings.Contains(auth, "/eu-west-1/s3/aws4_request") {
					listedEUWest1 = true
					w.WriteHeader(http.StatusForbidden)
					fmt.Fprint(w, `<Error><Code>AccessDenied</Code><Message>no list permission in eu-west-1</Message></Error>`)
					return
				}
			}
			w.WriteHeader(http.StatusBadRequest)
		}))
		defer server.Close()
		t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

		cfgPath := filepath.Join(dir, "fix-403.yml")
		cfgYAML := "dbs:\n  - path: /tmp/app.db\n    replica:\n      type: s3\n      bucket: dr-bucket\n      region: us-east-1\n"
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"})
		if err == nil {
			t.Fatalf("expected -fix to fail when target region ListObjectsV2 returns 403, stdout:\n%s", stdout.String())
		}
		if !listedUSEast1 || !listedEUWest1 {
			t.Errorf("expected ListObjectsV2 in both us-east-1 (%v) and eu-west-1 (%v)", listedUSEast1, listedEUWest1)
		}
		gotBytes, err := os.ReadFile(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		if string(gotBytes) != cfgYAML {
			t.Errorf("config file was modified despite target region 403:\n%s", string(gotBytes))
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatalf("unmarshal report: %v\nstdout: %s", err, stdout.String())
		}
		if report.Fixed || len(report.Findings) != 1 {
			t.Fatalf("unexpected report: %+v", report)
		}
		f := report.Findings[0]
		if f.Status != "error" || f.ListAccess != "error" || !strings.Contains(f.Message, "AccessDenied (HTTP 403)") {
			t.Errorf("finding = %+v, want status=error list_access=error with AccessDenied (HTTP 403)", f)
		}
	})

	t.Run("BucketDiscoveryFailureNotMaskedByFallbackList", func(t *testing.T) {
		t.Run("NoHeaderFallbackListSucceedsStillErrors", func(t *testing.T) {
			dir := isolateAWSEnv(t)
			// Intentionally leave AWS_REGION unset so runtime requires GetBucketLocation discovery.

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/xml")
				if r.URL.Query().Has("location") || r.Method == http.MethodHead {
					w.WriteHeader(http.StatusForbidden)
					fmt.Fprint(w, `<Error><Code>AccessDenied</Code><Message>GetBucketLocation denied</Message></Error>`)
					return
				}
				fmt.Fprint(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>disc-bucket</Name><KeyCount>0</KeyCount><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>`)
			}))
			defer server.Close()
			t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

			cfgPath := filepath.Join(dir, "disc.yml")
			cfgYAML := "dbs:\n  - path: /tmp/app.db\n    replica:\n      url: s3://disc-bucket/app\n"
			if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
				t.Fatal(err)
			}

			var stdout, stderr bytes.Buffer
			err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-check-s3", "-json"})
			if err == nil {
				t.Fatalf("expected error when runtime bucket-discovery GetBucketLocation is denied, stdout:\n%s", stdout.String())
			}
			var report DoctorReport
			if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
				t.Fatal(err)
			}
			f := report.Findings[0]
			if f.Status != "error" || f.ListAccess != "ok" || f.RegionSource != "bucket-discovery" {
				t.Errorf("finding = %+v, want status=error list_access=ok region_source=bucket-discovery", f)
			}
		})

		t.Run("HeadFallbackSuppliesRegionStillErrorsUntilPinned", func(t *testing.T) {
			dir := isolateAWSEnv(t)
			// Intentionally leave AWS_REGION unset so runtime requires GetBucketLocation discovery.

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/xml")
				if r.URL.Query().Has("location") {
					w.WriteHeader(http.StatusForbidden)
					fmt.Fprint(w, `<Error><Code>AccessDenied</Code><Message>GetBucketLocation denied</Message></Error>`)
					return
				}
				if r.Method == http.MethodHead {
					w.Header().Set("X-Amz-Bucket-Region", "eu-west-1")
					w.WriteHeader(http.StatusMovedPermanently)
					return
				}
				fmt.Fprint(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>disc-bucket</Name><KeyCount>0</KeyCount><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>`)
			}))
			defer server.Close()
			t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

			cfgPath := filepath.Join(dir, "disc-head.yml")
			cfgYAML := "dbs:\n  - path: /tmp/app.db\n    replica:\n      url: s3://disc-bucket/app\n"
			if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
				t.Fatal(err)
			}

			var stdout, stderr bytes.Buffer
			cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
			err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-check-s3", "-json"})
			if err == nil {
				t.Fatalf("expected error when runtime bucket-discovery GetBucketLocation is denied despite HeadBucket header, stdout:\n%s", stdout.String())
			}
			var report DoctorReport
			if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
				t.Fatal(err)
			}
			f := report.Findings[0]
			if f.Status != "error" || f.ListAccess != "ok" || f.BucketRegion != "eu-west-1" {
				t.Errorf("finding = %+v, want status=error list_access=ok bucket_region=eu-west-1", f)
			}

			// -fix pins eu-west-1 cleanly and subsequent -check-s3 succeeds with the HEAD denial note preserved.
			stdout.Reset()
			stderr.Reset()
			if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"}); err != nil {
				t.Fatalf("Run(-fix): %v\nstdout: %s", err, stdout.String())
			}
			stdout.Reset()
			stderr.Reset()
			if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-check-s3", "-json"}); err != nil {
				t.Fatalf("Run(-check-s3 after fix): %v\nstdout: %s", err, stdout.String())
			}
			var afterReport DoctorReport
			if err := json.Unmarshal(stdout.Bytes(), &afterReport); err != nil {
				t.Fatal(err)
			}
			af := afterReport.Findings[0]
			if af.Status != "ok" || af.ListAccess != "ok" || !strings.Contains(af.Message, "GetBucketLocation denied") {
				t.Errorf("after-fix finding = %+v, want status=ok list_access=ok with GetBucketLocation denied note", af)
			}
		})
	})
}
