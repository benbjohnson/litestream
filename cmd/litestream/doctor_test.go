package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func isolateAWSEnv(t *testing.T) string {
	t.Helper()
	for _, env := range os.Environ() {
		name, _, _ := strings.Cut(env, "=")
		if strings.HasPrefix(name, "AWS_") || name == "LITESTREAM_S3_ENDPOINT" || name == "LITESTREAM_CONFIG" {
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
		if !r.URL.Query().Has("location") {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">eu-west-1</LocationConstraint>`)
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
