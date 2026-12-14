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

func TestDoctorCommand_YAMLConfigKeys(t *testing.T) {
	t.Run("UnrecognizedKeys", func(t *testing.T) {
		dir := isolateAWSEnv(t)

		cfgPath := filepath.Join(dir, "litestream.yml")
		cfgYAML := `sync_interval: 5s
dbs:
  - path: /tmp/app.db
    replica:
      type: s3
      bucket: my-bucket
      regin: eu-west-1
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		// JSON output.
		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
			t.Fatalf("DoctorCommand.Run(-json): %v", err)
		}

		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatalf("unmarshal report: %v\noutput: %s", err, stdout.String())
		}

		// Expect 2 YAML key warn findings (sync_interval + regin) + 1 replica finding.
		if len(report.Findings) != 3 {
			t.Fatalf("findings count = %d, want 3:\n%+v", len(report.Findings), report.Findings)
		}

		var keyFindings []DoctorFinding
		for _, f := range report.Findings {
			if f.DBPath == "" {
				keyFindings = append(keyFindings, f)
			}
		}
		if len(keyFindings) != 2 {
			t.Fatalf("yaml key findings = %d, want 2: %+v", len(keyFindings), report.Findings)
		}
		for i, f := range keyFindings {
			if f.Status != "warn" {
				t.Errorf("keyFinding[%d].Status = %q, want warn", i, f.Status)
			}
			if !strings.Contains(f.Message, "unrecognized YAML key") {
				t.Errorf("keyFinding[%d].Message = %q, want unrecognized YAML key prefix", i, f.Message)
			}
			if f.Suggestion == "" {
				t.Errorf("keyFinding[%d].Suggestion is empty", i)
			}
		}
		if !strings.Contains(keyFindings[0].Message, "sync_interval") {
			t.Errorf("keyFinding[0].Message = %q, want sync_interval", keyFindings[0].Message)
		}
		if !strings.Contains(keyFindings[1].Message, "regin") {
			t.Errorf("keyFinding[1].Message = %q, want regin", keyFindings[1].Message)
		}

		// Table output.
		stdout.Reset()
		stderr.Reset()
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath}); err != nil {
			t.Fatalf("DoctorCommand.Run(table): %v", err)
		}
		tableOut := stdout.String()
		for _, want := range []string{"WARN", "sync_interval", "regin", "unrecognized YAML key"} {
			if !strings.Contains(tableOut, want) {
				t.Errorf("table output missing %q:\n%s", want, tableOut)
			}
		}
	})

	t.Run("DuplicateKeys", func(t *testing.T) {
		dir := isolateAWSEnv(t)

		cfgPath := filepath.Join(dir, "litestream.yml")
		cfgYAML := `dbs:
  - path: /tmp/app.db
    replica:
      type: file
      path: /tmp/rep1
      path: /tmp/rep2
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		// JSON output.
		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
			t.Fatalf("DoctorCommand.Run(-json): %v", err)
		}

		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatalf("unmarshal report: %v\noutput: %s", err, stdout.String())
		}
		if len(report.Findings) != 2 {
			t.Fatalf("findings count = %d, want 2:\n%+v", len(report.Findings), report.Findings)
		}

		dup := report.Findings[0]
		if dup.Status != "warn" {
			t.Errorf("dup.Status = %q, want warn", dup.Status)
		}
		if dup.DBPath != "" {
			t.Errorf("dup.DBPath = %q, want empty", dup.DBPath)
		}
		if !strings.Contains(dup.Message, "duplicate YAML key") || !strings.Contains(dup.Message, "field path already set") {
			t.Errorf("dup.Message = %q, want duplicate YAML key detail", dup.Message)
		}
		if dup.Suggestion == "" {
			t.Errorf("dup.Suggestion is empty")
		}

		// Table output.
		stdout.Reset()
		stderr.Reset()
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath}); err != nil {
			t.Fatalf("DoctorCommand.Run(table): %v", err)
		}
		tableOut := stdout.String()
		for _, want := range []string{"WARN", "duplicate YAML key", "field path already set"} {
			if !strings.Contains(tableOut, want) {
				t.Errorf("table output missing %q:\n%s", want, tableOut)
			}
		}
	})

	t.Run("ValidConfigProducesNoYAMLKeyWarnings", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		t.Setenv("SYNC_INTERVAL", "5s")

		cfgPath := filepath.Join(dir, "litestream.yml")
		cfgYAML := `access-key-id: XXX
sync-interval: $SYNC_INTERVAL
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
      type: s3
      bucket: my-bucket
      region: us-east-1
      part-size: 5MB
      age:
        identities: []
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
		if len(report.Findings) != 1 {
			t.Fatalf("findings count = %d, want 1:\n%+v", len(report.Findings), report.Findings)
		}
		if report.Findings[0].Status != "ok" || report.Findings[0].DBPath != "/tmp/x.db" {
			t.Errorf("finding[0] = %+v, want ok for /tmp/x.db", report.Findings[0])
		}
	})

	t.Run("StdinMatchesFileParity", func(t *testing.T) {
		dir := isolateAWSEnv(t)

		cfgYAML := `unknown-top: true
dbs:
  - path: /tmp/app.db
    replica:
      type: file
      path: /tmp/rep1
      path: /tmp/rep2
      typo-field: 123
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

		if len(fileReport.Findings) != 4 || len(stdinReport.Findings) != 4 {
			t.Fatalf("findings count mismatch: file=%d stdin=%d\nfile: %+v\nstdin: %+v",
				len(fileReport.Findings), len(stdinReport.Findings), fileReport.Findings, stdinReport.Findings)
		}
		for i := range fileReport.Findings {
			if fileReport.Findings[i] != stdinReport.Findings[i] {
				t.Errorf("finding[%d] mismatch:\n  file:  %+v\n  stdin: %+v", i, fileReport.Findings[i], stdinReport.Findings[i])
			}
		}
	})

	t.Run("NoExpandEnvRespected", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		t.Setenv("MY_BUCKET", "expanded-bucket")

		cfgPath := filepath.Join(dir, "litestream.yml")
		cfgYAML := `dbs:
  - path: /tmp/app.db
    replica:
      type: s3
      bucket: $MY_BUCKET
      region: us-east-1
      regin: eu-west-1
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-no-expand-env", "-json"}); err != nil {
			t.Fatalf("DoctorCommand.Run(-no-expand-env): %v", err)
		}

		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if len(report.Findings) != 2 {
			t.Fatalf("findings count = %d, want 2: %+v", len(report.Findings), report.Findings)
		}
		if report.Findings[0].Status != "warn" || !strings.Contains(report.Findings[0].Message, "regin") {
			t.Errorf("finding[0] = %+v, want warn mentioning regin", report.Findings[0])
		}
		if report.Findings[1].Bucket != "$MY_BUCKET" {
			t.Errorf("finding[1].Bucket = %q, want literal $MY_BUCKET", report.Findings[1].Bucket)
		}
	})

	t.Run("NestedUnrecognizedKeys", func(t *testing.T) {
		dir := isolateAWSEnv(t)

		cfgPath := filepath.Join(dir, "litestream.yml")
		cfgYAML := `levels:
  - interval: 5m
    retention: 1h
logging:
  lvl: debug
dbs:
  - path: /tmp/x.db
    snapshot:
      intervall: 1h
    replica:
      type: file
      path: /tmp/xrep
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		if err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
			t.Fatalf("DoctorCommand.Run(): %v", err)
		}

		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if len(report.Findings) != 4 {
			t.Fatalf("findings count = %d, want 4: %+v", len(report.Findings), report.Findings)
		}
		for i, wantField := range []string{"retention", "lvl", "intervall"} {
			f := report.Findings[i]
			if f.Status != "warn" || !strings.Contains(f.Message, wantField) {
				t.Errorf("finding[%d] = %+v, want warn mentioning %q", i, f, wantField)
			}
		}
		if report.Findings[3].Status != "ok" || report.Findings[3].DBPath != "/tmp/x.db" {
			t.Errorf("finding[3] = %+v, want ok for /tmp/x.db", report.Findings[3])
		}
	})

	t.Run("FixWithUnrecognizedKeyPreservesWarningAndFixesReplica", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")

		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">eu-west-1</LocationConstraint>`)
		}))
		defer server.Close()
		t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

		cfgPath := filepath.Join(dir, "litestream.yml")
		cfgYAML := `dbs:
  - path: /tmp/app.db
    replica:
      type: s3
      bucket: dr-bucket
      regin: us-east-1
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		if err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"}); err != nil {
			t.Fatalf("DoctorCommand.Run(-fix): %v", err)
		}

		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if !report.Fixed {
			t.Fatalf("report.Fixed = false, want true")
		}
		if len(report.Findings) != 2 {
			t.Fatalf("findings count = %d, want 2: %+v", len(report.Findings), report.Findings)
		}
		if report.Findings[0].Status != "warn" || !strings.Contains(report.Findings[0].Message, "regin") {
			t.Errorf("finding[0] = %+v, want warn mentioning regin", report.Findings[0])
		}
		if !report.Findings[1].Fixed || report.Findings[1].Status != "ok" || report.Findings[1].EffectiveRegion != "eu-west-1" {
			t.Errorf("finding[1] = %+v, want fixed/ok/eu-west-1", report.Findings[1])
		}
	})
}
