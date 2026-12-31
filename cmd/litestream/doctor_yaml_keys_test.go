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

	"github.com/benbjohnson/litestream/internal/testingutil"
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

		// Verify raw JSON omits empty db_path on config-level findings.
		var rawReport struct {
			Findings []map[string]any `json:"findings"`
		}
		if err := json.Unmarshal(stdout.Bytes(), &rawReport); err != nil {
			t.Fatalf("unmarshal raw report: %v\noutput: %s", err, stdout.String())
		}
		if len(rawReport.Findings) != 3 {
			t.Fatalf("raw findings count = %d, want 3:\n%s", len(rawReport.Findings), stdout.String())
		}
		for i := range 2 {
			if _, hasDBPath := rawReport.Findings[i]["db_path"]; hasDBPath {
				t.Errorf("config-level finding[%d] unexpectedly includes db_path in JSON: %v", i, rawReport.Findings[i])
			}
		}
		if _, hasDBPath := rawReport.Findings[2]["db_path"]; !hasDBPath {
			t.Errorf("replica finding[2] missing db_path in JSON: %v", rawReport.Findings[2])
		}

		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatalf("unmarshal report: %v\noutput: %s", err, stdout.String())
		}

		wantMessages := []string{
			`unrecognized YAML key "sync_interval" (line 1)`,
			`unrecognized YAML key "regin" (line 7)`,
		}
		for i, wantMsg := range wantMessages {
			f := report.Findings[i]
			if f.Status != "warn" {
				t.Errorf("finding[%d].Status = %q, want warn", i, f.Status)
			}
			if f.DBPath != "" {
				t.Errorf("finding[%d].DBPath = %q, want empty", i, f.DBPath)
			}
			if f.Message != wantMsg {
				t.Errorf("finding[%d].Message = %q, want %q", i, f.Message, wantMsg)
			}
			if strings.Contains(f.Message, "main.") || strings.Contains(f.Message, "type ") {
				t.Errorf("finding[%d].Message leaks internal Go type: %q", i, f.Message)
			}
			if f.Suggestion == "" {
				t.Errorf("finding[%d].Suggestion is empty", i)
			}
		}

		// Table output: compact config section separated by a blank line from replica table.
		stdout.Reset()
		stderr.Reset()
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath}); err != nil {
			t.Fatalf("DoctorCommand.Run(table): %v", err)
		}
		tableOut := stdout.String()
		configSection, replicaSection, hasBlankSep := strings.Cut(tableOut, "\n\n")
		if !hasBlankSep {
			t.Fatalf("expected blank line separating config and replica sections:\n%s", tableOut)
		}
		for _, want := range []string{
			"status", "scope", "notes",
			"(config)",
			`unrecognized YAML key "sync_interval" (line 1)`,
			`unrecognized YAML key "regin" (line 7)`,
		} {
			if !strings.Contains(configSection, want) {
				t.Errorf("config section missing %q:\n%s", want, configSection)
			}
		}
		if strings.Contains(configSection, "bucket_region") {
			t.Errorf("config section should not contain replica columns:\n%s", configSection)
		}
		for _, want := range []string{"status", "path", "bucket", "region", "source", "bucket_region", testingutil.AbsPath(t, "/tmp/app.db"), "my-bucket"} {
			if !strings.Contains(replicaSection, want) {
				t.Errorf("replica section missing %q:\n%s", want, replicaSection)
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
		wantMsg := `duplicate YAML key "path" (line 6)`
		if dup.Message != wantMsg {
			t.Errorf("dup.Message = %q, want %q", dup.Message, wantMsg)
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
		for _, want := range []string{"WARN", "(config)", wantMsg} {
			if !strings.Contains(tableOut, want) {
				t.Errorf("table output missing %q:\n%s", want, tableOut)
			}
		}
	})

	t.Run("ConfigOnlyFindingsOmitEmptyReplicaTable", func(t *testing.T) {
		dir := isolateAWSEnv(t)

		cfgPath := filepath.Join(dir, "litestream.yml")
		cfgYAML := "sync_interval: 5s\ndbs: []\n"
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		if err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath}); err != nil {
			t.Fatalf("DoctorCommand.Run(): %v", err)
		}
		tableOut := stdout.String()
		for _, want := range []string{"status", "scope", "notes", "(config)", `unrecognized YAML key "sync_interval" (line 1)`} {
			if !strings.Contains(tableOut, want) {
				t.Errorf("table output missing %q:\n%s", want, tableOut)
			}
		}
		if strings.Contains(tableOut, "bucket_region") {
			t.Errorf("expected no empty replica table when only config findings exist:\n%s", tableOut)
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
		if want := testingutil.AbsPath(t, "/tmp/x.db"); report.Findings[0].Status != "ok" || report.Findings[0].DBPath != want {
			t.Errorf("finding[0] = %+v, want ok for %s", report.Findings[0], want)
		}

		// Table output for clean config should not include the (config) section.
		stdout.Reset()
		stderr.Reset()
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath}); err != nil {
			t.Fatalf("DoctorCommand.Run(table): %v", err)
		}
		if strings.Contains(stdout.String(), "(config)") {
			t.Errorf("clean config table output should not contain (config):\n%s", stdout.String())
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
		if report.Findings[0].Status != "warn" || report.Findings[0].Message != `unrecognized YAML key "regin" (line 7)` {
			t.Errorf("finding[0] = %+v, want clean warn for regin", report.Findings[0])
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
		wantMsgs := []string{
			`unrecognized YAML key "retention" (line 3)`,
			`unrecognized YAML key "lvl" (line 5)`,
			`unrecognized YAML key "intervall" (line 9)`,
		}
		for i, wantMsg := range wantMsgs {
			f := report.Findings[i]
			if f.Status != "warn" || f.Message != wantMsg {
				t.Errorf("finding[%d] = %+v, want warn with message %q", i, f, wantMsg)
			}
		}
		if want := testingutil.AbsPath(t, "/tmp/x.db"); report.Findings[3].Status != "ok" || report.Findings[3].DBPath != want {
			t.Errorf("finding[3] = %+v, want ok for %s", report.Findings[3], want)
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
		if report.Findings[0].Status != "warn" || report.Findings[0].Message != `unrecognized YAML key "regin" (line 6)` {
			t.Errorf("finding[0] = %+v, want clean warn for regin", report.Findings[0])
		}
		if !report.Findings[1].Fixed || report.Findings[1].Status != "ok" || report.Findings[1].EffectiveRegion != "eu-west-1" {
			t.Errorf("finding[1] = %+v, want fixed/ok/eu-west-1", report.Findings[1])
		}
	})
}
