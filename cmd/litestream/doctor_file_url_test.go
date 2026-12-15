package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

func TestDoctorCommand_FileReplicaURL(t *testing.T) {
	tests := []struct {
		name           string
		replicaYAML    string
		wantStatus     string
		wantMsgSubstrs []string
		wantSugSubstrs []string
	}{
		{
			name: "CanonicalAbsoluteFileURL",
			replicaYAML: `    replica:
      url: file:///var/backups/app`,
			wantStatus:     "ok",
			wantMsgSubstrs: []string{"non-S3 replica"},
		},
		{
			name: "CanonicalAbsoluteFileURLWithType",
			replicaYAML: `    replica:
      type: file
      url: file:///var/backups/app`,
			wantStatus:     "ok",
			wantMsgSubstrs: []string{"non-S3 replica"},
		},
		{
			name: "CanonicalWindowsDriveFileURL",
			replicaYAML: `    replica:
      url: file:///C:/backups/app`,
			wantStatus:     "ok",
			wantMsgSubstrs: []string{"non-S3 replica"},
		},
		{
			name: "PlainPathConfig",
			replicaYAML: `    replica:
      type: file
      path: /var/backups/app`,
			wantStatus:     "ok",
			wantMsgSubstrs: []string{"non-S3 replica"},
		},
		{
			name: "PlainRelativePathConfigWithoutType",
			replicaYAML: `    replica:
      path: ./backups/app`,
			wantStatus:     "ok",
			wantMsgSubstrs: []string{"non-S3 replica"},
		},
		{
			name: "LegacyTwoSlashRelativeForm",
			replicaYAML: `    replica:
      url: file://relative/path`,
			wantStatus:     "warn",
			wantMsgSubstrs: []string{"legacy file:// URL layout", "file://relative/path", "/relative/path"},
			wantSugSubstrs: []string{"file:///relative/path", "path: /relative/path"},
		},
		{
			name: "LegacyTwoSlashHostForm",
			replicaYAML: `    replica:
      url: file://localhost/var/backups/app`,
			wantStatus:     "warn",
			wantMsgSubstrs: []string{"legacy file:// URL layout", "file://localhost/var/backups/app", "/localhost/var/backups/app"},
			wantSugSubstrs: []string{"file:///localhost/var/backups/app", "path: /localhost/var/backups/app"},
		},
		{
			name: "LegacyTwoSlashMissingThirdSlash",
			replicaYAML: `    replica:
      url: file://var/backups/app`,
			wantStatus:     "warn",
			wantMsgSubstrs: []string{"legacy file:// URL layout", "file://var/backups/app", "/var/backups/app"},
			wantSugSubstrs: []string{"file:///var/backups/app", "path: /var/backups/app"},
		},
		{
			name: "LegacyTwoSlashDriveAsHost",
			replicaYAML: `    replica:
      url: file://C:/backups/app`,
			wantStatus:     "warn",
			wantMsgSubstrs: []string{"legacy file:// URL layout", "file://C:/backups/app"},
			wantSugSubstrs: []string{"file:///C:/backups/app"},
		},
		{
			name: "NonCanonicalSingleSlashFileURL",
			replicaYAML: `    replica:
      url: file:/var/backups/app`,
			wantStatus:     "warn",
			wantMsgSubstrs: []string{"non-canonical file:// URL layout", "file:/var/backups/app", "/var/backups/app"},
			wantSugSubstrs: []string{"file:///var/backups/app", "path: /var/backups/app"},
		},
		{
			name: "NonCanonicalOpaqueFileURL",
			replicaYAML: `    replica:
      url: file:relative/path`,
			wantStatus:     "warn",
			wantMsgSubstrs: []string{"non-canonical file:// URL layout", "file:relative/path", "relative/path"},
			wantSugSubstrs: []string{"path: relative/path"},
		},
		{
			name: "LegacyReplicasArrayWithLegacyFileURL",
			replicaYAML: `    replicas:
      - url: file://var/backups/app`,
			wantStatus:     "warn",
			wantMsgSubstrs: []string{"legacy file:// URL layout", "file://var/backups/app", "/var/backups/app"},
			wantSugSubstrs: []string{"file:///var/backups/app", "path: /var/backups/app"},
		},
		{
			name: "LegacyReplicasArrayWithCanonicalFileURL",
			replicaYAML: `    replicas:
      - url: file:///var/backups/app`,
			wantStatus:     "ok",
			wantMsgSubstrs: []string{"non-S3 replica"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := isolateAWSEnv(t)
			cfgPath := filepath.Join(dir, "litestream.yml")
			cfgYAML := "dbs:\n  - path: /tmp/app.db\n" + tt.replicaYAML + "\n"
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
				t.Fatalf("findings count = %d, want 1: %+v", len(report.Findings), report.Findings)
			}

			got := report.Findings[0]
			if got.DBPath != "/tmp/app.db" {
				t.Errorf("db_path = %q, want %q", got.DBPath, "/tmp/app.db")
			}
			if got.ReplicaType != "file" {
				t.Errorf("replica_type = %q, want %q", got.ReplicaType, "file")
			}
			if got.Status != tt.wantStatus {
				t.Errorf("status = %q, want %q (finding=%+v)", got.Status, tt.wantStatus, got)
			}
			for _, sub := range tt.wantMsgSubstrs {
				if !strings.Contains(got.Message, sub) {
					t.Errorf("message = %q, want substring %q", got.Message, sub)
				}
			}
			for _, sub := range tt.wantSugSubstrs {
				if !strings.Contains(got.Suggestion, sub) {
					t.Errorf("suggestion = %q, want substring %q", got.Suggestion, sub)
				}
			}
		})
	}
}

func TestDoctorCommand_FileReplicaLegacyEscapedDir(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("file URLs in this test use POSIX paths")
	}

	setup := func(t *testing.T, createLegacy, createDecoded bool) (cfgPath, decoded, legacy string) {
		t.Helper()
		dir := isolateAWSEnv(t)
		decoded = filepath.Join(dir, "daily backup")
		legacy = filepath.Join(dir, "daily%20backup")
		if createLegacy {
			if err := os.Mkdir(legacy, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		if createDecoded {
			if err := os.Mkdir(decoded, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		cfgPath = filepath.Join(dir, "litestream.yml")
		cfgYAML := "dbs:\n  - path: /tmp/app.db\n    replica:\n      url: file://" + legacy + "\n"
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}
		return cfgPath, decoded, legacy
	}

	t.Run("NeitherExists", func(t *testing.T) {
		cfgPath, _, _ := setup(t, false, false)
		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
			t.Fatalf("DoctorCommand.Run(): %v", err)
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if len(report.Findings) != 1 || report.Findings[0].Status != "ok" {
			t.Fatalf("findings = %+v, want single ok finding", report.Findings)
		}
	})

	t.Run("DecodedExists", func(t *testing.T) {
		cfgPath, _, _ := setup(t, false, true)
		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
			t.Fatalf("DoctorCommand.Run(): %v", err)
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if len(report.Findings) != 1 || report.Findings[0].Status != "ok" {
			t.Fatalf("findings = %+v, want single ok finding", report.Findings)
		}
	})

	t.Run("LegacyEscapedDirExists", func(t *testing.T) {
		cfgPath, decoded, legacy := setup(t, true, false)
		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
			t.Fatalf("DoctorCommand.Run(): %v", err)
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if len(report.Findings) != 1 {
			t.Fatalf("findings count = %d, want 1", len(report.Findings))
		}
		got := report.Findings[0]
		if got.Status != "warn" || got.DBPath != "/tmp/app.db" || got.ReplicaType != "file" {
			t.Fatalf("finding = %+v, want warn/file for /tmp/app.db", got)
		}
		if !strings.Contains(got.Message, legacy) || !strings.Contains(got.Message, decoded) {
			t.Errorf("message = %q, want both legacy %q and canonical %q", got.Message, legacy, decoded)
		}
		if !strings.Contains(got.Suggestion, "rename") {
			t.Errorf("suggestion = %q, want rename guidance", got.Suggestion)
		}
	})

	t.Run("BothDirsExist", func(t *testing.T) {
		cfgPath, decoded, legacy := setup(t, true, true)
		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-json"})
		if err == nil {
			t.Fatal("expected error when both canonical and legacy directories exist")
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if len(report.Findings) != 1 {
			t.Fatalf("findings count = %d, want 1", len(report.Findings))
		}
		got := report.Findings[0]
		if got.Status != "error" || got.DBPath != "/tmp/app.db" || got.ReplicaType != "file" {
			t.Fatalf("finding = %+v, want error/file for /tmp/app.db", got)
		}
		if !strings.Contains(got.Message, legacy) || !strings.Contains(got.Message, decoded) {
			t.Errorf("message = %q, want both legacy %q and canonical %q", got.Message, legacy, decoded)
		}
	})

	t.Run("CombinedTwoSlashLayoutAndLegacyEscapedDir", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		decoded := filepath.Join(dir, "daily backup")
		legacy := filepath.Join(dir, "daily%20backup")
		if err := os.Mkdir(legacy, 0o755); err != nil {
			t.Fatal(err)
		}
		// Drop leading "/" from legacy so URL has only two slashes (file://var/...).
		twoSlashURL := "file://" + strings.TrimPrefix(legacy, "/")
		cfgPath := filepath.Join(dir, "litestream.yml")
		cfgYAML := "dbs:\n  - path: /tmp/app.db\n    replica:\n      url: " + twoSlashURL + "\n"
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
			t.Fatal(err)
		}
		if len(report.Findings) != 1 {
			t.Fatalf("findings count = %d, want 1", len(report.Findings))
		}
		got := report.Findings[0]
		if got.Status != "warn" {
			t.Fatalf("status = %q, want warn (finding=%+v)", got.Status, got)
		}
		for _, want := range []string{"legacy file:// URL layout", legacy, decoded} {
			if !strings.Contains(got.Message, want) {
				t.Errorf("message = %q, want substring %q", got.Message, want)
			}
		}
		for _, want := range []string{"file:///", "rename"} {
			if !strings.Contains(got.Suggestion, want) {
				t.Errorf("suggestion = %q, want substring %q", got.Suggestion, want)
			}
		}
	})
}

func TestDoctorCommand_FileReplicaURLAndPathConflict(t *testing.T) {
	dir := isolateAWSEnv(t)
	cfgPath := filepath.Join(dir, "litestream.yml")
	cfgYAML := `dbs:
  - path: /tmp/app.db
    replica:
      url: file:///var/backups/a
      path: /var/backups/b
`
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
	if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-json"}); err == nil {
		t.Fatal("expected error when both url and path are specified")
	}

	var report DoctorReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if len(report.Findings) != 1 || report.Findings[0].Status != "error" {
		t.Fatalf("findings = %+v, want single error finding", report.Findings)
	}
}

func TestDoctorCommand_FileReplicaURL_TableAndStdinParity(t *testing.T) {
	dir := isolateAWSEnv(t)
	cfgPath := filepath.Join(dir, "litestream.yml")
	cfgYAML := `dbs:
  - path: /tmp/legacy.db
    replica:
      url: file://var/backups/legacy

  - path: /tmp/canonical.db
    replicas:
      - url: file:///var/backups/canonical

  - path: /tmp/plain.db
    replica:
      path: /var/backups/plain
`
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	// Table output from file.
	var fileTableOut, fileTableErr bytes.Buffer
	fileTableCmd := &DoctorCommand{stdout: &fileTableOut, stderr: &fileTableErr}
	if err := fileTableCmd.Run(t.Context(), []string{"-config", cfgPath}); err != nil {
		t.Fatalf("table file run: %v", err)
	}

	// Table output from stdin.
	var stdinTableOut, stdinTableErr bytes.Buffer
	stdinTableCmd := &DoctorCommand{stdin: strings.NewReader(cfgYAML), stdout: &stdinTableOut, stderr: &stdinTableErr}
	if err := stdinTableCmd.Run(t.Context(), []string{"-config", "-"}); err != nil {
		t.Fatalf("table stdin run: %v", err)
	}

	if fileTableOut.String() != stdinTableOut.String() {
		t.Errorf("table output differs between file and stdin:\n--- file ---\n%s\n--- stdin ---\n%s", fileTableOut.String(), stdinTableOut.String())
	}

	tableStr := fileTableOut.String()
	for _, want := range []string{
		"status",
		"WARN",
		"/tmp/legacy.db",
		"file:///var/backups/legacy",
		"OK",
		"/tmp/canonical.db",
		"/tmp/plain.db",
	} {
		if !strings.Contains(tableStr, want) {
			t.Errorf("table output missing %q:\n%s", want, tableStr)
		}
	}

	// JSON output from file vs stdin parity.
	var fileJSONOut, stdinJSONOut bytes.Buffer
	if err := (&DoctorCommand{stdout: &fileJSONOut, stderr: &bytes.Buffer{}}).Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
		t.Fatalf("json file run: %v", err)
	}
	if err := (&DoctorCommand{stdin: strings.NewReader(cfgYAML), stdout: &stdinJSONOut, stderr: &bytes.Buffer{}}).Run(t.Context(), []string{"-config", "-", "-json"}); err != nil {
		t.Fatalf("json stdin run: %v", err)
	}

	var fileReport, stdinReport DoctorReport
	if err := json.Unmarshal(fileJSONOut.Bytes(), &fileReport); err != nil {
		t.Fatalf("unmarshal file report: %v", err)
	}
	if err := json.Unmarshal(stdinJSONOut.Bytes(), &stdinReport); err != nil {
		t.Fatalf("unmarshal stdin report: %v", err)
	}
	if !reflect.DeepEqual(fileReport.Findings, stdinReport.Findings) {
		t.Errorf("findings differ between file and stdin:\nfile:  %+v\nstdin: %+v", fileReport.Findings, stdinReport.Findings)
	}
}
