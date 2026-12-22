package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/benbjohnson/litestream/internal/testingutil"
)

func TestDoctorCommand_FileReplicaURL(t *testing.T) {
	tests := []struct {
		name                   string
		replicaYAML            string
		wantDeprecatedReplicas bool
		wantStatus             string
		wantMsgSubstrs         []string
		wantSugSubstrs         []string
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
			wantDeprecatedReplicas: true,
			wantStatus:             "warn",
			wantMsgSubstrs:         []string{"legacy file:// URL layout", "file://var/backups/app", "/var/backups/app"},
			wantSugSubstrs:         []string{"file:///var/backups/app", "path: /var/backups/app"},
		},
		{
			name: "LegacyReplicasArrayWithCanonicalFileURL",
			replicaYAML: `    replicas:
      - url: file:///var/backups/app`,
			wantDeprecatedReplicas: true,
			wantStatus:             "ok",
			wantMsgSubstrs:         []string{"non-S3 replica"},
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
			wantCount := 1
			if tt.wantDeprecatedReplicas {
				wantCount = 2
			}
			if len(report.Findings) != wantCount {
				t.Fatalf("findings count = %d, want %d: %+v", len(report.Findings), wantCount, report.Findings)
			}

			var got DoctorFinding
			if tt.wantDeprecatedReplicas {
				dep := report.Findings[0]
				if dep.Status != "warn" || !strings.Contains(dep.Message, "deprecated 'replicas' list") {
					t.Errorf("findings[0] = %+v, want deprecated 'replicas' list warning", dep)
				}
				got = report.Findings[1]
			} else {
				got = report.Findings[0]
			}
			if want := testingutil.AbsPath(t, "/tmp/app.db"); got.DBPath != want {
				t.Errorf("db_path = %q, want %q", got.DBPath, want)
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
		if got.Status != "warn" || got.DBPath != testingutil.AbsPath(t, "/tmp/app.db") || got.ReplicaType != "file" {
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
		if got.Status != "error" || got.DBPath != testingutil.AbsPath(t, "/tmp/app.db") || got.ReplicaType != "file" {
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
	} else if strings.Contains(err.Error(), "S3 region") {
		t.Errorf("error summary should be backend-neutral, got %q", err.Error())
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
    replica:
      url: file:///var/backups/canonical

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
		testingutil.AbsPath(t, "/tmp/legacy.db"),
		"file:///var/backups/legacy",
		"OK",
		testingutil.AbsPath(t, "/tmp/canonical.db"),
		testingutil.AbsPath(t, "/tmp/plain.db"),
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
	if !slices.Equal(fileReport.Findings, stdinReport.Findings) {
		t.Errorf("findings differ between file and stdin:\nfile:  %+v\nstdin: %+v", fileReport.Findings, stdinReport.Findings)
	}
}

func writeSQLiteFixture(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("SQLite format 3\x00"), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestDoctorCommand_FileReplicaDirWatch(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("file URLs in this test use POSIX paths")
	}

	t.Run("EscapedBaseWithEmptyDecodedParentAndSingleEscapedChild", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		dbDir := filepath.Join(dir, "dbs")
		if err := os.Mkdir(dbDir, 0o755); err != nil {
			t.Fatal(err)
		}
		appDB := filepath.Join(dbDir, "app.db")
		writeSQLiteFixture(t, appDB)

		// Empty decoded parent directory exists, and only the escaped child exists.
		decodedBase := filepath.Join(dir, "daily backup")
		legacyBase := filepath.Join(dir, "daily%20backup")
		legacyChild := filepath.Join(legacyBase, "app.db")
		decodedChild := filepath.Join(decodedBase, "app.db")
		if err := os.MkdirAll(decodedBase, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(legacyChild, 0o755); err != nil {
			t.Fatal(err)
		}

		cfgPath := filepath.Join(dir, "litestream.yml")
		cfgYAML := fmt.Sprintf("dbs:\n  - dir: %s\n    pattern: \"*.db\"\n    replica:\n      url: file://%s\n", dbDir, legacyBase)
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
			t.Fatalf("DoctorCommand.Run() = %v, want nil (warning only)", err)
		}

		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if len(report.Findings) != 1 {
			t.Fatalf("findings count = %d, want 1: %+v", len(report.Findings), report.Findings)
		}
		got := report.Findings[0]
		if got.Status != "warn" || got.DBPath != appDB || got.ReplicaType != "file" {
			t.Fatalf("finding = %+v, want warn/file for %q", got, appDB)
		}
		if !strings.Contains(got.Message, legacyChild) || !strings.Contains(got.Message, decodedChild) {
			t.Errorf("message = %q, want child legacy %q and canonical %q", got.Message, legacyChild, decodedChild)
		}
		if strings.Contains(got.Suggestion, "remove") {
			t.Errorf("suggestion must not recommend deleting a directory: %q", got.Suggestion)
		}
	})

	t.Run("PlainBaseWithEscapedChildCollision", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		dbDir := filepath.Join(dir, "dbs")
		if err := os.Mkdir(dbDir, 0o755); err != nil {
			t.Fatal(err)
		}
		spacedDB := filepath.Join(dbDir, "a b.db")
		writeSQLiteFixture(t, spacedDB)

		plainBase := filepath.Join(dir, "backups")
		decodedChild := filepath.Join(plainBase, "a b.db")
		legacyChild := filepath.Join(plainBase, "a%20b.db")
		if err := os.MkdirAll(decodedChild, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(legacyChild, 0o755); err != nil {
			t.Fatal(err)
		}

		cfgPath := filepath.Join(dir, "litestream.yml")
		cfgYAML := fmt.Sprintf("dbs:\n  - dir: %s\n    pattern: \"*.db\"\n    replica:\n      url: file://%s\n", dbDir, plainBase)
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-json"})
		if err == nil {
			t.Fatal("expected error when both decoded and legacy child directories exist")
		}
		if strings.Contains(err.Error(), "S3 region") {
			t.Errorf("error summary should be backend-neutral, got %q", err.Error())
		}

		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if len(report.Findings) != 1 {
			t.Fatalf("findings count = %d, want 1: %+v", len(report.Findings), report.Findings)
		}
		got := report.Findings[0]
		if got.Status != "error" || got.DBPath != spacedDB || got.ReplicaType != "file" {
			t.Fatalf("finding = %+v, want error/file for %q", got, spacedDB)
		}
		if !strings.Contains(got.Message, legacyChild) || !strings.Contains(got.Message, decodedChild) {
			t.Errorf("message = %q, want both child legacy %q and canonical %q", got.Message, legacyChild, decodedChild)
		}
	})

	t.Run("EscapedBaseWarningDoesNotAbortSiblingS3Fix", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		t.Setenv("AWS_ACCESS_KEY_ID", "test")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
		t.Setenv("AWS_REGION", "us-east-1")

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
			w.WriteHeader(http.StatusBadRequest)
		}))
		defer server.Close()
		t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

		dbDir := filepath.Join(dir, "dbs")
		if err := os.Mkdir(dbDir, 0o755); err != nil {
			t.Fatal(err)
		}
		writeSQLiteFixture(t, filepath.Join(dbDir, "app.db"))

		decodedBase := filepath.Join(dir, "daily backup")
		legacyBase := filepath.Join(dir, "daily%20backup")
		if err := os.MkdirAll(decodedBase, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(legacyBase, "app.db"), 0o755); err != nil {
			t.Fatal(err)
		}

		cfgPath := filepath.Join(dir, "litestream.yml")
		cfgYAML := fmt.Sprintf(`dbs:
  - dir: %s
    pattern: "*.db"
    replica:
      url: file://%s

  - path: /tmp/s3.db
    replica:
      url: s3://dr-bucket/app
`, dbDir, legacyBase)
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"}); err != nil {
			t.Fatalf("DoctorCommand.Run(-fix): %v", err)
		}

		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if !report.Fixed {
			t.Fatalf("expected report.Fixed=true, got false (findings=%+v)", report.Findings)
		}

		updated, err := os.ReadFile(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(updated), "region: eu-west-1") {
			t.Fatalf("expected S3 region to be pinned in config:\n%s", string(updated))
		}
	})
}

func TestDoctorCommand_FileReplicaSuggestedPathRoundTrip(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX path round-trip test")
	}

	tests := []struct {
		name      string
		rawURL    string
		wantURL   bool
		setEnvKey string
		setEnvVal string
	}{
		{
			name:    "HashCommentAndSpace",
			rawURL:  "file://var/daily%20%23one",
			wantURL: true,
		},
		{
			name:      "EnvVarDollarAndHash",
			rawURL:    `file://var/daily%20%24MY_VAR%20%23one`,
			wantURL:   true,
			setEnvKey: "MY_VAR",
			setEnvVal: "EXPANDED_SHOULD_NOT_APPEAR",
		},
		{
			name:    "OpaqueDrivePathRelativeOnNonWindows",
			rawURL:  "file:C:/backup",
			wantURL: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := isolateAWSEnv(t)
			if tt.setEnvKey != "" {
				t.Setenv(tt.setEnvKey, tt.setEnvVal)
			}

			origYAML := fmt.Sprintf("dbs:\n  - path: /tmp/app.db\n    replica:\n      url: %s\n", tt.rawURL)
			origCfg, err := ParseConfigNoLog(strings.NewReader(origYAML), true)
			if err != nil {
				t.Fatalf("parse original config: %v", err)
			}
			origClient, err := newFileReplicaClientFromConfig(origCfg.DBs[0].Replica, nil)
			if err != nil {
				t.Fatalf("newFileReplicaClientFromConfig(original): %v", err)
			}

			cfgPath := filepath.Join(dir, "litestream.yml")
			if err := os.WriteFile(cfgPath, []byte(origYAML), 0o600); err != nil {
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
			if len(report.Findings) != 1 || report.Findings[0].Status != "warn" {
				t.Fatalf("findings = %+v, want single warn finding", report.Findings)
			}
			sug := report.Findings[0].Suggestion

			// Extract the suggested `path: ...` snippet from `'path: ...'`.
			idx := strings.Index(sug, "'path: ")
			if idx == -1 {
				t.Fatalf("suggestion %q missing 'path: ...' snippet", sug)
			}
			rest := sug[idx+1:]
			endIdx := strings.LastIndex(rest, "'")
			if endIdx == -1 {
				t.Fatalf("suggestion %q missing closing quote for path snippet", sug)
			}
			pathLine := rest[:endIdx]

			suggestedPathYAML := fmt.Sprintf("dbs:\n  - path: /tmp/app.db\n    replica:\n      %s\n", pathLine)
			roundTripCfg, err := ParseConfigNoLog(strings.NewReader(suggestedPathYAML), true)
			if err != nil {
				t.Fatalf("parse suggested path config %q: %v", pathLine, err)
			}
			roundTripClient, err := newFileReplicaClientFromConfig(roundTripCfg.DBs[0].Replica, nil)
			if err != nil {
				t.Fatalf("newFileReplicaClientFromConfig(suggested path %q): %v", pathLine, err)
			}
			if roundTripClient.Path() != origClient.Path() {
				t.Errorf("suggested %q resolved to %q, want %q", pathLine, roundTripClient.Path(), origClient.Path())
			}

			if tt.wantURL {
				if !strings.HasPrefix(sug, `use "file:///`) {
					t.Fatalf("suggestion %q missing canonical file:/// URL", sug)
				}
				urlStart := len(`use "`)
				urlEnd := strings.Index(sug[urlStart:], `"`)
				if urlEnd == -1 {
					t.Fatalf("suggestion %q missing closing quote for URL", sug)
				}
				suggestedURL := sug[urlStart : urlStart+urlEnd]
				suggestedURLYAML := fmt.Sprintf("dbs:\n  - path: /tmp/app.db\n    replica:\n      url: %s\n", suggestedURL)
				urlCfg, err := ParseConfigNoLog(strings.NewReader(suggestedURLYAML), true)
				if err != nil {
					t.Fatalf("parse suggested URL config %q: %v", suggestedURL, err)
				}
				urlClient, err := newFileReplicaClientFromConfig(urlCfg.DBs[0].Replica, nil)
				if err != nil {
					t.Fatalf("newFileReplicaClientFromConfig(suggested URL %q): %v", suggestedURL, err)
				}
				if urlClient.Path() != origClient.Path() {
					t.Errorf("suggested URL %q resolved to %q, want %q", suggestedURL, urlClient.Path(), origClient.Path())
				}
			} else if strings.Contains(sug, "file:///") {
				t.Errorf("suggestion %q must not emit file:/// URL for relative path on %s", sug, runtime.GOOS)
			}
		})
	}
}
