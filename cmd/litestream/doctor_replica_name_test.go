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

func TestDoctorCommand_DeprecatedReplicaName_DetectOnly(t *testing.T) {
	t.Run("SingularReplicaNonEmptyWarnsInTableAndJSON", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		cfgPath := filepath.Join(dir, "litestream.yml")
		cfgYAML := `dbs:
  - path: /tmp/app.db
    replica:
      name: primary
      url: file:///tmp/backup
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		// JSON output
		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
			t.Fatalf("Run(-json): %v", err)
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatalf("unmarshal report: %v\nstdout: %s", err, stdout.String())
		}
		if report.Fixed {
			t.Fatalf("expected Fixed=false without -fix")
		}
		var foundWarn bool
		for _, f := range report.Findings {
			if f.DBPath == testingutil.AbsPath(t, "/tmp/app.db") && f.Status == "warn" && strings.Contains(f.Message, "deprecated replica 'name'") {
				foundWarn = true
				if strings.Contains(f.Message, "primary") {
					t.Errorf("message should not echo replica name value: %q", f.Message)
				}
				if !strings.Contains(f.Suggestion, "-fix") {
					t.Errorf("suggestion = %q, want -fix guidance", f.Suggestion)
				}
			}
		}
		if !foundWarn {
			t.Fatalf("expected warn finding for deprecated replica.name, got %+v", report.Findings)
		}

		// Table output
		stdout.Reset()
		stderr.Reset()
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath}); err != nil {
			t.Fatalf("Run(table): %v", err)
		}
		tableOut := stdout.String()
		if !strings.Contains(tableOut, "WARN") || !strings.Contains(tableOut, testingutil.AbsPath(t, "/tmp/app.db")) || !strings.Contains(tableOut, "name") {
			t.Errorf("table output missing expected deprecated replica.name warning:\n%s", tableOut)
		}

		// File must be untouched without -fix.
		afterBytes, err := os.ReadFile(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		if string(afterBytes) != cfgYAML {
			t.Errorf("config modified without -fix:\n%s", string(afterBytes))
		}
	})

	t.Run("LegacyReplicasWarnsBothReplicasAndName", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		cfgPath := filepath.Join(dir, "legacy.yml")
		cfgYAML := `dbs:
  - path: /tmp/legacy.db
    replicas:
      - name: s3-backup
        url: file:///tmp/backup
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
			t.Fatalf("Run(-json): %v", err)
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		var foundReplicas, foundName bool
		for _, f := range report.Findings {
			if f.DBPath == testingutil.AbsPath(t, "/tmp/legacy.db") && f.Status == "warn" {
				if strings.Contains(f.Message, "deprecated 'replicas'") {
					foundReplicas = true
				}
				if strings.Contains(f.Message, "deprecated replica 'name'") {
					foundName = true
					if strings.Contains(f.Message, "s3-backup") {
						t.Errorf("message should not echo replica name value: %q", f.Message)
					}
				}
			}
		}
		if !foundReplicas || !foundName {
			t.Fatalf("expected both replicas and name warnings, got %+v", report.Findings)
		}
	})

	t.Run("EmptyNullAndEnvNameValuesDetected", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		cfgPath := filepath.Join(dir, "empty-names.yml")
		cfgYAML := `dbs:
  - path: /tmp/null-implicit.db
    replica:
      name: # empty comment
      url: file:///tmp/b1
  - path: /tmp/empty-str.db
    replica:
      name: ""
      url: file:///tmp/b2
  - path: /tmp/explicit-null.db
    replica:
      name: null
      url: file:///tmp/b3
  - path: /tmp/unset-env.db
    replica:
      name: $LITESTREAM_TEST_UNSET_NAME
      url: file:///tmp/b4
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
			t.Fatalf("Run(-json): %v", err)
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}

		flagged := make(map[string]bool)
		for _, f := range report.Findings {
			if f.Status == "warn" && strings.Contains(f.Message, "deprecated replica 'name'") {
				flagged[f.DBPath] = true
			}
		}
		for _, wantPath := range []string{
			"/tmp/null-implicit.db",
			"/tmp/empty-str.db",
			"/tmp/explicit-null.db",
			"/tmp/unset-env.db",
		} {
			if !flagged[testingutil.AbsPath(t, wantPath)] {
				t.Errorf("expected deprecated replica 'name' warning for %s; findings: %+v", wantPath, report.Findings)
			}
		}
	})

	t.Run("YAMLAnchorsAliasesMergesAndCommentsDetected", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		cfgPath := filepath.Join(dir, "anchors.yml")
		cfgYAML := `x-rep: &shared_rep
  name: shared-name
  url: file:///tmp/b1
x-defaults: &defaults
  name: merged-name
dbs:
  - path: /tmp/anchored-rep.db
    replica: &rep1
      # comment before name
      name: anchored-rep-name # inline comment
      url: file:///tmp/b2
  - path: /tmp/anchored-val.db
    replica:
      name: &name_anchor anchored-val
      url: file:///tmp/b3
  - path: /tmp/aliased-rep.db
    replica: *shared_rep
  - path: /tmp/merged-rep.db
    replica:
      <<: *defaults
      url: file:///tmp/b4
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
			t.Fatalf("Run(-json): %v", err)
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}

		flagged := make(map[string]bool)
		for _, f := range report.Findings {
			if f.Status == "warn" && strings.Contains(f.Message, "deprecated replica 'name'") {
				flagged[f.DBPath] = true
			}
		}
		for _, wantPath := range []string{
			"/tmp/anchored-rep.db",
			"/tmp/anchored-val.db",
			"/tmp/aliased-rep.db",
			"/tmp/merged-rep.db",
		} {
			if !flagged[testingutil.AbsPath(t, wantPath)] {
				t.Errorf("expected deprecated replica 'name' warning for %s; findings: %+v", wantPath, report.Findings)
			}
		}
	})

	t.Run("StdinOmitsFixFlagFromSuggestionAndRefusesFix", func(t *testing.T) {
		isolateAWSEnv(t)
		cfgYAML := "dbs:\n  - path: /tmp/stdin.db\n    replica:\n      name: primary\n      url: file:///tmp/backup\n"

		// JSON output
		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{
			stdin:  strings.NewReader(cfgYAML),
			stdout: &stdout,
			stderr: &stderr,
		}
		if err := cmd.Run(t.Context(), []string{"-config", "-", "-json"}); err != nil {
			t.Fatalf("Run(stdin, -json): %v", err)
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		var foundWarn bool
		for _, f := range report.Findings {
			if f.Status == "warn" && strings.Contains(f.Message, "deprecated replica 'name'") {
				foundWarn = true
				if strings.Contains(f.Suggestion, "-fix") {
					t.Errorf("stdin suggestion should not recommend -fix: %q", f.Suggestion)
				}
			}
		}
		if !foundWarn {
			t.Fatalf("expected warn finding for deprecated replica.name, got %+v", report.Findings)
		}

		// Table output
		stdout.Reset()
		stderr.Reset()
		cmd.stdin = strings.NewReader(cfgYAML)
		if err := cmd.Run(t.Context(), []string{"-config", "-"}); err != nil {
			t.Fatalf("Run(stdin, table): %v", err)
		}
		if !strings.Contains(stdout.String(), "WARN") || !strings.Contains(stdout.String(), "deprecated replica 'name'") {
			t.Errorf("stdin table output missing warning:\n%s", stdout.String())
		}

		// Stdin with -fix must fail.
		stdout.Reset()
		stderr.Reset()
		cmd.stdin = strings.NewReader(cfgYAML)
		if err := cmd.Run(t.Context(), []string{"-config", "-", "-fix"}); err == nil {
			t.Fatal("expected error for -fix with stdin")
		}
	})

	t.Run("DoesNotLeakExpandedEnvOrAliasedSecret", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		const secretMarker = "SECRET_MARKER_DO_NOT_LEAK_1715"
		t.Setenv("LITESTREAM_TEST_SECRET_1715", secretMarker)

		cfgPath := filepath.Join(dir, "secret-name.yml")
		cfgYAML := `x-secret: &shared $LITESTREAM_TEST_SECRET_1715
dbs:
  - path: /tmp/env-file.db
    replica:
      name: $LITESTREAM_TEST_SECRET_1715
      url: file:///tmp/b1
  - path: /tmp/alias-file.db
    replica:
      name: *shared
      url: file:///tmp/b2
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		// File JSON, File table, Stdin JSON, Stdin table, and refused -fix must never leak secretMarker.
		runs := []struct {
			name       string
			args       []string
			stdin      string
			wantErrSub string
		}{
			{name: "FileJSON", args: []string{"-config", cfgPath, "-json"}},
			{name: "FileTable", args: []string{"-config", cfgPath}},
			{name: "StdinJSON", args: []string{"-config", "-", "-json"}, stdin: cfgYAML},
			{name: "StdinTable", args: []string{"-config", "-"}, stdin: cfgYAML},
			{name: "RefusedFixJSON", args: []string{"-config", cfgPath, "-fix", "-json"}, wantErrSub: "YAML alias"},
		}
		for _, r := range runs {
			t.Run(r.name, func(t *testing.T) {
				var stdout, stderr bytes.Buffer
				cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
				if r.stdin != "" {
					cmd.stdin = strings.NewReader(r.stdin)
				}
				err := cmd.Run(t.Context(), r.args)
				if r.wantErrSub != "" {
					if err == nil {
						t.Fatalf("expected error containing %q for %s", r.wantErrSub, r.name)
					}
					if !strings.Contains(err.Error(), r.wantErrSub) {
						t.Fatalf("%s error = %q, want substring %q", r.name, err.Error(), r.wantErrSub)
					}
					if strings.Contains(err.Error(), secretMarker) {
						t.Fatalf("%s error leaked secret marker: %q", r.name, err.Error())
					}
					afterBytes, readErr := os.ReadFile(cfgPath)
					if readErr != nil {
						t.Fatal(readErr)
					}
					if string(afterBytes) != cfgYAML {
						t.Fatalf("%s modified config despite refusal:\n%s", r.name, string(afterBytes))
					}
				} else if err != nil {
					t.Fatalf("unexpected error for %s: %v", r.name, err)
				}
				if strings.Contains(stdout.String(), secretMarker) || strings.Contains(stderr.String(), secretMarker) {
					t.Fatalf("%s leaked secret marker!\nstdout:\n%s\nstderr:\n%s", r.name, stdout.String(), stderr.String())
				}
				if !strings.Contains(stdout.String(), "deprecated replica 'name'") {
					t.Errorf("%s missing deprecated replica 'name' warning:\n%s", r.name, stdout.String())
				}
			})
		}
	})

	t.Run("AllReplicaTypesDetected", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		cfgPath := filepath.Join(dir, "types.yml")
		cfgYAML := `dbs:
  - path: /tmp/s3.db
    replica:
      name: s3-rep
      type: s3
      bucket: my-bucket
      region: us-east-1
  - path: /tmp/gcs.db
    replica:
      name: gcs-rep
      url: gs://my-bucket/db
  - path: /tmp/file.db
    replica:
      name: file-rep
      path: /tmp/backup
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
			t.Fatalf("Run(-json): %v", err)
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		flagged := make(map[string]string)
		for _, f := range report.Findings {
			if f.Status == "warn" && strings.Contains(f.Message, "deprecated replica 'name'") {
				flagged[f.DBPath] = f.ReplicaType
			}
		}
		want := map[string]string{
			"/tmp/s3.db":   "s3",
			"/tmp/gcs.db":  "gs",
			"/tmp/file.db": "file",
		}
		for path, wantType := range want {
			if gotType := flagged[testingutil.AbsPath(t, path)]; gotType != wantType {
				t.Errorf("flagged[%s] = %q, want %q; findings: %+v", path, gotType, wantType, report.Findings)
			}
		}
	})
}

func TestDoctorCommand_DeprecatedReplicaName_FixBlockAndFlow(t *testing.T) {
	t.Setenv("BACKUP_SUFFIX", "prod")
	t.Setenv("REPLICA_NAME_ENV", "env-replica")

	cases := []struct {
		name           string
		input          string
		wantExact      string
		wantSubstrings []string
		wantAbsent     []string
		wantOrder      []string
	}{
		{
			name: "BlockFirstKeyWithCommentsAndEnvAndEscapedDollars",
			input: `# Top-level comment
dbs:
  # Database comment
  - path: "/tmp/a-\x24BACKUP_SUFFIX.db"
    # Before replica
    replica: # inline replica comment
      # Before name
      name: primary # inline name comment
      # Before url
      url: "file:///tmp/backup-\u0024BACKUP_SUFFIX-$BACKUP_SUFFIX" # inline url comment
      sync-interval: 1s
`,
			wantSubstrings: []string{
				"# Top-level comment",
				"# Database comment",
				`"/tmp/a-\x24BACKUP_SUFFIX.db"`,
				"# Before replica",
				"replica: # inline replica comment",
				"# Before name",
				"# inline name comment",
				"# Before url",
				`"file:///tmp/backup-\u0024BACKUP_SUFFIX-$BACKUP_SUFFIX" # inline url comment`,
				"sync-interval: 1s",
			},
			wantAbsent: []string{"name:", "primary"},
			wantOrder:  []string{"# Before name", "# inline name comment", "# Before url", "url:", "sync-interval:"},
		},
		{
			name: "BlockMiddleKeyPreservesOrderAndComments",
			input: `dbs:
  - path: /tmp/mid.db
    replica:
      url: file:///tmp/backup
      # keep comment above name
      name: middle-replica
      # keep comment below name
      sync-interval: 2s
`,
			wantSubstrings: []string{
				"url: file:///tmp/backup",
				"# keep comment above name",
				"# keep comment below name",
				"sync-interval: 2s",
			},
			wantAbsent: []string{"name:", "middle-replica"},
			wantOrder:  []string{"url:", "# keep comment above name", "# keep comment below name", "sync-interval:"},
		},
		{
			name: "BlockLastKeyNoTrailingNewline",
			input: `dbs:
  - path: /tmp/eof.db
    replica:
      url: file:///tmp/backup
      name: trailing-eof`,
			wantSubstrings: []string{
				"url: file:///tmp/backup",
			},
			wantAbsent: []string{"name:", "trailing-eof"},
		},
		{
			name: "BlockEmptyNullAndEmptyQuotedValues",
			input: `dbs:
  - path: /tmp/empty1.db
    replica:
      name: # empty comment
      url: file:///tmp/b1
  - path: /tmp/empty2.db
    replica:
      url: file:///tmp/b2
      name: ""
  - path: /tmp/empty3.db
    replica:
      name: ''
      url: file:///tmp/b3
`,
			wantSubstrings: []string{
				"      # empty comment",
				"url: file:///tmp/b1",
				"url: file:///tmp/b2",
				"url: file:///tmp/b3",
			},
			wantAbsent: []string{"name:"},
		},
		{
			name: "BlockQuotedKeysAndValues",
			input: `dbs:
  - path: /tmp/q1.db
    replica:
      "name": "double-quoted"
      url: file:///tmp/b1
  - path: /tmp/q2.db
    replica:
      'name': 'single''quoted'
      url: file:///tmp/b2
`,
			wantSubstrings: []string{
				"url: file:///tmp/b1",
				"url: file:///tmp/b2",
			},
			wantAbsent: []string{`"name"`, `'name'`, "double-quoted", "single"},
		},
		{
			name: "BlockMultilineQuotedAndBlockScalarsAndNextLinePlain",
			input: `dbs:
  - path: /tmp/m1.db
    replica:
      name: "line 1
        line 2"
      url: file:///tmp/b1
  - path: /tmp/m2.db
    replica:
      name: |-
        block-line-1
        # hash inside block scalar
        block-line-2
      # comment after block scalar
      url: file:///tmp/b2
  - path: /tmp/m3.db
    replica:
      name:
        next-line-plain
      url: file:///tmp/b3
`,
			wantSubstrings: []string{
				"url: file:///tmp/b1",
				"# comment after block scalar",
				"url: file:///tmp/b2",
				"url: file:///tmp/b3",
			},
			wantAbsent: []string{"name:", "line 1", "line 2", "block-line-1", "block-line-2", "next-line-plain"},
		},
		{
			name: "BlockEnvVarName",
			input: `dbs:
  - path: /tmp/env.db
    replica:
      name: $REPLICA_NAME_ENV
      url: file:///tmp/backup-$BACKUP_SUFFIX
`,
			wantSubstrings: []string{
				"url: file:///tmp/backup-$BACKUP_SUFFIX",
			},
			wantAbsent: []string{"name:", "REPLICA_NAME_ENV"},
		},
		{
			name:  "UTF8BOMAndCRLF",
			input: "\xEF\xBB\xBFdbs:\r\n  - path: /tmp/bom.db\r\n    replica:\r\n      name: bom-name\r\n      url: file:///tmp/backup\r\n",
			wantSubstrings: []string{
				"\xEF\xBB\xBFdbs:\r\n",
				"replica:\r\n",
				"      url: file:///tmp/backup\r\n",
			},
			wantAbsent: []string{"name:", "bom-name"},
		},
		{
			name: "FlowFirstMiddleLastAndTrailingComma",
			input: `dbs:
  - path: /tmp/f1.db
    replica: {name: first, url: file:///tmp/b1}
  - path: /tmp/f2.db
    replica: {type: file, name: middle, path: /tmp/b2}
  - path: /tmp/f3.db
    replica: {url: file:///tmp/b3, name: last}
  - path: /tmp/f4.db
    replica: {url: file:///tmp/b4, name: last-comma,}
`,
			wantSubstrings: []string{
				"replica: {url: file:///tmp/b1}",
				"replica: {type: file, path: /tmp/b2}",
				"replica: {url: file:///tmp/b3}",
				"replica: {url: file:///tmp/b4, }",
			},
			wantAbsent: []string{"name:", "first", "middle", "last"},
		},
		{
			name: "FlowEmptyAndQuotedWithCommasAndBraces",
			input: `dbs:
  - path: /tmp/fe1.db
    replica: {name: , url: file:///tmp/b1}
  - path: /tmp/fe2.db
    replica: {url: file:///tmp/b2, name: }
  - path: /tmp/fe3.db
    replica: {name: "a, b}c", url: file:///tmp/b3}
`,
			wantSubstrings: []string{
				"replica: {url: file:///tmp/b1}",
				"replica: {url: file:///tmp/b2 }",
				"replica: {url: file:///tmp/b3}",
			},
			wantAbsent: []string{"name:", "a, b}c"},
		},
		{
			name: "BlockScalarWithOutdentedCommentAndHeaderCommentPreserved",
			input: `dbs:
  - path: /tmp/bs1.db
    replica:
      name: |-
          content-line
        # keep outdented comment
      url: file:///tmp/b1
  - path: /tmp/bs2.db
    replica:
      name: |- # keep header comment
        header-content
      url: file:///tmp/b2
  - path: /tmp/bs3.db
    replica:
      name:
        |- # keep nextline header comment
          old
      url: file:///tmp/b3
  - path: /tmp/bs4.db
    replica:
      name:
        |-
          old
        # keep nextline outdented comment
      url: file:///tmp/b4
`,
			wantExact: `dbs:
  - path: /tmp/bs1.db
    replica:
        # keep outdented comment
      url: file:///tmp/b1
  - path: /tmp/bs2.db
    replica:
      # keep header comment
      url: file:///tmp/b2
  - path: /tmp/bs3.db
    replica:
      # keep nextline header comment
      url: file:///tmp/b3
  - path: /tmp/bs4.db
    replica:
        # keep nextline outdented comment
      url: file:///tmp/b4
`,
		},
		{
			name: "BlankOnlyBlockScalarKeepChompingIndentationVariants",
			input: "dbs:\n" +
				"  - path: /tmp/lit-comment.db\n" +
				"    replica:\n" +
				"      name: |+\n" +
				strings.Repeat(" ", 10) + "\n" +
				"        # keep literal comment\n" +
				"      url: file:///tmp/b1\n" +
				"  - path: /tmp/fold-comment.db\n" +
				"    replica:\n" +
				"      name: >+\n" +
				strings.Repeat(" ", 10) + "\n" +
				"        # keep folded comment\n" +
				"      url: file:///tmp/b2\n" +
				"  - path: /tmp/lit-content.db\n" +
				"    replica:\n" +
				"      name: |+\n" +
				strings.Repeat(" ", 8) + "\n" +
				"        # literal scalar content\n" +
				"      url: file:///tmp/b3\n" +
				"  - path: /tmp/fold-content.db\n" +
				"    replica:\n" +
				"      name: >+\n" +
				strings.Repeat(" ", 8) + "\n" +
				"        # folded scalar content\n" +
				"      url: file:///tmp/b4\n",
			wantExact: "dbs:\n" +
				"  - path: /tmp/lit-comment.db\n" +
				"    replica:\n" +
				"        # keep literal comment\n" +
				"      url: file:///tmp/b1\n" +
				"  - path: /tmp/fold-comment.db\n" +
				"    replica:\n" +
				"        # keep folded comment\n" +
				"      url: file:///tmp/b2\n" +
				"  - path: /tmp/lit-content.db\n" +
				"    replica:\n" +
				"      url: file:///tmp/b3\n" +
				"  - path: /tmp/fold-content.db\n" +
				"    replica:\n" +
				"      url: file:///tmp/b4\n",
		},
		{
			name: "QuotedScalarAdjacentInlineComments",
			input: `dbs:
  - path: /tmp/adj-dq.db
    replica:
      name: "old"# keep dq
      url: file:///tmp/b1
  - path: /tmp/adj-sq.db
    replica:
      name: 'old'# keep sq
      url: file:///tmp/b2
  - path: /tmp/plain-hash.db
    replica:
      name: plain#data
      url: file:///tmp/b3
`,
			wantExact: `dbs:
  - path: /tmp/adj-dq.db
    replica:
      # keep dq
      url: file:///tmp/b1
  - path: /tmp/adj-sq.db
    replica:
      # keep sq
      url: file:///tmp/b2
  - path: /tmp/plain-hash.db
    replica:
      url: file:///tmp/b3
`,
		},
		{
			name: "BlockAndFlowTaggedScalars",
			input: `dbs:
  - path: /tmp/t1.db
    replica:
      name: !!str "tagged-dq" # keep dq comment
      url: file:///tmp/b1
  - path: /tmp/t2.db
    replica:
      name: !!str 'tagged-sq'
      url: file:///tmp/b2
  - path: /tmp/t3.db
    replica:
      name: !!str tagged-plain
      url: file:///tmp/b3
  - path: /tmp/t4.db
    replica:
      name: !!null
      url: file:///tmp/b4
  - path: /tmp/t5.db
    replica:
      name: !!str
      url: file:///tmp/b5
  - path: /tmp/t6.db
    replica:
      name: !!str # keep empty str comment
      url: file:///tmp/b6
  - path: /tmp/t7.db
    replica: {name: !!str "flow-dq", url: file:///tmp/b7}
  - path: /tmp/t8.db
    replica: {url: file:///tmp/b8, name: !!str 'flow-sq'}
  - path: /tmp/t9.db
    replica: {name: !!null , url: file:///tmp/b9}
  - path: /tmp/t10.db
    replica: {name: !!str , url: file:///tmp/b10}
`,
			wantExact: `dbs:
  - path: /tmp/t1.db
    replica:
      # keep dq comment
      url: file:///tmp/b1
  - path: /tmp/t2.db
    replica:
      url: file:///tmp/b2
  - path: /tmp/t3.db
    replica:
      url: file:///tmp/b3
  - path: /tmp/t4.db
    replica:
      url: file:///tmp/b4
  - path: /tmp/t5.db
    replica:
      url: file:///tmp/b5
  - path: /tmp/t6.db
    replica:
      # keep empty str comment
      url: file:///tmp/b6
  - path: /tmp/t7.db
    replica: {url: file:///tmp/b7}
  - path: /tmp/t8.db
    replica: {url: file:///tmp/b8}
  - path: /tmp/t9.db
    replica: {url: file:///tmp/b9}
  - path: /tmp/t10.db
    replica: {url: file:///tmp/b10}
`,
		},
		{
			name: "FlowBareImplicitNullKeys",
			input: `dbs:
  - path: /tmp/bare1.db
    replica: {name, url: file:///tmp/b1}
  - path: /tmp/bare2.db
    replica: {url: file:///tmp/b2, name}
`,
			wantSubstrings: []string{
				"replica: {url: file:///tmp/b1}",
				"replica: {url: file:///tmp/b2}",
			},
			wantAbsent: []string{"name"},
		},
		{
			name: "FlowMultilinePlainScalarFirstMiddleLast",
			input: `dbs:
  - path: /tmp/mp1.db
    replica: {name: old
      continued, url: file:///tmp/b1}
  - path: /tmp/mp2.db
    replica: {type: file, name: mid
      continued, path: /tmp/b2}
  - path: /tmp/mp3.db
    replica: {url: file:///tmp/b3, name: last
      continued}
`,
			wantSubstrings: []string{
				"replica: {url: file:///tmp/b1}",
				"replica: {type: file, path: /tmp/b2}",
				"replica: {url: file:///tmp/b3}",
			},
			wantAbsent: []string{"name:", "continued"},
		},
		{
			name: "FlowMultilineWithCommentsPreserved",
			input: `dbs:
  - path: /tmp/fm1.db
    replica: {
      # keep comment 1
      name: multi-first,
      url: file:///tmp/b1
    }
  - path: /tmp/fm2.db
    replica: {
      url: file:///tmp/b2, # keep inline comment
      name: multi-last
    }
  - path: /tmp/fm3.db
    replica: {name: old # keep note
      # keep standalone
      , url: file:///tmp/b3}
`,
			wantSubstrings: []string{
				"# keep comment 1",
				"url: file:///tmp/b1",
				"url: file:///tmp/b2 # keep inline comment",
				"# keep note",
				"# keep standalone",
				"url: file:///tmp/b3}",
			},
			wantAbsent: []string{"name:", "multi-first", "multi-last", "old"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := isolateAWSEnv(t)
			cfgPath := filepath.Join(dir, tc.name+".yml")
			if err := os.WriteFile(cfgPath, []byte(tc.input), 0o640); err != nil {
				t.Fatal(err)
			}
			origInfo, err := os.Lstat(cfgPath)
			if err != nil {
				t.Fatal(err)
			}

			var stdout, stderr bytes.Buffer
			cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
			if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"}); err != nil {
				t.Fatalf("first Run(-fix): %v\nstdout: %s\nstderr: %s", err, stdout.String(), stderr.String())
			}

			var firstReport DoctorReport
			if err := json.Unmarshal(stdout.Bytes(), &firstReport); err != nil {
				t.Fatalf("unmarshal first report: %v\nstdout: %s", err, stdout.String())
			}
			if !firstReport.Fixed {
				t.Fatalf("firstReport.Fixed = false, want true: %+v", firstReport)
			}
			var foundFixed bool
			for _, f := range firstReport.Findings {
				if f.Status != "ok" {
					t.Errorf("finding after fix = %+v, want status=ok", f)
				}
				if f.Fixed {
					foundFixed = true
				}
			}
			if !foundFixed {
				t.Errorf("expected at least one Fixed=true finding: %+v", firstReport.Findings)
			}

			firstBytes, err := os.ReadFile(cfgPath)
			if err != nil {
				t.Fatal(err)
			}
			firstStr := string(firstBytes)
			if tc.wantExact != "" && firstStr != tc.wantExact {
				t.Errorf("updated config mismatch:\ngot:\n%s\nwant:\n%s", firstStr, tc.wantExact)
			}
			for _, sub := range tc.wantSubstrings {
				if !strings.Contains(firstStr, sub) {
					t.Errorf("updated config missing %q:\n%s", sub, firstStr)
				}
			}
			for _, abs := range tc.wantAbsent {
				if strings.Contains(firstStr, abs) {
					t.Errorf("updated config still contains %q:\n%s", abs, firstStr)
				}
			}
			lastIdx := -1
			for _, ord := range tc.wantOrder {
				idx := strings.Index(firstStr, ord)
				if idx < 0 {
					t.Errorf("updated config missing ordered token %q:\n%s", ord, firstStr)
					break
				}
				if idx <= lastIdx {
					t.Errorf("key/comment order broken around %q:\n%s", ord, firstStr)
				}
				lastIdx = idx
			}

			// Verify file permissions preserved.
			firstInfo, err := os.Lstat(cfgPath)
			if err != nil {
				t.Fatal(err)
			}
			if firstInfo.Mode().Perm() != origInfo.Mode().Perm() {
				t.Errorf("mode = %o, want %o preserved", firstInfo.Mode().Perm(), origInfo.Mode().Perm())
			}

			// Verify resulting config parses cleanly with no replica.Name.
			parsed, err := ParseConfigNoLog(bytes.NewReader(firstBytes), true)
			if err != nil {
				t.Fatalf("ParseConfigNoLog(updated): %v\n%s", err, firstStr)
			}
			for i, db := range parsed.DBs {
				if db.Replica == nil {
					t.Fatalf("db[%d].Replica is nil", i)
				}
				if db.Replica.Name != "" {
					t.Errorf("db[%d].Replica.Name = %q, want empty", i, db.Replica.Name)
				}
			}

			// Idempotent double -fix must not rewrite file or change inode.
			stdout.Reset()
			stderr.Reset()
			if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"}); err != nil {
				t.Fatalf("second Run(-fix): %v\nstdout: %s", err, stdout.String())
			}
			var secondReport DoctorReport
			if err := json.Unmarshal(stdout.Bytes(), &secondReport); err != nil {
				t.Fatalf("unmarshal second report: %v", err)
			}
			if secondReport.Fixed {
				t.Errorf("second -fix unexpectedly set Fixed=true: %+v", secondReport)
			}
			for _, f := range secondReport.Findings {
				if f.Status != "ok" {
					t.Errorf("second -fix finding = %+v, want status=ok", f)
				}
			}
			secondInfo, err := os.Lstat(cfgPath)
			if err != nil {
				t.Fatal(err)
			}
			if !os.SameFile(firstInfo, secondInfo) {
				t.Errorf("second -fix replaced file inode")
			}
			secondBytes, err := os.ReadFile(cfgPath)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(firstBytes, secondBytes) {
				t.Errorf("second -fix changed file bytes")
			}
		})
	}
}

func TestDoctorCommand_DeprecatedReplicaName_FixCombined(t *testing.T) {
	t.Run("CombinedWithDeprecatedReplicasBlockAndFlow", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		cfgPath := filepath.Join(dir, "combined-replicas.yml")
		cfgYAML := `# Combined replicas + replica.name
dbs:
  - path: /tmp/dash-first.db
    replicas:
      # Comment above dash
      - name: first-on-dash
        url: file:///tmp/b1
        sync-interval: 1s
  - path: /tmp/dash-second.db
    replicas:
      - url: file:///tmp/b2
        name: second-key
  - path: /tmp/flow.db
    replicas: [{name: flow-name, url: file:///tmp/b3}]
  - path: /tmp/flow-multiline.db
    replicas: [{name: multi
      continued, url: file:///tmp/b4}]
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o640); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"}); err != nil {
			t.Fatalf("first Run(-fix): %v\nstdout: %s\nstderr: %s", err, stdout.String(), stderr.String())
		}

		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatalf("unmarshal report: %v\nstdout: %s", err, stdout.String())
		}
		if !report.Fixed {
			t.Fatalf("report.Fixed = false, want true")
		}
		var fixedReplicas, fixedNames int
		for _, f := range report.Findings {
			if f.Status != "ok" {
				t.Errorf("finding = %+v, want status=ok", f)
			}
			if f.Fixed && strings.Contains(f.Message, "migrated deprecated 'replicas'") {
				fixedReplicas++
			}
			if f.Fixed && strings.Contains(f.Message, "removed deprecated replica 'name'") {
				fixedNames++
			}
		}
		if fixedReplicas != 4 || fixedNames != 4 {
			t.Fatalf("fixedReplicas=%d fixedNames=%d, want 4 and 4; findings: %+v", fixedReplicas, fixedNames, report.Findings)
		}

		gotBytes, err := os.ReadFile(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		got := string(gotBytes)
		for _, want := range []string{
			"# Combined replicas + replica.name",
			"# Comment above dash",
			"url: file:///tmp/b1",
			"sync-interval: 1s",
			"url: file:///tmp/b2",
			"replica: {url: file:///tmp/b3}",
			"replica: {url: file:///tmp/b4}",
		} {
			if !strings.Contains(got, want) {
				t.Errorf("updated config missing %q:\n%s", want, got)
			}
		}
		for _, abs := range []string{"replicas:", "name:", "first-on-dash", "second-key", "flow-name", "continued"} {
			if strings.Contains(got, abs) {
				t.Errorf("updated config still contains %q:\n%s", abs, got)
			}
		}

		// Idempotent second -fix leaves bytes and inode untouched.
		firstInfo, err := os.Lstat(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		stdout.Reset()
		stderr.Reset()
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-fix"}); err != nil {
			t.Fatalf("second Run(-fix, table): %v\nstdout: %s", err, stdout.String())
		}
		if strings.Contains(stdout.String(), "WARN") || strings.Contains(stdout.String(), "ERROR") {
			t.Errorf("second -fix table output should have no WARN/ERROR:\n%s", stdout.String())
		}
		secondInfo, err := os.Lstat(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		if !os.SameFile(firstInfo, secondInfo) {
			t.Errorf("second -fix replaced file inode")
		}
	})

	t.Run("TripleCombinedWithS3RegionPinningAndDeprecatedReplicas", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		t.Setenv("AWS_REGION", "us-east-1")
		t.Setenv("BUCKET_TAG", "v1")

		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			if _, ok := r.URL.Query()["location"]; ok {
				fmt.Fprint(w, `<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">eu-west-1</LocationConstraint>`)
				return
			}
			fmt.Fprint(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>bucket</Name><IsTruncated>false</IsTruncated></ListBucketResult>`)
		}))
		defer server.Close()
		t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

		cfgPath := filepath.Join(dir, "triple-combined.yml")
		cfgYAML := `# Triple combined S3 + replicas + replica.name
dbs:
  - path: /tmp/singular.db
    replica:
      name: singular-s3
      url: s3://singular-bucket/db
  - path: "/tmp/block-\x24BUCKET_TAG.db"
    replicas:
      # Block S3 replica comment
      - name: dash-s3
        url: s3://block-bucket/db-$BUCKET_TAG
  - path: /tmp/flow.db
    replicas: [{name: flow-s3, url: s3://flow-bucket/db}]
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o640); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"}); err != nil {
			t.Fatalf("first Run(-fix): %v\nstdout: %s\nstderr: %s", err, stdout.String(), stderr.String())
		}

		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatalf("unmarshal report: %v\nstdout: %s", err, stdout.String())
		}
		if !report.Fixed {
			t.Fatalf("report.Fixed = false, want true")
		}
		// DB0: name + S3 (2); DB1: replicas + name + S3 (3); DB2: replicas + name + S3 (3) => 8 findings, all ok & Fixed=true.
		if len(report.Findings) != 8 {
			t.Fatalf("findings count = %d, want 8: %+v", len(report.Findings), report.Findings)
		}
		for i, f := range report.Findings {
			if f.Status != "ok" || !f.Fixed {
				t.Errorf("finding[%d] = %+v, want status=ok and Fixed=true", i, f)
			}
		}

		gotBytes, err := os.ReadFile(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		got := string(gotBytes)
		for _, want := range []string{
			"# Triple combined S3 + replicas + replica.name",
			`"/tmp/block-\x24BUCKET_TAG.db"`,
			"# Block S3 replica comment",
			"s3://block-bucket/db-$BUCKET_TAG",
			"region: eu-west-1",
			"replica: {region: eu-west-1, url: s3://flow-bucket/db}",
		} {
			if !strings.Contains(got, want) {
				t.Errorf("updated config missing %q:\n%s", want, got)
			}
		}
		for _, abs := range []string{"replicas:", "name:", "singular-s3", "dash-s3", "flow-s3"} {
			if strings.Contains(got, abs) {
				t.Errorf("updated config still contains %q:\n%s", abs, got)
			}
		}

		parsed, err := ParseConfigNoLog(bytes.NewReader(gotBytes), true)
		if err != nil {
			t.Fatalf("ParseConfigNoLog(updated): %v", err)
		}
		for i, db := range parsed.DBs {
			if db.Replica == nil || len(db.Replicas) != 0 {
				t.Errorf("db[%d] still using Replicas: %+v", i, db)
			}
			if db.Replica != nil {
				if db.Replica.Name != "" {
					t.Errorf("db[%d].Replica.Name = %q, want empty", i, db.Replica.Name)
				}
				if db.Replica.Region != "eu-west-1" {
					t.Errorf("db[%d].Replica.Region = %q, want eu-west-1", i, db.Replica.Region)
				}
			}
		}

		// Idempotent second -fix leaves bytes and inode untouched.
		firstInfo, err := os.Lstat(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		stdout.Reset()
		stderr.Reset()
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"}); err != nil {
			t.Fatalf("second Run(-fix): %v\nstdout: %s", err, stdout.String())
		}
		var rep2 DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &rep2); err != nil {
			t.Fatal(err)
		}
		if rep2.Fixed {
			t.Errorf("second -fix set Fixed=true: %+v", rep2)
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

func TestDoctorCommand_DeprecatedReplicaName_RefusesUnsafeFix(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml string
	}{
		{
			name: "MultiDocumentYAML",
			yaml: "dbs:\n  - path: /tmp/a.db\n    replica:\n      name: foo\n      url: file:///tmp/b1\n---\nother: true\n",
		},
		{
			name: "AnchoredRootMapping",
			yaml: "&root\ndbs:\n  - path: /tmp/a.db\n    replica:\n      name: foo\n      url: file:///tmp/b1\n",
		},
		{
			name: "AnchoredReplicaMapping",
			yaml: "dbs:\n  - path: /tmp/a.db\n    replica: &rep\n      name: foo\n      url: file:///tmp/b1\n",
		},
		{
			name: "AnchoredNameValue",
			yaml: "dbs:\n  - path: /tmp/a.db\n    replica:\n      name: &n foo\n      url: file:///tmp/b1\n",
		},
		{
			name: "AliasReplicaMapping",
			yaml: "x-rep: &rep\n  name: foo\n  url: file:///tmp/b1\ndbs:\n  - path: /tmp/a.db\n    replica: *rep\n",
		},
		{
			name: "AliasNameValue",
			yaml: "x-name: &n foo\ndbs:\n  - path: /tmp/a.db\n    replica:\n      name: *n\n      url: file:///tmp/b1\n",
		},
		{
			name: "MergeKeyInReplicaMapping",
			yaml: "x-defaults: &defaults\n  name: foo\ndbs:\n  - path: /tmp/a.db\n    replica:\n      <<: *defaults\n      url: file:///tmp/b1\n",
		},
		{
			name: "DuplicateNameKey",
			yaml: "dbs:\n  - path: /tmp/a.db\n    replica:\n      name: first\n      name: second\n      url: file:///tmp/b1\n",
		},
		{
			name: "NameAsOnlyKeyInReplica",
			yaml: "dbs:\n  - path: /tmp/a.db\n    replica:\n      name: only-key\n",
		},
		{
			name: "MultilineValueWithEmbeddedCommentRefused",
			yaml: "dbs:\n  - path: /tmp/a.db\n    replica:\n      name:\n        # keep embedded comment\n        old\n      url: file:///tmp/b1\n",
		},
		{
			name: "BlockTagLineCommentRefused",
			yaml: "dbs:\n  - path: /tmp/a.db\n    replica:\n      name: !!str # keep tag comment\n        old\n      url: file:///tmp/b1\n",
		},
		{
			name: "FlowCommentBetweenKeyAndValueRefused",
			yaml: "dbs:\n  - path: /tmp/a.db\n    replica: {name: # keep\n      old, url: file:///tmp/b1}\n",
		},
		{
			name: "FlowCommentBeforeQuotedLastValueRefused",
			yaml: "dbs:\n  - path: /tmp/a.db\n    replica: {url: file:///tmp/b1, name: # keep\n      \"old\"}\n",
		},
		{
			name: "LegacyFlowCommentBetweenKeyAndValueRefused",
			yaml: "dbs:\n  - path: /tmp/a.db\n    replicas: [{name: # keep\n      old, url: file:///tmp/b1}]\n",
		},
		{
			name: "UnfixableSiblingAbortsFixAtomically",
			yaml: "dbs:\n  - path: /tmp/ok.db\n    replica:\n      name: removable\n      url: file:///tmp/b1\n  - path: /tmp/bad.db\n    replicas:\n      - url: file:///tmp/b2\n      - url: file:///tmp/b3\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := isolateAWSEnv(t)
			cfgPath := filepath.Join(dir, tc.name+".yml")
			if err := os.WriteFile(cfgPath, []byte(tc.yaml), 0o600); err != nil {
				t.Fatal(err)
			}
			origInfo, err := os.Lstat(cfgPath)
			if err != nil {
				t.Fatal(err)
			}
			var stdout, stderr bytes.Buffer
			err = (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"})
			if err == nil {
				t.Fatalf("expected -fix to refuse %s", tc.name)
			}
			afterInfo, err := os.Lstat(cfgPath)
			if err != nil {
				t.Fatal(err)
			}
			if !os.SameFile(origInfo, afterInfo) {
				t.Errorf("%s: file inode changed despite refusal", tc.name)
			}
			afterBytes, err := os.ReadFile(cfgPath)
			if err != nil {
				t.Fatal(err)
			}
			if string(afterBytes) != tc.yaml {
				t.Errorf("%s: config was modified:\n%s", tc.name, string(afterBytes))
			}
		})
	}
}
