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

func TestDoctorCommand_DeprecatedReplicas_DetectOnly(t *testing.T) {
	t.Run("SingleElementBlockWarnsInTableAndJSON", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		cfgPath := filepath.Join(dir, "litestream.yml")
		cfgYAML := `dbs:
  - path: /tmp/app.db
    replicas:
      - url: file:///tmp/backup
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
			if f.DBPath == testingutil.AbsPath(t, "/tmp/app.db") && f.Status == "warn" && strings.Contains(f.Message, "replicas") {
				foundWarn = true
				if !strings.Contains(f.Suggestion, "-fix") {
					t.Errorf("suggestion = %q, want -fix guidance", f.Suggestion)
				}
			}
		}
		if !foundWarn {
			t.Fatalf("expected warn finding for deprecated replicas:, got %+v", report.Findings)
		}

		// Table output
		stdout.Reset()
		stderr.Reset()
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath}); err != nil {
			t.Fatalf("Run(table): %v", err)
		}
		tableOut := stdout.String()
		if !strings.Contains(tableOut, "WARN") || !strings.Contains(tableOut, testingutil.AbsPath(t, "/tmp/app.db")) || !strings.Contains(tableOut, "replicas") {
			t.Errorf("table output missing expected deprecated replicas warning:\n%s", tableOut)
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

	t.Run("StdinOmitsFixFlagFromSuggestion", func(t *testing.T) {
		isolateAWSEnv(t)
		cfgYAML := "dbs:\n  - path: /tmp/stdin.db\n    replicas:\n      - url: file:///tmp/backup\n"
		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{
			stdin:  strings.NewReader(cfgYAML),
			stdout: &stdout,
			stderr: &stderr,
		}
		if err := cmd.Run(t.Context(), []string{"-config", "-", "-json"}); err != nil {
			t.Fatalf("Run(stdin): %v", err)
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		var foundWarn bool
		for _, f := range report.Findings {
			if f.Status == "warn" && strings.Contains(f.Message, "replicas") {
				foundWarn = true
				if strings.Contains(f.Suggestion, "-fix") {
					t.Errorf("stdin suggestion should not recommend -fix: %q", f.Suggestion)
				}
			}
		}
		if !foundWarn {
			t.Fatalf("expected warn finding for deprecated replicas:, got %+v", report.Findings)
		}
	})

	t.Run("MultiElementAndBothReplicaAndReplicasReportError", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		cfgPath := filepath.Join(dir, "invalid.yml")
		cfgYAML := `dbs:
  - path: /tmp/multi.db
    replicas:
      - url: file:///tmp/b1
      - url: file:///tmp/b2
  - path: /tmp/both.db
    replica:
      url: file:///tmp/b1
    replicas:
      - url: file:///tmp/b2
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		var stdout, stderr bytes.Buffer
		err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-json"})
		if err == nil {
			t.Fatal("expected error for multi-element and both replica+replicas")
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if len(report.Findings) != 2 {
			t.Fatalf("findings count = %d, want 2: %+v", len(report.Findings), report.Findings)
		}
		for i, f := range report.Findings {
			if f.Status != "error" {
				t.Errorf("finding[%d] = %+v, want status=error", i, f)
			}
		}
	})
}

func TestDoctorCommand_DeprecatedReplicas_FixBlockAndFlow(t *testing.T) {
	t.Setenv("BACKUP_SUFFIX", "prod")
	t.Setenv("MY_TOKEN", "secret-val")

	cases := []struct {
		name           string
		input          string
		wantSubstrings []string
		wantAbsent     []string
	}{
		{
			name: "BlockWithCommentsAndEnvAndEscapedDollars",
			input: `# Top-level comment
dbs:
  # Database comment
  - path: "/tmp/a-\x24BACKUP_SUFFIX.db"
    # Before replicas
    replicas: # inline replicas comment
      # Before item
      - url: "file:///tmp/backup-\u0024BACKUP_SUFFIX-$BACKUP_SUFFIX" # inline url comment
        sync-interval: 1s
`,
			wantSubstrings: []string{
				"# Top-level comment",
				"# Database comment",
				`"/tmp/a-\x24BACKUP_SUFFIX.db"`,
				"# Before replicas",
				"replica: # inline replicas comment",
				"# Before item",
				`"file:///tmp/backup-\u0024BACKUP_SUFFIX-$BACKUP_SUFFIX" # inline url comment`,
				"sync-interval: 1s",
			},
			wantAbsent: []string{"replicas:"},
		},
		{
			name: "BlockZeroIndentSequence",
			input: `dbs:
  - path: /tmp/zero.db
    replicas:
    - url: file:///tmp/backup
      sync-interval: 2s
`,
			wantSubstrings: []string{
				"replica:\n      url: file:///tmp/backup",
				"sync-interval: 2s",
			},
			wantAbsent: []string{"replicas:"},
		},
		{
			name: "BlockDashOnOwnLine",
			input: `dbs:
  - path: /tmp/ownline.db
    replicas:
      -
        url: file:///tmp/backup
        sync-interval: 3s
`,
			wantSubstrings: []string{
				"replica:\n        url: file:///tmp/backup",
				"sync-interval: 3s",
			},
			wantAbsent: []string{"replicas:"},
		},
		{
			name: "BlockDashOnOwnLineWithComment",
			input: `dbs:
  - path: /tmp/ownline-comment.db
    replicas:
      - # keep this item comment
        url: file:///tmp/backup
`,
			wantSubstrings: []string{
				"replica:",
				"# keep this item comment",
				"url: file:///tmp/backup",
			},
			wantAbsent: []string{"replicas:"},
		},
		{
			name: "BlockSequenceWithFlowMapping",
			input: `dbs:
  - path: /tmp/block-flow.db
    replicas:
      - {url: file:///tmp/backup}
`,
			wantSubstrings: []string{
				"replica:",
				"{url: file:///tmp/backup}",
			},
			wantAbsent: []string{"replicas:"},
		},
		{
			name: "FlowSequenceCompact",
			input: `dbs:
  - path: /tmp/flow.db
    replicas: [{url: file:///tmp/backup}]
`,
			wantSubstrings: []string{
				"replica: {url: file:///tmp/backup}",
			},
			wantAbsent: []string{"replicas:"},
		},
		{
			name: "FlowSequenceMultilineWithCommentsAndTrailingComma",
			input: `dbs:
  - path: /tmp/flow-multi.db
    replicas: [ # open comment
      {url: "file:///tmp/backup}x"}, # item comment
    ]
`,
			wantSubstrings: []string{
				"replica:",
				"# open comment",
				`{url: "file:///tmp/backup}x"}`,
				"# item comment",
			},
			wantAbsent: []string{"replicas:"},
		},
		{
			name:  "FlowSequenceInsideFlowDBMapping",
			input: "dbs: [{path: /tmp/inline.db, replicas: [{url: file:///tmp/backup}]}]\n",
			wantSubstrings: []string{
				"dbs: [{path: /tmp/inline.db, replica: {url: file:///tmp/backup}}]",
			},
			wantAbsent: []string{"replicas:"},
		},
		{
			name: "DoubleQuotedReplicasKey",
			input: `dbs:
  - path: /tmp/quoted.db
    "replicas":
      - url: file:///tmp/backup
`,
			wantSubstrings: []string{
				`"replica":`,
				"url: file:///tmp/backup",
			},
			wantAbsent: []string{`"replicas":`},
		},
		{
			name: "SingleQuotedReplicasKey",
			input: `dbs:
  - path: /tmp/squoted.db
    'replicas':
      - url: file:///tmp/backup
`,
			wantSubstrings: []string{
				`'replica':`,
				"url: file:///tmp/backup",
			},
			wantAbsent: []string{`'replicas':`},
		},
		{
			name: "FlowSequenceWithPlainScalarApostrophe",
			input: `dbs:
  - path: /tmp/apostrophe.db
    replicas: [{type: file, path: /tmp/backup '23}]
`,
			wantSubstrings: []string{
				"replica: {type: file, path: /tmp/backup '23}",
			},
			wantAbsent: []string{"replicas:"},
		},
		{
			name: "FlowSequenceCommentDirectlyAfterTrailingComma",
			input: `dbs:
  - path: /tmp/comma-comment.db
    replicas: [{url: file:///tmp/backup},# keep
    ]
`,
			wantSubstrings: []string{
				"replica: {url: file:///tmp/backup} # keep",
			},
			wantAbsent: []string{"replicas:"},
		},
		{
			name: "FlowSequenceCommentDirectlyAfterInnerComma",
			input: `dbs:
  - path: /tmp/inner-comma-comment.db
    replicas: [{type: file,# keep } inside
      path: /tmp/backup}]
`,
			wantSubstrings: []string{
				"replica: {type: file,# keep } inside",
				"path: /tmp/backup}",
			},
			wantAbsent: []string{"replicas:"},
		},
		{
			name:  "UTF8BOMAndCRLF",
			input: "\xEF\xBB\xBFdbs:\r\n  - path: /tmp/bom.db\r\n    replicas:\r\n      - url: file:///tmp/backup\r\n",
			wantSubstrings: []string{
				"\xEF\xBB\xBFdbs:\r\n",
				"replica:\r\n",
				"url: file:///tmp/backup\r\n",
			},
			wantAbsent: []string{"replicas:"},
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
			for _, sub := range tc.wantSubstrings {
				if !strings.Contains(string(firstBytes), sub) {
					t.Errorf("updated config missing %q:\n%s", sub, string(firstBytes))
				}
			}
			for _, abs := range tc.wantAbsent {
				if strings.Contains(string(firstBytes), abs) {
					t.Errorf("updated config still contains %q:\n%s", abs, string(firstBytes))
				}
			}

			// Verify file permissions preserved.
			firstInfo, err := os.Lstat(cfgPath)
			if err != nil {
				t.Fatal(err)
			}
			if firstInfo.Mode().Perm() != origInfo.Mode().Perm() {
				t.Errorf("mode = %o, want %o preserved", firstInfo.Mode().Perm(), origInfo.Mode().Perm())
			}

			// Verify resulting config parses cleanly with singular Replica and no Replicas.
			parsed, err := ParseConfigNoLog(bytes.NewReader(firstBytes), true)
			if err != nil {
				t.Fatalf("ParseConfigNoLog(updated): %v\n%s", err, string(firstBytes))
			}
			if len(parsed.DBs) != 1 || parsed.DBs[0].Replica == nil || len(parsed.DBs[0].Replicas) != 0 {
				t.Fatalf("parsed DB after fix = %+v, want singular Replica and empty Replicas", parsed.DBs[0])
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

func TestDoctorCommand_DeprecatedReplicas_FixCombinedWithS3RegionPinning(t *testing.T) {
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

	cfgPath := filepath.Join(dir, "combined.yml")
	cfgYAML := `# Combined S3 + deprecated replicas config
dbs:
  - path: "/tmp/block-\x24BUCKET_TAG.db"
    replicas:
      # Block S3 replica comment
      - url: s3://block-bucket/db-$BUCKET_TAG
  - path: /tmp/flow.db
    replicas: [{url: s3://flow-bucket/db}]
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
	// 2 DBs x (1 deprecated replicas finding + 1 S3 region finding) = 4 findings, all Fixed=true & Status="ok".
	if len(report.Findings) != 4 {
		t.Fatalf("findings count = %d, want 4: %+v", len(report.Findings), report.Findings)
	}
	for i, f := range report.Findings {
		if f.Status != "ok" || !f.Fixed {
			t.Errorf("finding[%d] = %+v, want status=ok and Fixed=true", i, f)
		}
	}

	updatedBytes, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	updated := string(updatedBytes)
	for _, want := range []string{
		"# Combined S3 + deprecated replicas config",
		`"/tmp/block-\x24BUCKET_TAG.db"`,
		"# Block S3 replica comment",
		"s3://block-bucket/db-$BUCKET_TAG",
		"region: eu-west-1",
		"replica: {region: eu-west-1, url: s3://flow-bucket/db}",
	} {
		if !strings.Contains(updated, want) {
			t.Errorf("updated config missing %q:\n%s", want, updated)
		}
	}
	if strings.Contains(updated, "replicas:") {
		t.Errorf("updated config still contains replicas:\n%s", updated)
	}

	// Verify both DBs now have singular Replica with region eu-west-1.
	parsed, err := ParseConfigNoLog(bytes.NewReader(updatedBytes), true)
	if err != nil {
		t.Fatalf("ParseConfigNoLog(updated): %v", err)
	}
	for i, db := range parsed.DBs {
		if db.Replica == nil || len(db.Replicas) != 0 {
			t.Errorf("db[%d] still using Replicas: %+v", i, db)
		}
		if db.Replica != nil && db.Replica.Region != "eu-west-1" {
			t.Errorf("db[%d].Replica.Region = %q, want eu-west-1", i, db.Replica.Region)
		}
	}

	// Second -fix must be idempotent and leave file untouched.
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

	t.Run("FlowPlainScalarApostropheAndCommaCommentWithS3Pin", func(t *testing.T) {
		cfgPath2 := filepath.Join(dir, "flow-edge-s3.yml")
		cfgYAML2 := `dbs:
  - path: /tmp/a.db
    replicas: [{type: s3, bucket: my-bucket, path: archives '23}]
  - path: /tmp/b.db
    replicas: [{url: s3://my-bucket/db},# keep
    ]
  - path: /tmp/c.db
    replicas: [{type: s3,# keep } inner
      bucket: my-bucket, path: archives '24}]
`
		if err := os.WriteFile(cfgPath2, []byte(cfgYAML2), 0o600); err != nil {
			t.Fatal(err)
		}

		var out, errBuf bytes.Buffer
		cmd2 := &DoctorCommand{stdout: &out, stderr: &errBuf}
		if err := cmd2.Run(t.Context(), []string{"-config", cfgPath2, "-fix", "-json"}); err != nil {
			t.Fatalf("first Run(-fix): %v\nstdout: %s\nstderr: %s", err, out.String(), errBuf.String())
		}

		var rep DoctorReport
		if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
			t.Fatalf("unmarshal report: %v", err)
		}
		if !rep.Fixed || len(rep.Findings) != 6 {
			t.Fatalf("unexpected report: %+v", rep)
		}
		for i, f := range rep.Findings {
			if f.Status != "ok" || !f.Fixed {
				t.Errorf("finding[%d] = %+v, want ok & Fixed=true", i, f)
			}
		}

		gotBytes, err := os.ReadFile(cfgPath2)
		if err != nil {
			t.Fatal(err)
		}
		got := string(gotBytes)
		for _, want := range []string{
			"replica: {region: eu-west-1, type: s3, bucket: my-bucket, path: archives '23}",
			"replica: {region: eu-west-1, url: s3://my-bucket/db} # keep",
			"replica: {region: eu-west-1, type: s3,# keep } inner",
			"bucket: my-bucket, path: archives '24}",
		} {
			if !strings.Contains(got, want) {
				t.Errorf("updated config missing %q:\n%s", want, got)
			}
		}
		if strings.Contains(got, "replicas:") {
			t.Errorf("updated config still contains replicas:\n%s", got)
		}

		parsed2, err := ParseConfigNoLog(bytes.NewReader(gotBytes), true)
		if err != nil {
			t.Fatalf("ParseConfigNoLog(updated): %v", err)
		}
		if parsed2.DBs[0].Replica == nil || parsed2.DBs[0].Replica.Path != "archives '23" || parsed2.DBs[0].Replica.Region != "eu-west-1" {
			t.Errorf("db[0].Replica = %+v, want path=\"archives '23\" region=eu-west-1", parsed2.DBs[0].Replica)
		}
		if parsed2.DBs[2].Replica == nil || parsed2.DBs[2].Replica.Path != "archives '24" || parsed2.DBs[2].Replica.Region != "eu-west-1" {
			t.Errorf("db[2].Replica = %+v, want path=\"archives '24\" region=eu-west-1", parsed2.DBs[2].Replica)
		}

		// Idempotent second -fix leaves bytes and inode untouched.
		info1, err := os.Lstat(cfgPath2)
		if err != nil {
			t.Fatal(err)
		}
		out.Reset()
		errBuf.Reset()
		if err := cmd2.Run(t.Context(), []string{"-config", cfgPath2, "-fix", "-json"}); err != nil {
			t.Fatalf("second Run(-fix): %v\nstdout: %s", err, out.String())
		}
		var rep2 DoctorReport
		if err := json.Unmarshal(out.Bytes(), &rep2); err != nil {
			t.Fatal(err)
		}
		if rep2.Fixed {
			t.Errorf("second -fix set Fixed=true: %+v", rep2)
		}
		info2, err := os.Lstat(cfgPath2)
		if err != nil {
			t.Fatal(err)
		}
		if !os.SameFile(info1, info2) {
			t.Errorf("second -fix replaced file inode")
		}
		gotBytes2, err := os.ReadFile(cfgPath2)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotBytes, gotBytes2) {
			t.Errorf("second -fix changed file bytes")
		}
	})
}

func TestDoctorCommand_DeprecatedReplicas_RefusesUnsafeFix(t *testing.T) {
	t.Run("MultiElementAbortsFixAtomicallyEvenWithFixableSibling", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		cfgPath := filepath.Join(dir, "mixed.yml")
		cfgYAML := `dbs:
  - path: /tmp/single.db
    replicas:
      - url: file:///tmp/b1
  - path: /tmp/multi.db
    replicas:
      - url: file:///tmp/b2
      - url: file:///tmp/b3
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}
		var stdout, stderr bytes.Buffer
		err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"})
		if err == nil {
			t.Fatal("expected error aborting -fix when a sibling DB has >1 replica")
		}
		afterBytes, err := os.ReadFile(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		if string(afterBytes) != cfgYAML {
			t.Errorf("config was modified despite unfixable multi-replica error:\n%s", string(afterBytes))
		}
	})

	t.Run("BothReplicaAndReplicasAbortsFix", func(t *testing.T) {
		dir := isolateAWSEnv(t)
		cfgPath := filepath.Join(dir, "both.yml")
		cfgYAML := `dbs:
  - path: /tmp/both.db
    replica:
      url: file:///tmp/b1
    replicas:
      - url: file:///tmp/b2
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}
		var stdout, stderr bytes.Buffer
		err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgPath, "-fix", "-json"})
		if err == nil {
			t.Fatal("expected error for both replica and replicas")
		}
		afterBytes, err := os.ReadFile(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		if string(afterBytes) != cfgYAML {
			t.Errorf("config was modified:\n%s", string(afterBytes))
		}
	})

	for _, tc := range []struct {
		name string
		yaml string
	}{
		{
			name: "MultiDocumentYAML",
			yaml: "dbs:\n  - path: /tmp/a.db\n    replicas:\n      - url: file:///tmp/b1\n---\nother: true\n",
		},
		{
			name: "AnchoredReplicasSequence",
			yaml: "dbs:\n  - path: /tmp/a.db\n    replicas: &reps\n      - url: file:///tmp/b1\n",
		},
		{
			name: "AnchoredReplicaMapping",
			yaml: "dbs:\n  - path: /tmp/a.db\n    replicas:\n      - &rep\n        url: file:///tmp/b1\n",
		},
		{
			name: "AliasReplicaMapping",
			yaml: "x-rep: &rep\n  url: file:///tmp/b1\ndbs:\n  - path: /tmp/a.db\n    replicas:\n      - *rep\n",
		},
		{
			name: "MergeKeyInReplicaMapping",
			yaml: "x-rep: &rep\n  url: file:///tmp/b1\ndbs:\n  - path: /tmp/a.db\n    replicas:\n      - <<: *rep\n",
		},
		{
			name: "DuplicateReplicasKey",
			yaml: "dbs:\n  - path: /tmp/a.db\n    replicas:\n      - url: file:///tmp/b1\n    replicas:\n      - url: file:///tmp/b2\n",
		},
		{
			name: "NestedAnchorAndAliasWithFixableSibling",
			yaml: "dbs:\n  - path: /tmp/fixable.db\n    replicas: [{url: file:///tmp/ok-backup}]\n  - path: /tmp/a.db\n    replicas: [{type: &backend file, path: /tmp/a-backup}]\n  - path: /tmp/b.db\n    replicas: [{type: *backend, path: /tmp/b-backup}]\n",
		},
		{
			name: "RootMappingAnchorWithFixableDB",
			yaml: "&root\ndbs:\n  - path: /tmp/a.db\n    replicas:\n      - url: file:///tmp/b1\n",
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
