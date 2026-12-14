package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func isolateDoctorCredentialEnv(t *testing.T) string {
	t.Helper()
	dir := isolateAWSEnv(t)
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
	t.Setenv("LITESTREAM_ACCESS_KEY_ID", "")
	t.Setenv("LITESTREAM_SECRET_ACCESS_KEY", "")
	return dir
}

func writeHealthyPinnedS3Config(t *testing.T, dir string) string {
	t.Helper()
	cfgPath := filepath.Join(dir, "litestream.yml")
	cfgYAML := `dbs:
  - path: /tmp/app.db
    replica:
      type: s3
      bucket: my-bucket
      region: us-east-1
`
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	return cfgPath
}

func TestDoctorCommand_LegacyCredentialEnvVars(t *testing.T) {
	const (
		legacyKeyID  = "AKIA_LEGACY_KEY_ID_DO_NOT_LEAK"
		legacySecret = "LEGACY_SECRET_VALUE_DO_NOT_LEAK"
		awsKeyID     = "AKIA_AWS_KEY_ID_DO_NOT_LEAK"
		awsSecret    = "AWS_SECRET_VALUE_DO_NOT_LEAK"
	)

	t.Run("StandardAWSEnvVarsProduceNoWarning", func(t *testing.T) {
		dir := isolateDoctorCredentialEnv(t)
		t.Setenv("AWS_ACCESS_KEY_ID", awsKeyID)
		t.Setenv("AWS_SECRET_ACCESS_KEY", awsSecret)
		cfgPath := writeHealthyPinnedS3Config(t, dir)

		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
			t.Fatalf("DoctorCommand.Run(): %v", err)
		}

		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatalf("unmarshal report: %v\noutput: %s", err, stdout.String())
		}
		if len(report.Findings) != 1 || report.Findings[0].Status != "ok" {
			t.Fatalf("findings = %+v, want single ok finding", report.Findings)
		}
	})

	t.Run("EmptyLegacyEnvVarsProduceNoWarning", func(t *testing.T) {
		dir := isolateDoctorCredentialEnv(t)
		cfgPath := writeHealthyPinnedS3Config(t, dir)

		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
			t.Fatalf("DoctorCommand.Run(): %v", err)
		}

		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatalf("unmarshal report: %v", err)
		}
		if len(report.Findings) != 1 || report.Findings[0].Status != "ok" {
			t.Fatalf("findings = %+v, want single ok finding", report.Findings)
		}
	})

	for _, tc := range []struct {
		name           string
		env            map[string]string
		wantMessage    []string
		wantNotMessage []string
		wantSuggestion []string
		wantSecrets    []string
	}{
		{
			name: "OnlyLegacyAccessKeyID",
			env: map[string]string{
				"LITESTREAM_ACCESS_KEY_ID": legacyKeyID,
			},
			wantMessage:    []string{"LITESTREAM_ACCESS_KEY_ID"},
			wantNotMessage: []string{"LITESTREAM_SECRET_ACCESS_KEY", "precedence"},
			wantSuggestion: []string{"AWS_ACCESS_KEY_ID", "IAM"},
			wantSecrets:    []string{legacyKeyID},
		},
		{
			name: "OnlyLegacySecretAccessKey",
			env: map[string]string{
				"LITESTREAM_SECRET_ACCESS_KEY": legacySecret,
			},
			wantMessage:    []string{"LITESTREAM_SECRET_ACCESS_KEY"},
			wantNotMessage: []string{"LITESTREAM_ACCESS_KEY_ID", "precedence"},
			wantSuggestion: []string{"AWS_SECRET_ACCESS_KEY", "IAM"},
			wantSecrets:    []string{legacySecret},
		},
		{
			name: "BothLegacyEnvVars",
			env: map[string]string{
				"LITESTREAM_ACCESS_KEY_ID":     legacyKeyID,
				"LITESTREAM_SECRET_ACCESS_KEY": legacySecret,
			},
			wantMessage:    []string{"LITESTREAM_ACCESS_KEY_ID", "LITESTREAM_SECRET_ACCESS_KEY"},
			wantNotMessage: []string{"precedence"},
			wantSuggestion: []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "IAM"},
			wantSecrets:    []string{legacyKeyID, legacySecret},
		},
		{
			name: "BothStandardAndLegacyEnvVars",
			env: map[string]string{
				"AWS_ACCESS_KEY_ID":            awsKeyID,
				"AWS_SECRET_ACCESS_KEY":        awsSecret,
				"LITESTREAM_ACCESS_KEY_ID":     legacyKeyID,
				"LITESTREAM_SECRET_ACCESS_KEY": legacySecret,
			},
			wantMessage:    []string{"LITESTREAM_ACCESS_KEY_ID", "LITESTREAM_SECRET_ACCESS_KEY", "AWS_* takes precedence for startup fallback"},
			wantSuggestion: []string{"unset the legacy vars", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "IAM"},
			wantSecrets:    []string{legacyKeyID, legacySecret, awsKeyID, awsSecret},
		},
		{
			name: "MixedShadowedAndActiveLegacyEnvVars",
			env: map[string]string{
				"AWS_ACCESS_KEY_ID":            awsKeyID,
				"LITESTREAM_ACCESS_KEY_ID":     legacyKeyID,
				"LITESTREAM_SECRET_ACCESS_KEY": legacySecret,
			},
			wantMessage:    []string{"LITESTREAM_ACCESS_KEY_ID", "AWS_ACCESS_KEY_ID", "LITESTREAM_SECRET_ACCESS_KEY"},
			wantSuggestion: []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "IAM"},
			wantSecrets:    []string{legacyKeyID, legacySecret, awsKeyID},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := isolateDoctorCredentialEnv(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			cfgPath := writeHealthyPinnedS3Config(t, dir)

			// Verify JSON output and clean exit (nil error).
			var jsonOut, jsonErr bytes.Buffer
			if err := (&DoctorCommand{stdout: &jsonOut, stderr: &jsonErr}).Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
				t.Fatalf("DoctorCommand.Run(-json): %v", err)
			}

			var report DoctorReport
			if err := json.Unmarshal(jsonOut.Bytes(), &report); err != nil {
				t.Fatalf("unmarshal report: %v\noutput: %s", err, jsonOut.String())
			}
			if len(report.Findings) != 2 {
				t.Fatalf("findings count = %d, want 2 (1 replica + 1 low-noise env warning)\nfindings: %+v", len(report.Findings), report.Findings)
			}
			warn := report.Findings[1]
			if warn.Status != "warn" {
				t.Errorf("warn.Status = %q, want warn", warn.Status)
			}
			if warn.DBPath != "" {
				t.Errorf("warn.DBPath = %q, want empty", warn.DBPath)
			}
			if warn.RegionSource != "" {
				t.Errorf("warn.RegionSource = %q, want empty", warn.RegionSource)
			}
			for _, sub := range tc.wantMessage {
				if !strings.Contains(warn.Message, sub) {
					t.Errorf("warn.Message = %q, want substring %q", warn.Message, sub)
				}
			}
			for _, sub := range tc.wantNotMessage {
				if strings.Contains(warn.Message, sub) {
					t.Errorf("warn.Message = %q, must not contain %q", warn.Message, sub)
				}
			}
			for _, sub := range tc.wantSuggestion {
				if !strings.Contains(warn.Suggestion, sub) {
					t.Errorf("warn.Suggestion = %q, want substring %q", warn.Suggestion, sub)
				}
			}

			// Verify raw JSON omits empty db_path on env findings.
			var rawReport struct {
				Findings []map[string]any `json:"findings"`
			}
			if err := json.Unmarshal(jsonOut.Bytes(), &rawReport); err != nil {
				t.Fatal(err)
			}
			if _, hasDBPath := rawReport.Findings[1]["db_path"]; hasDBPath {
				t.Errorf("env warning JSON unexpectedly includes db_path: %v", rawReport.Findings[1])
			}

			// Verify table output renders non-replica findings in the compact section and returns nil error.
			var tableOut, tableErr bytes.Buffer
			if err := (&DoctorCommand{stdout: &tableOut, stderr: &tableErr}).Run(t.Context(), []string{"-config", cfgPath}); err != nil {
				t.Fatalf("DoctorCommand.Run(table): %v", err)
			}
			tableStr := tableOut.String()
			if !strings.Contains(tableStr, "status  scope") || !strings.Contains(tableStr, "WARN    (env)") || !strings.Contains(tableStr, "\n\nstatus  path") {
				t.Errorf("table output missing compact (env) section:\n%s", tableStr)
			}
			for _, sub := range tc.wantMessage {
				if !strings.Contains(tableStr, sub) {
					t.Errorf("table output missing %q:\n%s", sub, tableStr)
				}
			}
			for _, sub := range tc.wantSuggestion {
				if !strings.Contains(tableStr, sub) {
					t.Errorf("table output missing suggestion %q:\n%s", sub, tableStr)
				}
			}

			// Verify secret values never leak into JSON, table, or stderr.
			combined := jsonOut.String() + jsonErr.String() + tableStr + tableErr.String()
			for _, secret := range tc.wantSecrets {
				if strings.Contains(combined, secret) {
					t.Errorf("secret value %q leaked in doctor output", secret)
				}
			}
		})
	}
}

func TestDoctorCommand_LegacyCredentialConfigReferences(t *testing.T) {
	const (
		legacyKeyID  = "AKIA_CFG_LEGACY_KEY_DO_NOT_LEAK"
		legacySecret = "CFG_LEGACY_SECRET_DO_NOT_LEAK"
	)

	t.Run("DetectsDollarAndBracedReferencesWithoutEnvSet", func(t *testing.T) {
		dir := isolateDoctorCredentialEnv(t)
		cfgPath := filepath.Join(dir, "litestream.yml")
		cfgYAML := `dbs:
  - path: /tmp/app.db
    replica:
      type: s3
      bucket: my-bucket
      region: us-east-1
      access-key-id: $LITESTREAM_ACCESS_KEY_ID
      secret-access-key: ${LITESTREAM_SECRET_ACCESS_KEY}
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
			t.Fatalf("unmarshal report: %v", err)
		}
		if len(report.Findings) != 2 {
			t.Fatalf("findings count = %d, want 2: %+v", len(report.Findings), report.Findings)
		}
		warn := report.Findings[1]
		if warn.Status != "warn" {
			t.Errorf("warn.Status = %q, want warn", warn.Status)
		}
		if !strings.Contains(warn.Message, "LITESTREAM_ACCESS_KEY_ID") || !strings.Contains(warn.Message, "LITESTREAM_SECRET_ACCESS_KEY") {
			t.Errorf("warn.Message = %q, want both legacy env var names", warn.Message)
		}
		if !strings.Contains(warn.Suggestion, "AWS_ACCESS_KEY_ID") || !strings.Contains(warn.Suggestion, "AWS_SECRET_ACCESS_KEY") || !strings.Contains(warn.Suggestion, "IAM") {
			t.Errorf("warn.Suggestion = %q, want AWS_* and IAM guidance", warn.Suggestion)
		}
	})

	t.Run("DetectsDefaultSyntaxReference", func(t *testing.T) {
		dir := isolateDoctorCredentialEnv(t)
		cfgPath := filepath.Join(dir, "litestream.yml")
		cfgYAML := `dbs:
  - path: /tmp/app.db
    replica:
      type: s3
      bucket: my-bucket
      region: us-east-1
      access-key-id: ${LITESTREAM_ACCESS_KEY_ID:-fallback}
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
		if len(report.Findings) != 2 || report.Findings[1].Status != "warn" || !strings.Contains(report.Findings[1].Message, "LITESTREAM_ACCESS_KEY_ID") {
			t.Fatalf("unexpected findings: %+v", report.Findings)
		}
	})

	t.Run("IgnoresCommentsNonMatchingNamesAndNoExpandEnv", func(t *testing.T) {
		dir := isolateDoctorCredentialEnv(t)
		cfgPath := filepath.Join(dir, "litestream.yml")
		cfgYAML := `# Migrated from $LITESTREAM_ACCESS_KEY_ID and ${LITESTREAM_SECRET_ACCESS_KEY}
dbs:
  - path: /tmp/app.db
    replica:
      type: s3
      bucket: my-bucket
      region: us-east-1
      access-key-id: $LITESTREAM_ACCESS_KEY_ID_CUSTOM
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
		if len(report.Findings) != 1 || report.Findings[0].Status != "ok" {
			t.Fatalf("expected no warning for comments/custom var, got: %+v", report.Findings)
		}

		// With -no-expand-env, config references are literal strings and not expanded.
		cfgRefPath := filepath.Join(dir, "no-expand.yml")
		cfgRefYAML := `dbs:
  - path: /tmp/app.db
    replica:
      type: s3
      bucket: my-bucket
      region: us-east-1
      access-key-id: $LITESTREAM_ACCESS_KEY_ID
`
		if err := os.WriteFile(cfgRefPath, []byte(cfgRefYAML), 0o600); err != nil {
			t.Fatal(err)
		}
		stdout.Reset()
		stderr.Reset()
		if err := (&DoctorCommand{stdout: &stdout, stderr: &stderr}).Run(t.Context(), []string{"-config", cfgRefPath, "-no-expand-env", "-json"}); err != nil {
			t.Fatalf("DoctorCommand.Run(-no-expand-env): %v", err)
		}
		var noExpandReport DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &noExpandReport); err != nil {
			t.Fatal(err)
		}
		if len(noExpandReport.Findings) != 1 || noExpandReport.Findings[0].Status != "ok" {
			t.Fatalf("expected no config warning with -no-expand-env, got: %+v", noExpandReport.Findings)
		}
	})

	t.Run("BothEnvAndConfigReferenceEmitBothWarningsWithoutLeakingSecrets", func(t *testing.T) {
		dir := isolateDoctorCredentialEnv(t)
		t.Setenv("LITESTREAM_ACCESS_KEY_ID", legacyKeyID)
		t.Setenv("LITESTREAM_SECRET_ACCESS_KEY", legacySecret)

		cfgPath := filepath.Join(dir, "litestream.yml")
		cfgYAML := `dbs:
  - path: /tmp/app.db
    replica:
      type: s3
      bucket: my-bucket
      region: us-east-1
      access-key-id: $LITESTREAM_ACCESS_KEY_ID
      secret-access-key: $LITESTREAM_SECRET_ACCESS_KEY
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
		if len(report.Findings) != 3 {
			t.Fatalf("findings count = %d, want 3 (1 replica + 1 env + 1 config): %+v", len(report.Findings), report.Findings)
		}
		if report.Findings[1].Status != "warn" || report.Findings[2].Status != "warn" {
			t.Errorf("expected warn statuses: %+v", report.Findings[1:])
		}
		combined := stdout.String() + stderr.String()
		if strings.Contains(combined, legacyKeyID) || strings.Contains(combined, legacySecret) {
			t.Errorf("secret leaked in output:\n%s", combined)
		}
	})

	t.Run("LeadingDocumentMarkerWithInlineRawFallbackConfig", func(t *testing.T) {
		const (
			awsKeyID  = "AKIA_AWS_INLINE_DOC_KEY_DO_NOT_LEAK"
			awsSecret = "AWS_INLINE_DOC_SECRET_DO_NOT_LEAK"
		)
		for _, tc := range []struct {
			name    string
			cfgYAML string
		}{
			{
				name:    "InlineContentAfterLeadingMarker",
				cfgYAML: "--- {dbs: [{path: /tmp/example.db, replica: {type: s3, bucket: example, region: ${REGION:-us-east-1}, access-key-id: $LITESTREAM_ACCESS_KEY_ID, secret-access-key: $LITESTREAM_SECRET_ACCESS_KEY}}]}\n",
			},
			{
				name: "NewlineAfterLeadingMarkerAndIgnoredSecondDoc",
				cfgYAML: `---
dbs: [{path: /tmp/example.db, replica: {type: s3, bucket: example, region: ${REGION:-us-east-1}, access-key-id: $LITESTREAM_ACCESS_KEY_ID, secret-access-key: $LITESTREAM_SECRET_ACCESS_KEY}}]
---
unused: ignored
`,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				isolateDoctorCredentialEnv(t)
				t.Setenv("REGION", "")
				t.Setenv("AWS_ACCESS_KEY_ID", awsKeyID)
				t.Setenv("AWS_SECRET_ACCESS_KEY", awsSecret)
				t.Setenv("LITESTREAM_ACCESS_KEY_ID", legacyKeyID)
				t.Setenv("LITESTREAM_SECRET_ACCESS_KEY", legacySecret)

				// JSON mode via stdin.
				var jsonOut, jsonErr bytes.Buffer
				if err := (&DoctorCommand{stdin: strings.NewReader(tc.cfgYAML), stdout: &jsonOut, stderr: &jsonErr}).Run(t.Context(), []string{"-config", "-", "-json"}); err != nil {
					t.Fatalf("DoctorCommand.Run(-json): %v", err)
				}
				var report DoctorReport
				if err := json.Unmarshal(jsonOut.Bytes(), &report); err != nil {
					t.Fatalf("unmarshal report: %v\noutput: %s", err, jsonOut.String())
				}
				if len(report.Findings) != 3 {
					t.Fatalf("findings count = %d, want 3 (1 replica + 1 env + 1 config): %+v", len(report.Findings), report.Findings)
				}
				envWarn := report.Findings[1]
				cfgWarn := report.Findings[2]
				if envWarn.Status != "warn" || cfgWarn.Status != "warn" {
					t.Fatalf("expected warn statuses: env=%+v cfg=%+v", envWarn, cfgWarn)
				}
				if !strings.Contains(envWarn.Suggestion, "migrate explicit config references") || !strings.Contains(envWarn.Suggestion, "before unsetting") {
					t.Errorf("envWarn.Suggestion = %q, want migrate-before-unsetting guidance", envWarn.Suggestion)
				}
				if strings.Contains(envWarn.Message, "AWS_* takes precedence") {
					t.Errorf("envWarn.Message = %q, must not claim AWS_* takes precedence", envWarn.Message)
				}
				if !strings.Contains(cfgWarn.Message, "LITESTREAM_ACCESS_KEY_ID") || !strings.Contains(cfgWarn.Message, "LITESTREAM_SECRET_ACCESS_KEY") {
					t.Errorf("cfgWarn.Message = %q, want both legacy variable names", cfgWarn.Message)
				}

				// Table mode via stdin.
				var tableOut, tableErr bytes.Buffer
				if err := (&DoctorCommand{stdin: strings.NewReader(tc.cfgYAML), stdout: &tableOut, stderr: &tableErr}).Run(t.Context(), []string{"-config", "-"}); err != nil {
					t.Fatalf("DoctorCommand.Run(table): %v", err)
				}
				tableStr := tableOut.String()
				if !strings.Contains(tableStr, "migrate explicit config references") || !strings.Contains(tableStr, "before unsetting") {
					t.Errorf("table output missing migrate-before-unsetting guidance:\n%s", tableStr)
				}
				if !strings.Contains(tableStr, "config references legacy env vars") {
					t.Errorf("table output missing config reference warning:\n%s", tableStr)
				}
				if !strings.Contains(tableStr, "status  scope") || !strings.Contains(tableStr, "WARN    (env)") || !strings.Contains(tableStr, "WARN    (config)") || !strings.Contains(tableStr, "\n\nstatus  path") {
					t.Errorf("table output missing compact (env)/(config) section:\n%s", tableStr)
				}

				combined := jsonOut.String() + jsonErr.String() + tableStr + tableErr.String()
				for _, secret := range []string{legacyKeyID, legacySecret, awsKeyID, awsSecret} {
					if strings.Contains(combined, secret) {
						t.Errorf("secret %q leaked in output", secret)
					}
				}
			})
		}
	})

	t.Run("BothPairsSetWithExplicitConfigReferencesDoesNotClaimAWSPrecedence", func(t *testing.T) {
		const (
			awsKeyID  = "AKIA_AWS_OVERLAP_KEY_DO_NOT_LEAK"
			awsSecret = "AWS_OVERLAP_SECRET_DO_NOT_LEAK"
		)
		for _, tc := range []struct {
			name           string
			cfgYAML        string
			wantEnvMsg     []string
			wantNotEnvMsg  []string
			wantEnvSuggest []string
		}{
			{
				name: "FullOverlapBothReferenced",
				cfgYAML: `dbs:
  - path: /tmp/app.db
    replica:
      type: s3
      bucket: my-bucket
      region: us-east-1
      access-key-id: $LITESTREAM_ACCESS_KEY_ID
      secret-access-key: ${LITESTREAM_SECRET_ACCESS_KEY}
`,
				wantEnvMsg: []string{
					"LITESTREAM_ACCESS_KEY_ID",
					"LITESTREAM_SECRET_ACCESS_KEY",
					"AWS_*",
					"complete explicit S3 credential pairs in config take precedence over the AWS SDK env chain",
				},
				wantNotEnvMsg: []string{
					"AWS_* takes precedence",
					"shadowed",
				},
				wantEnvSuggest: []string{
					"migrate explicit config references",
					"AWS_ACCESS_KEY_ID",
					"AWS_SECRET_ACCESS_KEY",
					"before unsetting",
					"IAM",
				},
			},
			{
				name: "MixedOverlapOnlyAccessKeyReferenced",
				cfgYAML: `dbs:
  - path: /tmp/app.db
    replica:
      type: s3
      bucket: my-bucket
      region: us-east-1
      access-key-id: $LITESTREAM_ACCESS_KEY_ID
`,
				wantEnvMsg: []string{
					"LITESTREAM_ACCESS_KEY_ID (referenced in config)",
					"LITESTREAM_SECRET_ACCESS_KEY (shadowed by AWS_SECRET_ACCESS_KEY for startup fallback)",
				},
				wantNotEnvMsg: []string{
					"AWS_* takes precedence",
					"takes precedence over AWS SDK env chain",
				},
				wantEnvSuggest: []string{
					"migrate explicit config references",
					"before unsetting",
					"AWS_ACCESS_KEY_ID",
					"AWS_SECRET_ACCESS_KEY",
					"IAM",
				},
			},
			{
				name: "MixedOverlapOnlySecretKeyReferenced",
				cfgYAML: `dbs:
  - path: /tmp/app.db
    replica:
      type: s3
      bucket: my-bucket
      region: us-east-1
      secret-access-key: ${LITESTREAM_SECRET_ACCESS_KEY}
`,
				wantEnvMsg: []string{
					"LITESTREAM_ACCESS_KEY_ID (shadowed by AWS_ACCESS_KEY_ID for startup fallback)",
					"LITESTREAM_SECRET_ACCESS_KEY (referenced in config)",
				},
				wantNotEnvMsg: []string{
					"AWS_* takes precedence",
					"takes precedence over AWS SDK env chain",
				},
				wantEnvSuggest: []string{
					"migrate explicit config references",
					"before unsetting",
					"AWS_ACCESS_KEY_ID",
					"AWS_SECRET_ACCESS_KEY",
					"IAM",
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := isolateDoctorCredentialEnv(t)
				t.Setenv("AWS_ACCESS_KEY_ID", awsKeyID)
				t.Setenv("AWS_SECRET_ACCESS_KEY", awsSecret)
				t.Setenv("LITESTREAM_ACCESS_KEY_ID", legacyKeyID)
				t.Setenv("LITESTREAM_SECRET_ACCESS_KEY", legacySecret)

				cfgPath := filepath.Join(dir, "litestream.yml")
				if err := os.WriteFile(cfgPath, []byte(tc.cfgYAML), 0o600); err != nil {
					t.Fatal(err)
				}

				// Verify JSON mode.
				var jsonOut, jsonErr bytes.Buffer
				if err := (&DoctorCommand{stdout: &jsonOut, stderr: &jsonErr}).Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
					t.Fatalf("DoctorCommand.Run(-json): %v", err)
				}
				var report DoctorReport
				if err := json.Unmarshal(jsonOut.Bytes(), &report); err != nil {
					t.Fatalf("unmarshal report: %v\noutput: %s", err, jsonOut.String())
				}
				if len(report.Findings) != 3 {
					t.Fatalf("findings count = %d, want 3 (1 replica + 1 env + 1 config): %+v", len(report.Findings), report.Findings)
				}
				envWarn := report.Findings[1]
				if envWarn.Status != "warn" {
					t.Errorf("envWarn.Status = %q, want warn", envWarn.Status)
				}
				for _, sub := range tc.wantEnvMsg {
					if !strings.Contains(envWarn.Message, sub) {
						t.Errorf("envWarn.Message = %q, want substring %q", envWarn.Message, sub)
					}
				}
				for _, sub := range tc.wantNotEnvMsg {
					if strings.Contains(envWarn.Message, sub) {
						t.Errorf("envWarn.Message = %q, must not contain %q", envWarn.Message, sub)
					}
				}
				for _, sub := range tc.wantEnvSuggest {
					if !strings.Contains(envWarn.Suggestion, sub) {
						t.Errorf("envWarn.Suggestion = %q, want substring %q", envWarn.Suggestion, sub)
					}
				}

				// Verify table mode.
				var tableOut, tableErr bytes.Buffer
				if err := (&DoctorCommand{stdout: &tableOut, stderr: &tableErr}).Run(t.Context(), []string{"-config", cfgPath}); err != nil {
					t.Fatalf("DoctorCommand.Run(table): %v", err)
				}
				tableStr := tableOut.String()
				for _, sub := range tc.wantEnvMsg {
					if !strings.Contains(tableStr, sub) {
						t.Errorf("table output missing %q:\n%s", sub, tableStr)
					}
				}
				for _, sub := range tc.wantNotEnvMsg {
					if strings.Contains(tableStr, sub) {
						t.Errorf("table output must not contain %q:\n%s", sub, tableStr)
					}
				}
				for _, sub := range tc.wantEnvSuggest {
					if !strings.Contains(tableStr, sub) {
						t.Errorf("table output missing suggestion %q:\n%s", sub, tableStr)
					}
				}

				// Verify no secrets leaked in any output stream.
				combined := jsonOut.String() + jsonErr.String() + tableStr + tableErr.String()
				for _, secret := range []string{legacyKeyID, legacySecret, awsKeyID, awsSecret} {
					if strings.Contains(combined, secret) {
						t.Errorf("secret %q leaked in output", secret)
					}
				}
			})
		}
	})

	t.Run("IgnoresLegacyReferencesInSecondYAMLDocument", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			cfgYAML string
		}{
			{
				name: "StandardMultiDocumentYAML",
				cfgYAML: `dbs:
  - path: /tmp/app.db
    replica:
      type: s3
      bucket: my-bucket
      region: us-east-1
---
unused:
  access-key-id: $LITESTREAM_ACCESS_KEY_ID
  secret-access-key: ${LITESTREAM_SECRET_ACCESS_KEY}
`,
			},
			{
				name: "RawFallbackFlowMappingDefaultMultiDocumentYAML",
				cfgYAML: `dbs: [{path: /tmp/example.db, replica: {type: s3, bucket: example, region: ${REGION:-us-east-1}}}]
---
unused: $LITESTREAM_SECRET_ACCESS_KEY
`,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := isolateDoctorCredentialEnv(t)
				cfgPath := filepath.Join(dir, tc.name+".yml")
				if err := os.WriteFile(cfgPath, []byte(tc.cfgYAML), 0o600); err != nil {
					t.Fatal(err)
				}

				var jsonOut, jsonErr bytes.Buffer
				if err := (&DoctorCommand{stdout: &jsonOut, stderr: &jsonErr}).Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
					t.Fatalf("DoctorCommand.Run(-json): %v", err)
				}
				var report DoctorReport
				if err := json.Unmarshal(jsonOut.Bytes(), &report); err != nil {
					t.Fatal(err)
				}
				if len(report.Findings) != 1 || report.Findings[0].Status != "ok" {
					t.Fatalf("expected no warning for second YAML document, got: %+v", report.Findings)
				}

				var tableOut, tableErr bytes.Buffer
				if err := (&DoctorCommand{stdout: &tableOut, stderr: &tableErr}).Run(t.Context(), []string{"-config", cfgPath}); err != nil {
					t.Fatalf("DoctorCommand.Run(table): %v", err)
				}
				if strings.Contains(tableOut.String(), "WARN") {
					t.Errorf("table output unexpectedly warned on second YAML document:\n%s", tableOut.String())
				}
			})
		}
	})
}

func TestDoctorCommand_ApplyLitestreamEnvDistinguishesCopiedAWSVars(t *testing.T) {
	t.Run("CopiedByMainIsNotTreatedAsUserSetAWSVar", func(t *testing.T) {
		dir := isolateDoctorCredentialEnv(t)
		if err := os.Unsetenv("AWS_ACCESS_KEY_ID"); err != nil {
			t.Fatal(err)
		}
		t.Setenv("LITESTREAM_ACCESS_KEY_ID", "AKIA_ONLY_LEGACY_KEY")
		t.Cleanup(func() { _ = os.Unsetenv("AWS_ACCESS_KEY_ID") })

		copied := applyLitestreamEnv()
		if !copied.accessKeyID {
			t.Fatalf("expected applyLitestreamEnv to report accessKeyID copied")
		}
		cfgPath := writeHealthyPinnedS3Config(t, dir)

		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr, copiedLegacyEnv: copied}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
			t.Fatalf("DoctorCommand.Run(): %v", err)
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if len(report.Findings) != 2 {
			t.Fatalf("findings = %+v, want 2", report.Findings)
		}
		if strings.Contains(report.Findings[1].Message, "precedence") || strings.Contains(report.Findings[1].Message, "shadowed") {
			t.Errorf("copied AWS_ACCESS_KEY_ID was falsely reported as user-set: %q", report.Findings[1].Message)
		}
	})

	t.Run("UserSetAWSVarIsReportedAsTakingPrecedence", func(t *testing.T) {
		dir := isolateDoctorCredentialEnv(t)
		t.Setenv("AWS_ACCESS_KEY_ID", "AKIA_REAL_AWS_KEY")
		t.Setenv("LITESTREAM_ACCESS_KEY_ID", "AKIA_LEGACY_KEY")

		copied := applyLitestreamEnv()
		if copied.accessKeyID {
			t.Fatalf("expected applyLitestreamEnv not to mark user-set AWS_ACCESS_KEY_ID as copied")
		}
		cfgPath := writeHealthyPinnedS3Config(t, dir)

		var stdout, stderr bytes.Buffer
		cmd := &DoctorCommand{stdout: &stdout, stderr: &stderr, copiedLegacyEnv: copied}
		if err := cmd.Run(t.Context(), []string{"-config", cfgPath, "-json"}); err != nil {
			t.Fatalf("DoctorCommand.Run(): %v", err)
		}
		var report DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if len(report.Findings) != 2 {
			t.Fatalf("findings = %+v, want 2", report.Findings)
		}
		if !strings.Contains(report.Findings[1].Message, "precedence") {
			t.Errorf("expected precedence note when both AWS_* and LITESTREAM_* are set, got: %q", report.Findings[1].Message)
		}
	})
}
