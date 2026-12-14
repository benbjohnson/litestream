package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"go.yaml.in/yaml/v3"
)

// copiedLitestreamEnv tracks which AWS_* credential variables were populated
// by applyLitestreamEnv from legacy LITESTREAM_* variables during CLI startup,
// so doctor can distinguish user-provided AWS_* variables from copied ones.
type copiedLitestreamEnv struct {
	accessKeyID     bool
	secretAccessKey bool
}

type legacyCredentialEnv struct {
	legacy   string
	standard string
	isCopied func(copiedLitestreamEnv) bool
}

var legacyCredentialEnvs = []legacyCredentialEnv{
	{
		legacy:   "LITESTREAM_ACCESS_KEY_ID",
		standard: "AWS_ACCESS_KEY_ID",
		isCopied: func(c copiedLitestreamEnv) bool { return c.accessKeyID },
	},
	{
		legacy:   "LITESTREAM_SECRET_ACCESS_KEY",
		standard: "AWS_SECRET_ACCESS_KEY",
		isCopied: func(c copiedLitestreamEnv) bool { return c.secretAccessKey },
	},
}

// diagnoseLegacyCredentialEnv emits low-noise warnings when non-standard
// LITESTREAM_ACCESS_KEY_ID or LITESTREAM_SECRET_ACCESS_KEY variables are set
// in the environment or referenced in the configuration file. Only variable
// names (never values) are included in findings.
func diagnoseLegacyCredentialEnv(rawConfig []byte, expandEnv bool, copied copiedLitestreamEnv) []DoctorFinding {
	var findings []DoctorFinding

	if f, ok := diagnoseLegacyEnvVars(copied); ok {
		findings = append(findings, f)
	}
	if expandEnv {
		if f, ok := diagnoseLegacyConfigEnvRefs(rawConfig); ok {
			findings = append(findings, f)
		}
	}

	return findings
}

func diagnoseLegacyEnvVars(copied copiedLitestreamEnv) (DoctorFinding, bool) {
	var (
		legacyNames   []string
		standardNames []string
		shadowedCount int
		mixedDetails  []string
	)

	for _, entry := range legacyCredentialEnvs {
		if os.Getenv(entry.legacy) == "" {
			continue
		}
		legacyNames = append(legacyNames, entry.legacy)
		standardNames = append(standardNames, entry.standard)

		standardUserSet := os.Getenv(entry.standard) != "" && !entry.isCopied(copied)
		if standardUserSet {
			shadowedCount++
			mixedDetails = append(mixedDetails, fmt.Sprintf("%s (shadowed by %s)", entry.legacy, entry.standard))
		} else {
			mixedDetails = append(mixedDetails, entry.legacy)
		}
	}

	if len(legacyNames) == 0 {
		return DoctorFinding{}, false
	}

	noun := "variable"
	if len(legacyNames) > 1 {
		noun = "variables"
	}
	legacyList := strings.Join(legacyNames, ", ")
	standardList := strings.Join(standardNames, ", ")

	var message, suggestion string
	switch shadowedCount {
	case len(legacyNames):
		message = fmt.Sprintf(
			"non-standard credential environment %s set alongside standard %s (AWS_* takes precedence): %s",
			noun, standardList, legacyList,
		)
		suggestion = fmt.Sprintf("unset %s and use %s or IAM role/profile credentials", legacyList, standardList)
	case 0:
		message = fmt.Sprintf("non-standard credential environment %s set: %s", noun, legacyList)
		suggestion = fmt.Sprintf("use %s or IAM role/profile credentials instead", standardList)
	default:
		message = fmt.Sprintf("non-standard credential environment %s set: %s", noun, strings.Join(mixedDetails, ", "))
		suggestion = fmt.Sprintf("use %s or IAM role/profile credentials instead", standardList)
	}

	return DoctorFinding{
		Status:     "warn",
		Message:    message,
		Suggestion: suggestion,
	}, true
}

func diagnoseLegacyConfigEnvRefs(rawConfig []byte) (DoctorFinding, bool) {
	found := findLegacyCredentialEnvRefs(rawConfig)
	if len(found) == 0 {
		return DoctorFinding{}, false
	}

	var legacyNames, standardNames []string
	for _, entry := range legacyCredentialEnvs {
		if found[entry.legacy] {
			legacyNames = append(legacyNames, entry.legacy)
			standardNames = append(standardNames, entry.standard)
		}
	}
	if len(legacyNames) == 0 {
		return DoctorFinding{}, false
	}

	noun := "variable"
	if len(legacyNames) > 1 {
		noun = "variables"
	}
	return DoctorFinding{
		Status:     "warn",
		Message:    fmt.Sprintf("config references non-standard credential environment %s: %s", noun, strings.Join(legacyNames, ", ")),
		Suggestion: fmt.Sprintf("switch to %s or IAM role/profile credentials", strings.Join(standardNames, ", ")),
	}, true
}

func findLegacyCredentialEnvRefs(rawConfig []byte) map[string]bool {
	found := make(map[string]bool)
	dec := yaml.NewDecoder(bytes.NewReader(rawConfig))
	for {
		var doc yaml.Node
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			return found
		}
		if err != nil {
			// Fall back to scanning raw text if yaml.v3 cannot decode a config
			// that yaml.v2 already accepted.
			clear(found)
			collectLegacyEnvRefsInText(string(rawConfig), found)
			return found
		}
		walkYAMLScalars(&doc, func(val string) {
			collectLegacyEnvRefsInText(val, found)
		})
	}
}

func walkYAMLScalars(node *yaml.Node, fn func(string)) {
	if node == nil {
		return
	}
	if node.Kind == yaml.ScalarNode {
		fn(node.Value)
		return
	}
	for _, child := range node.Content {
		walkYAMLScalars(child, fn)
	}
}

func collectLegacyEnvRefsInText(s string, found map[string]bool) {
	if !strings.Contains(s, "$") {
		return
	}
	os.Expand(s, func(key string) string {
		name, _, _ := strings.Cut(key, ":-")
		if name == "" {
			name = key
		}
		for _, entry := range legacyCredentialEnvs {
			if name == entry.legacy {
				found[entry.legacy] = true
				break
			}
		}
		return ""
	})
}
