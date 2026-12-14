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
	var configRefs map[string]bool
	if expandEnv {
		configRefs = findLegacyCredentialEnvRefs(rawConfig)
	}

	var findings []DoctorFinding
	if f, ok := diagnoseLegacyEnvVars(copied, configRefs); ok {
		findings = append(findings, f)
	}
	if f, ok := diagnoseLegacyConfigEnvRefs(configRefs); ok {
		findings = append(findings, f)
	}
	return findings
}

func diagnoseLegacyEnvVars(copied copiedLitestreamEnv, configRefs map[string]bool) (DoctorFinding, bool) {
	var (
		legacyNames      []string
		standardNames    []string
		shadowedCount    int
		referencedCount  int
		standardSetCount int
		details          []string
	)

	for _, entry := range legacyCredentialEnvs {
		if os.Getenv(entry.legacy) == "" {
			continue
		}
		legacyNames = append(legacyNames, entry.legacy)
		standardNames = append(standardNames, entry.standard)

		inConfig := configRefs[entry.legacy]
		standardUserSet := os.Getenv(entry.standard) != "" && !entry.isCopied(copied)
		if standardUserSet {
			standardSetCount++
		}

		switch {
		case inConfig:
			referencedCount++
			details = append(details, fmt.Sprintf("%s (referenced in config)", entry.legacy))
		case standardUserSet:
			shadowedCount++
			details = append(details, fmt.Sprintf("%s (shadowed by %s for startup fallback)", entry.legacy, entry.standard))
		default:
			details = append(details, entry.legacy)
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
	switch {
	case referencedCount == 0 && shadowedCount == len(legacyNames):
		message = fmt.Sprintf(
			"non-standard credential environment %s set alongside standard %s (AWS_* takes precedence for startup fallback): %s",
			noun, standardList, legacyList,
		)
		suggestion = fmt.Sprintf("unset %s and use %s or IAM role/profile credentials", legacyList, standardList)
	case referencedCount == 0 && shadowedCount == 0:
		message = fmt.Sprintf("non-standard credential environment %s set: %s", noun, legacyList)
		suggestion = fmt.Sprintf("use %s or IAM role/profile credentials instead", standardList)
	case referencedCount == 0:
		message = fmt.Sprintf("non-standard credential environment %s set: %s", noun, strings.Join(details, ", "))
		suggestion = fmt.Sprintf("use %s or IAM role/profile credentials instead", standardList)
	case referencedCount == len(legacyCredentialEnvs) && standardSetCount == len(legacyCredentialEnvs):
		message = fmt.Sprintf(
			"non-standard credential environment %s set alongside standard %s (complete explicit S3 credential pairs in config take precedence over the AWS SDK env chain): %s",
			noun, standardList, legacyList,
		)
		suggestion = fmt.Sprintf("migrate explicit config references to %s or IAM role/profile credentials before unsetting %s", standardList, legacyList)
	default:
		message = fmt.Sprintf("non-standard credential environment %s set: %s", noun, strings.Join(details, ", "))
		suggestion = fmt.Sprintf("migrate explicit config references before unsetting %s; use %s or IAM role/profile credentials", legacyList, standardList)
	}

	return DoctorFinding{
		Status:     "warn",
		Message:    message,
		Suggestion: suggestion,
	}, true
}

func diagnoseLegacyConfigEnvRefs(found map[string]bool) (DoctorFinding, bool) {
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

// findLegacyCredentialEnvRefs inspects only the first YAML document (matching
// yaml.v2.Unmarshal in parseConfig) and skips YAML decoding altogether when
// rawConfig contains no '$'.
func findLegacyCredentialEnvRefs(rawConfig []byte) map[string]bool {
	if !bytes.ContainsRune(rawConfig, '$') {
		return nil
	}

	found := make(map[string]bool)
	dec := yaml.NewDecoder(bytes.NewReader(rawConfig))
	var doc yaml.Node
	err := dec.Decode(&doc)
	if errors.Is(err, io.EOF) {
		return found
	}
	if err != nil {
		// Fall back to scanning the first document's raw text if yaml.v3
		// cannot decode an unexpanded config that yaml.v2 accepts after
		// environment expansion.
		collectLegacyEnvRefsInText(firstYAMLDocumentRaw(rawConfig), found)
		return found
	}
	walkYAMLScalars(&doc, func(val string) {
		collectLegacyEnvRefsInText(val, found)
	})
	return found
}

func firstYAMLDocumentRaw(raw []byte) string {
	s := strings.TrimPrefix(string(raw), string(utf8BOM))
	var (
		lines        []string
		seenDocStart bool
		seenContent  bool
	)
	for line := range strings.SplitSeq(s, "\n") {
		if isYAMLDocMarker(line) {
			if strings.HasPrefix(line, "---") && !seenDocStart && !seenContent {
				seenDocStart = true
				line = line[3:]
			} else {
				break
			}
		}
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") || (!seenContent && !seenDocStart && strings.HasPrefix(line, "%")) {
			continue
		}
		seenContent = true
		lines = append(lines, line)
	}
	return strings.Join(lines, "\n")
}

func isYAMLDocMarker(line string) bool {
	if len(line) < 3 {
		return false
	}
	prefix := line[:3]
	if prefix != "---" && prefix != "..." {
		return false
	}
	return len(line) == 3 || line[3] == ' ' || line[3] == '\t' || line[3] == '\r'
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
