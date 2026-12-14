package main

import (
	"errors"
	"fmt"
	"strings"

	yamlv2 "gopkg.in/yaml.v2"
)

// diagnoseYAMLConfigKeys decodes raw YAML bytes with yaml.v2's UnmarshalStrict
// (matching parseConfig in main.go) and returns structured warning findings for
// any unrecognized or duplicate mapping keys.
func diagnoseYAMLConfigKeys(raw []byte, expandEnv bool) ([]DoctorFinding, error) {
	parseBytes := raw
	if expandEnv {
		parseBytes = []byte(expandConfigEnv(string(raw)))
	}

	var strictConfig Config
	err := yamlv2.UnmarshalStrict(parseBytes, &strictConfig)
	if err == nil {
		return nil, nil
	}

	var typeErr *yamlv2.TypeError
	if !errors.As(err, &typeErr) {
		return nil, fmt.Errorf("strictly decode config: %w", err)
	}

	findings := make([]DoctorFinding, 0, len(typeErr.Errors))
	for _, detail := range typeErr.Errors {
		findings = append(findings, doctorFindingFromStrictDetail(detail))
	}
	return findings, nil
}

func doctorFindingFromStrictDetail(detail string) DoctorFinding {
	linePart, rest := splitStrictLinePrefix(detail)

	// Unrecognized struct field: "field <key> not found in type <GoType>"
	if afterField, ok := strings.CutPrefix(rest, "field "); ok {
		if key, _, ok := strings.Cut(afterField, " not found in type "); ok {
			return DoctorFinding{
				Status:     "warn",
				Message:    formatYAMLKeyMessage("unrecognized YAML key", key, linePart),
				Suggestion: "remove or fix the unrecognized YAML key",
			}
		}
		// Duplicate struct field: "field <key> already set in type <GoType>"
		if key, _, ok := strings.Cut(afterField, " already set in "); ok {
			return DoctorFinding{
				Status:     "warn",
				Message:    formatYAMLKeyMessage("duplicate YAML key", key, linePart),
				Suggestion: "remove the duplicate YAML key",
			}
		}
	}

	// Duplicate map key: "key <key> already set in map"
	if afterKey, ok := strings.CutPrefix(rest, "key "); ok {
		if key, _, ok := strings.Cut(afterKey, " already set in "); ok {
			return DoctorFinding{
				Status:     "warn",
				Message:    formatYAMLKeyMessage("duplicate YAML key", key, linePart),
				Suggestion: "remove the duplicate YAML key",
			}
		}
	}

	return DoctorFinding{
		Status:     "warn",
		Message:    "unrecognized or duplicate YAML key: " + detail,
		Suggestion: "check YAML config key spelling and remove duplicate keys",
	}
}

func splitStrictLinePrefix(detail string) (linePart, rest string) {
	if strings.HasPrefix(detail, "line ") {
		if prefix, after, ok := strings.Cut(detail, ": "); ok {
			return prefix, after
		}
	}
	return "", detail
}

func formatYAMLKeyMessage(kind, key, linePart string) string {
	if linePart != "" {
		return fmt.Sprintf("%s %q (%s)", kind, key, linePart)
	}
	return fmt.Sprintf("%s %q", kind, key)
}
