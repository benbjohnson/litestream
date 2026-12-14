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
	msg := "unrecognized or duplicate YAML key: " + detail
	suggestion := "check YAML config key spelling and remove duplicate keys"

	switch {
	case strings.Contains(detail, " not found in type "):
		msg = "unrecognized YAML key: " + detail
		suggestion = "remove or fix the unrecognized YAML key"
	case strings.Contains(detail, " already set in "):
		msg = "duplicate YAML key: " + detail
		suggestion = "remove the duplicate YAML key"
	}

	return DoctorFinding{
		Status:     "warn",
		Message:    msg,
		Suggestion: suggestion,
	}
}
