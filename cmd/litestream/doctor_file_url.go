package main

import (
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
)

// diagnoseFileReplica inspects a file replica configuration for legacy file://
// URL path layouts (such as file://host/path, file://relative/path, or
// non-canonical file:/... forms) and legacy percent-escaped directories on disk
// handled by litestream.ResolveLegacyFileReplicaPath.
//
// For directory-watch configurations (dbCfg.Dir != ""), URL syntax warnings stay
// on the config-level finding while filesystem legacy-directory collision checks
// run on the same derived per-database URLs that NewDBsFromDirectoryConfig uses.
func diagnoseFileReplica(dbCfg *DBConfig, dbPath string, repCfg *ReplicaConfig) []DoctorFinding {
	finding := DoctorFinding{
		DBPath:      dbPath,
		ReplicaType: file.ReplicaClientType,
		Status:      "ok",
	}

	if repCfg == nil || repCfg.URL == "" {
		finding.Message = "non-S3 replica"
		return []DoctorFinding{finding}
	}
	if repCfg.Path != "" {
		finding.Status = "error"
		finding.Message = "cannot specify both 'url' and 'path' for file replica"
		return []DoctorFinding{finding}
	}

	rawURL := repCfg.URL
	u, err := url.Parse(rawURL)
	if err != nil {
		finding.Status = "error"
		finding.Message = fmt.Sprintf("invalid file replica URL: %v", err)
		return []DoctorFinding{finding}
	}

	filePath, legacyPath, err := litestream.ParseFileReplicaURL(rawURL)
	if err != nil {
		finding.Status = "error"
		finding.Message = fmt.Sprintf("invalid file replica URL: %v", err)
		return []DoctorFinding{finding}
	}

	canonicalURL := canonicalFileReplicaURL(filePath)
	switch {
	case u.Host != "" || u.User != nil:
		finding.Status = "warn"
		finding.Message = fmt.Sprintf("legacy file:// URL layout (%q resolves to %q)", rawURL, filePath)
		finding.Suggestion = formatCanonicalFileSuggestion(canonicalURL, filePath)
	case !hasCanonicalFileURLPrefix(rawURL):
		finding.Status = "warn"
		finding.Message = fmt.Sprintf("non-canonical file:// URL layout (%q resolves to %q)", rawURL, filePath)
		finding.Suggestion = formatCanonicalFileSuggestion(canonicalURL, filePath)
	}

	if dbCfg != nil && dbCfg.Dir != "" {
		childFindings := diagnoseFileReplicaDirChildren(dbCfg, dbPath, repCfg)
		if finding.Status != "ok" {
			return append([]DoctorFinding{finding}, childFindings...)
		}
		if len(childFindings) > 0 {
			return childFindings
		}
		finding.Message = "non-S3 replica"
		return []DoctorFinding{finding}
	}

	if filePath != legacyPath {
		diagnoseFileReplicaExpandedPair(&finding, filePath, legacyPath)
	}

	if finding.Status == "ok" && finding.Message == "" {
		finding.Message = "non-S3 replica"
	}
	return []DoctorFinding{finding}
}

func diagnoseFileReplicaDirChildren(dbCfg *DBConfig, dbPath string, repCfg *ReplicaConfig) []DoctorFinding {
	if dbCfg.Pattern == "" {
		return nil
	}

	dirPath, err := expand(dbCfg.Dir)
	if err != nil {
		return []DoctorFinding{{
			DBPath:      dbPath,
			ReplicaType: file.ReplicaClientType,
			Status:      "error",
			Message:     fmt.Sprintf("cannot expand directory path %q: %v", dbCfg.Dir, err),
		}}
	}

	dbPaths, err := FindSQLiteDatabases(dirPath, dbCfg.Pattern, dbCfg.Recursive)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return []DoctorFinding{{
			DBPath:      dbPath,
			ReplicaType: file.ReplicaClientType,
			Status:      "error",
			Message:     fmt.Sprintf("cannot scan directory %q: %v", dirPath, err),
		}}
	}
	sort.Strings(dbPaths)

	var findings []DoctorFinding
	for _, discoveredDBPath := range dbPaths {
		relPath, err := filepath.Rel(dirPath, discoveredDBPath)
		if err != nil {
			findings = append(findings, DoctorFinding{
				DBPath:      discoveredDBPath,
				ReplicaType: file.ReplicaClientType,
				Status:      "error",
				Message:     fmt.Sprintf("cannot compute relative path for %q: %v", discoveredDBPath, err),
			})
			continue
		}

		derivedRep, err := cloneReplicaConfigWithRelativePath(repCfg, relPath)
		if err != nil {
			findings = append(findings, DoctorFinding{
				DBPath:      discoveredDBPath,
				ReplicaType: file.ReplicaClientType,
				Status:      "error",
				Message:     fmt.Sprintf("cannot derive replica URL for %q: %v", discoveredDBPath, err),
			})
			continue
		}

		childFilePath, childLegacyPath, err := litestream.ParseFileReplicaURL(derivedRep.URL)
		if err != nil {
			findings = append(findings, DoctorFinding{
				DBPath:      discoveredDBPath,
				ReplicaType: file.ReplicaClientType,
				Status:      "error",
				Message:     fmt.Sprintf("invalid derived file replica URL %q: %v", derivedRep.URL, err),
			})
			continue
		}
		if childFilePath == childLegacyPath {
			continue
		}

		childFinding := DoctorFinding{
			DBPath:      discoveredDBPath,
			ReplicaType: file.ReplicaClientType,
			Status:      "ok",
		}
		diagnoseFileReplicaExpandedPair(&childFinding, childFilePath, childLegacyPath)
		if childFinding.Status != "ok" {
			findings = append(findings, childFinding)
		}
	}
	return findings
}

func diagnoseFileReplicaExpandedPair(finding *DoctorFinding, filePath, legacyPath string) {
	expandedFile, err := expand(filePath)
	if err != nil {
		finding.Status = "error"
		finding.Message = appendDoctorNote(finding.Message, fmt.Sprintf("cannot expand file replica path %q: %v", filePath, err))
		return
	}
	expandedLegacy, err := expand(legacyPath)
	if err != nil {
		finding.Status = "error"
		finding.Message = appendDoctorNote(finding.Message, fmt.Sprintf("cannot expand legacy file replica path %q: %v", legacyPath, err))
		return
	}
	if expandedFile != expandedLegacy {
		diagnoseLegacyEscapedFileDir(finding, expandedFile, expandedLegacy)
	}
}

func diagnoseLegacyEscapedFileDir(finding *DoctorFinding, canonicalPath, legacyPath string) {
	if _, err := os.Stat(legacyPath); errors.Is(err, fs.ErrNotExist) {
		return
	} else if err != nil {
		finding.Status = "error"
		finding.Message = appendDoctorNote(finding.Message, fmt.Sprintf("cannot inspect legacy file replica path %q: %v", legacyPath, err))
		return
	}

	if _, err := os.Stat(canonicalPath); err == nil {
		finding.Status = "error"
		finding.Message = appendDoctorNote(finding.Message, fmt.Sprintf("both canonical %q and legacy %q file replica directories exist", canonicalPath, legacyPath))
		finding.Suggestion = appendDoctorNote(finding.Suggestion, fmt.Sprintf("merge or remove %q", legacyPath))
		return
	} else if !errors.Is(err, fs.ErrNotExist) {
		finding.Status = "error"
		finding.Message = appendDoctorNote(finding.Message, fmt.Sprintf("cannot inspect canonical file replica path %q: %v", canonicalPath, err))
		return
	}

	if finding.Status == "ok" {
		finding.Status = "warn"
	}
	finding.Message = appendDoctorNote(finding.Message, fmt.Sprintf("legacy escaped file replica directory exists at %q (canonical path %q)", legacyPath, canonicalPath))
	finding.Suggestion = appendDoctorNote(finding.Suggestion, fmt.Sprintf("rename %q to %q", legacyPath, canonicalPath))
}

func hasCanonicalFileURLPrefix(rawURL string) bool {
	return len(rawURL) >= len("file:///") && strings.EqualFold(rawURL[:len("file:///")], "file:///")
}

func canonicalFileReplicaURL(filePath string) string {
	switch {
	case strings.HasPrefix(filePath, "/"):
		return "file://" + escapeFileURLPath(filePath)
	case runtime.GOOS == "windows" && isWindowsDrivePath(filePath):
		return "file://" + escapeFileURLPath("/"+filePath)
	default:
		return ""
	}
}

// escapeFileURLPath percent-encodes a filesystem path for a canonical file:///
// URL and also escapes '$' as %24 so config environment expansion does not
// rewrite literal dollar signs when pasted into litestream.yml.
func escapeFileURLPath(p string) string {
	escaped := (&url.URL{Path: p}).EscapedPath()
	return strings.ReplaceAll(escaped, "$", "%24")
}

func isWindowsDrivePath(p string) bool {
	if len(p) < 2 || p[1] != ':' {
		return false
	}
	drive := p[0]
	isLetter := (drive >= 'a' && drive <= 'z') || (drive >= 'A' && drive <= 'Z')
	if !isLetter {
		return false
	}
	return len(p) == 2 || p[2] == '/'
}

func formatCanonicalFileSuggestion(canonicalURL, filePath string) string {
	yamlPath := formatYAMLPathScalar(filePath)
	if canonicalURL != "" {
		return fmt.Sprintf("use %q or 'path: %s'", canonicalURL, yamlPath)
	}
	return fmt.Sprintf("use 'path: %s'", yamlPath)
}

// formatYAMLPathScalar formats filePath as a YAML scalar that round-trips
// through expandConfigEnv + yaml.v2 back to the exact same path string.
func formatYAMLPathScalar(s string) string {
	if isSimplePlainYAMLScalar(s) {
		return s
	}
	return quoteYAMLDoubleScalar(s)
}

func isSimplePlainYAMLScalar(s string) bool {
	if s == "" {
		return false
	}
	switch strings.ToLower(s) {
	case "true", "false", "yes", "no", "on", "off", "null", "y", "n", "~":
		return false
	}
	if s[0] == '-' {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9'):
		case c == '/' || c == '.' || c == '_' || c == '-':
		case c == ':' && i+1 < len(s) && s[i+1] == '/':
		default:
			return false
		}
	}
	return true
}

func quoteYAMLDoubleScalar(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '$':
			// Escape literal '$' as \x24 so expandConfigEnv leaves it untouched
			// while YAML decodes it back to '$'.
			b.WriteString(`\x24`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if c < 0x20 || c == 0x7f {
				fmt.Fprintf(&b, `\x%02x`, c)
			} else {
				b.WriteByte(c)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}
