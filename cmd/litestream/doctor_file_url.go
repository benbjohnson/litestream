package main

import (
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"strings"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
)

// diagnoseFileReplica inspects a file replica configuration for legacy file://
// URL path layouts (such as file://host/path, file://relative/path, or
// non-canonical file:/... forms) and legacy percent-escaped directories on disk
// handled by litestream.ResolveLegacyFileReplicaPath.
func diagnoseFileReplica(dbPath string, repCfg *ReplicaConfig) DoctorFinding {
	finding := DoctorFinding{
		DBPath:      dbPath,
		ReplicaType: file.ReplicaClientType,
		Status:      "ok",
	}

	if repCfg == nil || repCfg.URL == "" {
		finding.Message = "non-S3 replica"
		return finding
	}
	if repCfg.Path != "" {
		finding.Status = "error"
		finding.Message = "cannot specify both 'url' and 'path' for file replica"
		return finding
	}

	rawURL := repCfg.URL
	u, err := url.Parse(rawURL)
	if err != nil {
		finding.Status = "error"
		finding.Message = fmt.Sprintf("invalid file replica URL: %v", err)
		return finding
	}

	filePath, legacyPath, err := litestream.ParseFileReplicaURL(rawURL)
	if err != nil {
		finding.Status = "error"
		finding.Message = fmt.Sprintf("invalid file replica URL: %v", err)
		return finding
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

	if filePath != legacyPath {
		expandedFile, err := expand(filePath)
		if err != nil {
			finding.Status = "error"
			finding.Message = appendDoctorNote(finding.Message, fmt.Sprintf("cannot expand file replica path %q: %v", filePath, err))
			return finding
		}
		expandedLegacy, err := expand(legacyPath)
		if err != nil {
			finding.Status = "error"
			finding.Message = appendDoctorNote(finding.Message, fmt.Sprintf("cannot expand legacy file replica path %q: %v", legacyPath, err))
			return finding
		}

		if expandedFile != expandedLegacy {
			diagnoseLegacyEscapedFileDir(&finding, expandedFile, expandedLegacy)
		}
	}

	if finding.Status == "ok" && finding.Message == "" {
		finding.Message = "non-S3 replica"
	}
	return finding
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
		return "file://" + (&url.URL{Path: filePath}).EscapedPath()
	case isWindowsDrivePath(filePath):
		return "file://" + (&url.URL{Path: "/" + filePath}).EscapedPath()
	default:
		return ""
	}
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
	if canonicalURL != "" {
		return fmt.Sprintf("use %q or 'path: %s'", canonicalURL, filePath)
	}
	return fmt.Sprintf("use 'path: %s'", filePath)
}
