//go:build windows

package litestream

import (
	"path"
	"path/filepath"
	"strings"
)

// cleanFileURLPath cleans a file replica URL path and drops the leading slash
// before a Windows drive letter (e.g., "/C:/backups" -> "C:/backups"). A drive
// root ("/C:") becomes "C:/" rather than "C:", which Windows interprets as the
// drive's current directory. Drive-relative paths such as "/C:backups" are left
// unchanged.
func cleanFileURLPath(p string) string {
	p = path.Clean(p)
	trimmed, ok := strings.CutPrefix(p, "/")
	if !ok {
		return p
	}
	vol := filepath.VolumeName(trimmed)
	if len(vol) != 2 {
		return p
	}
	rest := trimmed[len(vol):]
	if rest == "" {
		return vol + "/"
	}
	if strings.HasPrefix(rest, "/") {
		return trimmed
	}
	return p
}
