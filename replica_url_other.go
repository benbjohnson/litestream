//go:build !windows

package litestream

import "path"

// cleanFileURLPath cleans a file replica URL path on non-Windows platforms.
func cleanFileURLPath(p string) string {
	return path.Clean(p)
}
