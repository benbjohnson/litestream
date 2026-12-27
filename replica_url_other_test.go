//go:build !windows

package litestream

import "testing"

func TestCleanFileURLPath(t *testing.T) {
	for _, tt := range []struct {
		name string
		path string
		want string
	}{
		{name: "KeepsDriveLeadingSlash", path: "/C:/backups/db", want: "/C:/backups/db"},
		{name: "CleansPath", path: "/backups//db/", want: "/backups/db"},
		{name: "Relative", path: "backups/db", want: "backups/db"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := cleanFileURLPath(tt.path); got != tt.want {
				t.Fatalf("cleanFileURLPath(%q) = %q, want %q", tt.path, got, tt.want)
			}
		})
	}
}
