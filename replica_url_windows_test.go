//go:build windows

package litestream

import "testing"

func TestCleanFileURLPath(t *testing.T) {
	for _, tt := range []struct {
		name string
		path string
		want string
	}{
		{name: "Drive", path: "/C:/backups/db", want: "C:/backups/db"},
		{name: "LowercaseDrive", path: "/d:/backups", want: "d:/backups"},
		{name: "DriveRoot", path: "/C:", want: "C:/"},
		{name: "DriveRootSlash", path: "/C:/", want: "C:/"},
		{name: "DriveRelative", path: "/C:backups", want: "/C:backups"},
		{name: "NoDrive", path: "/backups/db", want: "/backups/db"},
		{name: "Relative", path: "backups/db", want: "backups/db"},
		{name: "NotADrive", path: "/1:/backups", want: "/1:/backups"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := cleanFileURLPath(tt.path); got != tt.want {
				t.Fatalf("cleanFileURLPath(%q) = %q, want %q", tt.path, got, tt.want)
			}
		})
	}
}
