package litestream

import "testing"

func TestFileURLPathForOS(t *testing.T) {
	for _, tt := range []struct {
		name string
		goos string
		path string
		want string
	}{
		{name: "WindowsDrive", goos: "windows", path: "/C:/backups/db", want: "C:/backups/db"},
		{name: "WindowsLowercaseDrive", goos: "windows", path: "/d:/backups", want: "d:/backups"},
		{name: "WindowsDriveRoot", goos: "windows", path: "/C:", want: "C:/"},
		{name: "WindowsDriveRelative", goos: "windows", path: "/C:backups", want: "/C:backups"},
		{name: "WindowsBackslashAfterDrive", goos: "windows", path: `/C:\backups`, want: `C:\backups`},
		{name: "WindowsNoDrive", goos: "windows", path: "/backups/db", want: "/backups/db"},
		{name: "WindowsRelative", goos: "windows", path: "backups/db", want: "backups/db"},
		{name: "WindowsNotADrive", goos: "windows", path: "/1:/backups", want: "/1:/backups"},
		{name: "LinuxKeepsSlash", goos: "linux", path: "/C:/backups/db", want: "/C:/backups/db"},
		{name: "DarwinKeepsSlash", goos: "darwin", path: "/C:/backups", want: "/C:/backups"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := fileURLPathForOS(tt.goos, tt.path); got != tt.want {
				t.Fatalf("fileURLPathForOS(%q, %q) = %q, want %q", tt.goos, tt.path, got, tt.want)
			}
		})
	}
}
