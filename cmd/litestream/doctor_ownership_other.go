//go:build !unix

package main

import "os"

func verifyFileOwnershipUnchanged(_, _ os.FileInfo, _ string) error {
	return nil
}

func preserveFileOwnership(_ string, _ os.FileInfo) error {
	return nil
}
