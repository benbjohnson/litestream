//go:build !darwin && !linux

package file

import (
	"io"
	"os"
)

const cloneSupported = false

func writeTempLTXFile(tmpFilename string, _ *os.File, fullReader io.Reader, fileInfo os.FileInfo) (*os.File, error) {
	return copyTempLTXFile(tmpFilename, fullReader, fileInfo)
}
