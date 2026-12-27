//go:build unix

package main

import (
	"fmt"
	"os"
	"syscall"
)

func getFileOwnership(info os.FileInfo) (uid, gid int, ok bool) {
	if info == nil {
		return 0, 0, false
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, 0, false
	}
	return int(st.Uid), int(st.Gid), true
}

func verifyFileOwnershipUnchanged(origInfo, curInfo os.FileInfo, path string) error {
	origUID, origGID, origOK := getFileOwnership(origInfo)
	curUID, curGID, curOK := getFileOwnership(curInfo)
	if !origOK || !curOK {
		return nil
	}
	if origUID != curUID || origGID != curGID {
		return fmt.Errorf("config file %q ownership changed during doctor run; aborting -fix", path)
	}
	return nil
}

func preserveFileOwnership(tmpPath string, origInfo os.FileInfo) error {
	origUID, origGID, origOK := getFileOwnership(origInfo)
	if !origOK {
		return nil
	}

	tmpInfo, err := os.Lstat(tmpPath)
	if err != nil {
		return err
	}
	tmpUID, tmpGID, tmpOK := getFileOwnership(tmpInfo)
	if tmpOK && tmpUID == origUID && tmpGID == origGID {
		return nil
	}

	// When only the group differs, use uid=-1 so non-root users can retain a
	// supplementary group they belong to without requiring CAP_CHOWN / root.
	chownUID := origUID
	if tmpOK && tmpUID == origUID {
		chownUID = -1
	}
	if err := os.Chown(tmpPath, chownUID, origGID); err != nil {
		return fmt.Errorf("preserve ownership (uid=%d gid=%d): %w", origUID, origGID, err)
	}

	afterInfo, err := os.Lstat(tmpPath)
	if err != nil {
		return err
	}
	afterUID, afterGID, afterOK := getFileOwnership(afterInfo)
	if !afterOK || afterUID != origUID || afterGID != origGID {
		return fmt.Errorf("failed to retain ownership (uid=%d gid=%d) on temporary config file", origUID, origGID)
	}
	return nil
}
