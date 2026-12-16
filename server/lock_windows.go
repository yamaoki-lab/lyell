package server

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

// tryLock は, f の排他ロックを取れたかを返す. プロセスが落ちると, OS が外す.
func tryLock(f *os.File) (bool, error) {
	err := windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, new(windows.Overlapped))
	if errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
		return false, nil
	}
	return err == nil, err
}

// releaseLock は, f のロックを外す. 閉じるだけでも外れるが, いつ外れるかは OS が決める.
func releaseLock(f *os.File) error {
	return windows.UnlockFileEx(windows.Handle(f.Fd()), 0, 1, 0, new(windows.Overlapped))
}
