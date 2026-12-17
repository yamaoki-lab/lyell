//go:build !windows

package server

import (
	"errors"
	"os"
	"syscall"
)

// tryLock は, f の排他ロックを取れたかを返す. プロセスが落ちると, OS が外す.
func tryLock(f *os.File) (bool, error) {
	err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return false, nil
	}
	return err == nil, err
}

// releaseLock は, f のロックを外す. 起動途中の子プロセスが f を引き継いでいると, 閉じるだけでは外れない.
func releaseLock(f *os.File) error { return syscall.Flock(int(f.Fd()), syscall.LOCK_UN) }
