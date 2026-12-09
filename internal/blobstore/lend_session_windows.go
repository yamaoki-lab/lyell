package blobstore

import (
	"os"
	"syscall"
)

// createSessionLock は, 削除の共有を許さずにファイルを開く. 開いている間, 他のプロセスは削除できない.
func createSessionLock(path string) (*os.File, error) {
	name, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	h, err := syscall.CreateFile(name, syscall.GENERIC_WRITE, 0, nil, syscall.CREATE_NEW, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	return os.NewFile(uintptr(h), path), nil
}

// breakSessionLock は, path を削除できたかを返す. 持ち主が開いていれば削除できない.
func breakSessionLock(path string) (bool, error) {
	if _, err := os.Lstat(path); err != nil {
		return false, err
	}
	return os.Remove(path) == nil, nil
}
