package blobstore

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func memoryLendDir() string { return "/dev/shm" }

// cloneFile は, Btrfs や XFS のコピーオンライトで src を複製する.
func cloneFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	return errors.Join(unix.IoctlFileClone(int(out.Fd()), int(in.Fd())), out.Chmod(0o444), out.Close())
}
