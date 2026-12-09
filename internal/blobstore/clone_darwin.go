package blobstore

import "golang.org/x/sys/unix"

func memoryLendDir() string { return "" }

// cloneFile は, APFS のコピーオンライトで src を複製する. パーミッションも複製される.
func cloneFile(src, dst string) error { return unix.Clonefile(src, dst, unix.CLONE_NOFOLLOW) }
