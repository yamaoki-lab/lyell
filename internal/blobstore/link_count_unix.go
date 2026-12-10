//go:build linux || darwin

package blobstore

import (
	"os"
	"syscall"
)

// linkCount は, ファイルのハードリンクの数を返す.
func linkCount(info os.FileInfo) uint64 {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 1
	}
	return uint64(st.Nlink)
}
