//go:build !linux && !darwin

package blobstore

import "os"

// linkCount は, ハードリンクの数を取れない OS では 1 を返す.
func linkCount(os.FileInfo) uint64 { return 1 }
