//go:build !linux && !darwin

package blobstore

import (
	"errors"
	"os"
	"time"
)

func memoryLendDir() string { return "" }

func cloneFile(_, _ string) error { return errors.ErrUnsupported }

// changeTime は, この OS ではゼロを返す. ハードリンクで貸し出さないので使われない.
func changeTime(os.FileInfo) time.Time { return time.Time{} }
