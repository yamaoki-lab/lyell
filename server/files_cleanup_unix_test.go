//go:build !windows

package server

import (
	"os"
	"path/filepath"
)

func blockLentRemoval(path string) (func(), error) {
	// removeLent が権限を補うのは貸し出しディレクトリの中だけ.
	parent := filepath.Dir(filepath.Dir(path))
	if err := os.Chmod(parent, 0o500); err != nil {
		return nil, err
	}
	return func() { _ = os.Chmod(parent, 0o700) }, nil
}
