package blobstore

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
)

var _ Lender = (*LocalStore)(nil)

// LendDir は, 保存先の中のディレクトリを返す.
func (s *LocalStore) LendDir() string { return filepath.Join(s.root, ".lend") }

// CloneBlob は, ファイルシステムが対応していなければエラーを返す.
func (s *LocalStore) CloneBlob(sum Sum, dst string) error {
	return cloneFile(s.path(sum), dst)
}

// LinkBlob は, Windows では常にエラーを返す. 読み取り専用のファイルを削除するには属性を外す必要があり, 属性は blob と共有されるので, 貸し出しを終えると blob が書き込み可能になってしまう.
func (s *LocalStore) LinkBlob(sum Sum, dst string) error {
	if runtime.GOOS == "windows" {
		return errors.ErrUnsupported
	}
	return os.Link(s.path(sum), dst)
}
