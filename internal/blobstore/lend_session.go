package blobstore

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
)

// lendSession は, 1つのプロセスが貸し出しに使うディレクトリ. プロセスが動いている間だけロックを持つので, 時刻に頼らずに残骸を見分けられる.
type lendSession struct {
	dir  string
	lock *os.File
}

const sessionPattern = "lyell-session-*"

func newLendSession(parent string) (*lendSession, error) {
	// 保存先そのものをここで作ることがあるので, Put と同じく永続化する.
	if err := mkdirAllDurable(parent); err != nil {
		return nil, err
	}
	// MkdirTemp は, 他の利用者が読めないディレクトリ (0700) を作る.
	dir, err := os.MkdirTemp(parent, sessionPattern)
	if err != nil {
		return nil, err
	}
	lock, err := createSessionLock(filepath.Join(dir, "lock"))
	if err != nil {
		return nil, errors.Join(err, os.RemoveAll(dir))
	}
	return &lendSession{dir: dir, lock: lock}, nil
}

func (s *lendSession) close() error {
	if s == nil {
		return nil
	}
	return errors.Join(s.lock.Close(), removeLent(s.dir))
}

// removeStaleSessions は, ロックを持つプロセスがいないディレクトリを削除する. 作成中でまだロックの無いものは残す.
func removeStaleSessions(parent string) error {
	dirs, err := filepath.Glob(filepath.Join(parent, sessionPattern))
	if err != nil {
		return err
	}
	var errs []error
	for _, dir := range dirs {
		stale, err := breakSessionLock(filepath.Join(dir, "lock"))
		if stale {
			err = removeLent(dir)
		}
		// 別の利用者のものは開けない. メモリ上のディレクトリは利用者の間で共有される.
		if err != nil && !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, fs.ErrPermission) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
