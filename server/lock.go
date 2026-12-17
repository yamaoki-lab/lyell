package server

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// ErrInUse は, 他の Server が同じ DB を開いていることを表す. 同じプロセスの中の Server でも, 他のプロセスの Server でも同じ.
var ErrInUse = errors.New("他の Server が DB を開いています")

// lockDB は, dbPath の DB を 1 つの Server だけが使うためのロックを取る. 他の Server が持っていれば, 待たずに ErrInUse を返す.
// DB のファイルそのものはロックに使わない. POSIX では, このプロセスが DB のファイルを開いて閉じるだけで, SQLite がそのファイルに掛けたロックが外れる.
// ロックファイルは, 外した後も消さない. 消すと, 古いファイルを開いた Server と新しく作った Server の両方が, ロックを取れることがある.
func lockDB(dbPath string) (unlock func() error, err error) {
	// シンボリックリンクを通しても, 同じ DB なら同じファイルをロックする.
	resolved, err := filepath.EvalSymlinks(dbPath)
	if errors.Is(err, fs.ErrNotExist) {
		resolved = dbPath
	} else if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(resolved+"-lock", os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("DB のロックファイルを開けません: %w", err)
	}
	held, err := tryLock(f)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("DB のロックを取れません: %w", err), f.Close())
	}
	if !held {
		return nil, errors.Join(fmt.Errorf("%s: %w", dbPath, ErrInUse), f.Close())
	}
	return func() error { return errors.Join(releaseLock(f), f.Close()) }, nil
}
