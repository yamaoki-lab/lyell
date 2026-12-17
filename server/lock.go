package server

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
)

// ErrInUse は, 他の Server が同じ DB を開いていることを表す. 同じプロセスの中の Server でも, 他のプロセスの Server でも同じ.
var ErrInUse = errors.New("他の Server が DB を開いています")

// lockDB は, dbPath の DB を 1 つの Server だけが使うためのロックを取る. 他の Server が持っていれば, 待たずに ErrInUse を返す.
// DB のファイルそのものはロックに使わない. POSIX では, このプロセスが DB のファイルを開いて閉じるだけで, SQLite がそのファイルに掛けたロックが外れる.
// ロックファイルは, 外した後も消さない. 消すと, 古いファイルを開いた Server と新しく作った Server の両方が, ロックを取れることがある.
func lockDB(dbPath string) (unlock func() error, err error) {
	// シンボリックリンクを通しても, 同じ DB なら同じファイルをロックする.
	resolved, err := resolveDBPath(dbPath)
	if err != nil {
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
	// Server.Close を 2 回呼んでも, 閉じたファイルを操作しない.
	return sync.OnceValue(func() error { return errors.Join(releaseLock(f), f.Close()) }), nil
}

// resolveDBPath は, dbPath のシンボリックリンクをたどった先のパスを返す. DB がまだ無ければ, SQLite が DB を作る場所を返す.
func resolveDBPath(dbPath string) (string, error) {
	resolved, err := filepath.EvalSymlinks(dbPath)
	if !errors.Is(err, fs.ErrNotExist) {
		return resolved, err
	}
	target, err := os.Readlink(dbPath)
	if err != nil {
		// シンボリックリンクとして読めない場合は, DB はこのパスに作られるものとしてそのまま返す.
		return dbPath, nil
	}
	if !filepath.IsAbs(target) {
		// リンク先の ".." は, リンクのあるディレクトリの実際の場所を基準としたもの. 途中のシンボリックリンクを解決する前に ".." を整理すると別の場所になるので, filepath.Dir や filepath.Join は使わない.
		dir, _ := filepath.Split(dbPath)
		dir, err := filepath.EvalSymlinks(dir + ".")
		if err != nil {
			return "", err
		}
		target = dir + string(filepath.Separator) + target
	}
	// たどった先も, リンク先がまだ無いシンボリックリンクのことがある. リンクが循環していれば, EvalSymlinks が fs.ErrNotExist 以外のエラーを返す.
	return resolveDBPath(target)
}
