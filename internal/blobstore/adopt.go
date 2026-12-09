package blobstore

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
)

// Adopt は, 作業ディレクトリのファイル name を blob として取り込み, SHA-256 とバイト数を返す. ファイルは作業ディレクトリから無くなる.
// Lender を実装する Backend では, ファイルを移動する. 移動できなければ, まだ書き込まれている可能性があるので, コピーせずにエラーを返す. 実装しない Backend では, 作業ディレクトリが blob と別のファイルシステムにあるので, コピーしてから消す.
func (e *Lease) Adopt(ctx context.Context, name string) (Sum, int64, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return Sum{}, 0, ErrLeaseClosed
	}
	if e.work == "" {
		return Sum{}, 0, errors.New("作業ディレクトリがまだありません")
	}
	path := filepath.Join(e.work, name)
	// ".." やリンクを辿ると, 作業ディレクトリの外のファイルを取り込んでしまう.
	if dir, err := filepath.EvalSymlinks(filepath.Dir(path)); err != nil {
		return Sum{}, 0, err
	} else if work, err := filepath.EvalSymlinks(e.work); err != nil {
		return Sum{}, 0, err
	} else if rel, err := filepath.Rel(work, dir); err != nil || !filepath.IsLocal(rel) {
		return Sum{}, 0, fmt.Errorf("%q は作業ディレクトリの外を指しています", name)
	}
	info, err := os.Lstat(path)
	if err != nil {
		return Sum{}, 0, err
	}
	if !info.Mode().IsRegular() {
		return Sum{}, 0, fmt.Errorf("%q は通常のファイルではありません", name)
	}
	if err := checkSingleLink(info, name); err != nil {
		return Sum{}, 0, err
	}
	if e.l.lender != nil {
		return e.l.lender.AdoptFile(ctx, path)
	}
	// ツールが読めない権限で作ったファイルも開けるようにする.
	if err := os.Chmod(path, 0o600); err != nil {
		return Sum{}, 0, err
	}
	f, err := os.Open(path)
	if err != nil {
		return Sum{}, 0, err
	}
	sum, size, err := e.l.store.Write(ctx, f)
	_ = f.Close()
	if err == nil {
		err = os.Remove(path)
	}
	return sum, size, err
}

// AdoptFile は, ファイルを Put と同じ一時ディレクトリに移してから, SHA-256 を計算して置く.
func (s *LocalStore) AdoptFile(ctx context.Context, path string) (Sum, int64, error) {
	stagingDir := filepath.Join(s.root, ".tmp")
	if err := os.MkdirAll(stagingDir, 0o755); err != nil {
		return Sum{}, 0, err
	}
	// 移動先の名前が重ならないよう, 空のディレクトリを作って入れる. 元のディレクトリに残った名前からは, もう届かない.
	dir, err := os.MkdirTemp(stagingDir, "adopt-")
	if err != nil {
		return Sum{}, 0, err
	}
	tmpPath := filepath.Join(dir, "blob")
	defer func() {
		_ = removeTemp(tmpPath)
		_ = os.Remove(dir)
	}()
	if err := os.Rename(path, tmpPath); err != nil {
		return Sum{}, 0, err
	}
	// 確かめてから移すまでの間に, ツールがリンクを作ったかもしれない. 移した後は, 作業ディレクトリから新しいリンクを作れない.
	if info, err := os.Lstat(tmpPath); err != nil {
		return Sum{}, 0, err
	} else if err := checkSingleLink(info, path); err != nil {
		return Sum{}, 0, err
	}
	sum, size, err := sealFile(tmpPath)
	if err != nil {
		return Sum{}, 0, err
	}
	if _, err := s.placeSynced(ctx, sum, tmpPath); err != nil {
		return Sum{}, 0, err
	}
	return sum, size, nil
}

// checkSingleLink は, ファイルに他のハードリンクがあれば拒否する. 作業ディレクトリの外のファイルとハードリンクされたファイルを取り込むと, 外のファイルが読み取り専用になり, 外から書き換えると blob が壊れる.
func checkSingleLink(info os.FileInfo, name string) error {
	if linkCount(info) > 1 {
		return fmt.Errorf("%q には他のハードリンクがあります", name)
	}
	return nil
}

// sealFile は, ファイルを読み取り専用にし, SHA-256 とバイト数を計算して fsync する.
func sealFile(path string) (Sum, int64, error) {
	flag := os.O_RDONLY
	if runtime.GOOS == "windows" {
		flag = os.O_RDWR // Windows の fsync には, 書き込みの権限が要る
	}
	// ツールが読めない権限で作ったファイルも開けるようにする.
	if err := os.Chmod(path, 0o600); err != nil {
		return Sum{}, 0, err
	}
	f, err := os.OpenFile(path, flag, 0)
	if err != nil {
		return Sum{}, 0, err
	}
	defer func() { _ = f.Close() }()
	if err := f.Chmod(0o444); err != nil {
		return Sum{}, 0, err
	}
	h := sha256.New()
	size, err := io.Copy(h, f)
	if err != nil {
		return Sum{}, 0, err
	}
	return Sum(h.Sum(nil)), size, f.Sync()
}
