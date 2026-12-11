package blobstore

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// memoryLendLimit より小さい blob は, メモリ上のファイルシステムにコピーして貸し出す.
const memoryLendLimit = 1 << 20

// Lender は, blob をファイルとして低コストで貸し出せる Backend が実装する.
type Lender interface {
	// LendDir は, 貸し出すファイルと作業ディレクトリを置く, blob と同じファイルシステム上のディレクトリを返す. まだ無くてもよい.
	LendDir() string
	// CloneBlob は, blob のコピーオンライトのクローンを dst に作る.
	CloneBlob(sum Sum, dst string) error
	// LinkBlob は, blob のハードリンクを dst に作る. dst への書き込みは blob を書き換える.
	LinkBlob(sum Sum, dst string) error
	// AdoptFile は, LendDir の下のファイル path を移動して blob にし, その SHA-256 とバイト数を返す. 同じ blob が既にあれば, それを残す.
	AdoptFile(ctx context.Context, path string) (Sum, int64, error)
}

// ModifiedError は, blob とデータを共有するファイルが, 貸し出している間に書き換えられたこと. blob も壊れている.
type ModifiedError struct{ Sum Sum }

func (e *ModifiedError) Error() string {
	return fmt.Sprintf("貸し出した blob %s の中身が変わっています", e.Sum)
}

// Lending は, blob をファイルとして貸し出し, 作業ディレクトリのファイルを blob として取り込む.
type Lending struct {
	store     *Store
	lender    Lender // Backend が実装していなければ nil
	diskDir   string
	memoryDir string // 無ければ空
	root      bool
	// state は, ファイルの状態を読む. テストで時刻を粗くするために差し替える.
	state func(*os.File) (fileState, error)

	mu           sync.Mutex
	disk, memory *lendSession
}

// NewLending は, store の blob を貸し出す Lending を返す. ディレクトリは, 最初に貸し出す時に作る.
func NewLending(store *Store) *Lending {
	// 一時ディレクトリは利用者の間で共有されることがある. 決まった名前のディレクトリを挟むと, 先に作った利用者しか使えないので, 直下にセッションのディレクトリを作る.
	l := &Lending{store: store, diskDir: os.TempDir(), memoryDir: memoryLendDir(), root: os.Geteuid() == 0, state: readFileState}
	if lender, ok := store.backend.(Lender); ok {
		l.lender, l.diskDir = lender, lender.LendDir()
	}
	return l
}

// RemoveStale は, 終わったプロセスが残した貸し出しを削除する. 動いているプロセスのものは, ロックで見分けて残す.
func (l *Lending) RemoveStale() error {
	err := removeStaleSessions(l.diskDir)
	if l.memoryDir != "" {
		err = errors.Join(err, removeStaleSessions(l.memoryDir))
	}
	return err
}

// Close は, このプロセスのディレクトリを削除する. 全ての Lease を閉じてから呼ぶ.
func (l *Lending) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	err := errors.Join(l.disk.close(), l.memory.close())
	l.disk, l.memory = nil, nil
	return err
}

// tempDir は, session のディレクトリの下に, 新しいディレクトリを作る.
func (l *Lending) tempDir(session **lendSession, parent string) (string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if *session == nil {
		s, err := newLendSession(parent)
		if err != nil {
			return "", err
		}
		*session = s
	}
	return os.MkdirTemp((*session).dir, "lease-")
}

// LentFile は, 貸し出した読み取り専用のファイル.
type LentFile struct {
	Path string
	File *os.File
	// Shared は, blob とデータを共有していること.
	Shared bool
	sum    Sum
	// watch は, Shared の時に Lyell が別に開いておく同じファイル. 拡張機能が File を閉じたり, パスを消したりしても, 状態を確かめられる.
	watch  *os.File
	before fileState
}

// fileState は, ファイルが書き換えられると変わる値. 状態変更時刻 (ctime) は, 更新時刻と違ってツールが元に戻せない. 取れない OS ではゼロ.
type fileState struct {
	size              int64
	modified, changed time.Time
}

func readFileState(f *os.File) (fileState, error) {
	info, err := f.Stat()
	if err != nil {
		return fileState{}, err
	}
	return fileState{size: info.Size(), modified: info.ModTime(), changed: changeTime(info)}, nil
}

// Lease は, 1回の呼び出しの間に貸し出したもの. 複数の goroutine から同時に使える.
type Lease struct {
	l *Lending

	mu     sync.Mutex
	closed bool
	dirs   []string
	work   string
	files  []*LentFile
}

// NewLease は, 空の Lease を返す. 使い終わったら Close を呼ぶ.
func (l *Lending) NewLease() *Lease { return &Lease{l: l} }

// ErrLeaseClosed は, 閉じた Lease を使ったこと.
var ErrLeaseClosed = errors.New("blobstore: 貸し出しは終わっています")

// Lend は, sum の blob をファイルとして貸し出す. blob に触れないものから順に, クローン, メモリへのコピー, ハードリンク, 通常のコピーを試す. blob が無ければ fs.ErrNotExist をラップしたエラーを返す.
func (e *Lease) Lend(ctx context.Context, sum Sum) (*LentFile, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil, ErrLeaseClosed
	}
	l := e.l
	size, err := l.store.Size(ctx, sum)
	if err != nil {
		return nil, err
	}
	copyBlob := func(dst string) error { return l.copyBlob(ctx, sum, dst) }
	for _, way := range []struct {
		ok      bool
		session **lendSession
		parent  string
		shared  bool
		make    func(dst string) error
	}{
		{l.lender != nil, &l.disk, l.diskDir, false, func(dst string) error { return l.lender.CloneBlob(sum, dst) }},
		{l.memoryDir != "" && size < memoryLendLimit, &l.memory, l.memoryDir, false, copyBlob},
		// root には 0444 が効かず, 誤って blob を書き換えられる.
		{l.lender != nil && !l.root, &l.disk, l.diskDir, true, func(dst string) error { return l.lender.LinkBlob(sum, dst) }},
		{true, &l.disk, l.diskDir, false, copyBlob},
	} {
		if !way.ok {
			continue
		}
		var dir string
		if dir, err = l.tempDir(way.session, way.parent); err != nil {
			continue
		}
		path := filepath.Join(dir, "blob")
		var f *os.File
		if err = way.make(path); err == nil {
			f, err = os.Open(path)
		}
		lent := &LentFile{Path: path, File: f, Shared: way.shared, sum: sum}
		if err == nil && way.shared {
			err = lent.startWatch(l.state)
		}
		if err == nil && way.shared {
			err = l.waitClockPast(ctx, dir, lent.before.changed)
		}
		if err != nil {
			if lent.watch != nil {
				_ = lent.watch.Close()
			}
			if f != nil {
				_ = f.Close()
			}
			// 途中までのコピーを残すと, 空きの少ないメモリを占有し続ける.
			_ = removeLent(dir)
			continue
		}
		e.files, e.dirs = append(e.files, lent), append(e.dirs, dir)
		return lent, nil
	}
	return nil, err
}

func (l *Lending) copyBlob(ctx context.Context, sum Sum, dst string) error {
	src, err := l.store.Open(ctx, sum)
	if err != nil {
		return err
	}
	defer func() { _ = src.Close() }()
	f, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = io.Copy(f, src)
	return errors.Join(err, f.Chmod(0o444), f.Close())
}

// WorkDir は, 作業ディレクトリを返す. 同じ Lease では同じものを返す.
func (e *Lease) WorkDir() (string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return "", ErrLeaseClosed
	}
	if e.work == "" {
		dir, err := e.l.tempDir(&e.l.disk, e.l.diskDir)
		if err != nil {
			return "", err
		}
		e.work, e.dirs = dir, append(e.dirs, dir)
	}
	return e.work, nil
}

// Close は, 貸し出したものを全て閉じて削除する. 共有したファイルが書き換えられた可能性があれば blob を読み直し, 書き換えられていれば, *ModifiedError を含むエラーを返す. 2回目からは何もしない.
func (e *Lease) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil
	}
	e.closed = true
	var errs []error
	for _, f := range e.files {
		if f.Shared {
			// 大きな blob を毎回読み直すと, ジョブが終わるまでに時間がかかる. 書き込まれたら変わる値が同じなら, 読み直さない.
			if f.changedSinceLent(e.l.state) {
				errs = append(errs, e.l.verify(f.sum))
			}
			_ = f.watch.Close()
		}
		// 拡張機能が先に閉じていてもよい.
		_ = f.File.Close()
	}
	for _, dir := range e.dirs {
		errs = append(errs, removeLent(dir))
	}
	return errors.Join(errs...)
}

func (f *LentFile) startWatch(state func(*os.File) (fileState, error)) error {
	w, err := os.Open(f.Path)
	if err != nil {
		return err
	}
	before, err := state(w)
	if err != nil {
		return errors.Join(err, w.Close())
	}
	f.watch, f.before = w, before
	return nil
}

// clockWaitLimit は, ファイルシステムの時刻が進むのを待つ上限. 時刻の刻みはこれより十分短い.
const clockWaitLimit = time.Second

// waitClockPast は, dir のファイルシステムの時刻が linked を過ぎるまで待つ. 6.13 より前の Linux では時刻が粗く, 待たずに渡すと, 同じ刻みの中で同じ大きさに書き換えられても状態変更時刻が変わらず, 書き換えを見逃す. 時刻が進んだことは, Lyell が書き込むファイルの状態変更時刻で確かめる.
func (l *Lending) waitClockPast(ctx context.Context, dir string, linked time.Time) error {
	if linked.IsZero() {
		return nil
	}
	probe, err := os.CreateTemp(dir, "clock-")
	if err != nil {
		return err
	}
	defer func() { _ = errors.Join(probe.Close(), os.Remove(probe.Name())) }()
	deadline := time.Now().Add(clockWaitLimit)
	for {
		if _, err := probe.WriteAt([]byte{0}, 0); err != nil {
			return err
		}
		current, err := l.state(probe)
		if err != nil {
			return err
		}
		if current.changed.After(linked) {
			return nil
		}
		if time.Now().After(deadline) {
			// 確かめられないまま共有すると書き換えを見逃すので, 次の貸し出し方に任せる.
			return errors.New("blobstore: ファイルシステムの時刻が進みません")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}

// changedSinceLent は, 貸し出した後にファイルが書き換えられた可能性があるかを返す. 同じ blob を同時に貸し出すと状態変更時刻が変わるので, その時も true になる.
func (f *LentFile) changedSinceLent(state func(*os.File) (fileState, error)) bool {
	current, err := state(f.watch)
	return err != nil || current != f.before
}

// verify は, 共有したファイルを通じて blob が書き換えられていないかを確かめる. 拡張機能が貸し出したファイルを閉じたり置き換えたりしていても確かめられるよう, blob を読む.
func (l *Lending) verify(sum Sum) error {
	r, err := l.store.Open(context.Background(), sum)
	if err != nil {
		return err
	}
	defer func() { _ = r.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, r); err != nil {
		return err
	}
	if Sum(h.Sum(nil)) != sum {
		return &ModifiedError{Sum: sum}
	}
	return nil
}

// removeLent は, ディレクトリを中身ごと削除する. ツールが作った書き込めないディレクトリも, 書き込めるようにして削除する.
func removeLent(dir string) error {
	err := os.RemoveAll(dir)
	if err == nil {
		return nil
	}
	_ = filepath.WalkDir(dir, func(path string, d os.DirEntry, _ error) error {
		if d != nil && d.IsDir() {
			_ = os.Chmod(path, 0o700)
		}
		return nil
	})
	return os.RemoveAll(dir)
}
