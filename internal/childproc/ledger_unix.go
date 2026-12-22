//go:build unix

package childproc

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	sessionPrefix = "session-"
	lockName      = "lock"
)

// Ledger は, 実行中の子プロセスをファイルに記録する. 落ちた Lyell が残した子プロセスを, 次に起動した Lyell が StopLeftovers で止めるために使う.
//
// プロセスの番号は, 無関係なプロセスに再利用されることがあるので, 実行ファイルのパスと開始時刻も記録する. 子プロセスを起動してから記録するまでの間に落ちると, その子プロセスは止められない.
type Ledger struct {
	dir string

	mu sync.Mutex
	// session は, 最初の記録で作る, このプロセスだけのディレクトリ. プロセスが動いている間だけ, その中のファイル lock のロックを持つ.
	session string
	lock    *os.File
}

// NewLedger は, dir の下に記録する Ledger を返す. dir は, 最初の子プロセスを起動する時に作る. 同じ dir を, 同時に動く複数のプロセスが使ってよい.
func NewLedger(dir string) *Ledger { return &Ledger{dir: dir} }

// identity は, プロセスを, 番号を再利用した別のプロセスと区別する.
type identity struct {
	// path は, 実行ファイルのパス.
	path string
	// start は, 開始時刻. 再起動の前のプロセスとも区別できる, OS ごとの形式の文字列.
	start string
}

// add は, 実行ファイル path で起動したプロセス pid を記録し, 記録を消す関数を返す.
func (l *Ledger) add(pid int, path string) (remove func(), err error) {
	id, err := identifyAfterExec(pid, path)
	if err != nil {
		return nil, fmt.Errorf("childproc: 子プロセス %d を記録できません: %w", pid, err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.lock == nil {
		if err := l.open(); err != nil {
			return nil, err
		}
	}
	record := filepath.Join(l.session, strconv.Itoa(pid))
	if err := os.WriteFile(record, []byte(id.start+"\n"+id.path), 0o600); err != nil {
		return nil, err
	}
	return func() {
		_ = os.Remove(record)
		// 記録を消すまで l を参照し, GC がロックのファイルを閉じないようにする. 閉じるとロックが外れ, 動いている子プロセスを, 他の Lyell が残骸として止めてしまう.
		runtime.KeepAlive(l)
	}, nil
}

func (l *Ledger) open() error {
	if err := os.MkdirAll(l.dir, 0o700); err != nil {
		return err
	}
	session, err := os.MkdirTemp(l.dir, sessionPrefix)
	if err != nil {
		return err
	}
	// ロックを取ってから名前を変えるので, 作成中のものを, 他の Lyell が残骸と見なすことは無い.
	path := filepath.Join(session, lockName)
	lock, err := os.OpenFile(path+".new", os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return errors.Join(err, os.RemoveAll(session))
	}
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err == nil {
		err = os.Rename(path+".new", path)
	}
	if err != nil {
		return errors.Join(err, lock.Close(), os.RemoveAll(session))
	}
	l.session, l.lock = session, lock
	return nil
}

// Close は, このプロセスの記録を消す. 全ての子プロセスを止めてから呼ぶ.
func (l *Ledger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.lock == nil {
		return nil
	}
	err := errors.Join(os.RemoveAll(l.session), l.lock.Close())
	l.lock = nil
	return err
}

// StopLeftovers は, dir に記録した Lyell のうち, すでに終了しているものが残した子プロセスを, グループごと強制終了する. 記録した子プロセスだと確かめられなければ, 止めない. 例えば, 子プロセスが先に終わり, 孫プロセスだけが残っている時である.
func StopLeftovers(dir string) error {
	sessions, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	errs := []error{err}
	for _, s := range sessions {
		if strings.HasPrefix(s.Name(), sessionPrefix) {
			errs = append(errs, stopSession(filepath.Join(dir, s.Name())))
		}
	}
	return errors.Join(errs...)
}

func stopSession(session string) error {
	lock, err := os.Open(filepath.Join(session, lockName))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = lock.Close() }()
	return stopLocked(session, lock)
}

// stopLocked は, セッションのロックのファイル lock を開いた後の, stopSession の続き.
func stopLocked(session string, lock *os.File) error {
	err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return nil
	}
	if err != nil {
		return err
	}
	records, err := os.ReadDir(session)
	if errors.Is(err, fs.ErrNotExist) {
		// 開いてからロックを取るまでの間に, 別の Lyell が後片付けを終えた.
		return nil
	}
	errs := []error{err}
	for _, r := range records {
		// ロックのファイルの名前は, 数値ではない. 0 と 1 は, kill に渡すと, 他のグループのプロセスにも届く.
		pid, err := strconv.Atoi(r.Name())
		if err != nil || pid <= 1 {
			continue
		}
		recorded, err := os.ReadFile(filepath.Join(session, r.Name()))
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if leftover(pid, string(recorded)) {
			killGroup(pid)
			waitGroup(pid)
		}
	}
	return errors.Join(append(errs, os.RemoveAll(session))...)
}

// identifyAfterExec は, 実行ファイル path で起動したプロセス pid を識別する. 起動が戻った時点でも, まだ exec が終わっておらず, Lyell 自身の実行ファイルが見えていることがある. そのまま記録すると, 後で残った子プロセスを止められない. そこで, path が Lyell と別のファイルなら, Lyell の実行ファイルが見えなくなるまで待つ. exec は起動と同じシステムコールの中で進むので, 待つのは一瞬である.
func identifyAfterExec(pid int, path string) (identity, error) {
	self, err := os.Executable()
	var ours, target os.FileInfo
	if err == nil {
		ours, err = os.Stat(self)
	}
	if err == nil {
		target, err = os.Stat(path)
	}
	differs := err == nil && !os.SameFile(ours, target)
	for deadline := time.Now().Add(time.Second); ; time.Sleep(100 * time.Microsecond) {
		id, err := identify(pid)
		if err != nil || !differs || time.Now().After(deadline) {
			return id, err
		}
		if seen, err := os.Stat(id.path); err != nil || !os.SameFile(seen, ours) {
			return id, nil
		}
	}
}

// stopTimeout は, 強制終了したグループが終わるのを待つ時間の上限. テストでは短くする.
var stopTimeout = 5 * time.Second

// waitGroup は, 強制終了したグループの全てのプロセスが終わり, 使っていたファイルを手放すまで待つ. 終わらないプロセスのために, 起動を止め続けない. 親に回収されていないプロセス (ゾンビ) があると, 上限まで待つ.
func waitGroup(pid int) {
	for deadline := time.Now().Add(stopTimeout); syscall.Kill(-pid, 0) == nil && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
}

// leftover は, プロセス pid が, recorded に記録された子プロセスかを返す. そうなら, その番号のグループは, 子プロセスを起動した時に作ったものである.
func leftover(pid int, recorded string) bool {
	id, err := identify(pid)
	return err == nil && id.start+"\n"+id.path == recorded
}
