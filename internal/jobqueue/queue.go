// Package jobqueue は, 拡張機能と Lyell 自身のバックグラウンド処理を, 1つのキューで順に実行する.
//
// キューはメモリ上だけにあり, Lyell が止まると失われる. 再起動した後もジョブが必要なオーナーは, 自身の記録から投入し直す.
// ジョブはオーナーとキーで区別する. Lyell はキーを解釈せず, 2つのジョブが同じ処理かを判断しないので, 同じキーのジョブを統合しない.
// デバイスの制御のような終わりのない処理は, 実行枠を占有し続けるので, キューに入れない.
// ジョブは context でのみ止められる. context を無視するジョブは, 終わるまで StateCanceling のまま実行枠を占有する.
package jobqueue

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"slices"
	"sync"

	"github.com/google/uuid"
)

// maxSettled は, 終わったジョブを一覧に残す数. 超えたら, 先に終わったものから除く. 多くのジョブが完了しても失敗とその理由が一覧に残るよう, 失敗したジョブは別に数える.
const maxSettled = 256

// Class は, ジョブの重さ. 重いジョブが軽いジョブを待たせないよう, 同時に実行する数の上限をクラスごとに持つ.
type Class int

const (
	// Light は, 短い時間で終わる処理.
	Light Class = iota
	// Heavy は, レンディションの生成等の重い処理. 省電力モードの間は開始しない.
	Heavy
	classCount
)

// State は, ジョブの状態.
type State int

const (
	// StateWaiting は, 順番を待っていること.
	StateWaiting State = iota + 1
	// StateRunning は, 実行中であること.
	StateRunning
	// StateBlocked は, このマシンでは実行できないこと. オーナーが StateWaiting に戻せる.
	StateBlocked
	// StateCanceling は, キャンセルを求めたが, まだ終わっていないこと.
	StateCanceling
	// StateDone は, 完了したこと.
	StateDone
	// StateFailed は, 失敗したこと.
	StateFailed
	// StateCanceled は, キャンセルされて終わったこと.
	StateCanceled
)

// Settled は, ジョブが終わったかを返す. 終わったジョブのキーは, もう一度投入できる.
func (s State) Settled() bool { return s >= StateDone }

var (
	// ErrNotFound は, ジョブが無いこと.
	ErrNotFound = errors.New("jobqueue: ジョブが見つかりません")
	// ErrClosed は, キューを閉じた後に投入したこと.
	ErrClosed = errors.New("jobqueue: キューは閉じられています")
	// ErrNotBlocked は, StateBlocked でないジョブを待機中に戻そうとしたこと.
	ErrNotBlocked = errors.New("jobqueue: ジョブは実行不可の状態ではありません")
)

// BlockedError は, このマシンでは実行できないことを示すために RunFunc が返すエラー. Err は理由.
type BlockedError struct{ Err error }

func (e *BlockedError) Error() string { return e.Err.Error() }
func (e *BlockedError) Unwrap() error { return e.Err }

// RunFunc は, ジョブの処理. ctx は, ジョブがキャンセルされるか, キューが閉じられるとキャンセルされる. report は, 進捗 (0 から 1) と短いテキストを一覧に出す.
// nil を返すと完了, *BlockedError なら実行不可, 他のエラーなら失敗になる. エラーメッセージは, 理由として一覧に出る.
type RunFunc func(ctx context.Context, report func(progress float64, text string)) error

// Spec は, 投入するジョブの内容.
type Spec struct {
	// Key は, オーナーの終わっていないジョブの中で一意な値.
	Key   []byte
	Class Class
	// Priority が大きいジョブから実行する. 同じなら投入した順.
	Priority int
	// Text は, 一覧に出す短いテキスト.
	Text string
	Run  RunFunc
}

// Job は, ある時点のジョブのスナップショット.
type Job struct {
	ID       string
	Owner    string
	Key      []byte
	Class    Class
	Priority int
	Text     string
	State    State
	// Err は, 実行不可か失敗の理由. オーナーが判別できるよう, エラーのまま持つ.
	Err error
	// Progress は, 0 から 1 までの進捗.
	Progress float64
	// Position は, 一覧の中の位置. 同じキーを投入し直したジョブは, 前のジョブの位置を引き継ぐ.
	Position int64
}

type job struct {
	Job
	run      RunFunc
	sequence int64 // 投入した順
	cancel   context.CancelFunc
	stopped  chan struct{} // 終わるか, 実行不可になると閉じる
}

// Config は, New に渡す設定.
type Config struct {
	// LightLimit と HeavyLimit は, 同時に実行するジョブの数の上限. 1 未満なら 4 と 1.
	LightLimit, HeavyLimit int
	Logger                 *slog.Logger
}

// Queue は, ジョブのキュー. 複数の goroutine から同時に使える.
type Queue struct {
	log    *slog.Logger
	limits [classCount]int
	wg     sync.WaitGroup

	mu       sync.Mutex
	closed   bool
	lowPower bool
	jobs     []*job // Position の順
	settled  []*job // 完了かキャンセルで終わった順
	failed   []*job // 失敗した順
	running  [classCount]int
	next     int64
}

// New は, 空のキューを返す.
func New(cfg Config) *Queue {
	q := &Queue{log: cfg.Logger, limits: [classCount]int{Light: 4, Heavy: 1}}
	if cfg.LightLimit > 0 {
		q.limits[Light] = cfg.LightLimit
	}
	if cfg.HeavyLimit > 0 {
		q.limits[Heavy] = cfg.HeavyLimit
	}
	if q.log == nil {
		q.log = slog.New(slog.DiscardHandler)
	}
	return q
}

// SetLowPower は, 省電力モードを切り替える. 有効な間は Heavy のジョブを開始しない. 実行中のジョブは止めない.
func (q *Queue) SetLowPower(on bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.lowPower = on
	q.dispatch()
}

// List は, 位置が after より後のジョブを, 位置の順に最大 limit 件返す. 先頭から読む時は, after を 0 にする.
func (q *Queue) List(after int64, limit int) []Job {
	q.mu.Lock()
	defer q.mu.Unlock()
	var list []Job
	for _, j := range q.jobs {
		if j.Position > after && len(list) < limit {
			list = append(list, j.Job)
		}
	}
	return list
}

// Cancel は, どのオーナーのジョブでも, ID で選んでキャンセルする. 終わったジョブでは何もしない.
func (q *Queue) Cancel(id string) (Job, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, j := range q.jobs {
		if j.ID == id {
			q.stop(j)
			return j.Job, nil
		}
	}
	return Job{}, ErrNotFound
}

// Close は, 待機中のジョブを破棄し, 実行中のジョブをキャンセルし, すべて終わるまで待つ. context を無視するジョブがあれば, それが終わるまで戻らない.
func (q *Queue) Close() {
	q.mu.Lock()
	q.closed = true
	// 止めたジョブが増えると, 古いものが q.jobs から除かれる.
	for _, j := range slices.Clone(q.jobs) {
		q.stop(j)
	}
	q.mu.Unlock()
	q.wg.Wait()
}

// stop は, 終わっていないジョブを止める. 実行中なら, 終わるのを待たずに戻る.
func (q *Queue) stop(j *job) {
	switch j.State {
	case StateRunning:
		j.State = StateCanceling
		j.cancel()
	case StateWaiting, StateBlocked:
		q.settle(j, StateCanceled, nil)
	}
}

// settle は, ジョブを終わった状態か, StateBlocked にする.
func (q *Queue) settle(j *job, state State, err error) {
	if j.State != StateBlocked {
		close(j.stopped)
	}
	j.State, j.Err = state, err
	if state.Settled() {
		j.run = nil
		list := &q.settled
		if state == StateFailed {
			list = &q.failed
		}
		*list = append(*list, j)
		if len(*list) > maxSettled {
			q.remove((*list)[0])
		}
	}
}

// remove は, 終わったジョブを一覧から除く.
func (q *Queue) remove(j *job) {
	same := func(other *job) bool { return other == j }
	q.jobs = slices.DeleteFunc(q.jobs, same)
	q.settled = slices.DeleteFunc(q.settled, same)
	q.failed = slices.DeleteFunc(q.failed, same)
}

// dispatch は, 実行枠が空いている限り, 待機中のジョブを開始する.
func (q *Queue) dispatch() {
	for class := range classCount {
		for q.running[class] < q.limits[class] && (class != Heavy || !q.lowPower) {
			var best *job
			for _, j := range q.jobs {
				if j.State == StateWaiting && j.Class == class &&
					(best == nil || j.Priority > best.Priority || j.Priority == best.Priority && j.sequence < best.sequence) {
					best = j
				}
			}
			if best == nil {
				break
			}
			q.start(best)
		}
	}
}

func (q *Queue) start(j *job) {
	ctx, cancel := context.WithCancel(context.Background())
	j.State, j.Progress, j.cancel = StateRunning, 0, cancel
	q.running[j.Class]++
	run := j.run
	q.wg.Go(func() {
		defer cancel()
		// runtime.Goexit で終わっても, 失敗として実行枠を空ける.
		err := errors.New("ジョブが途中で終了しました")
		defer func() {
			if p := recover(); p != nil {
				q.log.Error("ジョブのパニック", "owner", j.Owner, "panic", p, "stack", string(debug.Stack()))
				err = errors.New("ジョブがパニックしました")
			}
			q.finish(ctx, j, err)
		}()
		err = run(ctx, func(progress float64, text string) { q.report(j, progress, text) })
	})
}

func (q *Queue) finish(ctx context.Context, j *job, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.running[j.Class]--
	var blocked *BlockedError
	switch {
	case err == nil:
		j.Progress = 1
		q.settle(j, StateDone, nil)
	case ctx.Err() != nil:
		q.settle(j, StateCanceled, nil)
	case errors.As(err, &blocked):
		q.settle(j, StateBlocked, blocked.Err)
	default:
		q.settle(j, StateFailed, err)
	}
	q.dispatch()
}

func (q *Queue) report(j *job, progress float64, text string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	// 処理が終わった後も report を呼び続けるジョブに, 終わった状態を変えさせない.
	if j.State != StateRunning && j.State != StateCanceling {
		return
	}
	// NaN も 0 にする.
	if !(progress >= 0) {
		progress = 0
	}
	j.Progress, j.Text = min(progress, 1), text
}

// Owner は, 名前 name のオーナーとしてキューを扱う. 他のオーナーのジョブにはアクセスできない. 拡張機能は自身の名前を使う. 拡張機能の名前は必ず "." を含むので, Lyell 自身の処理は "." の無い名前を使う.
func (q *Queue) Owner(name string) Owner { return Owner{q: q, name: name} }

// Owner は, 1つのオーナーのジョブを扱う.
type Owner struct {
	q    *Queue
	name string
}

// find は, キーのジョブを返す. q.mu をロックした状態で呼ぶ.
func (o Owner) find(key []byte) (*job, error) {
	for _, j := range o.q.jobs {
		if j.Owner == o.name && bytes.Equal(j.Key, key) {
			return j, nil
		}
	}
	return nil, fmt.Errorf("オーナー %q: %w", o.name, ErrNotFound)
}

// Submit は, ジョブを投入する. 同じキーのジョブが終わっていなければ, 何も変えずにそのジョブを返し, added は false になる. 終わっていれば, 新しいジョブに置き換える.
func (o Owner) Submit(spec Spec) (current Job, added bool, err error) {
	if spec.Run == nil || spec.Class < 0 || spec.Class >= classCount {
		return Job{}, false, errors.New("jobqueue: ジョブの処理が無いか, クラスが不正です")
	}
	id, err := uuid.NewV7()
	if err != nil {
		return Job{}, false, err
	}
	q := o.q
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return Job{}, false, ErrClosed
	}
	q.next++
	position := q.next
	if old, err := o.find(spec.Key); err == nil {
		if !old.State.Settled() {
			return old.Job, false, nil
		}
		position = old.Position
		q.remove(old)
	}
	j := &job{
		Job: Job{
			ID: id.String(), Owner: o.name, Key: bytes.Clone(spec.Key), Class: spec.Class, Priority: spec.Priority,
			Text: spec.Text, State: StateWaiting, Position: position,
		},
		run: spec.Run, sequence: q.next, stopped: make(chan struct{}),
	}
	at, _ := slices.BinarySearchFunc(q.jobs, position, func(j *job, p int64) int { return int(j.Position - p) })
	q.jobs = slices.Insert(q.jobs, at, j)
	q.dispatch()
	return j.Job, true, nil
}

// Find は, キーのジョブを返す. 無ければ ErrNotFound を返す.
func (o Owner) Find(key []byte) (Job, error) {
	return o.update(key, func(*job) error { return nil })
}

// SetPriority は, ジョブの優先度を変える. 実行中のジョブの順番には影響しない.
func (o Owner) SetPriority(key []byte, priority int) (Job, error) {
	return o.update(key, func(j *job) error {
		j.Priority = priority
		return nil
	})
}

// Cancel は, ジョブをキャンセルする. 実行中なら, 終わるのを待たずに戻る. 終わったジョブでは何もしない.
func (o Owner) Cancel(key []byte) (Job, error) {
	return o.update(key, func(j *job) error {
		o.q.stop(j)
		return nil
	})
}

// Retry は, StateBlocked のジョブを, 元の順番で待機中に戻す.
func (o Owner) Retry(key []byte) (Job, error) {
	return o.update(key, func(j *job) error {
		if j.State != StateBlocked {
			return ErrNotBlocked
		}
		j.State, j.Err, j.stopped = StateWaiting, nil, make(chan struct{})
		o.q.dispatch()
		return nil
	})
}

func (o Owner) update(key []byte, f func(*job) error) (Job, error) {
	o.q.mu.Lock()
	defer o.q.mu.Unlock()
	j, err := o.find(key)
	if err != nil {
		return Job{}, err
	}
	if err := f(j); err != nil {
		return Job{}, err
	}
	return j.Job, nil
}

// Wait は, 呼んだ時点で指定されたキーのジョブが終わるか, 実行不可になるまで待ち, その状態を返す.
func (o Owner) Wait(ctx context.Context, key []byte) (Job, error) {
	o.q.mu.Lock()
	defer o.q.mu.Unlock()
	j, err := o.find(key)
	if err != nil {
		return Job{}, err
	}
	for !j.State.Settled() && j.State != StateBlocked {
		stopped := j.stopped
		o.q.mu.Unlock()
		select {
		case <-stopped:
		case <-ctx.Done():
		}
		o.q.mu.Lock()
		if err := ctx.Err(); err != nil {
			return Job{}, err
		}
	}
	return j.Job, nil
}
