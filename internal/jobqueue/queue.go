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
	"runtime"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
)

// maxSettled は, 終わったジョブを一覧に残す数. 超えたら, 先に終わったものから除く. 多くのジョブが完了しても失敗とその理由が一覧に残るよう, 失敗したジョブは別に数える.
const maxSettled = 256

// maxInterruptedRetries は, 実行プロセスが切断されたジョブを待機に戻す回数.
const maxInterruptedRetries = 2

// nice 値は, ジョブの急ぎの度合い. OS の nice と同じく, -20 から 19 までで, 小さいほど急ぐ. 0 は通常のジョブ.
const (
	minNice = -20
	maxNice = 19
	// NiceAwaited 以下のジョブは, 開かれたばかりの動画の変換等, 人が待っているもの. 他のジョブには使わせないコアを使える.
	NiceAwaited = -10
	// NiceIdle 以上のジョブは, GC 等, 空いている時に実行すればよいもの. 省電力モードの間は開始しない.
	NiceIdle = 10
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

// RetryAfter は, コアを空け, ジョブを待機に戻す. 実行中に接続が切れた場合だけ, Interrupted に理由を指定する.
type RetryAfter struct {
	Delay       time.Duration
	Interrupted error
}

func (e *RetryAfter) Error() string {
	if e.Interrupted != nil {
		return e.Interrupted.Error()
	}
	return fmt.Sprintf("jobqueue: %v 後に再試行します", e.Delay)
}

// RunFunc は, ジョブの処理. ctx は, ジョブがキャンセルされるか, キューが閉じられるとキャンセルされる. report は, 進捗 (0 から 1) と短いテキストを一覧に出す.
// nil は完了, *BlockedError は実行不可, *RetryAfter は待機に戻り, 他のエラーは失敗になる. エラーメッセージは, 理由として一覧に出る.
type RunFunc func(ctx context.Context, report func(progress float64, text string)) error

// Spec は, 投入するジョブの内容.
type Spec struct {
	// Key は, オーナーの終わっていないジョブの中で一意な値.
	Key []byte
	// Nice が小さいジョブから実行する. 同じなら投入した順. 範囲外なら, 最も近い端の値にする.
	Nice int
	// Cores は, 使うと見込まれるコア数. 1 未満なら 1. 使えるコア数を超えるジョブは, 使えるコアがすべて空いた時に開始する.
	// 開始するかの判断だけに使い, 実際に使うコア数は制限しない.
	Cores int
	// Text は, 一覧に出す短いテキスト.
	Text string
	Run  RunFunc
}

// Job は, ある時点のジョブのスナップショット.
type Job struct {
	ID    string
	Owner string
	Key   []byte
	Nice  int
	Cores int
	Text  string
	State State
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
	sequence int64       // 投入した順
	delay    *time.Timer // 起動を延期している間だけ存在する
	retries  int         // 実行プロセスの切断で待機に戻した回数
	held     int         // 実行中に占有しているコア数
	cancel   context.CancelFunc
	stopped  chan struct{} // 終わるか, 実行不可になると閉じる
}

// snapshot は, 呼び出し側に返す Job. 呼び出し側が書き換えてもキューの中のキーが変わらないよう, キーを複製する. Err は作成後に書き換えないので, 共有したままにする.
func (j *job) snapshot() Job {
	s := j.Job
	s.Key = bytes.Clone(s.Key)
	return s
}

// Config は, New に渡す設定.
type Config struct {
	// Cores は, 実行中のジョブが同時に使うコア数の上限. 1 未満なら, マシンのコア数.
	Cores  int
	Logger *slog.Logger
}

// Queue は, ジョブのキュー. 複数の goroutine から同時に使える.
type Queue struct {
	log   *slog.Logger
	cores int // 同時に使うコア数の上限
	wg    sync.WaitGroup

	mu       sync.Mutex
	closed   bool
	lowPower bool
	jobs     []*job // Position の順
	settled  []*job // 完了かキャンセルで終わった順
	failed   []*job // 失敗した順
	held     int    // 実行中のジョブが占有しているコア数
	next     int64
	watchers map[*Watcher]struct{}
}

// New は, 空のキューを返す.
func New(cfg Config) *Queue {
	q := &Queue{log: cfg.Logger, cores: cfg.Cores, watchers: make(map[*Watcher]struct{})}
	if q.cores < 1 {
		q.cores = runtime.NumCPU()
	}
	if q.log == nil {
		q.log = slog.New(slog.DiscardHandler)
	}
	return q
}

// SetLowPower は, 省電力モードを切り替える. 有効な間は NiceIdle 以上のジョブを開始しない. 実行中のジョブは止めない.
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
			list = append(list, j.snapshot())
		}
	}
	return list
}

// Cancel は, どのオーナーのジョブでも, ID で選んでキャンセルする. 終わったジョブでは何もしない. 待機中のジョブをキャンセルすると, そのジョブが待たせていた後のジョブを開始する.
func (q *Queue) Cancel(id string) (Job, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, j := range q.jobs {
		if j.ID == id {
			q.stop(j)
			q.dispatch()
			return j.snapshot(), nil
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
		q.notify(j)
	case StateWaiting, StateBlocked:
		if j.delay != nil {
			j.delay.Stop()
			j.delay = nil
		}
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
	q.notify(j)
}

// remove は, 終わったジョブを一覧から除く.
func (q *Queue) remove(j *job) {
	same := func(other *job) bool { return other == j }
	q.jobs = slices.DeleteFunc(q.jobs, same)
	q.settled = slices.DeleteFunc(q.settled, same)
	q.failed = slices.DeleteFunc(q.failed, same)
}

// usable は, nice 値が nice のジョブが使えるコア数を返す.
// 開始したジョブは後から押しのけられないので, 次に人が待つジョブをすぐに開始できるよう, 上限の 4 分の 1 は他のジョブに使わせない.
func (q *Queue) usable(nice int) int {
	if nice <= NiceAwaited || q.cores == 1 {
		return q.cores
	}
	return q.cores - max(q.cores/4, 1)
}

// dispatch は, コアが空いている限り, 待機中のジョブを開始する.
func (q *Queue) dispatch() {
	for {
		var best *job
		for _, j := range q.jobs {
			if j.State == StateWaiting && j.delay == nil && (best == nil || j.Nice < best.Nice || j.Nice == best.Nice && j.sequence < best.sequence) {
				best = j
			}
		}
		if best == nil || q.lowPower && best.Nice >= NiceIdle {
			return
		}
		usable := q.usable(best.Nice)
		cores := min(best.Cores, usable)
		// 多くのコアを使うジョブが後回しにされ続けないよう, 収まらなければ, 後のジョブも開始しない.
		if cores > usable-q.held {
			return
		}
		q.start(best, cores)
	}
}

func (q *Queue) start(j *job, cores int) {
	ctx, cancel := context.WithCancel(context.Background())
	j.State, j.Progress, j.cancel, j.held = StateRunning, 0, cancel, cores
	q.held += cores
	q.notify(j)
	run, attempt := j.run, j.retries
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
		err = run(ctx, func(progress float64, text string) { q.report(j, attempt, progress, text) })
	})
}

func (q *Queue) finish(ctx context.Context, j *job, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.held -= j.held
	var blocked *BlockedError
	var retry *RetryAfter
	switch {
	case err == nil:
		j.Progress = 1
		q.settle(j, StateDone, nil)
	case ctx.Err() != nil:
		q.settle(j, StateCanceled, nil)
	case errors.As(err, &retry) && (retry.Interrupted == nil || j.retries < maxInterruptedRetries):
		if retry.Interrupted != nil {
			j.retries++
		}
		j.State = StateWaiting
		if retry.Delay > 0 {
			j.delay = time.AfterFunc(retry.Delay, func() {
				q.mu.Lock()
				defer q.mu.Unlock()
				j.delay = nil
				q.dispatch()
			})
		}
		q.notify(j)
	case errors.As(err, &blocked):
		q.settle(j, StateBlocked, blocked.Err)
	default:
		q.settle(j, StateFailed, err)
	}
	q.dispatch()
}

func (q *Queue) report(j *job, attempt int, progress float64, text string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	// 処理が終わった後も report を呼び続けるジョブに, 終わった状態を変えさせない.
	if j.retries != attempt || j.State != StateRunning && j.State != StateCanceling {
		return
	}
	// NaN も 0 にする.
	if !(progress >= 0) {
		progress = 0
	}
	j.Progress, j.Text = min(progress, 1), text
	q.notify(j)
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
	if spec.Run == nil {
		return Job{}, false, errors.New("jobqueue: ジョブの実行関数が指定されていません")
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
			return old.snapshot(), false, nil
		}
		position = old.Position
		q.remove(old)
	}
	j := &job{
		Job: Job{
			ID: id.String(), Owner: o.name, Key: bytes.Clone(spec.Key), Nice: clampNice(spec.Nice), Cores: max(spec.Cores, 1),
			Text: spec.Text, State: StateWaiting, Position: position,
		},
		run: spec.Run, sequence: q.next, stopped: make(chan struct{}),
	}
	at, _ := slices.BinarySearchFunc(q.jobs, position, func(j *job, p int64) int { return int(j.Position - p) })
	q.jobs = slices.Insert(q.jobs, at, j)
	q.notify(j)
	q.dispatch()
	return j.snapshot(), true, nil
}

// Find は, キーのジョブを返す. 無ければ ErrNotFound を返す.
func (o Owner) Find(key []byte) (Job, error) {
	return o.update(key, func(*job) error { return nil })
}

// SetNice は, ジョブの nice 値を変える. 待機中のジョブは, 変えたことで開始できるようになれば, すぐに開始する. 実行中のジョブが占有するコア数は変わらない.
func (o Owner) SetNice(key []byte, nice int) (Job, error) {
	return o.update(key, func(j *job) error {
		j.Nice = clampNice(nice)
		o.q.notify(j)
		o.q.dispatch()
		return nil
	})
}

func clampNice(nice int) int { return min(max(nice, minNice), maxNice) }

// Cancel は, ジョブをキャンセルする. 実行中なら, 終わるのを待たずに戻る. 終わったジョブでは何もしない. 待機中のジョブをキャンセルすると, そのジョブが待たせていた後のジョブを開始する.
func (o Owner) Cancel(key []byte) (Job, error) {
	return o.update(key, func(j *job) error {
		o.q.stop(j)
		o.q.dispatch()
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
		o.q.notify(j)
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
	return j.snapshot(), nil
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
	return j.snapshot(), nil
}
