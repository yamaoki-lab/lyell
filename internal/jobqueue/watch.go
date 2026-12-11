package jobqueue

import (
	"context"
	"sync"
)

// watchLimit は, 1 つの Watcher に溜める変更の数の上限.
const watchLimit = 1024

// Change は, ジョブの変更. Lost なら, 溜めきれずに捨てた変更があるので, 一覧を読み直す.
type Change struct {
	Job  Job
	Lost bool
}

// Watcher は, ジョブの変更を起きた順に受け取る.
type Watcher struct {
	q    *Queue
	wake chan struct{} // 容量 1

	mu      sync.Mutex
	changes []Change
	lost    bool
}

// Watch は, これより後の変更を受け取る Watcher を返す. 使い終わったら Close を呼ぶ.
func (q *Queue) Watch() *Watcher {
	w := &Watcher{q: q, wake: make(chan struct{}, 1)}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.watchers[w] = struct{}{}
	return w
}

// Close は, 変更の受け取りをやめる.
func (w *Watcher) Close() {
	w.q.mu.Lock()
	defer w.q.mu.Unlock()
	delete(w.q.watchers, w)
}

// Next は, 次の変更を返す. 無ければ待つ. 1 つの goroutine から呼ぶ.
func (w *Watcher) Next(ctx context.Context) (Change, error) {
	for {
		if c, ok := w.pop(); ok {
			return c, nil
		}
		select {
		case <-w.wake:
		case <-ctx.Done():
			return Change{}, ctx.Err()
		}
	}
}

func (w *Watcher) pop() (Change, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.changes) > 0 {
		c := w.changes[0]
		w.changes = w.changes[1:]
		return c, true
	}
	lost := w.lost
	w.lost = false
	return Change{Lost: lost}, lost
}

// push は, 変更を溜める. 一度溢れたら, 溜めた分が全て読まれるまで捨て続ける. どの変更も, その後に読み直す一覧に含まれる.
func (w *Watcher) push(c Change) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.lost || len(w.changes) == watchLimit {
		w.lost = true
		return
	}
	w.changes = append(w.changes, c)
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// notify は, ジョブの変更を全ての Watcher に伝える. q.mu を保持した状態で呼ぶ.
func (q *Queue) notify(j *job) {
	for w := range q.watchers {
		w.push(Change{Job: j.snapshot()})
	}
}

// WatcherCount は, 現在キューを監視している Watcher の数を返す.
func (q *Queue) WatcherCount() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.watchers)
}
