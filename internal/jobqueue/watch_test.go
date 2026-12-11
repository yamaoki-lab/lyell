package jobqueue

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
)

func TestWatcher(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(Config{})
		defer q.Close()
		o := q.Owner("a")
		w := q.Watch()
		var c controlled
		next := func(state State, lost bool) {
			t.Helper()
			if got, err := w.Next(t.Context()); err != nil || got.Job.State != state || got.Lost != lost {
				t.Errorf("Next() = %v, %v, want 状態 %d, lost %t", got, err, state, lost)
			}
		}
		spec := c.spec("key", 0, 1)
		go func() { _, _, _ = o.Submit(spec) }()
		next(StateWaiting, false) // 待っている Next が起きる
		next(StateRunning, false)
		for range watchLimit + 2 {
			if _, err := o.SetNice([]byte("key"), 1); err != nil {
				t.Fatal(err)
			}
		}
		for i := range watchLimit {
			next(StateRunning, false)
			if i == 0 { // 空きができても, 読み直すまでの変更は捨てる
				_, _ = o.SetNice([]byte("key"), 2)
			}
		}
		next(0, true)
		c.finish["key"] <- nil
		next(StateDone, false) // 捨てたことは 1 回だけ伝える
		w.Close()
		_, _ = o.SetNice([]byte("key"), 3)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if got, err := w.Next(ctx); !errors.Is(err, context.Canceled) {
			t.Errorf("閉じた後の Next() = %v, %v, want Canceled", got, err)
		}
	})
}

func TestWatcher_NotifiesOnCancelAndRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(Config{Cores: 1})
		defer q.Close()
		o := q.Owner("a")
		key := []byte("key")
		finish := make(chan error, 1)
		defer close(finish)
		submit(t, o, Spec{Key: key, Nice: NiceIdle, Run: func(context.Context, func(float64, string)) error {
			return <-finish
		}})
		synctest.Wait()
		w := q.Watch()
		defer w.Close()
		next := func(want State) {
			t.Helper()
			if got, ok := w.pop(); !ok || got.Job.State != want {
				t.Errorf("通知 = %+v, %t, want 状態 %d", got, ok, want)
			}
		}
		if _, err := o.Cancel(key); err != nil {
			t.Fatal(err)
		}
		next(StateCanceling)
		finish <- context.Canceled
		synctest.Wait()
		next(StateCanceled)

		retryKey := []byte("blocked")
		submit(t, o, Spec{Key: retryKey, Nice: NiceIdle, Run: func(context.Context, func(float64, string)) error {
			return &BlockedError{Err: errors.New("実行できない")}
		}})
		synctest.Wait()
		next(StateWaiting)
		next(StateRunning)
		next(StateBlocked)
		q.SetLowPower(true)
		if _, err := o.Retry(retryKey); err != nil {
			t.Fatal(err)
		}
		next(StateWaiting)
	})
}

func TestWatcher_KeysAreIndependent(t *testing.T) {
	q := New(Config{Cores: 1})
	defer q.Close()
	q.SetLowPower(true)
	o := q.Owner("a")
	a, b := q.Watch(), q.Watch()
	defer a.Close()
	defer b.Close()
	key := []byte("key")
	submit(t, o, Spec{Key: key, Nice: NiceIdle, Run: func(context.Context, func(float64, string)) error { return nil }})
	first, ok := a.pop()
	if !ok || string(first.Job.Key) != "key" {
		t.Fatalf("最初の通知 = %+v, %t, want key", first, ok)
	}
	first.Job.Key[0] = 'x'
	if second, ok := b.pop(); !ok || string(second.Job.Key) != "key" {
		t.Errorf("別の watcher への通知 = %+v, %t, want key", second, ok)
	}
	if _, err := o.Find(key); err != nil {
		t.Errorf("Find(key) error = %v, want nil", err)
	}
}
