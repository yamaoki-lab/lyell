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
