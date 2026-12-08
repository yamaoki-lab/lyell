package jobqueue

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
)

// controlled は, 開始を記録し, finish に送られた結果で終わるジョブを作る.
type controlled struct {
	mu      sync.Mutex
	started []string
	finish  map[string]chan error
}

func (c *controlled) spec(key string, class Class, priority int) Spec {
	done := make(chan error, 1)
	if c.finish == nil {
		c.finish = make(map[string]chan error)
	}
	c.finish[key] = done
	return Spec{Key: []byte(key), Class: class, Priority: priority, Run: func(ctx context.Context, _ func(float64, string)) error {
		c.mu.Lock()
		c.started = append(c.started, key)
		c.mu.Unlock()
		select {
		case err := <-done:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
}

func submit(t *testing.T, o Owner, spec Spec) Job {
	t.Helper()
	j, added, err := o.Submit(spec)
	if err != nil || !added {
		t.Fatalf("Submit(%s) = %v, %t, %v, want 新しいジョブ", spec.Key, j, added, err)
	}
	return j
}

func wantState(t *testing.T, o Owner, key string, state State, reason string) {
	t.Helper()
	synctest.Wait()
	j, err := o.Find([]byte(key))
	got := ""
	if j.Err != nil {
		got = j.Err.Error()
	}
	if err != nil || j.State != state || got != reason {
		t.Errorf("Find(%s) = %+v, %v, want 状態 %d, 理由 %q", key, j, err, state, reason)
	}
}

func TestQueue_RunsByPriorityThenOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(Config{LightLimit: 1})
		defer q.Close()
		o := q.Owner("a")
		var c controlled
		for _, s := range []struct {
			key      string
			priority int
		}{{"first", 0}, {"low", 0}, {"low2", 0}, {"high", 2}, {"raised", 0}} {
			submit(t, o, c.spec(s.key, Light, s.priority))
		}
		if j, err := o.SetPriority([]byte("raised"), 1); err != nil || j.Priority != 1 {
			t.Errorf("SetPriority() = %v, %v, want 1", j, err)
		}
		want := []string{"first", "high", "raised", "low", "low2"}
		for i, key := range want {
			synctest.Wait()
			if !slices.Equal(c.started, want[:i+1]) {
				t.Fatalf("開始した順 = %v, want %v", c.started, want[:i+1])
			}
			c.finish[key] <- nil
			wantState(t, o, key, StateDone, "")
		}
	})
}

func TestQueue_LimitsEachClass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(Config{})
		defer q.Close()
		var c controlled
		o := q.Owner("a")
		q.SetLowPower(true)
		for i := range 3 {
			submit(t, o, c.spec(fmt.Sprintf("heavy%d", i), Heavy, 9))
		}
		for i := range 5 {
			submit(t, o, c.spec(fmt.Sprintf("light%d", i), Light, 0))
		}
		count := func(class Class) (n int) {
			synctest.Wait()
			for _, j := range q.List(0, 100) {
				if j.Class == class && j.State == StateRunning {
					n++
				}
			}
			return n
		}
		if h, l := count(Heavy), count(Light); h != 0 || l != 4 {
			t.Errorf("省電力モードで実行中 = 重い %d, 軽い %d, want 0, 4", h, l)
		}
		q.SetLowPower(false)
		if h, l := count(Heavy), count(Light); h != 1 || l != 4 {
			t.Errorf("実行中 = 重い %d, 軽い %d, want 1, 4", h, l)
		}
		// 省電力モードにしても, 実行中のジョブは止めず, 次は開始しない.
		q.SetLowPower(true)
		wantState(t, o, "heavy0", StateRunning, "")
		c.finish["heavy0"] <- nil
		wantState(t, o, "heavy0", StateDone, "")
		if h := count(Heavy); h != 0 {
			t.Errorf("省電力モードで開始した重いジョブ = %d, want 0", h)
		}
	})
}

func TestQueue_ReusesUnsettledKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(Config{LightLimit: 1})
		defer q.Close()
		a, b := q.Owner("a"), q.Owner("b")
		var c controlled
		first := submit(t, a, c.spec("key", Light, 0))
		last := submit(t, a, c.spec("other", Light, 0))
		again := func(want string) {
			t.Helper()
			synctest.Wait()
			if j, added, err := a.Submit(Spec{Key: []byte("key"), Run: c.spec("unused", Light, 0).Run}); err != nil || added || j.ID != want {
				t.Errorf("同じキーの Submit() = %v, %t, %v, want 既存の %s", j, added, err, want)
			}
		}
		again(first.ID)
		// このマシンで実行できないジョブも一覧に残り, オーナーが待機中に戻せる.
		c.finish["key"] <- fmt.Errorf("包んだ: %w", &BlockedError{Err: errors.New("ツールが無い")})
		wantState(t, a, "key", StateBlocked, "ツールが無い")
		again(first.ID)
		if _, err := a.Retry([]byte("other")); !errors.Is(err, ErrNotBlocked) {
			t.Errorf("実行中のジョブの Retry() error = %v, want ErrNotBlocked", err)
		}
		if j, err := a.Retry([]byte("key")); err != nil || j.State != StateWaiting || j.Err != nil {
			t.Errorf("Retry() = %v, %v, want 待機中", j, err)
		}
		c.finish["other"] <- nil
		wantState(t, a, "key", StateRunning, "")

		// 別のオーナーは, 同じキーでもジョブにアクセスできない.
		if _, err := b.Find([]byte("key")); !errors.Is(err, ErrNotFound) {
			t.Errorf("別のオーナーの Find() error = %v, want ErrNotFound", err)
		}
		if _, err := b.Cancel([]byte("key")); !errors.Is(err, ErrNotFound) {
			t.Errorf("別のオーナーの Cancel() error = %v, want ErrNotFound", err)
		}

		// 終わったジョブのキーを再投入すると, 位置を引き継いだ新しいジョブになる.
		c.finish["key"] <- errors.New("壊れた入力")
		wantState(t, a, "key", StateFailed, "壊れた入力")
		second := submit(t, a, c.spec("key", Light, 0))
		list := q.List(0, 10)
		if second.ID == first.ID || len(list) != 2 || list[0].ID != second.ID || list[1].ID != last.ID {
			t.Errorf("List() = %v, want 置き換えたジョブ, other", list)
		}
		if page := q.List(list[0].Position, 1); len(page) != 1 || page[0].ID != last.ID {
			t.Errorf("続きの List() = %v, want other", page)
		}
		if page := q.List(0, 1); len(page) != 1 || page[0].ID != second.ID {
			t.Errorf("1 件の List() = %v, want 置き換えたジョブ", page)
		}
	})
}

func TestQueue_CancelAndWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(Config{LightLimit: 1})
		defer q.Close()
		o := q.Owner("a")
		release := make(chan struct{})
		stubborn := submit(t, o, Spec{Key: []byte("stubborn"), Run: func(ctx context.Context, _ func(float64, string)) error {
			<-release // context を無視する
			return ctx.Err()
		}})
		var c controlled
		submit(t, o, c.spec("waiting", Light, 0))
		submit(t, o, c.spec("blocked", Light, 0))
		results := make(chan Job, 1)
		go func() {
			j, _ := o.Wait(t.Context(), []byte("stubborn"))
			results <- j
		}()
		synctest.Wait()
		if j, err := q.Cancel(stubborn.ID); err != nil || j.State != StateCanceling {
			t.Errorf("実行中の Cancel() = %v, %v, want StateCanceling", j, err)
		}
		if j, err := o.Cancel([]byte("waiting")); err != nil || j.State != StateCanceled {
			t.Errorf("待機中の Cancel() = %v, %v, want StateCanceled", j, err)
		}
		wantState(t, o, "blocked", StateWaiting, "") // 止まらないジョブが実行枠を占有している
		close(release)
		if j := <-results; j.ID != stubborn.ID || j.State != StateCanceled {
			t.Errorf("Wait() = %v, want StateCanceled", j)
		}
		c.finish["blocked"] <- &BlockedError{Err: errors.New("無い")}
		if j, err := o.Wait(t.Context(), []byte("blocked")); err != nil || j.State != StateBlocked {
			t.Errorf("Wait() = %v, %v, want StateBlocked", j, err)
		}
		// 実行枠が空いていれば, 戻すとすぐに実行する.
		if j, err := o.Retry([]byte("blocked")); err != nil || j.State != StateRunning {
			t.Errorf("Retry() = %v, %v, want 実行中", j, err)
		}
		c.finish["blocked"] <- &BlockedError{Err: errors.New("無い")}
		wantState(t, o, "blocked", StateBlocked, "無い")
		for range 2 { // 終わった後のキャンセルは何もしない
			if j, err := o.Cancel([]byte("blocked")); err != nil || j.State != StateCanceled {
				t.Errorf("実行不可の Cancel() = %v, %v, want StateCanceled", j, err)
			}
		}
		if _, err := q.Cancel("absent"); !errors.Is(err, ErrNotFound) {
			t.Errorf("無いジョブの Cancel() error = %v, want ErrNotFound", err)
		}
		submit(t, o, c.spec("long", Light, 0))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := o.Wait(ctx, []byte("long")); !errors.Is(err, context.Canceled) {
			t.Errorf("待つのをやめた Wait() error = %v, want Canceled", err)
		}
	})
}

func TestQueue_AbnormalEndFreesSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(Config{LightLimit: 1})
		defer q.Close()
		o := q.Owner("a")
		submit(t, o, Spec{Key: []byte("panic"), Run: func(context.Context, func(float64, string)) error { panic("secret") }})
		submit(t, o, Spec{Key: []byte("exit"), Run: func(context.Context, func(float64, string)) error { runtime.Goexit(); return nil }})
		wantState(t, o, "panic", StateFailed, "ジョブがパニックしました")
		wantState(t, o, "exit", StateFailed, "ジョブが途中で終了しました")
	})
}

func TestQueue_ReportsProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(Config{})
		defer q.Close()
		o := q.Owner("a")
		step := make(chan float64)
		var late func(float64, string)
		submit(t, o, Spec{Key: []byte("key"), Text: "始め", Run: func(_ context.Context, report func(float64, string)) error {
			late = report
			for p := range step {
				report(p, "途中")
			}
			return nil
		}})
		want := func(progress float64, text string) {
			t.Helper()
			synctest.Wait()
			if j, err := o.Find([]byte("key")); err != nil || j.Progress != progress || j.Text != text {
				t.Errorf("Find() = %v, %v, want 進捗 %v, %s", j, err, progress, text)
			}
		}
		want(0, "始め")
		for _, p := range [][2]float64{{0.5, 0.5}, {2, 1}, {-1, 0}, {0.25, 0.25}, {math.NaN(), 0}} {
			step <- p[0]
			want(p[1], "途中")
		}
		close(step)
		want(1, "途中")
		late(0.5, "終わった後")
		want(1, "途中")
	})
}

func TestQueue_KeepsRecentSettledJobs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(Config{LightLimit: 1})
		defer q.Close()
		o := q.Owner("a")
		// 完了したジョブと失敗したジョブは, 互いを一覧から押し出さない.
		for _, result := range []error{errors.New("失敗"), nil} {
			for i := range maxSettled + 1 {
				submit(t, o, Spec{Key: fmt.Appendf(nil, "%v %d", result, i), Run: func(context.Context, func(float64, string)) error { return result }})
			}
		}
		synctest.Wait()
		list := q.List(0, 1000)
		if len(list) != 2*maxSettled || string(list[0].Key) != "失敗 1" || string(list[maxSettled].Key) != "<nil> 1" {
			t.Errorf("終わったジョブ = %d 個, want 失敗と完了のそれぞれ最初のジョブを除いた %d 個", len(list), 2*maxSettled)
		}
	})
}

func TestQueue_CloseCancelsJobs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(Config{LightLimit: 1})
		o := q.Owner("a")
		var c controlled
		submit(t, o, c.spec("running", Light, 0))
		for i := range maxSettled + 10 {
			submit(t, o, c.spec(fmt.Sprintf("waiting%d", i), Light, 0))
		}
		synctest.Wait()
		q.Close()
		for _, j := range q.List(0, 10) {
			if j.State != StateCanceled {
				t.Errorf("閉じた後のジョブ = %v, want StateCanceled", j)
			}
		}
		if len(c.started) != 1 {
			t.Errorf("開始したジョブ = %v, want running だけ", c.started)
		}
		if _, _, err := o.Submit(c.spec("late", Light, 0)); !errors.Is(err, ErrClosed) {
			t.Errorf("閉じた後の Submit() error = %v, want ErrClosed", err)
		}
	})
}
