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

func (c *controlled) spec(key string, nice, cores int) Spec {
	done := make(chan error, 1)
	if c.finish == nil {
		c.finish = make(map[string]chan error)
	}
	c.finish[key] = done
	return Spec{Key: []byte(key), Nice: nice, Cores: cores, Run: func(ctx context.Context, _ func(float64, string)) error {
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

func TestQueue_RunsByNiceThenOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(Config{Cores: 1})
		defer q.Close()
		o := q.Owner("a")
		var c controlled
		for _, s := range []struct {
			key        string
			nice, want int
		}{{"first", 0, 0}, {"normal", 0, 0}, {"normal2", 0, 0}, {"last", 100, 19}, {"urgent", -100, -20}, {"raised", 0, 0}} {
			if j := submit(t, o, c.spec(s.key, s.nice, 0)); j.Nice != s.want || j.Cores != 1 {
				t.Errorf("Submit(%s) = nice %d, %d コア, want %d, 1", s.key, j.Nice, j.Cores, s.want)
			}
		}
		if j, err := o.SetNice([]byte("raised"), -1); err != nil || j.Nice != -1 || j.State != StateWaiting {
			t.Errorf("SetNice() = %v, %v, want -1 で待機中", j, err)
		}
		if j, err := o.SetNice([]byte("last"), 20); err != nil || j.Nice != 19 {
			t.Errorf("SetNice(20) = %v, %v, want 19", j, err)
		}
		want := []string{"first", "urgent", "raised", "normal", "normal2", "last"}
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

func TestQueue_KeepsCoresForAwaitedJobs(t *testing.T) {
	for _, tt := range []struct{ cores, normal, awaited int }{
		{1, 1, 0}, {2, 1, 1}, {4, 3, 1}, {7, 6, 1}, {8, 6, 2}, {0, 0, 0},
	} {
		t.Run(fmt.Sprint(tt.cores), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				q := New(Config{Cores: tt.cores})
				defer q.Close()
				if tt.cores == 0 {
					if q.cores != runtime.NumCPU() {
						t.Errorf("デフォルトの上限 = %d, want マシンのコア数 %d", q.cores, runtime.NumCPU())
					}
					return
				}
				o := q.Owner("a")
				var c controlled
				for i := range 10 {
					submit(t, o, c.spec(fmt.Sprintf("normal%d", i), NiceAwaited+1, 1))
				}
				wantRunning(t, q, tt.normal)
				for i := range 10 {
					submit(t, o, c.spec(fmt.Sprintf("awaited%d", i), NiceAwaited, 1))
				}
				wantRunning(t, q, tt.normal+tt.awaited)
			})
		})
	}
}

func wantRunning(t *testing.T, q *Queue, want int) {
	t.Helper()
	synctest.Wait()
	n := 0
	for _, j := range q.List(0, 100) {
		if j.State == StateRunning {
			n++
		}
	}
	if n != want {
		t.Errorf("実行中のジョブ = %d, want %d", n, want)
	}
}

func TestQueue_FitsExpectedCores(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(Config{Cores: 8}) // 人が待つジョブ以外が使えるのは 6 コア
		defer q.Close()
		o := q.Owner("a")
		var c controlled
		submit(t, o, c.spec("four", 0, 4))
		submit(t, o, c.spec("huge", 0, 100))
		submit(t, o, c.spec("small", 0, 1))
		// small は収まるが, 先に投入された huge を追い越さない.
		wantState(t, o, "small", StateWaiting, "")
		// 人が待つジョブは, 確保分も使う. 使ったコア数は, 他のジョブを開始できるかを決める合計にも入る.
		submit(t, o, c.spec("awaited", NiceAwaited, 4))
		wantState(t, o, "awaited", StateRunning, "")
		c.finish["four"] <- nil
		wantState(t, o, "huge", StateWaiting, "")
		c.finish["awaited"] <- nil
		wantState(t, o, "huge", StateRunning, "")
		wantState(t, o, "small", StateWaiting, "")
		// 実行中に nice 値を変えても, 占有するコア数は変わらない.
		if _, err := o.SetNice([]byte("huge"), NiceAwaited); err != nil {
			t.Error(err)
		}
		submit(t, o, c.spec("hugeAwaited", NiceAwaited, 100))
		wantState(t, o, "hugeAwaited", StateWaiting, "")
		c.finish["huge"] <- nil
		wantState(t, o, "hugeAwaited", StateRunning, "")
		c.finish["hugeAwaited"] <- nil
		wantState(t, o, "small", StateRunning, "")
		if q.held != 1 {
			t.Errorf("占有しているコア = %d, want small の 1", q.held)
		}
	})
}

func TestQueue_CancelStartsHeldBackJobs(t *testing.T) {
	for name, cancel := range map[string]func(*Queue, Owner, Job) (Job, error){
		"オーナー": func(_ *Queue, o Owner, j Job) (Job, error) { return o.Cancel(j.Key) },
		"ID":   func(q *Queue, _ Owner, j Job) (Job, error) { return q.Cancel(j.ID) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				q := New(Config{Cores: 8}) // 人が待つジョブ以外が使えるのは 6 コア
				defer q.Close()
				o := q.Owner("a")
				var c controlled
				submit(t, o, c.spec("four", 0, 4))
				large := submit(t, o, c.spec("large", 0, 4))
				submit(t, o, c.spec("small", 0, 1))
				wantState(t, o, "small", StateWaiting, "")
				if _, err := cancel(q, o, large); err != nil {
					t.Error(err)
				}
				wantState(t, o, "small", StateRunning, "")
				wantState(t, o, "four", StateRunning, "")
			})
		})
	}
}

func TestQueue_SetNiceStartsJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(Config{Cores: 4})
		defer q.Close()
		o := q.Owner("a")
		var c controlled
		start := func(key string, nice int) {
			t.Helper()
			wantState(t, o, key, StateWaiting, "")
			if j, err := o.SetNice([]byte(key), nice); err != nil || j.State != StateRunning {
				t.Errorf("SetNice(%s, %d) = %v, %v, want 実行中", key, nice, j, err)
			}
		}
		q.SetLowPower(true)
		submit(t, o, c.spec("idle", NiceIdle, 1))
		submit(t, o, c.spec("idle2", NiceIdle, 1))
		submit(t, o, c.spec("normal", NiceIdle-1, 1))
		wantState(t, o, "normal", StateRunning, "")
		start("idle", NiceIdle-1) // 省電力モードの対象から外れる
		wantState(t, o, "idle2", StateWaiting, "")
		q.SetLowPower(false)
		wantState(t, o, "idle2", StateRunning, "")
		submit(t, o, c.spec("opened", 0, 1))
		start("opened", NiceAwaited) // 確保分のコアを使う
		// 省電力モードにしても, 実行中のジョブは止めず, 次は開始しない.
		submit(t, o, c.spec("idle3", NiceIdle, 1))
		q.SetLowPower(true)
		wantState(t, o, "idle2", StateRunning, "")
		for _, key := range []string{"idle", "idle2", "normal", "opened"} {
			c.finish[key] <- nil
			wantState(t, o, key, StateDone, "")
		}
		wantState(t, o, "idle3", StateWaiting, "")
	})
}

func TestQueue_ReusesUnsettledKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(Config{Cores: 1})
		defer q.Close()
		a, b := q.Owner("a"), q.Owner("b")
		var c controlled
		first := submit(t, a, c.spec("key", 0, 1))
		last := submit(t, a, c.spec("other", 0, 1))
		again := func(want string) {
			t.Helper()
			synctest.Wait()
			if j, added, err := a.Submit(Spec{Key: []byte("key"), Run: c.spec("unused", 0, 1).Run}); err != nil || added || j.ID != want {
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
		second := submit(t, a, c.spec("key", 0, 1))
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
		q := New(Config{Cores: 1})
		defer q.Close()
		o := q.Owner("a")
		release := make(chan struct{})
		stubborn := submit(t, o, Spec{Key: []byte("stubborn"), Run: func(ctx context.Context, _ func(float64, string)) error {
			<-release // context を無視する
			return ctx.Err()
		}})
		var c controlled
		submit(t, o, c.spec("waiting", 0, 1))
		submit(t, o, c.spec("blocked", 0, 1))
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
		submit(t, o, c.spec("long", 0, 1))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := o.Wait(ctx, []byte("long")); !errors.Is(err, context.Canceled) {
			t.Errorf("待つのをやめた Wait() error = %v, want Canceled", err)
		}
	})
}

func TestQueue_AbnormalEndFreesSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(Config{Cores: 1})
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
		q := New(Config{Cores: 1})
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
		q := New(Config{Cores: 1})
		o := q.Owner("a")
		var c controlled
		submit(t, o, c.spec("running", 0, 1))
		for i := range maxSettled + 10 {
			submit(t, o, c.spec(fmt.Sprintf("waiting%d", i), 0, 1))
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
		if _, _, err := o.Submit(c.spec("late", 0, 1)); !errors.Is(err, ErrClosed) {
			t.Errorf("閉じた後の Submit() error = %v, want ErrClosed", err)
		}
	})
}

// 停止を求められた後でも, nil を返したジョブは完了とする.
func TestQueue_NilAfterCancelIsDone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(Config{Cores: 1})
		defer q.Close()
		o := q.Owner("a")
		submit(t, o, Spec{Key: []byte("key"), Run: func(ctx context.Context, _ func(float64, string)) error {
			<-ctx.Done()
			return nil
		}})
		synctest.Wait()
		if _, err := o.Cancel([]byte("key")); err != nil {
			t.Fatal(err)
		}
		wantState(t, o, "key", StateDone, "")
	})
}

// 投入した後にオーナーが spec.Key を書き換えても, 元のキーで見つけられる.
func TestQueue_ClonesSubmittedKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(Config{Cores: 1})
		defer q.Close()
		o := q.Owner("a")
		var c controlled
		spec := c.spec("key", 0, 1)
		submit(t, o, spec)
		spec.Key[0] = 'K'
		wantState(t, o, "key", StateRunning, "")
	})
}

// 実行不可から戻したジョブは, 前回の進捗ではなく 0 から始める.
func TestQueue_RetryResetsProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(Config{Cores: 1})
		defer q.Close()
		o := q.Owner("a")
		second := make(chan struct{})
		runs := 0
		submit(t, o, Spec{Key: []byte("key"), Run: func(_ context.Context, report func(float64, string)) error {
			runs++
			if runs == 1 {
				report(0.5, "途中")
				return &BlockedError{Err: errors.New("無い")}
			}
			<-second
			return nil
		}})
		wantState(t, o, "key", StateBlocked, "無い")
		if j, err := o.Find([]byte("key")); err != nil || j.Progress != 0.5 {
			t.Errorf("実行不可の Find() = %v, %v, want 進捗 0.5", j, err)
		}
		if _, err := o.Retry([]byte("key")); err != nil {
			t.Fatal(err)
		}
		wantState(t, o, "key", StateRunning, "")
		if j, err := o.Find([]byte("key")); err != nil || j.Progress != 0 {
			t.Errorf("戻した後の Find() = %v, %v, want 進捗 0", j, err)
		}
		close(second)
	})
}

// 同じキーで置き換えたジョブは, 終わったジョブの数に入らない. 入ると, 一覧に残る終わったジョブが maxSettled より少なくなる.
func TestQueue_ReplacedJobsLeaveSettledCount(t *testing.T) {
	for name, result := range map[string]error{"完了": nil, "失敗": errors.New("失敗")} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				q := New(Config{Cores: 1})
				defer q.Close()
				o := q.Owner("a")
				run := func(context.Context, func(float64, string)) error { return result }
				for range maxSettled + 1 {
					submit(t, o, Spec{Key: []byte("same"), Run: run})
					synctest.Wait()
				}
				for i := range maxSettled {
					submit(t, o, Spec{Key: fmt.Append(nil, i), Run: run})
				}
				synctest.Wait()
				list := q.List(0, 1000)
				if len(list) != maxSettled {
					t.Fatalf("一覧 = %d 件, want 後から投入した %d 件", len(list), maxSettled)
				}
				if string(list[0].Key) != "0" {
					t.Errorf("一覧の先頭 = %q, want 後から投入した \"0\"", list[0].Key)
				}
			})
		})
	}
}

// 境界の nice 値は, 定数名ではなく数で確かめる. 定数を変えたらテストが失敗するようにするため.
func TestQueue_NiceBoundaries(t *testing.T) {
	t.Run("人が待つジョブ", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			q := New(Config{Cores: 4}) // 人が待つジョブ以外が使えるのは 3 コア
			defer q.Close()
			o := q.Owner("a")
			var c controlled
			submit(t, o, c.spec("normal", 0, 3))
			submit(t, o, c.spec("-9", -9, 1))
			submit(t, o, c.spec("-10", -10, 1))
			wantState(t, o, "-10", StateRunning, "")
			wantState(t, o, "-9", StateWaiting, "")
		})
	})
	t.Run("空いている時のジョブ", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			q := New(Config{Cores: 4})
			defer q.Close()
			q.SetLowPower(true)
			o := q.Owner("a")
			var c controlled
			submit(t, o, c.spec("10", 10, 1))
			submit(t, o, c.spec("9", 9, 1))
			wantState(t, o, "9", StateRunning, "")
			wantState(t, o, "10", StateWaiting, "")
		})
	})
}

// 一覧には, 使えるコア数に減らす前の, 指定どおりのコア数を出す.
func TestQueue_ShowsRequestedCores(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(Config{Cores: 2})
		defer q.Close()
		o := q.Owner("a")
		var c controlled
		submit(t, o, c.spec("huge", 0, 100))
		wantState(t, o, "huge", StateRunning, "")
		if j, err := o.Find([]byte("huge")); err != nil || j.Cores != 100 {
			t.Errorf("Find() = %v, %v, want 100 コア", j, err)
		}
		if list := q.List(0, 10); len(list) != 1 || list[0].Cores != 100 {
			t.Errorf("List() = %v, want 100 コアのジョブ 1 件", list)
		}
	})
}

// 返したジョブのキーを呼び出し側が書き換えても, キューの中のキーは変わらない.
func TestQueue_ReturnedKeysAreCopies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(Config{Cores: 1})
		defer q.Close()
		o := q.Owner("a")
		var c controlled
		j := submit(t, o, c.spec("key", 0, 1))
		submitAgain, _, _ := o.Submit(c.spec("key", 0, 1))
		found, _ := o.Find([]byte("key"))
		nice, _ := o.SetNice([]byte("key"), 0)
		listed := q.List(0, 1)[0]
		canceled, _ := q.Cancel(j.ID)
		waited, _ := o.Wait(t.Context(), []byte("key"))
		for name, got := range map[string]Job{"Submit": j, "同じキーの Submit": submitAgain, "Find": found, "SetNice": nice, "List": listed, "Cancel": canceled, "Wait": waited} {
			got.Key[0] = 'K'
			if _, err := o.Find([]byte("key")); err != nil {
				t.Errorf("%s が返したキーを書き換えた後の Find() error = %v, want nil", name, err)
			}
		}
	})
}
