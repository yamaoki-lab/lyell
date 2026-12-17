//go:build unix

package child_test

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/internal/childextension"
)

func TestLifecycle_StopsWhenIdle(t *testing.T) {
	const idle = 300 * time.Millisecond
	proxy, _ := newProxy(t, childextension.Config{IdleTimeout: idle, RestartDelay: time.Hour}, os.Args[0], name)
	pid := openPID(t, proxy)
	// 開いたままのストリームがある間は止めない.
	result, err := proxy.Open(t.Context(), extension.OpenRequest{Revision: revision("endless " + filepath.Join(t.TempDir(), "closed"))})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * idle)
	if openPID(t, proxy) != pid {
		t.Error("ストリームを開いている子プロセスが止められた")
	}
	_ = result.Stream.Close()
	eventually(t, "使われない子プロセスが残っている", gone(pid))
	// アイドルでの停止は失敗に数えないので, 次のクラッシュが 1 回目になり, すぐに起動し直す.
	_, err = open(t, proxy, "crash")
	wantUnavailable(t, "クラッシュ", err, extension.NotResponding)
	if next := openPID(t, proxy); next == pid {
		t.Errorf("次の子プロセスの PID = %d, want 別の値", next)
	}
}

// TestLifecycle_KeepsDoublingDelay は, 失敗が続いても止めたままにせず, 待ち時間を倍に延ばし続けることを確かめる.
func TestLifecycle_KeepsDoublingDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		begin := time.Now()
		var started []int // 起動した時刻 (秒)
		proxy := childextension.New(childextension.Config{
			Name: name, Logger: slog.New(slog.DiscardHandler), IdleTimeout: time.Hour, RestartDelay: time.Second,
			Start: func(context.Context, func(string)) (childextension.Process, error) {
				started = append(started, int(time.Since(begin).Seconds()))
				return nil, errors.New("起動の失敗")
			},
		})
		// 待っている間も, 毎秒 2 回呼び出す.
		for time.Since(begin) < 5000*time.Second {
			before := time.Now()
			wantUnavailable(t, "Validate()", proxy.Validate(t.Context(), extension.ValidateRequest{}), extension.NotResponding)
			if time.Since(before) != 0 {
				t.Fatal("待ち時間の間の呼び出しが待たされた")
			}
			time.Sleep(500 * time.Millisecond)
		}
		if want := []int{0, 0, 1, 3, 7, 15, 31, 63, 127, 255, 511, 1023, 2047, 4095}; !slices.Equal(started, want) {
			t.Errorf("起動した時刻 = %v, want %v", started, want)
		}
	})
}

func TestLifecycle_CountsCrashes(t *testing.T) {
	proxy, _ := newProxy(t, childextension.Config{RestartDelay: time.Hour}, os.Args[0], name)
	crash := func() {
		t.Helper()
		_, err := open(t, proxy, "crash")
		wantUnavailable(t, "クラッシュ", err, extension.NotResponding)
	}
	// 呼び出しが成功すると, 数え直す.
	for range 3 {
		openPID(t, proxy)
		crash()
	}
	crash()
	_, err := open(t, proxy, "pid")
	wantUnavailable(t, "2 回続けてクラッシュした後", err, extension.NotResponding)
}
