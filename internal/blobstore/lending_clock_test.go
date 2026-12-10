package blobstore

import (
	"errors"
	"os"
	"runtime"
	"testing"
	"time"
)

// coarseTick は, 6.13 より前の Linux の粗い時刻を模擬する刻み. 書き換えまでに次の刻みに入らないよう, 実際より長くする.
const coarseTick = 100 * time.Millisecond

// coarseState は, 時刻を coarseTick に切り捨てて, 時刻の細かい OS でも同じ刻みの中での書き換えを再現する.
func coarseState(info os.FileInfo) fileState {
	s := stateOf(info)
	s.modified, s.changed = s.modified.Truncate(coarseTick), s.changed.Truncate(coarseTick)
	return s
}

func TestLease_ReportsRewriteRightAfterLend(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("状態変更時刻を取れない")
	}
	backend := &fakeLender{LocalStore: NewLocalStore(t.TempDir())}
	s := New(backend)
	sum := putTestBlob(t, s, "data")
	l := NewLending(s)
	closeLending(t, l)
	l.memoryDir, l.root, l.state = "", false, coarseState
	e := l.NewLease()
	f, err := e.Lend(t.Context(), sum)
	if err != nil {
		t.Fatal(err)
	}
	if !f.Shared {
		t.Fatalf("Lend() の共有 = false, want true")
	}
	// 同じ大きさで書き換え, 更新時刻も戻す. 変わるのは状態変更時刻だけ.
	info, err := os.Stat(f.Path)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(os.Chmod(f.Path, 0o644), os.WriteFile(f.Path, []byte("evil"), 0), os.Chtimes(f.Path, info.ModTime(), info.ModTime())); err != nil {
		t.Fatal(err)
	}
	backend.corrupt = true
	var modified *ModifiedError
	if err := e.Close(); !errors.As(err, &modified) {
		t.Errorf("Close() error = %v, want ModifiedError", err)
	}
}

func TestLease_CopiesWhenClockDoesNotAdvance(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("状態変更時刻を取れない")
	}
	s := New(&fakeLender{LocalStore: NewLocalStore(t.TempDir())})
	sum := putTestBlob(t, s, "data")
	l := NewLending(s)
	closeLending(t, l)
	l.memoryDir, l.root = "", false
	l.state = func(info os.FileInfo) fileState {
		st := stateOf(info)
		st.changed = time.Unix(1, 0)
		return st
	}
	e := l.NewLease()
	t.Cleanup(func() { _ = e.Close() })
	// 時刻が進んだと確かめられないまま共有すると, 書き換えを見逃す.
	if f, err := e.Lend(t.Context(), sum); err != nil || f.Shared {
		t.Errorf("Lend() = %v, %v, want 共有しないコピー", f, err)
	}
}
