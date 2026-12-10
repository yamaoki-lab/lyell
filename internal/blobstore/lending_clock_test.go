package blobstore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"
)

// coarseTick は, 6.13 より前の Linux の粗い時刻を模擬する刻み. 書き換えまでに次の刻みに入らないよう, 実際より長くする.
const coarseTick = 100 * time.Millisecond

// coarseState は, 時刻を coarseTick に切り捨てて, 時刻の細かい OS でも同じ刻みの中での書き換えを再現する.
func coarseState(f *os.File) (fileState, error) {
	s, err := readFileState(f)
	s.modified, s.changed = s.modified.Truncate(coarseTick), s.changed.Truncate(coarseTick)
	return s, err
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
	entries, err := os.ReadDir(filepath.Dir(f.Path))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() != "blob" {
			t.Errorf("貸し出しディレクトリに不要なファイルがある: %s", entry.Name())
		}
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
	var watch *os.File
	l.state = func(f *os.File) (fileState, error) {
		st, err := readFileState(f)
		st.changed = time.Unix(1, 0)
		if filepath.Base(f.Name()) == "blob" {
			watch = f
		}
		return st, err
	}
	e := l.NewLease()
	t.Cleanup(func() { _ = e.Close() })
	// 時刻が進んだと確かめられないまま共有すると, 書き換えを見逃す.
	if f, err := e.Lend(t.Context(), sum); err != nil || f.Shared {
		t.Errorf("Lend() = %v, %v, want 共有しないコピー", f, err)
	}
	checkLendWatchClosed(t, watch)
}

func TestLease_StopsWaitingWhenCanceled(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows ではハードリンクを使わない")
	}
	s := New(&fakeLender{LocalStore: NewLocalStore(t.TempDir())})
	sum := putTestBlob(t, s, "data")
	l := NewLending(s)
	closeLending(t, l)
	l.memoryDir, l.root = "", false
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var probes int
	var watch *os.File
	l.state = func(f *os.File) (fileState, error) {
		if filepath.Base(f.Name()) == "blob" {
			watch = f
			return fileState{changed: time.Unix(1, 0)}, nil
		}
		probes++
		cancel()
		// 次の試行まで待った場合は, 進んだ時刻を返す.
		return fileState{changed: time.Unix(int64(probes), 0)}, nil
	}
	e := l.NewLease()
	t.Cleanup(func() { _ = e.Close() })
	if f, err := e.Lend(ctx, sum); err != nil || f.Shared {
		t.Errorf("Lend() = %v, %v, want 共有しないコピー", f, err)
	}
	if probes != 1 {
		t.Errorf("時刻の確認 = %d 回, want 1 回", probes)
	}
	checkLendWatchClosed(t, watch)
}

func TestLease_SharesWithoutWaitingWhenChangeTimeIsUnavailable(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("状態変更時刻を取得できる OS で差し替えを確かめる")
	}
	backend := &fakeLender{LocalStore: NewLocalStore(t.TempDir())}
	s := New(backend)
	sum := putTestBlob(t, s, "data")
	l := NewLending(s)
	closeLending(t, l)
	l.memoryDir, l.root = "", false
	var samples []string
	l.state = func(f *os.File) (fileState, error) {
		samples = append(samples, filepath.Base(f.Name()))
		return fileState{}, nil
	}
	e := l.NewLease()
	t.Cleanup(func() { _ = e.Close() })
	if f, err := e.Lend(t.Context(), sum); err != nil || !f.Shared {
		t.Fatalf("Lend() = %v, %v, want 共有", f, err)
	}
	// 状態が変わっていないなら Close は blob を読み直さない.
	backend.corrupt = true
	if err := e.Close(); err != nil {
		t.Errorf("Close() error = %v, want nil", err)
	}
	if !slices.Equal(samples, []string{"blob", "blob"}) {
		t.Errorf("状態を読んだファイル = %v, want 貸し出し時と返却時の blob のみ", samples)
	}
}

func checkLendWatchClosed(t *testing.T, watch *os.File) {
	t.Helper()
	if watch == nil {
		t.Fatal("監視用ファイルを取得できなかった")
	}
	if _, err := watch.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Errorf("監視用ファイルの Stat() error = %v, want ErrClosed", err)
		_ = watch.Close()
	}
}
