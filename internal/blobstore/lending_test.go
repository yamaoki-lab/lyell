package blobstore

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// fakeLender は, 貸し出し方ごとに, 使えるかを変えられる LocalStore.
type fakeLender struct {
	*LocalStore
	clone bool
	calls []string
	// corrupt は, Open が別の中身を返すようにする. 読み直したかを確かめるのに使う.
	corrupt bool
}

func (f *fakeLender) Open(ctx context.Context, sum Sum) (io.ReadCloser, error) {
	if f.corrupt {
		return io.NopCloser(strings.NewReader("other")), nil
	}
	return f.LocalStore.Open(ctx, sum)
}

func (f *fakeLender) CloneBlob(sum Sum, dst string) error {
	f.calls = append(f.calls, "clone")
	if !f.clone {
		return errors.ErrUnsupported
	}
	data, err := os.ReadFile(f.path(sum))
	return errors.Join(err, os.WriteFile(dst, data, 0o444))
}

func (f *fakeLender) LinkBlob(sum Sum, dst string) error {
	f.calls = append(f.calls, "link")
	return f.LocalStore.LinkBlob(sum, dst)
}

// plainBackend は, Lender を実装しない Backend.
type plainBackend struct{ Backend }

func putTestBlob(t *testing.T, s *Store, data string) Sum {
	t.Helper()
	sum, _, err := s.Write(context.Background(), strings.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	return sum
}

func closeLending(t *testing.T, l *Lending) {
	t.Helper()
	t.Cleanup(func() {
		if err := l.Close(); err != nil {
			t.Errorf("Lending.Close() error = %v", err)
		}
	})
}

func TestLease_LendFallsBackInOrder(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows ではハードリンクを使わない")
	}
	memory := t.TempDir()
	large := strings.Repeat("x", memoryLendLimit)
	for _, tt := range []struct {
		name   string
		data   string
		clone  bool
		memory string
		root   bool
		calls  string
		dir    string // 貸し出したファイルの場所. 空なら保存先の中
		shared bool
	}{
		{"クローン", "small", true, memory, false, "clone", "", false},
		{"小さい blob はメモリ", "small", false, memory, false, "clone", memory, false},
		{"大きい blob はハードリンク", large, false, memory, false, "clone link", "", true},
		{"メモリに置けない", "small", false, filepath.Join(os.DevNull, "x"), false, "clone link", "", true},
		{"root ではコピー", large, false, memory, true, "clone", "", false},
	} {
		local := NewLocalStore(t.TempDir())
		backend := &fakeLender{LocalStore: local, clone: tt.clone}
		s := New(backend)
		sum := putTestBlob(t, s, tt.data)
		l := NewLending(s)
		closeLending(t, l)
		l.memoryDir, l.root = tt.memory, tt.root
		dir := tt.dir
		if dir == "" {
			dir = local.LendDir()
		}
		e := l.NewLease()
		f, err := e.Lend(t.Context(), sum)
		if err != nil {
			t.Errorf("%s: Lend() error = %v", tt.name, err)
			continue
		}
		if f.Shared != tt.shared || !strings.HasPrefix(f.Path, dir) || strings.Join(backend.calls, " ") != tt.calls {
			t.Errorf("%s: Lend() = %s, 共有 %t, 試したもの %v, want %s の下, 共有 %t, %s", tt.name, f.Path, f.Shared, backend.calls, dir, tt.shared, tt.calls)
		}
		info, err := os.Stat(f.Path)
		if err != nil || info.Mode().Perm() != 0o444 {
			t.Errorf("%s: 貸し出したファイル = %v, %v, want 0444", tt.name, info, err)
		}
		if blob, err := os.Stat(local.path(sum)); err != nil || os.SameFile(info, blob) != tt.shared {
			t.Errorf("%s: blob と同じファイルか, %v, want %t", tt.name, err, tt.shared)
		}
		if got, err := io.ReadAll(f.File); err != nil || string(got) != tt.data {
			t.Errorf("%s: 貸し出した中身が %d バイト, %v, want %d バイト", tt.name, len(got), err, len(tt.data))
		}
		// 失敗した貸し出し方のディレクトリは残さない.
		want := 1 // 貸し出したファイルのもの
		if tt.dir != "" {
			want = 0
		}
		if left := leaseDirs(t, l.disk); len(left) != want {
			t.Errorf("%s: 保存先の中の貸し出しのディレクトリ = %v, want %d 個", tt.name, left, want)
		}
		if err := e.Close(); err != nil {
			t.Errorf("%s: Close() error = %v", tt.name, err)
		}
		if f.Shared {
			if _, err := f.watch.Stat(); !errors.Is(err, os.ErrClosed) {
				t.Errorf("%s: 閉じた後の確認用のファイルの Stat() error = %v, want ErrClosed", tt.name, err)
			}
		}
		if _, err := os.Stat(f.Path); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s: 閉じた後の Stat() error = %v, want ErrNotExist", tt.name, err)
		}
		if ok, err := s.Exists(t.Context(), sum); err != nil || !ok {
			t.Errorf("%s: 閉じた後の blob = %t, %v, want 残る", tt.name, ok, err)
		}
	}
}

func TestLease_ReportsModifiedSharedFile(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows ではハードリンクを使わない")
	}
	s := New(&fakeLender{LocalStore: NewLocalStore(t.TempDir())})
	sum := putTestBlob(t, s, "data")
	l := NewLending(s)
	closeLending(t, l)
	l.memoryDir, l.root = "", false
	e := l.NewLease()
	f, err := e.Lend(t.Context(), sum)
	if err != nil {
		t.Fatal(err)
	}
	// 書き換えた後に閉じて消しても, 見つける.
	if err := errors.Join(os.Chmod(f.Path, 0o644), os.WriteFile(f.Path, []byte("evil"), 0), f.File.Close(), os.Remove(f.Path)); err != nil {
		t.Fatal(err)
	}
	var modified *ModifiedError
	if err := e.Close(); !errors.As(err, &modified) || modified.Sum != sum {
		t.Errorf("Close() error = %v, want %s の ModifiedError", err, sum)
	}
}

func TestLease_RereadsOnlyChangedSharedFile(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows ではハードリンクを使わない")
	}
	for _, tt := range []struct {
		name   string
		change func(t *testing.T, path string)
		want   bool // 書き換えを見つけるか
	}{
		{"変わらない", func(*testing.T, string) {}, false},
		{"書き込んで更新時刻を戻す", func(t *testing.T, path string) {
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := errors.Join(os.Chmod(path, 0o644), os.WriteFile(path, []byte("evil"), 0), os.Chmod(path, 0o444), os.Chtimes(path, info.ModTime(), info.ModTime())); err != nil {
				t.Fatal(err)
			}
		}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			backend := &fakeLender{LocalStore: NewLocalStore(t.TempDir())}
			s := New(backend)
			sum := putTestBlob(t, s, "data")
			l := NewLending(s)
			closeLending(t, l)
			l.memoryDir, l.root = "", false
			e := l.NewLease()
			f, err := e.Lend(t.Context(), sum)
			if err != nil {
				t.Fatal(err)
			}
			tt.change(t, f.Path)
			// 読み直せば必ず見つかるようにする.
			backend.corrupt = true
			var modified *ModifiedError
			if err := e.Close(); errors.As(err, &modified) != tt.want {
				t.Errorf("Close() error = %v, want 見つけるか %t", err, tt.want)
			}
		})
	}
}

func TestLease_WorkDir(t *testing.T) {
	for name, backend := range map[string]Backend{"LocalStore": NewLocalStore(t.TempDir()), "Lender でない": plainBackend{NewLocalStore(t.TempDir())}} {
		s := New(backend)
		sum := putTestBlob(t, s, "input")
		l := NewLending(s)
		closeLending(t, l)
		e := l.NewLease()
		dir, err := e.WorkDir()
		if err != nil {
			t.Fatal(err)
		}
		if again, err := e.WorkDir(); err != nil || again != dir {
			t.Errorf("%s: 2 回目の WorkDir() = %s, %v, want %s", name, again, err, dir)
		}
		if f, err := e.Lend(t.Context(), sum); err != nil || f.Shared && name != "LocalStore" {
			t.Errorf("%s: Lend() = %v, %v", name, f, err)
		}
		if _, err := e.Lend(t.Context(), sumOf("absent")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s: 無い blob の Lend() error = %v, want ErrNotExist", name, err)
		}
		// ツールが書き込めないディレクトリを残しても, 削除する.
		sub := filepath.Join(dir, "sub")
		if err := errors.Join(os.Mkdir(sub, 0o755), os.WriteFile(filepath.Join(sub, "left"), nil, 0o400), os.Chmod(sub, 0o500)); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := e.Close(); err != nil {
				t.Errorf("%s: Close() error = %v", name, err)
			}
		}
		if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s: 閉じた後の作業ディレクトリの Stat() error = %v, want ErrNotExist", name, err)
		}
		_, lendErr := e.Lend(t.Context(), sum)
		_, workErr := e.WorkDir()
		for _, err := range []error{lendErr, workErr} {
			if !errors.Is(err, ErrLeaseClosed) {
				t.Errorf("%s: 閉じた後の error = %v, want ErrLeaseClosed", name, err)
			}
		}
	}
}

func TestLending_RemoveStaleKeepsLiveSessions(t *testing.T) {
	s := New(NewLocalStore(t.TempDir()))
	memory := t.TempDir()
	open := func() (*Lending, string) {
		t.Helper()
		l := NewLending(s)
		l.memoryDir = memory
		dir, err := l.NewLease().WorkDir()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := l.tempDir(&l.memory, memory); err != nil {
			t.Fatal(err)
		}
		return l, dir
	}
	live, liveDir := open()
	closeLending(t, live)
	dead, deadDir := open()
	// 落ちたプロセスのように, 削除せずにロックだけを失わせる.
	if err := errors.Join(dead.disk.lock.Close(), dead.memory.lock.Close()); err != nil {
		t.Fatal(err)
	}
	// 作成中の, ロックがまだ無いもの.
	creating, err := os.MkdirTemp(memory, sessionPattern)
	if err != nil {
		t.Fatal(err)
	}
	if err := live.RemoveStale(); err != nil {
		t.Fatal(err)
	}
	for dir, want := range map[string]bool{liveDir: true, live.memory.dir: true, creating: true, deadDir: false, dead.disk.dir: false, dead.memory.dir: false} {
		if _, err := os.Stat(dir); (err == nil) != want {
			t.Errorf("%s が残っているか = %t, want %t", dir, err == nil, want)
		}
	}
}
