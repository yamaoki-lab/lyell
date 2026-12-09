package blobstore

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestLease_Adopt(t *testing.T) {
	local := NewLocalStore(t.TempDir())
	for name, backend := range map[string]Backend{"LocalStore": local, "Lender でない": plainBackend{NewLocalStore(t.TempDir())}} {
		s := New(backend)
		l := NewLending(s)
		closeLending(t, l)
		e := l.NewLease()
		if _, _, err := e.Adopt(t.Context(), "early"); err == nil {
			t.Errorf("%s: 作業ディレクトリが無い Adopt() error = nil, want error", name)
		}
		dir, err := e.WorkDir()
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(filepath.Join(dir, "sub"), 0o755); err != nil {
			t.Fatal(err)
		}
		// 2 回目は, 既にある blob を残す. ツールが書き込みの権限だけでファイルを作っても取り込める.
		for i := range 2 {
			path := filepath.Join(dir, "sub", "out")
			if err := os.WriteFile(path, []byte("output"), 0o200); err != nil {
				t.Fatal(err)
			}
			// Windows では, パスからファイル情報を得ると移した後の比較時に元のパスを参照するため, 開いたファイルから得る.
			f, err := os.OpenFile(path, os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			before, err := f.Stat()
			if closeErr := f.Close(); err != nil || closeErr != nil {
				t.Fatal(err, closeErr)
			}
			if sum, size, err := e.Adopt(t.Context(), filepath.Join("sub", "out")); err != nil || sum != sumOf("output") || size != 6 {
				t.Errorf("%s: Adopt() = %s, %d, %v, want output の blob", name, sum, size, err)
			}
			// LocalStore では, コピーせずに移動する.
			if backend == Backend(local) && i == 0 {
				if after, err := os.Stat(local.path(sumOf("output"))); err != nil || !os.SameFile(before, after) {
					t.Errorf("取り込んだ blob = %v, %v, want 作業ディレクトリのファイルを移したもの", after, err)
				}
			}
			if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("%s: 取り込んだ後の Stat() error = %v, want ErrNotExist", name, err)
			}
		}
		r, err := s.Open(t.Context(), sumOf("output"))
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(r)
		if _ = r.Close(); err != nil || !bytes.Equal(got, []byte("output")) {
			t.Errorf("%s: 取り込んだ blob = %q, %v", name, got, err)
		}
		outside := filepath.Join(t.TempDir(), "secret")
		if err := os.WriteFile(outside, []byte("secret"), 0o600); err != nil {
			t.Fatal(err)
		}
		bad := []string{"absent", "sub", "../x", outside}
		if os.Symlink(outside, filepath.Join(dir, "link")) == nil && os.Symlink(filepath.Dir(outside), filepath.Join(dir, "linkdir")) == nil {
			bad = append(bad, "link", filepath.Join("linkdir", "secret"))
		}
		for _, path := range bad {
			if _, _, err := e.Adopt(t.Context(), path); err == nil {
				t.Errorf("%s: Adopt(%s) error = nil, want error", name, path)
			}
		}
		if err := e.Close(); err != nil {
			t.Errorf("%s: Close() error = %v", name, err)
		}
		if _, _, err := e.Adopt(t.Context(), "x"); !errors.Is(err, ErrLeaseClosed) {
			t.Errorf("%s: 閉じた後の Adopt() error = %v, want ErrLeaseClosed", name, err)
		}
	}
	if info, err := os.Stat(local.path(sumOf("output"))); err != nil || info.Mode().Perm() != 0o444 {
		t.Errorf("取り込んだ blob = %v, %v, want 0444", info, err)
	}
	if left, err := os.ReadDir(filepath.Join(local.root, ".tmp")); err != nil || len(left) != 0 {
		t.Errorf("一時ディレクトリに残ったもの = %v, %v, want なし", left, err)
	}
}

// Windows では, ツールがまだ開いているファイルを移動できない. まだ書き込まれている可能性があるので, コピーせずに失敗する.
func TestLease_AdoptOpenFileOnWindows(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("開いているファイルの移動が失敗するのは Windows だけ")
	}
	local := NewLocalStore(t.TempDir())
	l := NewLending(New(local))
	closeLending(t, l)
	e := l.NewLease()
	t.Cleanup(func() { _ = e.Close() })
	dir, err := e.WorkDir()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "out"), []byte("output"), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(filepath.Join(dir, "out"))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.Adopt(t.Context(), "out"); err == nil {
		t.Error("開いているファイルの Adopt() error = nil, want error")
	}
	if _, err := os.Stat(local.path(sumOf("output"))); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("失敗した後の blob の Stat() error = %v, want ErrNotExist", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if sum, _, err := e.Adopt(t.Context(), "out"); err != nil || sum != sumOf("output") {
		t.Errorf("閉じた後の Adopt() = %s, %v, want output の blob", sum, err)
	}
}
