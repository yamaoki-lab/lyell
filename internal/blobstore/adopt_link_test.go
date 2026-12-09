package blobstore

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestLease_AdoptRejectsHardLink(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("ハードリンクの数を取れない")
	}
	local := NewLocalStore(t.TempDir())
	for name, backend := range map[string]Backend{"LocalStore": local, "Lender でない": plainBackend{NewLocalStore(t.TempDir())}} {
		e, path := adoptLease(t, backend, "out")
		// 外のファイルとハードリンクされたファイルを取り込むと, 外から blob を書き換えられる.
		outside := filepath.Join(filepath.Dir(path), "..", "outside")
		if err := os.Link(path, outside); err != nil {
			t.Fatal(err)
		}
		if _, _, err := e.Adopt(t.Context(), "out"); err == nil {
			t.Errorf("%s: Adopt() error = nil, want error", name)
		}
		if info, err := os.Stat(outside); err != nil || info.Mode().Perm() != 0o600 {
			t.Errorf("%s: 外のファイル = %v, %v, want 0600 のまま", name, info, err)
		}
		if _, err := os.Stat(local.path(sumOf("output"))); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s: blob の Stat() error = %v, want ErrNotExist", name, err)
		}
	}
}

// AdoptFile は, 移した後にもリンクの数を確かめる. Adopt が確かめた後に, ツールがリンクを作ることがある.
func TestLocalStore_AdoptFileRejectsHardLink(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("ハードリンクの数を取れない")
	}
	local := NewLocalStore(t.TempDir())
	path := filepath.Join(local.LendDir(), "out")
	if err := errors.Join(os.MkdirAll(local.LendDir(), 0o755), os.WriteFile(path, []byte("output"), 0o600), os.Link(path, path+"-link")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := local.AdoptFile(t.Context(), path); err == nil {
		t.Error("AdoptFile() error = nil, want error")
	}
	if info, err := os.Stat(path + "-link"); err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("外のファイル = %v, %v, want 0600 のまま", info, err)
	}
}
