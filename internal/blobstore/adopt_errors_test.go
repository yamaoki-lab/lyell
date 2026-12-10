package blobstore

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

// failingWriter は, Write が必ず失敗する, Lender でない Backend.
type failingWriter struct{ Backend }

var errWriteFailed = errors.New("write failed")

func (failingWriter) Write(context.Context, io.Reader, func() Sum, ...PutOption) error {
	return errWriteFailed
}

// adoptLease は, 作業ディレクトリに name のファイルを作った Lease を返す.
func adoptLease(t *testing.T, backend Backend, name string) (*Lease, string) {
	t.Helper()
	l := NewLending(New(backend))
	closeLending(t, l)
	e := l.NewLease()
	t.Cleanup(func() { _ = e.Close() })
	dir, err := e.WorkDir()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte("output"), 0o600); err != nil {
		t.Fatal(err)
	}
	return e, path
}

func TestLease_AdoptWithoutWorkDirIgnoresCurrentDir(t *testing.T) {
	// 作業ディレクトリが無いまま名前を繋ぐと, カレントディレクトリからの相対パスになる.
	cwd := t.TempDir()
	t.Chdir(cwd)
	if err := os.WriteFile("early", []byte("early"), 0o600); err != nil {
		t.Fatal(err)
	}
	l := NewLending(New(NewLocalStore(t.TempDir())))
	closeLending(t, l)
	if _, _, err := l.NewLease().Adopt(t.Context(), "early"); err == nil {
		t.Error("作業ディレクトリが無い: Adopt() error = nil, want error")
	}
	if _, err := os.Stat(filepath.Join(cwd, "early")); err != nil {
		t.Errorf("カレントディレクトリのファイルの Stat() error = %v, want 残る", err)
	}
}

func TestLease_AdoptKeepsFileWhenWriteFails(t *testing.T) {
	e, path := adoptLease(t, failingWriter{NewLocalStore(t.TempDir())}, "out")
	if _, _, err := e.Adopt(t.Context(), "out"); !errors.Is(err, errWriteFailed) {
		t.Errorf("Adopt() error = %v, want %v", err, errWriteFailed)
	}
	// 取り込めなかったファイルを消すと, 出力が失われる.
	if _, err := os.Stat(path); err != nil {
		t.Errorf("失敗した後の Stat() error = %v, want 残る", err)
	}
}

func TestLease_AdoptFailsWhenPlaceFails(t *testing.T) {
	syncErr := errors.New("fsync failed")
	original := syncBlobDir
	t.Cleanup(func() { syncBlobDir = original })
	syncBlobDir = func(string) error { return syncErr }
	e, _ := adoptLease(t, NewLocalStore(t.TempDir()), "out")
	if _, _, err := e.Adopt(t.Context(), "out"); !errors.Is(err, syncErr) {
		t.Errorf("Adopt() error = %v, want %v", err, syncErr)
	}
}
