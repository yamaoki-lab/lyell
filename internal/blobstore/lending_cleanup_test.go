package blobstore

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

// leaseDirs は, session の下に残っている貸し出しのディレクトリを返す.
func leaseDirs(t *testing.T, session *lendSession) []string {
	t.Helper()
	if session == nil {
		return nil
	}
	dirs, err := filepath.Glob(filepath.Join(session.dir, "lease-*"))
	if err != nil {
		t.Fatal(err)
	}
	return dirs
}

func TestLending_CloseRemovesSessions(t *testing.T) {
	s := New(plainBackend{NewLocalStore(t.TempDir())})
	sum := putTestBlob(t, s, "small")
	l := NewLending(s)
	l.memoryDir = t.TempDir()
	e := l.NewLease()
	if _, err := e.Lend(t.Context(), sum); err != nil {
		t.Fatal(err)
	}
	if _, err := e.WorkDir(); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	if l.disk == nil || l.memory == nil {
		t.Fatalf("セッション = %v, %v, want ディスクとメモリの両方", l.disk, l.memory)
	}
	dirs := []string{l.disk.dir, l.memory.dir}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	for _, dir := range dirs {
		if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("Lending.Close() の後の %s の Stat() error = %v, want ErrNotExist", dir, err)
		}
	}
}
