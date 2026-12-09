package blobstore

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func sumOf(s string) Sum {
	return sha256.Sum256([]byte(s))
}

func TestLocalStore_PutThenOpenRoundTrips(t *testing.T) {
	store := NewLocalStore(t.TempDir())
	ctx := context.Background()

	if _, err := store.Put(ctx, sumOf("hello"), strings.NewReader("hello")); err != nil {
		t.Fatalf("Put() error = %v, want nil", err)
	}

	r, err := store.Open(ctx, sumOf("hello"))
	if err != nil {
		t.Fatalf("Open() error = %v, want nil", err)
	}
	defer func() { _ = r.Close() }()

	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll() error = %v, want nil", err)
	}
	if string(got) != "hello" {
		t.Errorf("content = %q, want %q", got, "hello")
	}
}

func TestLocalStore_SizeReflectsPut(t *testing.T) {
	store := NewLocalStore(t.TempDir())
	ctx := context.Background()

	// Store.Exists は, 存在しないことを fs.ErrNotExist で判別する. 他のエラーと区別できないと, 存在しない blob を "読み取れない" として扱ってしまう.
	if _, err := store.Size(ctx, sumOf("hello")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Put の前の Size() error = %v, want fs.ErrNotExist", err)
	}

	if _, err := store.Put(ctx, sumOf("hello"), strings.NewReader("hello")); err != nil {
		t.Fatalf("Put() error = %v, want nil", err)
	}

	n, err := store.Size(ctx, sumOf("hello"))
	if err != nil {
		t.Fatalf("Put の後の Size() error = %v, want nil", err)
	}
	if n != int64(len("hello")) {
		t.Errorf("Size() = %d, want %d", n, len("hello"))
	}
}

func TestLocalStore_OpenMissingBlobErrors(t *testing.T) {
	store := NewLocalStore(t.TempDir())
	if _, err := store.Open(context.Background(), sumOf("does-not-exist")); err == nil {
		t.Fatalf("Open() error = nil, want error")
	}
}

func TestLocalStore_PutPlacesBlobUnderSHA256Dir(t *testing.T) {
	root := t.TempDir()
	store := NewLocalStore(root)

	if _, err := store.Put(context.Background(), sumOf("hello"), strings.NewReader("hello")); err != nil {
		t.Fatalf("Put() error = %v, want nil", err)
	}

	// "hello" の SHA-256 は 2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824.
	want := filepath.Join(root, "sha256", "2c", "f2", "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824")
	if _, err := os.Stat(want); err != nil {
		t.Errorf("Stat(%s) error = %v, want nil", want, err)
	}
}

func TestLocalStore_PutPlacesBlobReadOnly(t *testing.T) {
	store := NewLocalStore(t.TempDir())
	sum := sumOf("hello")

	if _, err := store.Put(context.Background(), sum, strings.NewReader("hello")); err != nil {
		t.Fatalf("Put() error = %v, want nil", err)
	}

	// Windows の Go は, 読み取り専用の属性があるファイルを 0444, 無いファイルを 0666 と報告するので, どの OS でも同じ値で比べられる.
	fi, err := os.Stat(store.path(sum))
	if err != nil {
		t.Fatalf("Stat() error = %v, want nil", err)
	}
	if got := fi.Mode().Perm(); got != 0o444 {
		t.Errorf("blob のパーミッション = %#o, want 0444", got)
	}
}

// failingReader は, remaining の分は読み取れるが, その後は必ずエラーを返す io.Reader. 書き込みの途中で失敗した状況を再現する.
type failingReader struct {
	remaining []byte
}

func (r *failingReader) Read(p []byte) (int, error) {
	if len(r.remaining) == 0 {
		return 0, errors.New("simulated write failure")
	}
	n := copy(p, r.remaining)
	r.remaining = r.remaining[n:]
	return n, nil
}

func TestLocalStore_Put_FailureLeavesNoPartialFileAtFinalPath(t *testing.T) {
	root := t.TempDir()
	store := NewLocalStore(root)
	ctx := context.Background()

	sum := sumOf("partial")
	_, err := store.Put(ctx, sum, &failingReader{remaining: []byte("partial")})
	if err == nil {
		t.Fatalf("Put() error = nil, want error")
	}

	if _, statErr := os.Stat(store.path(sum)); !os.IsNotExist(statErr) {
		t.Errorf("final path exists after failed Put (statErr = %v), want os.ErrNotExist", statErr)
	}

	// 一時ディレクトリに不要なファイルが残っても実害は無いが, 削除されていることも確認する.
	entries, err := os.ReadDir(filepath.Join(root, ".tmp"))
	if err != nil {
		t.Fatalf("ReadDir(.tmp) error = %v, want nil", err)
	}
	if len(entries) != 0 {
		t.Errorf(".tmp の下に%d件のファイルが残っている, want 0", len(entries))
	}
}

// 途中で失敗した書き込みは, シャードディレクトリを残さない. シャードディレクトリは, 中身を最後まで読んでから作成する.
func TestLocalStore_FailedWriteLeavesNoShardDir(t *testing.T) {
	for _, tt := range []struct {
		name  string
		write func(s *LocalStore) error
	}{
		{"Put", func(s *LocalStore) error {
			_, err := s.Put(context.Background(), sumOf("partial"), &failingReader{remaining: []byte("partial")})
			return err
		}},
		{"Write", func(s *LocalStore) error {
			return s.Write(context.Background(), &failingReader{remaining: []byte("partial")}, func() Sum { return sumOf("partial") })
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "blobs")
			if err := tt.write(NewLocalStore(root)); err == nil {
				t.Fatalf("%s() error = nil, want error", tt.name)
			}
			if _, err := os.Stat(filepath.Join(root, "sha256")); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("失敗した後の %s の Stat() error = %v, want fs.ErrNotExist", filepath.Join(root, "sha256"), err)
			}
		})
	}
}

func TestLocalStore_PutExistingKeepsBlobAndReturnsFalse(t *testing.T) {
	root := t.TempDir()
	store := NewLocalStore(root)
	ctx := context.Background()

	if created, err := store.Put(ctx, sumOf("hello"), strings.NewReader("hello")); err != nil || !created {
		t.Fatalf("Put() = %v, %v, want true, nil", created, err)
	}
	// Store を介さないので中身は検証されないが, 既にある blob を置き換えないことを, 異なる中身で確かめる.
	if created, err := store.Put(ctx, sumOf("hello"), strings.NewReader("other")); err != nil || created {
		t.Fatalf("2回目の Put() = %v, %v, want false, nil", created, err)
	}
	got, err := os.ReadFile(store.path(sumOf("hello")))
	if err != nil || string(got) != "hello" {
		t.Errorf("blob の中身 = %q, %v, want %q, nil", got, err, "hello")
	}
	checkNoTemp(t, root)
}

func TestMkdirAllDurable_CreatesNestedDirsAndIsIdempotent(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a", "b", "c")

	for i := range 2 {
		if err := mkdirAllDurable(dir); err != nil {
			t.Fatalf("mkdirAllDurable() (%d回目) error = %v, want nil", i+1, err)
		}
	}

	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("Stat() error = %v, want nil", err)
	}
	if !info.IsDir() {
		t.Errorf("%s がディレクトリではない", dir)
	}
}

func TestMkdirAllDurable_FileInTheWayErrors(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a"), []byte("x"), 0o644); err != nil {
		t.Fatalf("WriteFile() error = %v, want nil", err)
	}

	if err := mkdirAllDurable(filepath.Join(root, "a", "b")); err == nil {
		t.Fatalf("mkdirAllDurable() error = nil, want error")
	}
}

func TestSyncDir_ExistingDirSucceeds(t *testing.T) {
	if err := syncDir(t.TempDir()); err != nil {
		t.Fatalf("syncDir() error = %v, want nil", err)
	}
}
