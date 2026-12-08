package blobstore

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestStore_Write(t *testing.T) {
	root := filepath.Join(t.TempDir(), "blobs")
	local := NewLocalStore(root)
	store := New(local)
	ctx := context.Background()
	want := sumOf("hello")
	var first os.FileInfo
	// 2 回目は, 既にある blob を残す.
	for i := range 2 {
		sum, size, err := store.Write(ctx, strings.NewReader("hello"))
		if err != nil || sum != want || size != 5 {
			t.Fatalf("%d 回目の Write() = %s, %d, %v, want %s, 5, nil", i+1, sum, size, err, want)
		}
		info, err := os.Stat(local.path(want))
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o444 {
			t.Errorf("blob のパーミッション = %#o, want 0444", info.Mode().Perm())
		}
		if i == 0 {
			first = info
		} else if !os.SameFile(first, info) {
			t.Error("既にある blob が置き換えられました")
		}
	}
	if got, err := os.ReadFile(local.path(want)); err != nil || string(got) != "hello" {
		t.Errorf("blob の中身 = %q, %v, want hello", got, err)
	}
	checkNoTemp(t, root)
}

func TestStore_WriteFailureStoresNothing(t *testing.T) {
	root := t.TempDir()
	store := New(NewLocalStore(root))
	if _, _, err := store.Write(context.Background(), &failingReader{remaining: []byte("partial")}); err == nil {
		t.Fatal("Write() error = nil, want error")
	}
	if ok, err := store.Exists(context.Background(), sumOf("partial")); err != nil || ok {
		t.Errorf("失敗した後の Exists() = %t, %v, want false", ok, err)
	}
	checkNoTemp(t, root)
}

type requiredOption struct{ PutOption }

func (requiredOption) Required() bool { return true }

func TestStore_WriteChecksOptionsBeforeReading(t *testing.T) {
	data := strings.NewReader("hello")
	_, _, err := New(NewLocalStore(t.TempDir())).Write(context.Background(), data, requiredOption{})
	var unsupported *UnsupportedOptionError
	if !errors.As(err, &unsupported) {
		t.Errorf("Write() error = %v, want *UnsupportedOptionError", err)
	}
	if rest, _ := io.ReadAll(data); string(rest) != "hello" {
		t.Errorf("拒否した後に残っている data = %q, want hello", rest)
	}
}
