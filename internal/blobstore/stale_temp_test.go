package blobstore

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestLocalStore_RemoveStaleTempRemovesOnlyOldPutFiles(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, ".tmp")
	if err := os.MkdirAll(filepath.Join(dir, "put-dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	// 閾値 (24時間) の前後1時間で, 消すものと残すものを分ける.
	old := time.Now().Add(-25 * time.Hour)
	recent := time.Now().Add(-23 * time.Hour)
	files := map[string]time.Time{
		"put-old":    old,    // 消す
		"put-recent": recent, // 別のプロセスが書いている途中かもしれないので残す
		"adopt-old":  old,    // AdoptFile の一時ディレクトリではないので残す
		"other-old":  old,    // Put の一時ファイルではないので残す
	}
	for name, mtime := range files {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		// 落ちた Put の一時ファイルは読み取り専用になっていることがある.
		if err := os.Chmod(p, 0o444); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chtimes(filepath.Join(dir, "put-dir"), old, old); err != nil {
		t.Fatal(err)
	}

	if err := NewLocalStore(root).RemoveStaleTemp(); err != nil {
		t.Fatalf("RemoveStaleTemp() error = %v, want nil", err)
	}
	for _, name := range []string{"put-old", "put-recent", "adopt-old", "other-old", "put-dir"} {
		_, err := os.Lstat(filepath.Join(dir, name))
		if exists, want := err == nil, name != "put-old"; exists != want {
			t.Errorf("%s が残っている = %v, want %v (statErr = %v)", name, exists, want, err)
		}
	}
	for name := range files {
		_ = os.Chmod(filepath.Join(dir, name), 0o644)
	}
}

func TestLocalStore_RemoveStaleTempWithoutTempDirSucceeds(t *testing.T) {
	if err := NewLocalStore(t.TempDir()).RemoveStaleTemp(); err != nil {
		t.Errorf("RemoveStaleTemp() error = %v, want nil", err)
	}
}

func TestRemoveStaleTempIgnoresVanishedFilesAndContinuesAfterErrors(t *testing.T) {
	dir := t.TempDir()
	names := []string{"put-1-gone", "put-2-denied", "put-3-error", "put-4-removed"}
	for _, name := range names {
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	firstErr := errors.New("first removal error")
	var attempted []string
	err := removeStaleTemp(dir, time.Now().Add(time.Hour), func(path string) error {
		name := filepath.Base(path)
		attempted = append(attempted, name)
		switch name {
		case names[0]:
			return &fs.PathError{Op: "remove", Path: path, Err: fs.ErrNotExist}
		case names[1]:
			return firstErr
		case names[2]:
			return fs.ErrPermission
		default:
			return os.Remove(path)
		}
	})
	if !errors.Is(err, firstErr) {
		t.Errorf("removeStaleTemp() error = %v, want %v", err, firstErr)
	}
	if !slices.Equal(attempted, names) {
		t.Errorf("削除を試みたファイル = %v, want %v", attempted, names)
	}
	if _, err := os.Stat(filepath.Join(dir, names[3])); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("最後のファイルの Stat() error = %v, want ErrNotExist", err)
	}
}
