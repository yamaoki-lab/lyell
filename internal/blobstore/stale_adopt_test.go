package blobstore

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLocalStore_RemoveStaleTempRemovesOldAdoptDirs(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, ".tmp")
	old := time.Now().Add(-25 * time.Hour)
	recent := time.Now().Add(-23 * time.Hour)
	for name, mtime := range map[string]time.Time{"adopt-old": old, "adopt-recent": recent, "adopt-other": old} {
		sub := filepath.Join(dir, name)
		file := "blob"
		if name == "adopt-other" {
			file = "other" // AdoptFile が置かないものは消さない
		}
		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		// 落ちた AdoptFile が残したファイルは読み取り専用になっていることがある.
		if err := os.WriteFile(filepath.Join(sub, file), []byte("x"), 0o444); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(sub, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	if err := NewLocalStore(root).RemoveStaleTemp(); err == nil {
		t.Error("RemoveStaleTemp() error = nil, want adopt-other を消せないエラー")
	}
	for name, want := range map[string]bool{"adopt-old": false, "adopt-recent": true, "adopt-other": true} {
		if _, err := os.Lstat(filepath.Join(dir, name)); (err == nil) != want {
			t.Errorf("%s が残っている = %t, want %t", name, err == nil, want)
		}
	}
}
