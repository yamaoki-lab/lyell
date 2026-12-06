package blobstore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
)

// replaceSyncParentDir は, テストの間だけ syncParentDir を f に差し替える.
func replaceSyncParentDir(t *testing.T, f func(dir string) error) {
	t.Helper()
	orig := syncParentDir
	syncParentDir = f
	t.Cleanup(func() { syncParentDir = orig })
}

// 別の Put が作成したディレクトリを, その親ディレクトリの fsync が終わる前に見つけた Put は, 自分で fsync してから成功を返す.
func TestLocalStore_PutSyncsParentOfDirCreatedByUnfinishedPut(t *testing.T) {
	for _, tt := range []struct {
		name    string
		blocked string // 最初の Put が fsync で止まる親ディレクトリ
	}{
		{"1 階層目", "sha256"},
		{"2 階層目", filepath.Join("sha256", "aa")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			blocked := filepath.Join(root, tt.blocked)
			entered, release := make(chan struct{}), make(chan struct{})
			var mu sync.Mutex
			stopped := false
			var synced []string
			replaceSyncParentDir(t, func(dir string) error {
				mu.Lock()
				first := dir == blocked && !stopped
				if first {
					stopped = true
				} else {
					synced = append(synced, dir)
				}
				mu.Unlock()
				if first {
					close(entered)
					<-release
				}
				return syncDir(dir)
			})

			firstDone := make(chan error, 1)
			go func() {
				_, err := NewLocalStore(root).Put(context.Background(), Sum{0xaa, 0xbb, 1}, strings.NewReader("first"))
				firstDone <- err
			}()
			select {
			case <-entered:
			case err := <-firstDone:
				t.Fatalf("最初の Put が %s を fsync せずに終わった (error = %v)", blocked, err)
			}
			// 同じシャードの別の blob を, 同じ保存先を開いた別の LocalStore から書き込む.
			_, err := NewLocalStore(root).Put(context.Background(), Sum{0xaa, 0xbb, 2}, strings.NewReader("second"))
			mu.Lock()
			got := slices.Clone(synced)
			mu.Unlock()
			close(release)
			if err != nil {
				t.Errorf("2 つ目の Put() error = %v, want nil", err)
			}
			if !slices.Contains(got, blocked) {
				t.Errorf("2 つ目の Put が成功を返すまでに fsync した親ディレクトリ = %v, want %s を含む", got, blocked)
			}
			if err := <-firstDone; err != nil {
				t.Errorf("最初の Put() error = %v, want nil", err)
			}
		})
	}
}

// 親ディレクトリの fsync に失敗したら, 次の Put がやり直す. 済んだ後の Put は, 親ディレクトリを fsync しない.
func TestLocalStore_PutRetriesFailedParentSync(t *testing.T) {
	root := t.TempDir()
	store := NewLocalStore(root)
	shard := filepath.Join(root, "sha256", "aa")
	failure := errors.New("fsync の失敗")
	var synced []string
	fail := true
	replaceSyncParentDir(t, func(dir string) error {
		synced = append(synced, dir)
		if fail && dir == shard {
			return failure
		}
		return nil
	})
	put := func(n byte) error {
		synced = nil
		_, err := store.Put(context.Background(), Sum{0xaa, 0xbb, n}, strings.NewReader("x"))
		return err
	}
	for n := range byte(2) {
		if err := put(n); !errors.Is(err, failure) {
			t.Fatalf("%d 回目の Put() error = %v, want %v", n+1, err, failure)
		}
	}
	fail = false
	if err := put(2); err != nil || !slices.Equal(synced, []string{shard}) {
		t.Errorf("やり直した Put() error = %v, fsync した親ディレクトリ = %v, want nil, [%s]", err, synced, shard)
	}
	if err := put(3); err != nil || len(synced) != 0 {
		t.Errorf("済んだ後の Put() error = %v, fsync した親ディレクトリ = %v, want nil, 無し", err, synced)
	}
}

// 作成したディレクトリが他の Put から見えるようになった時には, 既に記録されている.
func TestMkdirAllDurable_RecordsDirBeforeCreatingIt(t *testing.T) {
	orig := makeDir
	t.Cleanup(func() { makeDir = orig })
	created := 0
	makeDir = func(dir string, perm os.FileMode) error {
		created++
		if !unsyncedDirs.has(dir) {
			t.Errorf("%s を記録する前に作成した", dir)
		}
		return orig(dir, perm)
	}
	if err := mkdirAllDurable(filepath.Join(t.TempDir(), "a", "b")); err != nil {
		t.Fatal(err)
	}
	if created != 2 {
		t.Errorf("作成したディレクトリの数 = %d, want 2", created)
	}
}
