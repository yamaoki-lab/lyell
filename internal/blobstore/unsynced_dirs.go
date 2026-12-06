package blobstore

import (
	"os"
	"path/filepath"
	"sync"
)

// unsyncedDirs は, このプロセスが作成し, 親ディレクトリの fsync がまだ済んでいないディレクトリの集合. 同じ保存先を別の LocalStore で開いても効くよう, プロセスごとに 1 つにする (保存先のパスの表記が異なれば効かない).
//
// 別のプロセスが作成したディレクトリや, このプロセスが fsync の前に終了して再起動した場合は追跡できない.
var unsyncedDirs dirSet

// syncParentDir は syncDir. テストで, 親ディレクトリの fsync が終わらない場合や失敗する場合を再現するために差し替える.
var syncParentDir = syncDir

// makeDir は os.Mkdir. テストで, ディレクトリが見えるようになった時点で既に記録されていることを確かめるために差し替える.
var makeDir = os.Mkdir

type dirSet struct {
	mu   sync.Mutex
	dirs map[string]struct{}
}

// add は, dir を作成する前に呼ぶ. 作成した後では, 他の Put が記録の前に dir を見つけて使うことがある.
func (s *dirSet) add(dir string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dirs == nil {
		s.dirs = make(map[string]struct{})
	}
	s.dirs[dir] = struct{}{}
}

// settle は, 存在を確認した dir が記録されていれば, 親ディレクトリを fsync して記録から外す. 記録が無ければ fsync しない. dir の中にディレクトリや blob を作るのは settle が成功した後だけなので, dir の祖先は確かめなくてよい.
//
// 作成した Put の fsync を待たず, 見つけた側も自分で fsync する. 待つ形だと, 作成した側が失敗した時に引き継ぐ処理が別に必要になる. 失敗したら記録を残し, 次の Put がやり直す.
func (s *dirSet) settle(dir string) error {
	if !s.has(dir) {
		return nil
	}
	if err := syncParentDir(filepath.Dir(dir)); err != nil {
		return err
	}
	s.remove(dir)
	return nil
}

func (s *dirSet) has(dir string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.dirs[dir]
	return ok
}

func (s *dirSet) remove(dir string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.dirs, dir)
}
