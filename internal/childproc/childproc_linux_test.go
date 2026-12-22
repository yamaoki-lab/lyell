package childproc

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestStart_DiesWithParent は, 親が強制終了されると, 別のプロセスグループの子プロセスも終わることを確かめる.
func TestStart_DiesWithParent(t *testing.T) {
	p := start(t, "child-parent", nil)
	pid := readPID(t, p)
	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("孫プロセス %d が動いていません: %v", pid, err)
	}
	p.Stop()
	wantGone(t, pid)
}

// 子プロセスがさらに起動するプロセスには, 親との接続を渡さない.
func TestInherit_KeepsConnsFromGrandchildren(t *testing.T) {
	p := start(t, "child-grandchild", nil)
	pid := readPID(t, p)
	dir := "/proc/" + strconv.Itoa(pid) + "/fd"
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if target, _ := os.Readlink(dir + "/" + e.Name()); strings.HasPrefix(target, "socket:") {
			t.Errorf("孫プロセスのファイルディスクリプタ %s が接続 (%s) です", e.Name(), target)
		}
	}
}

// 名前に閉じ括弧と空白を含み, 後で消される実行ファイルでも, パスと開始時刻を読める.
func TestIdentify_UnusualPath(t *testing.T) {
	program, err := os.ReadFile(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	// /proc/<番号>/stat の 2 番目の項目は, 実行ファイルの名前を括弧で囲んだもの.
	path := filepath.Join(t.TempDir(), "a) 1 2 3")
	if err := os.WriteFile(path, program, 0o700); err != nil {
		t.Fatal(err)
	}
	var pids []int
	var ids []identity
	for i := range 2 {
		if i > 0 {
			// Linux の開始時刻の単位は 10 ms.
			time.Sleep(20 * time.Millisecond)
		}
		p, err := Start(Command{Path: path, Args: []string{"child-wait"}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(p.Stop)
		pid := readPID(t, p)
		id, err := identify(pid)
		if err != nil || id.path != path {
			t.Fatalf("identify() = %v, %v, want パス %s", id, err, path)
		}
		pids, ids = append(pids, pid), append(ids, id)
	}
	if ids[0].start == ids[1].start {
		t.Errorf("別のプロセスの開始時刻が同じです: %v", ids)
	}
	// プロダクトを更新した後も, 動いているプロセスを同じものだと判別できる.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	for i, pid := range pids {
		if again, err := identify(pid); err != nil || again != ids[i] {
			t.Errorf("実行ファイルを消した後の identify() = %v, %v, want %v", again, err, ids[i])
		}
	}
}
