package childproc

import (
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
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
