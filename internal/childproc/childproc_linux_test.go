package childproc

import (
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
