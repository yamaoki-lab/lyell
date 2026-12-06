//go:build unix

package childproc

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestMain は, このテスト自身を子プロセスとしても使う.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && strings.HasPrefix(os.Args[1], "child-") {
		os.Exit(child(os.Args[1]))
	}
	os.Exit(m.Run())
}

func child(mode string) int {
	conns, err := Inherit()
	if err != nil {
		fmt.Println(err)
		return 1
	}
	switch mode {
	case "child-echo":
		// 親が Call に書いたものを, Serve で読み, Call で返す.
		_, _ = io.Copy(conns.Call, conns.Serve)
	case "child-report":
		wd, _ := os.Getwd()
		fmt.Printf("env=%v\nwd=%s\n", os.Environ(), wd)
		fmt.Fprintf(os.Stderr, "stderr\n%s\n", strings.Repeat("x", maxLine+1))
		return 3
	case "child-grandchild", "child-orphan":
		sleep := exec.Command("/bin/sleep", "60")
		if err := sleep.Start(); err != nil {
			fmt.Println(err)
			return 1
		}
		if mode == "child-orphan" {
			// 終わると接続は閉じられるので, 必ず届く標準出力に書く.
			fmt.Println(sleep.Process.Pid)
			return 0
		}
		_, _ = fmt.Fprintln(conns.Call, sleep.Process.Pid)
		time.Sleep(time.Minute)
	case "child-parent":
		// 孫を起動して, その PID を出力し, 強制終了されるのを待つ.
		p, err := Start(Command{Path: os.Args[0], Args: []string{"child-wait"}})
		if err != nil {
			fmt.Println(err)
			return 1
		}
		pid, _ := bufio.NewReader(p.Conns.Serve).ReadString('\n')
		_, _ = fmt.Fprint(conns.Call, pid)
		time.Sleep(time.Minute)
	case "child-wait":
		_, _ = fmt.Fprintln(conns.Call, os.Getpid())
		time.Sleep(time.Minute)
	}
	return 0
}

func start(t *testing.T, mode string, output func(string), env ...string) *Process {
	t.Helper()
	p, err := Start(Command{Path: os.Args[0], Args: []string{mode}, Env: env, Output: output})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Stop)
	return p
}

func waitDone(t *testing.T, p *Process) {
	t.Helper()
	select {
	case <-p.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("子プロセスが終わりません")
	}
}

func readPID(t *testing.T, p *Process) int {
	t.Helper()
	line, err := bufio.NewReader(p.Conns.Serve).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil {
		t.Fatal(err)
	}
	return pid
}

// wantGone は, プロセスが終わることを確かめる. 回収されるまでゾンビとして残ることがある.
func wantGone(t *testing.T, pid int) {
	t.Helper()
	for range 1000 {
		state, _ := exec.Command("/bin/ps", "-o", "stat=", "-p", strconv.Itoa(pid)).Output()
		if s := strings.TrimSpace(string(state)); s == "" || s[0] == 'Z' {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	_ = syscall.Kill(pid, syscall.SIGKILL)
	t.Errorf("プロセス %d が残っています", pid)
}

func TestStart_ConnectsBothWays(t *testing.T) {
	p := start(t, "child-echo", nil)
	if _, err := io.WriteString(p.Conns.Call, "hello"); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 5)
	if _, err := io.ReadFull(p.Conns.Serve, got); err != nil || string(got) != "hello" {
		t.Errorf("応答 = %q, %v, want hello", got, err)
	}
	// 接続を閉じると, 子プロセスが気付いて終わる.
	if err := p.Conns.Call.Close(); err != nil {
		t.Fatal(err)
	}
	waitDone(t, p)
	if p.Err() != nil {
		t.Errorf("Err() = %v, want nil", p.Err())
	}
}

func TestStart_PassesOnlyDeclared(t *testing.T) {
	t.Setenv("LYELL_SECRET", "secret")
	var lines []string
	p := start(t, "child-report", func(line string) { lines = append(lines, line) }, "A=1")
	waitDone(t, p)
	wd, err := filepath.EvalSymlinks(os.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for i, line := range lines {
		if dir, ok := strings.CutPrefix(line, "wd="); ok {
			if dir, err = filepath.EvalSymlinks(dir); err != nil {
				t.Fatal(err)
			}
			lines[i] = "wd=" + dir
		}
	}
	want := []string{"env=[A=1]", "wd=" + wd, "stderr", strings.Repeat("x", maxLine), "x"}
	if !slices.Equal(lines, want) {
		t.Errorf("出力 = %.60q, want %.60q", lines, want)
	}
	if p.Err() == nil || !strings.Contains(p.Err().Error(), "3") {
		t.Errorf("Err() = %v, want 終了コード 3", p.Err())
	}
}

func TestStart_MissingExecutable(t *testing.T) {
	if _, err := Start(Command{Path: filepath.Join(t.TempDir(), "missing")}); err == nil {
		t.Error("Start() error = nil, want エラー")
	}
}

func TestProcess_StopsGrandchildren(t *testing.T) {
	t.Run("Stop", func(t *testing.T) {
		p := start(t, "child-grandchild", nil)
		pid := readPID(t, p)
		p.Stop()
		wantGone(t, pid)
	})
	t.Run("子プロセスが先に終わる", func(t *testing.T) {
		var lines []string
		waitDone(t, start(t, "child-orphan", func(line string) { lines = append(lines, line) }))
		pid, err := strconv.Atoi(strings.Join(lines, "\n"))
		if err != nil {
			t.Fatal(err)
		}
		wantGone(t, pid)
	})
}
