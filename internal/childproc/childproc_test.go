//go:build unix

package childproc

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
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
		switch os.Args[1] {
		case "child-stubborn":
			os.Exit(childStubborn())
		case "child-ledger-parent":
			os.Exit(childLedgerParent(os.Args[2]))
		}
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
		fmt.Fprintf(os.Stderr, "stderr\n\n%s\n%s\n\nend\n", strings.Repeat("x", maxLine+1), strings.Repeat("y", maxLine))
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
	case "child-escape":
		// 別のセッションに移り, 標準出力を開いたままの孫プロセスを残して終わる.
		sleep := exec.Command("/bin/sleep", "60")
		sleep.Stdout, sleep.SysProcAttr = os.Stdout, &syscall.SysProcAttr{Setsid: true}
		if err := sleep.Start(); err != nil {
			fmt.Println(err)
			return 1
		}
		_, _ = fmt.Fprintln(conns.Call, sleep.Process.Pid)
	case "child-exit":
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
	wd, err := filepath.EvalSymlinks(os.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name string
		env  []string
		want string
	}{
		// nil でも, Lyell の環境変数を引き継がない.
		{"指定しない", nil, "env=[]"},
		{"指定する", []string{"A=1"}, "env=[A=1]"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var lines []string
			p := start(t, "child-report", func(line string) { lines = append(lines, line) }, tt.env...)
			waitDone(t, p)
			for i, line := range lines {
				if dir, ok := strings.CutPrefix(line, "wd="); ok {
					if dir, err = filepath.EvalSymlinks(dir); err != nil {
						t.Fatal(err)
					}
					lines[i] = "wd=" + dir
				}
			}
			// ちょうど maxLine バイトの行の後に, 余分な空行を挟まない. 直後の本当の空行は渡す.
			want := []string{tt.want, "wd=" + wd, "stderr", "", strings.Repeat("x", maxLine), "x", strings.Repeat("y", maxLine), "", "end"}
			if !slices.Equal(lines, want) {
				t.Errorf("出力 = %.60q, want %.60q", lines, want)
			}
			if p.Err() == nil || !strings.Contains(p.Err().Error(), "3") {
				t.Errorf("Err() = %v, want 終了コード 3", p.Err())
			}
		})
	}
}

// 子プロセスが終わると, 標準出力を開いたままの孫プロセスがいても, 読み取りを打ち切って Done を閉じる. 接続も閉じる.
func TestProcess_DoneDespiteEscapedGrandchild(t *testing.T) {
	p := start(t, "child-escape", nil)
	pid := readPID(t, p)
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	select {
	case <-p.Done():
	case <-time.After(outputDelay + 5*time.Second):
		t.Fatal("孫プロセスが出力を開いている間, Done が閉じません")
	}
	if _, err := p.Conns.Serve.Read(make([]byte, 1)); !errors.Is(err, net.ErrClosed) {
		t.Errorf("Done の後の Serve.Read() error = %v, want net.ErrClosed", err)
	}
	if _, err := p.Conns.Call.Write([]byte("x")); !errors.Is(err, net.ErrClosed) {
		t.Errorf("Done の後の Call.Write() error = %v, want net.ErrClosed", err)
	}
}

// openFiles は, このプロセスが開いているファイルディスクリプタの数を返す.
func openFiles(t *testing.T) int {
	t.Helper()
	entries, err := os.ReadDir("/dev/fd")
	if err != nil {
		t.Skip(err)
	}
	return len(entries)
}

// 親は, 子プロセスに渡したファイルを閉じる. 残すと, 子プロセスが終わっても出力の終わりが届かず, 接続も漏れる.
func TestStart_ClosesChildFiles(t *testing.T) {
	// 最初の子プロセスで, ランタイムが一度だけ開くファイルを開かせておく.
	waitDone(t, start(t, "child-exit", nil))
	before := openFiles(t)
	p := start(t, "child-exit", nil)
	waitDone(t, p)
	if got := openFiles(t); got != before {
		t.Errorf("子プロセスが終わった後に開いているファイル = %d, want %d (起動前と同じ)", got, before)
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
