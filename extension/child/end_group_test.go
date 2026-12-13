//go:build unix

package child_test

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	childprocessv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1/childprocessv1alpha1connect"
	"github.com/yamaoki-lab/lyell/internal/childcontract"
	"github.com/yamaoki-lab/lyell/internal/childproc"
)

// grandchildExtension は, Serve が始まった後に孫プロセスを起動し, 自身と孫プロセスの番号を出力する.
type grandchildExtension struct {
	testExtension
	hang bool
}

func (e grandchildExtension) Subscribe(extension.SubscribeRequest) {
	sleep := exec.Command("/bin/sleep", "300")
	if err := sleep.Start(); err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(os.Getpid(), sleep.Process.Pid)
	if e.hang {
		select {}
	}
}

func handshake(p childproc.Conns) error {
	client := childprocessv1alpha1connect.NewExtensionServiceClient(childproc.NewClient(p.Call, 0, 0, nil), childcontract.BaseURL)
	_, err := client.Handshake(context.Background(), connect.NewRequest(&childprocessv1alpha1.HandshakeRequest{Contract: childcontract.Version, Extension: name, SubscribeRecorded: true}))
	return err
}

// crashingParent は, Lyell の代わりに子プロセスを起動し, 強制終了されるのを待つ.
func crashingParent(args []string) int {
	p, err := childproc.Start(childproc.Command{Path: os.Args[0], Args: append([]string{"serve", name, "grandchild"}, args...), Output: func(line string) { fmt.Println(line) }})
	if err == nil {
		err = handshake(p.Conns)
	}
	if err != nil {
		fmt.Println(err)
		return 1
	}
	time.Sleep(5 * time.Minute)
	return 0
}

// startPrinting は, cmd を起動し, その grandchildExtension が出力したプロセスの番号を返す.
func startPrinting(t *testing.T, cmd *exec.Cmd, started func()) (child, grandchild int) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stdout = w
	err = cmd.Start()
	_ = w.Close()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _, _ = cmd.Process.Kill(), cmd.Wait(), r.Close() })
	started()
	line, _ := bufio.NewReader(r).ReadString('\n')
	if _, err := fmt.Sscan(line, &child, &grandchild); err != nil {
		t.Fatalf("プロセスの番号の代わりに %q が出力された", line)
	}
	t.Cleanup(func() { _ = syscall.Kill(grandchild, syscall.SIGKILL) })
	return child, grandchild
}

// startDirectly は, 子プロセスの後片付けをする childproc.Start を使わずに, 子プロセスをグループ group で起動する. group が 0 なら, 子プロセスをリーダとする. disconnect は, 接続を切る.
func startDirectly(t *testing.T, group int) (cmd *exec.Cmd, grandchild int, disconnect func()) {
	t.Helper()
	cmd = exec.Command(os.Args[0], "serve", name, "grandchild")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pgid: group}
	var ours [2]net.Conn
	for i := range ours {
		fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
		if err != nil {
			t.Fatal(err)
		}
		syscall.CloseOnExec(fds[0])
		syscall.CloseOnExec(fds[1])
		f := os.NewFile(uintptr(fds[0]), "ours")
		ours[i], err = net.FileConn(f)
		_ = f.Close()
		cmd.ExtraFiles = append(cmd.ExtraFiles, os.NewFile(uintptr(fds[1]), "theirs"))
		if err != nil {
			t.Fatal(err)
		}
	}
	disconnect = func() { _, _ = ours[0].Close(), ours[1].Close() }
	t.Cleanup(disconnect)
	_, grandchild = startPrinting(t, cmd, func() {
		for _, f := range cmd.ExtraFiles {
			_ = f.Close()
		}
		if err := handshake(childproc.Conns{Call: ours[0], Serve: ours[1]}); err != nil {
			t.Error(err)
		}
	})
	return cmd, grandchild, disconnect
}

// ended は, プロセスが終わったかを返す. 回収されていないゾンビも, 終わったものとする.
func ended(pid int) func() bool {
	return func() bool {
		state, _ := exec.Command("/bin/ps", "-o", "stat=", "-p", strconv.Itoa(pid)).Output()
		s := strings.TrimSpace(string(state))
		return s == "" || s[0] == 'Z'
	}
}

// 次の起動を待たずに, 子プロセスが孫プロセスとともに終了する.
func TestServe_EndsGroupWhenParentCrashes(t *testing.T) {
	for _, tt := range []struct {
		name string
		args []string
	}{
		{"応答している", nil},
		{"拡張機能が応答しない", []string{"hang"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			parent := exec.Command(os.Args[0], append([]string{"serve", name, "crashing-parent"}, tt.args...)...)
			child, grandchild := startPrinting(t, parent, func() {})
			if ended(child)() || ended(grandchild)() {
				t.Fatal("親を止める前に, 子プロセスか孫プロセスが終わっている")
			}
			if err := parent.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			eventually(t, "子プロセスが終わらない", ended(child))
			eventually(t, "孫プロセスが終わらない", ended(grandchild))
		})
	}
}

func TestServe_EndsOnlyOwnGroup(t *testing.T) {
	for _, tt := range []struct {
		name         string
		leader, term bool
	}{
		{"リーダの接続が切れる", true, false},
		{"リーダに SIGTERM が届く", true, true},
		{"リーダでない子プロセスの接続が切れる", false, false},
		{"リーダでない子プロセスに SIGTERM が届く", false, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			group := 0
			if !tt.leader {
				other := exec.Command("/bin/sleep", "300")
				other.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
				if err := other.Start(); err != nil {
					t.Fatal(err)
				}
				group = other.Process.Pid
				t.Cleanup(func() { _, _ = other.Process.Kill(), other.Wait() })
			}
			cmd, grandchild, disconnect := startDirectly(t, group)
			if tt.term {
				if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
					t.Fatal(err)
				}
			} else {
				disconnect()
			}
			eventually(t, "子プロセスが終わらない", ended(cmd.Process.Pid))
			if t.Failed() {
				return
			}
			if tt.leader {
				eventually(t, "孫プロセスが終わらない", ended(grandchild))
				return
			}
			// 子プロセスも同じグループにいるので, グループを強制終了していれば, 子プロセスも SIGKILL で終わっている.
			_ = cmd.Wait()
			if status := cmd.ProcessState.Sys().(syscall.WaitStatus); status.Signaled() && status.Signal() == syscall.SIGKILL || ended(group)() || ended(grandchild)() {
				t.Errorf("同じグループの他のプロセスを止めた (子プロセスは %s)", cmd.ProcessState)
			}
		})
	}
}
