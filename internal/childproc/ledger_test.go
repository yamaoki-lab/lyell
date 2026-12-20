//go:build unix

package childproc

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"syscall"
	"testing"
	"time"
)

// childStubborn は, 接続の切断にも SIGTERM にも反応しない子プロセス. 孫プロセスを起動し, 両方の番号を出力する.
func childStubborn() int {
	signal.Ignore(syscall.SIGTERM)
	sleep := exec.Command("/bin/sleep", "60")
	if err := sleep.Start(); err != nil {
		fmt.Println(err)
		return 1
	}
	fmt.Println(os.Getpid(), sleep.Process.Pid)
	time.Sleep(time.Minute)
	return 0
}

// childLedgerParent は, Lyell の代わりに childStubborn を起動して記録し, 強制終了されるのを待つ.
func childLedgerParent(dir string) int {
	_, err := Start(Command{Path: os.Args[0], Args: []string{"child-stubborn"}, Output: func(line string) { fmt.Println(line) }, Ledger: NewLedger(dir), Unrecorded: func(err error) { fmt.Println(err) }})
	if err != nil {
		fmt.Println(err)
		return 1
	}
	time.Sleep(time.Minute)
	return 0
}

func wantEntries(t *testing.T, dir string, want int) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != want {
		t.Errorf("%s のファイル = %v, %v, want %d 個", dir, entries, err, want)
	}
}

func TestStopLeftovers_AfterCrash(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "children")
	parent := exec.Command(os.Args[0], "child-ledger-parent", dir)
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	parent.Stdout = w
	err = parent.Start()
	_ = w.Close()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = parent.Process.Kill(), parent.Wait() })
	var child, grandchild int
	line, _ := bufio.NewReader(r).ReadString('\n')
	if _, err := fmt.Sscan(line, &child, &grandchild); err != nil {
		t.Fatalf("プロセスの番号の代わりに %q が出力された", line)
	}
	t.Cleanup(func() { _, _ = syscall.Kill(child, syscall.SIGKILL), syscall.Kill(grandchild, syscall.SIGKILL) })

	// 動いている Lyell の子プロセスは止めない.
	if err := StopLeftovers(dir); err != nil {
		t.Fatal(err)
	}
	wantEntries(t, dir, 1)
	_, _ = parent.Process.Kill(), parent.Wait()
	for _, pid := range []int{child, grandchild} {
		if _, err := identify(pid); err != nil {
			t.Fatalf("後片付けの前に, プロセス %d が終わっている: %v", pid, err)
		}
	}
	if err := StopLeftovers(dir); err != nil {
		t.Fatal(err)
	}
	// 戻った時には, 使っていたファイルを手放している.
	if err := syscall.Kill(-child, 0); err == nil {
		t.Error("StopLeftovers が戻った時に, 子プロセスのグループが残っています")
	}
	wantGone(t, child)
	wantGone(t, grandchild)
	wantEntries(t, dir, 0)
}

// 記録した子プロセスだと確かめられないプロセスは止めない.
func TestStopLeftovers_OnlyRecorded(t *testing.T) {
	for _, tt := range []struct {
		name   string
		change func(*identity)
		// member は, 別のプロセスグループに属していることを表す.
		member bool
		want   syscall.Signal
	}{
		{"記録と一致する", func(*identity) {}, false, syscall.SIGKILL},
		{"パスが違う", func(id *identity) { id.path += "x" }, false, syscall.SIGTERM},
		{"開始時刻が違う", func(id *identity) { id.start += "1" }, false, syscall.SIGTERM},
		{"グループのリーダでない", func(*identity) {}, true, syscall.SIGTERM},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// 終わったらすぐ回収する. ゾンビが残ると, StopLeftovers は上限まで待つ.
			var waits []chan struct{}
			process := func(group int) *exec.Cmd {
				cmd := exec.Command("/bin/sleep", "60")
				cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pgid: group}
				if err := cmd.Start(); err != nil {
					t.Fatal(err)
				}
				waited := make(chan struct{})
				go func() {
					_ = cmd.Wait()
					close(waited)
				}()
				waits = append(waits, waited)
				t.Cleanup(func() {
					_ = cmd.Process.Kill()
					<-waited
				})
				return cmd
			}
			group := 0
			if tt.member {
				group = process(0).Process.Pid
			}
			cmd := process(group)
			id, err := identifyAfterExec(cmd.Process.Pid, "/bin/sleep")
			if err != nil {
				t.Fatal(err)
			}
			tt.change(&id)
			dir := t.TempDir()
			session := filepath.Join(dir, sessionPrefix+"dead")
			if err := errors.Join(os.Mkdir(session, 0o700), os.WriteFile(filepath.Join(session, lockName), nil, 0o600),
				os.WriteFile(filepath.Join(session, strconv.Itoa(cmd.Process.Pid)), []byte(id.start+"\n"+id.path), 0o600)); err != nil {
				t.Fatal(err)
			}
			if err := StopLeftovers(dir); err != nil {
				t.Fatal(err)
			}
			wantEntries(t, dir, 0)
			// 止められていなければ, 後から送る SIGTERM で終わる.
			waited := waits[len(waits)-1]
			select {
			case <-waited:
			default:
				_ = cmd.Process.Signal(syscall.SIGTERM)
				<-waited
			}
			if got := cmd.ProcessState.Sys().(syscall.WaitStatus).Signal(); got != tt.want {
				t.Errorf("プロセスを終わらせたシグナル = %v, want %v", got, tt.want)
			}
		})
	}
}

// sleeper は, 自分のグループで動くプロセスを起動し, 記録の内容を返す. ended は, プロセスに SIGTERM を送り, 終わらせたシグナルを返す. すでに終わっていれば, 送らない.
func sleeper(t *testing.T) (pid int, record string, ended func() syscall.Signal) {
	t.Helper()
	cmd := exec.Command("/bin/sleep", "60")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	// 終わったらすぐ回収し, ゾンビとして残さない.
	waited := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(waited)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-waited
	})
	id, err := identifyAfterExec(cmd.Process.Pid, "/bin/sleep")
	if err != nil {
		t.Fatal(err)
	}
	return cmd.Process.Pid, id.start + "\n" + id.path, func() syscall.Signal {
		select {
		case <-waited:
		default:
			_ = cmd.Process.Signal(syscall.SIGTERM)
			<-waited
		}
		return cmd.ProcessState.Sys().(syscall.WaitStatus).Signal()
	}
}

// writeSession は, クラッシュした Lyell が残した記録を作る. lock が false なら, 作成中のものにする.
func writeSession(t *testing.T, session string, lock bool, records map[int]string) {
	t.Helper()
	errs := []error{os.Mkdir(session, 0o700)}
	if lock {
		errs = append(errs, os.WriteFile(filepath.Join(session, lockName), nil, 0o600))
	}
	for pid, record := range records {
		errs = append(errs, os.WriteFile(filepath.Join(session, strconv.Itoa(pid)), []byte(record), 0o600))
	}
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
}

// 全てのセッションの全ての記録を処理し, クラッシュした Lyell のセッションでないものには触れない.
func TestStopLeftovers_EverySession(t *testing.T) {
	dir := t.TempDir()
	if err := StopLeftovers(filepath.Join(dir, "missing")); err != nil {
		t.Errorf("記録のディレクトリが無い時の StopLeftovers() = %v", err)
	}
	var stopped, kept []func() syscall.Signal
	records := func(n int, ended *[]func() syscall.Signal) map[int]string {
		m := map[int]string{}
		for range n {
			pid, record, e := sleeper(t)
			m[pid] = record
			*ended = append(*ended, e)
		}
		return m
	}
	writeSession(t, filepath.Join(dir, sessionPrefix+"a"), true, records(2, &stopped))
	writeSession(t, filepath.Join(dir, sessionPrefix+"b"), true, records(2, &stopped))
	writeSession(t, filepath.Join(dir, sessionPrefix+"creating"), false, records(1, &kept))
	writeSession(t, filepath.Join(dir, "other"), true, records(1, &kept))
	if err := StopLeftovers(dir); err != nil {
		t.Fatal(err)
	}
	wantEntries(t, dir, 2)
	for i, ended := range stopped {
		if got := ended(); got != syscall.SIGKILL {
			t.Errorf("記録した %d 番目のプロセスを終わらせたシグナル = %v, want SIGKILL", i, got)
		}
	}
	for i, ended := range kept {
		if got := ended(); got != syscall.SIGTERM {
			t.Errorf("触れないはずの %d 番目のプロセスを終わらせたシグナル = %v, want SIGTERM", i, got)
		}
	}
}

// ロックのファイルを開いてからロックを取るまでの間に, 別の Lyell が後片付けを終えても, エラーにしない.
func TestStopLeftovers_AlreadyStopped(t *testing.T) {
	session := filepath.Join(t.TempDir(), sessionPrefix+"dead")
	writeSession(t, session, true, nil)
	lock, err := os.Open(filepath.Join(session, lockName))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lock.Close() }()
	if err := os.RemoveAll(session); err != nil {
		t.Fatal(err)
	}
	if err := stopLocked(session, lock); err != nil {
		t.Errorf("stopLocked() = %v, want nil", err)
	}
}

// 回収されないプロセスが残っても, 待ち続けない.
func TestStopLeftovers_GivesUpWaiting(t *testing.T) {
	timeout := stopTimeout
	stopTimeout = time.Millisecond
	t.Cleanup(func() { stopTimeout = timeout })
	cmd := exec.Command("/bin/sleep", "60")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = cmd.Process.Kill(), cmd.Wait() })
	id, err := identifyAfterExec(cmd.Process.Pid, "/bin/sleep")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	// 回収するまで, 強制終了したプロセスはゾンビとして残る.
	writeSession(t, filepath.Join(dir, sessionPrefix+"dead"), true, map[int]string{cmd.Process.Pid: id.start + "\n" + id.path})
	if err := StopLeftovers(dir); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	if got := cmd.ProcessState.Sys().(syscall.WaitStatus).Signal(); got != syscall.SIGKILL {
		t.Errorf("プロセスを終わらせたシグナル = %v, want SIGKILL", got)
	}
}

func TestIdentify_DistinguishesProcesses(t *testing.T) {
	first, err := identify(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	if again, err := identify(os.Getpid()); err != nil || again != first {
		t.Errorf("同じプロセスの identify() = %v, %v, want %v", again, err, first)
	}
	// Linux の開始時刻の単位は 10 ms.
	time.Sleep(20 * time.Millisecond)
	p := start(t, "child-wait", nil)
	other, err := identify(readPID(t, p))
	if err != nil || other.path != first.path || other.start == first.start {
		t.Errorf("同じ実行ファイルの別のプロセスの identify() = %v, %v, want パスだけが %v と同じ", other, err, first)
	}
}

func TestLedger_ForgetsEndedChildren(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "children")
	l := NewLedger(dir)
	command := Command{Path: os.Args[0], Args: []string{"child-wait"}, Ledger: l, Unrecorded: func(err error) { t.Error(err) }}
	var children []*Process
	for range 2 {
		p, err := Start(command)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(p.Stop)
		children = append(children, p)
	}
	wantEntries(t, dir, 1)
	wantEntries(t, l.session, 3)
	children[0].Stop()
	wantEntries(t, l.session, 2)
	children[1].Stop()
	wantEntries(t, l.session, 1)
	if err := l.Close(); err != nil {
		t.Error(err)
	}
	wantEntries(t, dir, 0)
}

// collectGarbage は, 今は参照されていないオブジェクトを回収し, そのファイナライザを全て実行させる.
func collectGarbage() {
	for range 2 {
		done := make(chan struct{})
		// 小さすぎるオブジェクトは, 他とまとめて確保され, ファイナライザが実行されないことがある.
		runtime.SetFinalizer(new([64]byte), func(*[64]byte) { close(done) })
		runtime.GC()
		<-done
	}
}

// 子プロセスが動いている間は, 呼び出し側が Ledger を手放してもロックを持ち続ける.
func TestLedger_KeepsLockWhileChildRuns(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "children")
	p, err := Start(Command{Path: os.Args[0], Args: []string{"child-wait"}, Ledger: NewLedger(dir), Unrecorded: func(err error) { t.Error(err) }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Stop)
	pid := readPID(t, p)
	collectGarbage()
	if err := StopLeftovers(dir); err != nil {
		t.Fatal(err)
	}
	wantEntries(t, dir, 1)
	if err := syscall.Kill(pid, 0); err != nil {
		t.Errorf("動いている子プロセスが止められました: %v", err)
	}
}

// 記録できなくても, 子プロセスは使える.
func TestStart_WithoutRecord(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	var unrecorded error
	p, err := Start(Command{Path: os.Args[0], Args: []string{"child-wait"}, Ledger: NewLedger(file), Unrecorded: func(err error) { unrecorded = err }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Stop)
	readPID(t, p)
	if unrecorded == nil {
		t.Error("記録できなかったことが知らされない")
	}
}
