// Package childproc は, 子プロセスを起動し, 起動した子プロセスだけとつながる接続で通信し, 孫プロセスごと止める.
//
// 待ち受けソケットは作らない. 待ち受けソケットには同じユーザのどのプロセスからも接続できるが, 起動する前に作った接続は, その子プロセスだけとつながる.
// プロセスグループから抜けた孫プロセスは止められない.
package childproc

import (
	"bufio"
	"errors"
	"net"
	"os"
	"os/exec"
	"sync"
	"time"
)

// ErrUnsupported は, この OS ではまだ子プロセスを使えないこと.
var ErrUnsupported = errors.New("childproc: この OS では子プロセスをまだ使えません")

const (
	// maxLine は, 出力の1行として扱う最大のバイト数. 超えた行は分割する.
	maxLine = 4 << 10
	// outputDelay は, 子プロセスが終わった後, グループから抜けた孫プロセスが出力を開いていても, 読み取りを打ち切るまでの時間.
	outputDelay = time.Second
)

// Command は, 起動する実行ファイル.
type Command struct {
	// Path は, 実行ファイルのパス. PATH からは探さない.
	Path string
	Args []string
	// Env は, 子プロセスに渡す環境変数の全て ("名前=値"). Lyell の環境変数は引き継がない.
	Env []string
	// Output は, 標準出力と標準エラー出力の1行ごとに, 1つの goroutine から呼ばれる. nil なら捨てる.
	Output func(line string)
	// Ledger は, 動いている間の子プロセスを記録する. nil なら記録しない.
	Ledger *Ledger
	// Unrecorded は, 子プロセスを記録できなかった時に呼ばれる. 子プロセスはそのまま動かす. nil なら無視する.
	Unrecorded func(error)
}

// Conns は, 親子の間の2本の接続. 双方が同時にサーバとクライアントになれるよう, 向きごとに分ける.
type Conns struct {
	// Serve は, こちらがサーバになる接続.
	Serve net.Conn
	// Call は, こちらがクライアントになる接続.
	Call net.Conn
}

// Close は, 両方の接続を閉じる.
func (c Conns) Close() error { return errors.Join(c.Serve.Close(), c.Call.Close()) }

// Process は, 起動した子プロセス.
type Process struct {
	Conns Conns
	stop  func()
	done  chan struct{}
	err   error
}

// Start は, 子プロセスを, 独自のプロセスグループで, OS の一時ディレクトリを作業ディレクトリとして起動する. 渡すのは, 接続と標準出力と標準エラー出力だけである. ただし, Go 以外のコードが close-on-exec を付けずに開いたファイルは, 子プロセスにも渡ってしまう.
func Start(command Command) (*Process, error) {
	ours, theirs, err := connect()
	if err != nil {
		return nil, err
	}
	defer func() {
		for _, f := range theirs {
			_ = f.Close()
		}
	}()
	output, theirOutput, err := os.Pipe()
	if err != nil {
		return nil, errors.Join(err, ours.Close())
	}
	defer func() { _ = theirOutput.Close() }()

	cmd := &exec.Cmd{
		Path: command.Path, Args: append([]string{command.Path}, command.Args...), Dir: os.TempDir(),
		// nil だと, Lyell の環境変数を引き継ぐ.
		Env: append([]string{}, command.Env...), Stdout: theirOutput, Stderr: theirOutput, ExtraFiles: theirs, SysProcAttr: attributes(),
	}
	p := &Process{Conns: ours, done: make(chan struct{})}
	started := make(chan error)
	go p.run(cmd, output, command, started)
	if err := <-started; err != nil {
		return nil, errors.Join(err, ours.Close(), output.Close())
	}
	return p, nil
}

// run は, 子プロセスを起動し, 終わるまで待つ.
func (p *Process) run(cmd *exec.Cmd, output *os.File, command Command, started chan<- error) {
	// Linux の Pdeathsig は, 起動したスレッドが終わった時に届くので, 子プロセスが終わるまで同じスレッドを維持する.
	defer lockThread()()
	if err := cmd.Start(); err != nil {
		started <- err
		return
	}
	var once sync.Once
	p.stop = func() { once.Do(func() { killGroup(cmd.Process.Pid) }) }
	forget := command.record(cmd.Process.Pid)
	started <- nil
	read := make(chan struct{})
	go func() {
		defer close(read)
		readLines(output, command.Output)
	}()
	p.err = cmd.Wait()
	// 子プロセスが自分で終わっても, 孫プロセスを残さない.
	p.stop()
	forget()
	_ = output.SetReadDeadline(time.Now().Add(outputDelay))
	<-read
	_ = output.Close()
	_ = p.Conns.Close()
	close(p.done)
}

// record は, 子プロセスを Ledger に記録し, 記録を消す関数を返す.
func (c Command) record(pid int) (forget func()) {
	if c.Ledger == nil {
		return func() {}
	}
	forget, err := c.Ledger.add(pid, c.Path)
	if err != nil {
		if c.Unrecorded != nil {
			c.Unrecorded(err)
		}
		return func() {}
	}
	return forget
}

func readLines(output *os.File, line func(string)) {
	r := bufio.NewReaderSize(output, maxLine)
	split := false
	for {
		text, isPrefix, err := r.ReadLine()
		if err != nil {
			return
		}
		// ちょうど maxLine バイトの行では, ReadLine が分割した後に空の続きを返すので, その空の続きは渡さない.
		if split && !isPrefix && len(text) == 0 {
			split = false
			continue
		}
		split = isPrefix
		if line != nil {
			line(string(text))
		}
	}
}

// Stop は, 子プロセスとそのグループを強制終了し, 終わるまで待つ.
func (p *Process) Stop() {
	p.stop()
	<-p.done
}

// Done は, 子プロセスが終わり, グループを止めて接続を閉じた後に閉じられるチャネルを返す.
func (p *Process) Done() <-chan struct{} { return p.done }

// Err は, Done が閉じた後に, 子プロセスの終了状態を返す. 終了コードが 0 なら nil.
func (p *Process) Err() error { return p.err }
