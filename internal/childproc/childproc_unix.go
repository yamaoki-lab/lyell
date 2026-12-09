//go:build unix

package childproc

import (
	"errors"
	"fmt"
	"net"
	"os"
	"syscall"
)

// 子プロセスから見た接続のファイルディスクリプタ番号. 0 から 2 は標準入出力である.
const (
	childServeFD = 3
	childCallFD  = 4
)

// connect は, 親側の接続と, 子プロセスに childServeFD から順に渡すファイルを返す.
func connect() (Conns, []*os.File, error) {
	call, theirServe, err := socketpair()
	if err != nil {
		return Conns{}, nil, err
	}
	serve, theirCall, err := socketpair()
	if err != nil {
		return Conns{}, nil, errors.Join(err, call.Close(), theirServe.Close())
	}
	return Conns{Serve: serve, Call: call}, []*os.File{theirServe, theirCall}, nil
}

func socketpair() (net.Conn, *os.File, error) {
	// macOS には SOCK_CLOEXEC が無いので, FD_CLOEXEC を設定するまでの間に, 別の goroutine が起動した子プロセスへ漏れないようにする.
	syscall.ForkLock.RLock()
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err == nil {
		syscall.CloseOnExec(fds[0])
		syscall.CloseOnExec(fds[1])
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		return nil, nil, fmt.Errorf("childproc: 接続を作れません: %w", err)
	}
	theirs := os.NewFile(uintptr(fds[1]), "childproc")
	ours, err := fileConn(fds[0])
	if err != nil {
		return nil, nil, errors.Join(err, theirs.Close())
	}
	return ours, theirs, nil
}

func fileConn(fd int) (net.Conn, error) {
	f := os.NewFile(uintptr(fd), "childproc")
	// FileConn はファイルディスクリプタを複製する.
	defer func() { _ = f.Close() }()
	return net.FileConn(f)
}

// Inherit は, Start で起動された子プロセス側で, 親との接続を返す. 1回だけ呼べる.
func Inherit() (Conns, error) {
	// 子プロセスがさらに起動するプロセスには渡さない. fileConn が元の fd を閉じるが,
	// 閉じるまでの間に別の goroutine がプロセスを起動した場合に備える.
	syscall.CloseOnExec(childServeFD)
	syscall.CloseOnExec(childCallFD)
	serve, err := fileConn(childServeFD)
	if err != nil {
		return Conns{}, fmt.Errorf("childproc: 親との接続がありません: %w", err)
	}
	call, err := fileConn(childCallFD)
	if err != nil {
		return Conns{}, errors.Join(fmt.Errorf("childproc: 親との接続がありません: %w", err), serve.Close())
	}
	return Conns{Serve: serve, Call: call}, nil
}

func killGroup(pid int) { _ = syscall.Kill(-pid, syscall.SIGKILL) }
