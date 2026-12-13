package childproc

import (
	"bytes"
	"errors"
	"fmt"

	"golang.org/x/sys/unix"
)

// identify は, プロセス pid の実行ファイルのパスと開始時刻を返す.
func identify(pid int) (identity, error) {
	info, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		return identity{}, err
	}
	// 引数の数 (4 バイト) の後に, 実行ファイルのパスと NUL が続く.
	args, err := unix.SysctlRaw("kern.procargs2", pid)
	if err != nil {
		return identity{}, err
	}
	if len(args) < 4 {
		return identity{}, errors.New("kern.procargs2 の形式が不明です")
	}
	path, _, found := bytes.Cut(args[4:], []byte{0})
	if !found || len(path) == 0 {
		return identity{}, errors.New("kern.procargs2 に実行ファイルのパスがありません")
	}
	start := info.Proc.P_starttime
	return identity{path: string(path), start: fmt.Sprintf("%d.%06d", start.Sec, start.Usec)}, nil
}
