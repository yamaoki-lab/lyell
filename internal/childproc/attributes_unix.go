//go:build unix && !linux

package childproc

import "syscall"

// attributes は, 子プロセスを独自のプロセスグループに入れる. Lyell が終了した時は, 子プロセスが接続の切断に気付いて終わる.
func attributes() *syscall.SysProcAttr { return &syscall.SysProcAttr{Setpgid: true} }

func lockThread() (unlock func()) { return func() {} }
