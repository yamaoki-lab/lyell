package childproc

import (
	"runtime"
	"syscall"
)

// attributes は, 子プロセスを新しいプロセスグループに入れ, Lyell が終了したら SIGTERM を送る.
// SIGKILL だと, 子プロセスは, 起動した孫プロセスを止める前に終わってしまう. SIGTERM は, 子プロセスがシグナルを処理していなければそのまま終わらせる.
func attributes() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGTERM}
}

func lockThread() (unlock func()) {
	runtime.LockOSThread()
	return runtime.UnlockOSThread
}
