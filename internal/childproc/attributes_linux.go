package childproc

import (
	"runtime"
	"syscall"
)

// attributes は, 子プロセスを独自のプロセスグループに入れ, Lyell が終了したら子プロセスも止める.
func attributes() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
}

func lockThread() (unlock func()) {
	runtime.LockOSThread()
	return runtime.UnlockOSThread
}
