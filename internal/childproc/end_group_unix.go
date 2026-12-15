//go:build unix

package childproc

import (
	"os"
	"os/signal"
	"syscall"
)

// EndGroupOnSignal は, このプロセスがプロセスグループのリーダなら, SIGTERM で, グループごと強制終了するようにする. Linux では, Lyell が終了した時にも SIGTERM が届く.
func EndGroupOnSignal() {
	if !leadsGroup() {
		return
	}
	c := make(chan os.Signal, 1)
	signal.Notify(c, syscall.SIGTERM)
	go func() {
		<-c
		EndGroup()
	}()
}

// EndGroup は, このプロセスがプロセスグループのリーダなら, このプロセスも含めてグループごと強制終了する. リーダでなければ, 関係の無いプロセスがグループにいることがあるので, 何もしない.
func EndGroup() {
	if leadsGroup() {
		killGroup(os.Getpid())
	}
}

// コンテナの最初のプロセスの番号は 1 で, kill(-1) は, シグナルを送信可能な全てのプロセスに届く.
func leadsGroup() bool { return os.Getpid() > 1 && syscall.Getpgrp() == os.Getpid() }
