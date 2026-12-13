//go:build !unix

package childproc

import (
	"os"
	"syscall"
)

func connect() (Conns, []*os.File, error) { return Conns{}, nil, ErrUnsupported }

// Inherit は, Start で起動された子プロセス側で, 親との接続を返す.
func Inherit() (Conns, error) { return Conns{}, ErrUnsupported }

func attributes() *syscall.SysProcAttr { return nil }

func lockThread() (unlock func()) { return func() {} }

// EndGroupOnSignal は, この OS では何もしない.
func EndGroupOnSignal() {}

// EndGroup は, この OS では何もしない.
func EndGroup() {}

func killGroup(int) {}
