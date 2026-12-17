package server

import (
	"context"
	"log/slog"
	"net"
	"time"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/internal/childextension"
	"github.com/yamaoki-lab/lyell/internal/childproc"
)

const (
	childStartTimeout = 10 * time.Second
	childPingInterval = 15 * time.Second
	childPingTimeout  = 15 * time.Second
	childIdleTimeout  = time.Minute
	// 2 回目の失敗から 1, 2, 4 秒と待つ.
	childRestartDelay = time.Second
)

// ChildExtension は, 子プロセスで実行する拡張機能. 必要になった時に起動し, しばらく使われなければ止める. 失敗が続くと, 次に起動するまでの時間を延ばし, その間はすぐに UNAVAILABLE を返す. Go で書く子プロセスは, パッケージ extension/child を使う.
type ChildExtension struct {
	Name string
	// SubscribeRecorded は, Subscriber を実装する子プロセスを revision の記録時に起動する.
	SubscribeRecorded bool
	// Path は, 実行ファイルのパス. PATH からは探さない.
	Path string
	Args []string
	// Env は, 子プロセスに渡す環境変数の全て ("名前=値"). このプロセスの環境変数は引き継がない.
	Env []string
	// Start が nil でなければ, Path を起動する代わりに呼ぶ. OS の仕組み (macOS の XPC 等) で子プロセスに接続するプロダクトが使う. この子プロセスは, Lyell が落ちた後に Open が止める対象にならない. output は, 子プロセスの出力の 1 行ごとに呼ぶ.
	// ctx の期限は Handshake まで含めた起動全体にかかり, Lyell を閉じる時にもキャンセルされる. ctx が終了したら戻ること.
	// ctx は起動の処理が終わるとキャンセルされる. 子プロセスの寿命には使わず, exec.CommandContext にそのまま渡さないこと.
	Start func(ctx context.Context, output func(line string)) (ChildProcess, error)
}

// ChildProcess は, ChildExtension の Start が返す子プロセス.
type ChildProcess interface {
	// Conns は, Lyell がサーバになる接続と, クライアントになる接続を返す. 子プロセスが終わると, 読み取りがエラーになる必要がある.
	Conns() (serve, call net.Conn)
	// Stop は, 子プロセスを止め, 終わるまで待つ. 何度呼んでもよい.
	Stop()
}

type ownedProcess struct{ *childproc.Process }

func (p ownedProcess) Conns() (serve, call net.Conn) {
	return p.Process.Conns.Serve, p.Process.Conns.Call
}

func childExtensions(declared []ChildExtension, ledger *childproc.Ledger, log *slog.Logger) ([]*childextension.Proxy, []extension.Registration) {
	var proxies []*childextension.Proxy
	var registrations []extension.Registration
	for _, d := range declared {
		cfg := childConfig(d, log)
		cfg.Start = func(ctx context.Context, output func(string)) (childextension.Process, error) {
			return startChild(ctx, d, ledger, log, output)
		}
		proxy := childextension.New(cfg)
		proxies = append(proxies, proxy)
		registrations = append(registrations, extension.Registration{Name: d.Name, Extension: proxy})
	}
	return proxies, registrations
}

func childConfig(d ChildExtension, log *slog.Logger) childextension.Config {
	return childextension.Config{
		Name: d.Name, Logger: log, SubscribeRecorded: d.SubscribeRecorded, StartTimeout: childStartTimeout, PingInterval: childPingInterval, PingTimeout: childPingTimeout,
		IdleTimeout: childIdleTimeout, RestartDelay: childRestartDelay,
	}
}

func startChild(ctx context.Context, d ChildExtension, ledger *childproc.Ledger, log *slog.Logger, output func(string)) (childextension.Process, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if d.Start != nil {
		return d.Start(ctx, output)
	}
	p, err := childproc.Start(childproc.Command{
		Path: d.Path, Args: d.Args, Env: d.Env, Output: output, Ledger: ledger,
		Unrecorded: func(err error) {
			log.Warn("子プロセスを記録できなかった. Lyell が落ちると, この子プロセスが残ることがある", "extension", d.Name, "err", err)
		},
	})
	if err != nil {
		return nil, err
	}
	return ownedProcess{p}, nil
}
