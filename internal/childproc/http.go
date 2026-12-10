package childproc

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// maxStreams は, 1 本の接続で同時に運ぶ呼び出しの上限. 接続は 1 本しか無いので, 超えた呼び出しは待つ.
const maxStreams = 1 << 16

func protocols() *http.Protocols {
	p := &http.Protocols{}
	p.SetUnencryptedHTTP2(true)
	return p
}

// NewClient は, conn だけを使う HTTP/2 のクライアントを返す. 相手が pingInterval の間何も送らなければ ping を送り, pingTimeout 以内に応答が無ければ接続を閉じる. 閉じた接続は作り直さない. pingInterval が 0 なら ping を送らない.
func NewClient(conn net.Conn, pingInterval, pingTimeout time.Duration) *http.Client {
	var used atomic.Bool
	return &http.Client{Transport: &http.Transport{
		Protocols: protocols(),
		HTTP2:     &http.HTTP2Config{StrictMaxConcurrentRequests: true, SendPingTimeout: pingInterval, PingTimeout: pingTimeout},
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			if used.Swap(true) {
				return nil, errors.New("childproc: 子プロセスとの接続は閉じています")
			}
			return conn, nil
		},
	}}
}

// ServeHTTP は, conn だけで handler を提供し, conn が閉じると戻る.
func ServeHTTP(conn net.Conn, handler http.Handler) {
	l := &listener{conn: make(chan net.Conn, 1), closed: make(chan struct{}), addr: conn.LocalAddr()}
	l.conn <- conn
	s := &http.Server{
		Handler: handler, Protocols: protocols(), HTTP2: &http.HTTP2Config{MaxConcurrentStreams: maxStreams},
		ReadHeaderTimeout: 0, //nolint:gosec // 相手は起動した子プロセスか親だけで, 接続は終わるまで使い続ける.
		ConnState: func(_ net.Conn, state http.ConnState) {
			if state == http.StateClosed {
				_ = l.Close()
			}
		},
	}
	_ = s.Serve(l)
}

// listener は, 1 本の接続だけを返す net.Listener.
type listener struct {
	conn   chan net.Conn
	once   sync.Once
	closed chan struct{}
	addr   net.Addr
}

func (l *listener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conn:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *listener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *listener) Addr() net.Addr { return l.addr }
