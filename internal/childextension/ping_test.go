package childextension

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	pb "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1/childprocessv1alpha1connect"
	"github.com/yamaoki-lab/lyell/internal/childcontract"
	"github.com/yamaoki-lab/lyell/internal/childproc"
)

// delayedClose は, 呼び出しが失敗した後も接続を閉じ終えていない状態を作る.
type delayedClose struct {
	net.Conn
	release <-chan struct{}
}

func (c delayedClose) Close() error {
	<-c.release
	return c.Conn.Close()
}

type silentConn struct {
	net.Conn
	silent atomic.Bool
}

func (c *silentConn) Write(b []byte) (int, error) {
	if c.silent.Load() {
		return len(b), nil
	}
	return c.Conn.Write(b)
}

type pingService struct {
	childprocessv1alpha1connect.UnimplementedExtensionServiceHandler
	mute *silentConn
}

func (pingService) Handshake(context.Context, *connect.Request[pb.HandshakeRequest]) (*connect.Response[pb.HandshakeResponse], error) {
	return connect.NewResponse(&pb.HandshakeResponse{Contract: childcontract.Version, Extension: "test.child"}), nil
}

func (s pingService) Validate(context.Context, *connect.Request[pb.ValidateRequest]) (*connect.Response[pb.ValidateResponse], error) {
	if s.mute != nil {
		s.mute.silent.Store(true)
	}
	return connect.NewResponse(&pb.ValidateResponse{}), nil
}

type pingProcess struct {
	serve, call net.Conn
	stop        func()
}

func (p pingProcess) Conns() (net.Conn, net.Conn) { return p.serve, p.call }
func (p pingProcess) Stop()                       { p.stop() }

func TestRestartAfterLostPing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		starts := 0
		start := func(context.Context, func(string)) (Process, error) {
			starts++
			serve, client := net.Pipe()
			call, server := net.Pipe()
			service := pingService{}
			if starts == 1 {
				call = delayedClose{call, release}
				service.mute = &silentConn{Conn: server}
				server = service.mute
			}
			_, handler := childprocessv1alpha1connect.NewExtensionServiceHandler(service)
			go childproc.ServeHTTP(server, handler)
			return pingProcess{serve, call, sync.OnceFunc(func() { _ = client.Close(); _ = server.Close() })}, nil
		}
		p := New(Config{Name: "test.child", Logger: slog.Default(), Start: start, StartTimeout: time.Second, IdleTimeout: time.Hour, PingInterval: 20 * time.Millisecond, PingTimeout: 100 * time.Millisecond})
		defer func() { close(release); _ = p.Close() }()
		err := p.Validate(t.Context(), extension.ValidateRequest{})
		unavailable, ok := errors.AsType[*extension.UnavailableError](err)
		if !ok || unavailable.Reason != extension.NotResponding {
			t.Fatalf("最初の Validate = %v", err)
		}
		if err := p.Validate(t.Context(), extension.ValidateRequest{}); err != nil || starts != 2 {
			t.Fatalf("時間切れ直後の Validate = %v, 起動回数 = %d", err, starts)
		}
	})
}
