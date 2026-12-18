package childextension

import (
	"context"
	"errors"
	"io"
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

type startupService struct {
	childprocessv1alpha1connect.UnimplementedExtensionServiceHandler
	release   <-chan struct{}
	writes    *atomic.Int32
	handshake func(context.Context) *pb.HandshakeResponse
}

func (s startupService) Handshake(ctx context.Context, _ *connect.Request[pb.HandshakeRequest]) (*connect.Response[pb.HandshakeResponse], error) {
	return connect.NewResponse(s.handshake(ctx)), nil
}

func (startupService) Validate(context.Context, *connect.Request[pb.ValidateRequest]) (*connect.Response[pb.ValidateResponse], error) {
	return connect.NewResponse(&pb.ValidateResponse{}), nil
}

type startupProcess struct {
	serve, call net.Conn
	stop        func()
}

func (p startupProcess) Conns() (net.Conn, net.Conn) { return p.serve, p.call }
func (p startupProcess) Stop()                       { p.stop() }

func startupProxy(t *testing.T, timeout time.Duration, s startupService) (*Proxy, *atomic.Int32, *atomic.Int32) {
	t.Helper()
	var starts, stops atomic.Int32
	p := New(Config{Name: "test.child", Logger: slog.Default(), StartTimeout: timeout, IdleTimeout: time.Hour, Start: func(context.Context, func(string)) (Process, error) {
		starts.Add(1)
		serve, client := net.Pipe()
		call, server := net.Pipe()
		if s.writes != nil {
			server = countedConn{server, s.writes}
		}
		_, handler := childprocessv1alpha1connect.NewExtensionServiceHandler(s)
		go childproc.ServeHTTP(server, handler)
		stop := sync.OnceFunc(func() {
			stops.Add(1)
			_ = client.Close()
			_ = server.Close()
		})
		t.Cleanup(stop)
		return startupProcess{serve, call, stop}, nil
	}})
	t.Cleanup(func() { _ = p.Close() })
	return p, &starts, &stops
}

func TestStartupFailure(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply *pb.HandshakeResponse
	}{
		{"name", &pb.HandshakeResponse{Extension: "other", Contract: childcontract.Version}},
		{"contract", &pb.HandshakeResponse{Extension: "test.child", Contract: childcontract.Version + 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, _, stops := startupProxy(t, 10*time.Second, startupService{handshake: func(context.Context) *pb.HandshakeResponse {
				return tc.reply
			}})
			err := p.Validate(t.Context(), extension.ValidateRequest{})
			unavailable, ok := errors.AsType[*extension.UnavailableError](err)
			if !ok || unavailable.Reason != extension.NotResponding || stops.Load() != 1 {
				t.Fatalf("Validate = %v, 停止回数 = %d", err, stops.Load())
			}
		})
	}
}

func TestStartupShared(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		first, cancel := context.WithCancel(t.Context())
		defer cancel()

		p, starts, _ := startupProxy(t, 10*time.Second, startupService{handshake: func(context.Context) *pb.HandshakeResponse {
			return &pb.HandshakeResponse{Extension: "test.child", Contract: childcontract.Version}
		}})
		var startupCtx context.Context
		start := p.cfg.Start
		p.cfg.Start = func(ctx context.Context, output func(string)) (Process, error) {
			proc, err := start(ctx, output)
			if starts.Load() == 1 {
				startupCtx = ctx
				close(entered)
				<-release
			}
			return proc, err
		}
		call := func(ctx context.Context) <-chan error {
			done := make(chan error, 1)
			go func() { done <- p.Validate(ctx, extension.ValidateRequest{}) }()
			return done
		}
		a := call(first)
		select {
		case <-entered:
		case err := <-a:
			t.Fatalf("Handshake の前に終了: %v", err)
		}
		b := call(t.Context())
		synctest.Wait()
		cancel()
		if err := startupCtx.Err(); err != nil {
			t.Errorf("最初の呼び出しをキャンセルした後の起動 context = %v, want nil", err)
		}
		close(release)
		if err := <-a; err != context.Canceled {
			t.Errorf("最初の Validate = %v", err)
		}
		if err := <-b; err != nil || starts.Load() != 1 {
			t.Fatalf("次の Validate = %v, 起動回数 = %d", err, starts.Load())
		}
	})
}

func TestStartupTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		p, _, stops := startupProxy(t, time.Second, startupService{handshake: func(ctx context.Context) *pb.HandshakeResponse {
			close(entered)
			<-ctx.Done()
			return &pb.HandshakeResponse{}
		}})
		startChild := p.cfg.Start
		p.cfg.Start = func(ctx context.Context, output func(string)) (Process, error) {
			time.Sleep(500 * time.Millisecond)
			return startChild(ctx, output)
		}
		start := time.Now()
		err := p.Validate(t.Context(), extension.ValidateRequest{})
		select {
		case <-entered:
		default:
			t.Fatal("Handshake に届かなかった")
		}
		unavailable, ok := errors.AsType[*extension.UnavailableError](err)
		if !ok || unavailable.Reason != extension.NotResponding || stops.Load() != 1 || time.Since(start) != time.Second {
			t.Fatalf("Validate = %v, 停止回数 = %d, 経過 = %v", err, stops.Load(), time.Since(start))
		}
	})
}

func TestStartupTimeoutCancelsStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := New(Config{StartTimeout: time.Second, Start: func(ctx context.Context, _ func(string)) (Process, error) {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(2 * time.Second):
				return nil, errors.New("Start の context が終了しませんでした")
			}
		}})
		began := time.Now()
		_, _, _, err := p.begin(t.Context(), nil)
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(began) != time.Second {
			t.Errorf("起動の error = %v, 経過 = %v, want DeadlineExceeded, 1 秒", err, time.Since(began))
		}
	})
}

func TestStartupCloseCancelsStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, done := make(chan struct{}), make(chan error, 1)
		p := New(Config{StartTimeout: time.Minute, Start: func(ctx context.Context, _ func(string)) (Process, error) {
			close(entered)
			<-ctx.Done()
			time.Sleep(time.Second)
			return nil, ctx.Err()
		}})
		go func() {
			_, _, _, err := p.begin(t.Context(), nil)
			done <- err
		}()
		<-entered
		began := time.Now()
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		elapsed := time.Since(began)
		if err := <-done; !errors.Is(err, context.Canceled) || elapsed != time.Second {
			t.Errorf("起動の error = %v, Close の経過 = %v, want Canceled, 1 秒", err, elapsed)
		}
	})
}

func TestStartupTimeoutStopsLateProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stopped := false
		p := New(Config{StartTimeout: time.Second, Start: func(ctx context.Context, _ func(string)) (Process, error) {
			<-ctx.Done()
			return startupProcess{stop: func() { stopped = true }}, nil
		}})
		_, _, _, err := p.begin(t.Context(), nil)
		if !errors.Is(err, context.DeadlineExceeded) || !stopped {
			t.Errorf("起動の error = %v, 子プロセスの停止 = %t, want DeadlineExceeded, true", err, stopped)
		}
	})
}

// Start がエラーと一緒に返した値は, 使えるものとは限らないので, 触らない.
func TestStartupErrorIgnoresProcess(t *testing.T) {
	want := errors.New("起動の失敗")
	p := New(Config{StartTimeout: time.Minute, Start: func(context.Context, func(string)) (Process, error) {
		return (*startupProcess)(nil), want
	}})
	if _, _, _, err := p.begin(t.Context(), nil); !errors.Is(err, want) {
		t.Errorf("起動の error = %v, want %v", err, want)
	}
}

func TestWatchedConn(t *testing.T) {
	for _, op := range []string{"Read", "Close"} {
		t.Run(op, func(t *testing.T) {
			local, remote := net.Pipe()
			defer func() { _ = local.Close(); _ = remote.Close() }()
			notified := false
			c := &watchedConn{Conn: local, closed: func() { notified = true }}
			if op == "Read" {
				_ = remote.Close()
				if _, err := c.Read(make([]byte, 1)); err == nil {
					t.Fatal("切断後に Read が成功した")
				}
			} else if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			if !notified {
				t.Fatalf("%s で切断の通知が無い", op)
			}
		})
	}
}

type countedConn struct {
	net.Conn
	writes *atomic.Int32
}

func (c countedConn) Write(data []byte) (int, error) {
	c.writes.Add(1)
	return c.Conn.Write(data)
}

func (s startupService) Open(ctx context.Context, _ *connect.Request[pb.OpenRequest], stream *connect.ServerStream[pb.OpenResponse]) error {
	if err := stream.Send(&pb.OpenResponse{Part: &pb.OpenResponse_Header{Header: &pb.OpenHeader{HasStream: true}}}); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.release:
		return stream.Send(&pb.OpenResponse{Part: &pb.OpenResponse_Data{Data: []byte("body")}})
	}
}

func TestPingWhileReading(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var writes atomic.Int32
		p, _, stops := startupProxy(t, time.Second, startupService{release: release, writes: &writes, handshake: func(context.Context) *pb.HandshakeResponse {
			return &pb.HandshakeResponse{Contract: childcontract.Version, Extension: "test.child"}
		}})
		p.cfg.PingInterval = 20 * time.Millisecond
		p.cfg.PingTimeout = 100 * time.Millisecond
		result, err := p.Open(t.Context(), extension.OpenRequest{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = result.Stream.Close() }()
		done := make(chan error, 1)
		go func() {
			data, err := io.ReadAll(result.Stream)
			if err == nil && string(data) != "body" {
				err = errors.New("応答の中身が届かなかった")
			}
			done <- err
		}()
		synctest.Wait()
		// ヘッダを受信してから本文の送信を許すまでは, ping の応答だけが届く.
		before := writes.Load()
		time.Sleep(time.Second)
		synctest.Wait()
		if writes.Load() == before || stops.Load() != 0 {
			t.Errorf("待機中の送信回数 = %d, 停止回数 = %d", writes.Load()-before, stops.Load())
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

func TestStartupNotAfterClose(t *testing.T) {
	var starts atomic.Int32
	p := New(Config{StartTimeout: time.Minute, Start: func(context.Context, func(string)) (Process, error) {
		starts.Add(1)
		return nil, errors.New("起動に失敗しました")
	}})
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := p.begin(t.Context(), nil); err == nil {
		t.Error("閉じた後の呼び出しが成功しました")
	}
	if n := starts.Load(); n != 0 {
		t.Errorf("閉じた後に Start を呼んだ回数が %d でした. 期待値は 0 です", n)
	}
}
