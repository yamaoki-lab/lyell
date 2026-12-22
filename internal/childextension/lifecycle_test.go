package childextension

import (
	"context"
	"errors"
	"log/slog"
	"net/http/httptest"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	pb "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1/childprocessv1alpha1connect"
)

type healthyClient struct {
	childprocessv1alpha1connect.ExtensionServiceClient
}

func (healthyClient) Validate(context.Context, *connect.Request[pb.ValidateRequest]) (*connect.Response[pb.ValidateResponse], error) {
	return connect.NewResponse(&pb.ValidateResponse{}), nil
}

func (healthyClient) ReviewRecords(context.Context, *connect.Request[pb.ReviewRecordsRequest]) (*connect.Response[pb.ReviewRecordsResponse], error) {
	return connect.NewResponse(&pb.ReviewRecordsResponse{}), nil
}

type idleProcess struct {
	Process
	stopped bool
}

func (p *idleProcess) Stop() { p.stopped = true }

func TestIdleAfterReuse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		process := &idleProcess{}
		p := New(Config{IdleTimeout: time.Minute})
		p.current = &child{process: process, client: healthyClient{}, handles: &handles{calls: make(map[string]any)}}
		p.failed()
		if err := p.Validate(t.Context(), extension.ValidateRequest{}); err != nil {
			t.Fatal(err)
		}
		if n := p.failures.Load(); n != 0 {
			t.Errorf("Validate 成功後の失敗回数 = %d", n)
		}
		time.Sleep(30 * time.Second)
		p.failed()
		if err := p.ReviewRecords(t.Context(), extension.ReviewRequest{}); err != nil {
			t.Fatal(err)
		}
		if n := p.failures.Load(); n != 0 {
			t.Errorf("ReviewRecords 成功後の失敗回数 = %d", n)
		}
		// 最初のタイマが発火しても, 再利用後はまだ 30 秒しか経っていない.
		time.Sleep(30 * time.Second)
		synctest.Wait()
		p.turn <- struct{}{}
		if process.stopped || p.current == nil {
			t.Fatal("古いタイマで停止した")
		}
		<-p.turn
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if !process.stopped || p.current != nil {
			t.Fatal("アイドル期間が過ぎても停止しない")
		}
	})
}

func TestCrashWhileIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		process := &idleProcess{}
		p := New(Config{IdleTimeout: time.Minute, RestartDelay: time.Minute})
		c := &child{process: process, handles: &handles{calls: make(map[string]any)}}
		p.current = c
		p.failed()
		_, _, end, err := p.begin(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		end()
		c.broken.Store(true)
		time.Sleep(time.Minute)
		synctest.Wait()
		if process.stopped || p.current != c {
			t.Fatal("アイドル停止でクラッシュの記録が消えた")
		}
		for range 3 {
			_, err := p.running(t.Context())
			wait, ok := errors.AsType[restartWait](err)
			if !ok || wait.Duration != time.Minute || p.failures.Load() != 2 {
				t.Fatalf("起動待ち = %v, 失敗回数 = %d", err, p.failures.Load())
			}
		}
	})
}

// 子プロセスごとに 1 つのタイマを使い回し, 接続が切れたら止める.
func TestIdleTimer_OnePerChild(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		process := &idleProcess{}
		p := New(Config{IdleTimeout: time.Minute})
		c := &child{process: process, client: healthyClient{}, handles: &handles{calls: make(map[string]any)}, disconnected: make(chan struct{})}
		p.current = c
		var timers []*time.Timer
		for range 3 {
			if err := p.Validate(t.Context(), extension.ValidateRequest{}); err != nil {
				t.Fatal(err)
			}
			timers = append(timers, c.idle)
			time.Sleep(30 * time.Second)
		}
		if timers[0] == nil || timers[1] != timers[0] || timers[2] != timers[0] {
			t.Errorf("呼び出しごとのタイマ = %v, want 同じ 1 つ", timers)
		}
		// 接続が切れた後に終わった呼び出しも, タイマを動かさない.
		_, _, end, err := p.begin(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		c.lost()
		if c.idle.Stop() {
			t.Error("接続が切れた後もタイマが動いています")
		}
		end()
		if c.idle.Stop() {
			t.Error("接続が切れた後に終わった呼び出しがタイマを動かしました")
		}
	})
}

// 発火したタイマが p.turn を待つ間に別の呼び出しが終わったら, まだ止めない.
func TestIdleTimer_FiredDuringCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		process := &idleProcess{}
		p := New(Config{IdleTimeout: time.Minute})
		c := &child{process: process, client: healthyClient{}, handles: &handles{calls: make(map[string]any)}}
		p.current = c
		if err := p.Validate(t.Context(), extension.ValidateRequest{}); err != nil {
			t.Fatal(err)
		}
		p.turn <- struct{}{}
		time.Sleep(time.Minute)
		synctest.Wait()
		// p.turn を持っている間に, 呼び出しが始まって終わったことにする.
		c.mu.Lock()
		c.idleSince = time.Now()
		c.mu.Unlock()
		<-p.turn
		synctest.Wait()
		p.turn <- struct{}{}
		if process.stopped || p.current != c {
			t.Error("アイドルになって間もない子プロセスを止めました")
		}
		<-p.turn
	})
}

// openService は, Open に respond で応答する.
type openService struct {
	childprocessv1alpha1connect.UnimplementedExtensionServiceHandler
	respond func(context.Context, *connect.ServerStream[pb.OpenResponse]) error
}

func (s openService) Open(ctx context.Context, _ *connect.Request[pb.OpenRequest], stream *connect.ServerStream[pb.OpenResponse]) error {
	return s.respond(ctx, stream)
}

// signalingProcess は, 止められたことを stopped で知らせる.
type signalingProcess struct {
	Process
	stopped chan struct{}
	once    sync.Once
}

func (p *signalingProcess) Stop() { p.once.Do(func() { close(p.stopped) }) }

// 中身のストリームを返さない Open の後も, 子プロセスはアイドルになり, 止められる.
func TestIdleAfterOpenWithoutStream(t *testing.T) {
	started := make(chan struct{})
	for _, tt := range []struct {
		name    string
		respond func(context.Context, *connect.ServerStream[pb.OpenResponse]) error
		// cancel は, 応答を待つ間に Open を取り消す.
		cancel bool
		// closed は, 子プロセスがリクエストを受け付けない.
		closed bool
	}{
		{name: "失敗を返す", respond: func(_ context.Context, s *connect.ServerStream[pb.OpenResponse]) error {
			return s.Send(&pb.OpenResponse{Part: &pb.OpenResponse_Failure{Failure: &pb.Failure{Message: "失敗"}}})
		}},
		{name: "何も返さずに終わる", respond: func(context.Context, *connect.ServerStream[pb.OpenResponse]) error {
			return connect.NewError(connect.CodeInternal, errors.New("失敗"))
		}},
		{name: "中身が無い", respond: func(_ context.Context, s *connect.ServerStream[pb.OpenResponse]) error {
			return s.Send(&pb.OpenResponse{Part: &pb.OpenResponse_Header{Header: &pb.OpenHeader{}}})
		}},
		{name: "取り消される", cancel: true, respond: func(ctx context.Context, _ *connect.ServerStream[pb.OpenResponse]) error {
			started <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}},
		{name: "受け付けない", closed: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, handler := childprocessv1alpha1connect.NewExtensionServiceHandler(openService{respond: tt.respond})
			server := httptest.NewServer(handler)
			t.Cleanup(server.Close)
			process := &signalingProcess{stopped: make(chan struct{})}
			p := New(Config{IdleTimeout: time.Nanosecond, Logger: slog.New(slog.DiscardHandler)})
			p.current = &child{process: process, client: childprocessv1alpha1connect.NewExtensionServiceClient(server.Client(), server.URL), handles: &handles{calls: make(map[string]any)}}
			if tt.closed {
				server.Close()
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tt.cancel {
				go func() {
					<-started
					cancel()
				}()
			}
			result, err := p.Open(ctx, extension.OpenRequest{})
			if result.Stream != nil {
				t.Fatalf("Open() = %v, %v, want ストリーム無し", result, err)
			}
			select {
			case <-process.stopped:
			case <-time.After(10 * time.Second):
				t.Error("Open の後, 子プロセスがアイドルになりません")
			}
		})
	}
}
