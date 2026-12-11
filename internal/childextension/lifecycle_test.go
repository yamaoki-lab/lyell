package childextension

import (
	"context"
	"errors"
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
