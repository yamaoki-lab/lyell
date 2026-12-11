package childextension

import (
	"context"
	"errors"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	pb "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1/childprocessv1alpha1connect"
	"github.com/yamaoki-lab/lyell/internal/jobqueue"
)

func TestRunJobRestartWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := New(Config{RestartDelay: time.Minute})
		p.failed()
		p.failed()
		q := jobqueue.New(jobqueue.Config{})
		defer q.Close()
		owner := q.Owner("test.child")
		key := []byte("work")
		var attempts atomic.Int32
		// 再試行を使う前と使い切った後の両方で, 起動待ちに入る.
		run := func(ctx context.Context, _ func(float64, string)) error {
			switch attempts.Add(1) {
			case 1, 4:
				return p.RunJob(ctx, extension.JobRequest{})
			case 2, 3:
				p.failed()
				return &jobqueue.RetryAfter{Interrupted: errors.New("crash")}
			default:
				return nil
			}
		}
		if _, _, err := owner.Submit(jobqueue.Spec{Key: key, Run: run}); err != nil {
			t.Fatal(err)
		}
		for _, step := range []struct {
			attempts int32
			delay    time.Duration
		}{{1, time.Minute}, {4, 4 * time.Minute}} {
			synctest.Wait()
			j, err := owner.Find(key)
			if err != nil || j.State != jobqueue.StateWaiting || attempts.Load() != step.attempts {
				t.Fatalf("Job = %+v, %v, 試行回数 = %d, want 待機中, %d", j, err, attempts.Load(), step.attempts)
			}
			time.Sleep(step.delay)
		}
		synctest.Wait()
		if j, err := owner.Find(key); err != nil || j.State != jobqueue.StateDone || attempts.Load() != 5 {
			t.Fatalf("Job = %+v, %v, 試行回数 = %d, want 完了, 5", j, err, attempts.Load())
		}
	})
}

type successfulWorker struct{}

func (successfulWorker) RunJob(_ context.Context, _ *connect.Request[pb.RunJobRequest], stream *connect.ServerStream[pb.RunJobResponse]) error {
	return stream.Send(&pb.RunJobResponse{Update: &pb.RunJobResponse_Result{Result: &pb.JobResult{}}})
}

func TestRunJobCrashCount(t *testing.T) {
	p := New(Config{RestartDelay: time.Minute, IdleTimeout: time.Hour})
	p.failed()
	c := &child{}
	c.broken.Store(true)
	p.current = c
	if _, err := p.running(t.Context()); !errors.As(err, new(restartWait)) {
		t.Fatalf("running = %v, want 起動待ち", err)
	}
	p.crashDelay(t.Context(), c)
	if got := p.failures.Load(); got != 2 {
		t.Fatalf("同じクラッシュを検出した後の失敗回数 = %d, want 2", got)
	}

	_, handler := childprocessv1alpha1connect.NewWorkerServiceHandler(successfulWorker{})
	server := httptest.NewServer(handler)
	defer server.Close()
	h := &handles{calls: make(map[string]any)}
	h.worker.Store(true)
	p.current = &child{handles: h, worker: childprocessv1alpha1connect.NewWorkerServiceClient(server.Client(), server.URL)}
	if err := p.RunJob(t.Context(), extension.JobRequest{}); err != nil {
		t.Fatal(err)
	}
	if got := p.failures.Load(); got != 0 {
		t.Errorf("成功後の失敗回数 = %d, want 0", got)
	}
}
