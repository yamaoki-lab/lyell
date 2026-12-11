package rendition_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/extension/rendition"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
)

func TestOpen_ReopensWhileCanceling(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	finish := sync.OnceFunc(func() { close(release) })
	var ran atomic.Bool
	f := start(t, rendition.App{
		SameJob: func(_ rendition.Box, job extension.Job) bool {
			// 開き直した側がキャンセル中のジョブを見てから, 最初の Make を終わらせる.
			if job.State != extension.JobCanceling {
				t.Errorf("開き直した時の状態 = %v, want JobCanceling", job.State)
			}
			finish()
			return true
		},
		Make: func(ctx context.Context, req rendition.MakeRequest) (string, error) {
			if !ran.Swap(true) {
				close(started)
				select {
				case <-ctx.Done():
					<-release
					return "", ctx.Err()
				case <-release:
					return "", context.Canceled
				}
			}
			return makeJoined(ctx, req)
		},
	})
	defer finish()
	box := f.box(f.asset("a").GetId())
	first := f.openAsync(box)
	receive(t, started)
	jobs := apiv1alpha1connect.NewJobServiceClient(f.hs.Client(), f.hs.URL)
	list, err := jobs.ListJobs(t.Context(), connect.NewRequest(&apiv1alpha1.ListJobsRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	if len(list.Msg.GetJobs()) != 1 {
		t.Fatalf("ジョブの一覧 = %v, want 1 件", list.Msg)
	}
	if _, err := jobs.CancelJob(t.Context(), connect.NewRequest(&apiv1alpha1.CancelJobRequest{Id: list.Msg.GetJobs()[0].GetId()})); err != nil {
		t.Fatal(err)
	}
	if got := receive(t, f.openAsync(box)); got != "a" || f.made.Load() != 2 {
		t.Errorf("開き直した Open の応答 = %s, Make の回数 = %d, want a, 2", got, f.made.Load())
	}
	if got := receive(t, first); got == "a" {
		t.Error("キャンセルされたジョブを待つ Open が成功した")
	}
}
