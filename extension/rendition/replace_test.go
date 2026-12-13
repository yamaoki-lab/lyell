package rendition_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/extension/rendition"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
)

// waitingJob は, 待機中のジョブの ID を返す. なければ空を返す.
func (f fixture) waitingJob() string {
	f.t.Helper()
	jobs := apiv1alpha1connect.NewJobServiceClient(f.hs.Client(), f.hs.URL)
	list, err := jobs.ListJobs(f.t.Context(), connect.NewRequest(&apiv1alpha1.ListJobsRequest{}))
	if err != nil {
		f.t.Fatal(err)
	}
	for _, job := range list.Msg.GetJobs() {
		if job.GetState() == apiv1alpha1.JobState_JOB_STATE_WAITING {
			return job.GetId()
		}
	}
	return ""
}

// waitUntil は, done が true を返すまで待つ.
func waitUntil(t *testing.T, what string, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !done(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("10 秒待っても, %s", what)
		}
	}
}

// 待機中のジョブは, キャンセルすると直ちに終わる. 終わったジョブを待たずに投入し直す必要がある.
func TestOpen_ReplacesWaitingJob(t *testing.T) {
	started, release := make(chan struct{}, 1), make(chan struct{})
	blocker := make(chan string, 1) // コアを占有するボックスの ID
	f := start(t, rendition.App{
		SameJob: func(_ rendition.Box, job extension.Job) bool {
			if job.State != extension.JobWaiting {
				t.Errorf("置き換えるジョブの状態 = %v, want JobWaiting", job.State)
			}
			return false
		},
		Make: func(ctx context.Context, req rendition.MakeRequest) (string, error) {
			select {
			case id := <-blocker:
				if id != req.Revision.GetItemId() {
					t.Errorf("先に始まったボックス = %s, want %s", req.Revision.GetItemId(), id)
				}
				started <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
					return "", ctx.Err()
				}
			default:
			}
			return makeJoined(ctx, req)
		},
	})
	first := f.box(f.asset("a").GetId())
	blocker <- first
	blocked := f.openAsync(first)
	receive(t, started)

	box := f.box(f.asset("b").GetId())
	replaced := f.openAsync(box)
	var old string
	waitUntil(t, "ジョブが待機中にならない", func() bool { old = f.waitingJob(); return old != "" })
	reopened := f.openAsync(box)
	// コアを空けるのは, ジョブが置き換わった後. 先に空けると, 古いジョブが始まることがある.
	waitUntil(t, "待機中のジョブが置き換わらない", func() bool {
		id := f.waitingJob()
		return id != "" && id != old || len(reopened) > 0
	})
	close(release)
	if got := receive(t, reopened); got != "b" {
		t.Errorf("待機中のジョブを置き換えた Open の応答 = %s, want b", got)
	}
	if got := receive(t, blocked); got != "a" {
		t.Errorf("コアを占有していた Open の応答 = %s, want a", got)
	}
	// 置き換える前から待っていた Open は, 待ち始めた時期によって, キャンセルか新しい出力を受け取る.
	receive(t, replaced)
}

func TestOpen_ReplacesBlockedJob(t *testing.T) {
	results := []error{&extension.UnavailableError{Reason: extension.EnvironmentUnmet, Message: "ツールがありません"}, nil}
	f := start(t, rendition.App{
		SameJob: func(_ rendition.Box, job extension.Job) bool {
			if job.State != extension.JobBlocked {
				t.Errorf("置き換えるジョブの状態 = %v, want JobBlocked", job.State)
			}
			return false
		},
		Make: func(ctx context.Context, req rendition.MakeRequest) (string, error) {
			err := results[0]
			if results = results[1:]; err != nil {
				return "", err
			}
			return makeJoined(ctx, req)
		},
	})
	box := f.box(f.asset("a").GetId())
	f.wantOpen("ツールがない", box, 400, "ツールがありません", 1)
	f.wantOpen("違う処理のジョブが実行できない", box, 200, "a", 2)
}

// replacingHandle は, state のジョブがあり, それが終わるのを待っている間に Open の context が終了する場合を作る.
type replacingHandle struct {
	outputHandle
	state     extension.JobState
	cancelErr error
	interrupt context.CancelFunc
	submitted bool
}

func (h *replacingHandle) Job([]byte) (extension.Job, error) {
	return extension.Job{State: h.state}, nil
}

func (h *replacingHandle) CancelJob([]byte) (extension.Job, error) {
	return extension.Job{State: extension.JobCanceling}, h.cancelErr
}

func (h *replacingHandle) WaitJob(ctx context.Context, _ []byte) (extension.Job, error) {
	h.interrupt()
	<-ctx.Done()
	return extension.Job{}, ctx.Err()
}

func (h *replacingHandle) SubmitJob(context.Context, extension.JobSpec) (extension.Job, error) {
	h.submitted = true
	return extension.Job{}, errors.New("投入し直した")
}

func TestOpen_ReplaceErrors(t *testing.T) {
	failed := errors.New("キャンセルできない")
	for _, tt := range []struct {
		name string
		h    *replacingHandle
		want error
	}{
		{"キャンセルの失敗", &replacingHandle{state: extension.JobRunning, cancelErr: failed}, failed},
		{"置き換えるジョブの終了待ち", &replacingHandle{state: extension.JobRunning}, context.Canceled},
		{"キャンセル中のジョブの終了待ち", &replacingHandle{state: extension.JobCanceling}, context.Canceled},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ext := register(t, rendition.App{
				Name: name, Key: joinKey, Make: makeJoined,
				SameJob: func(_ rendition.Box, job extension.Job) bool { return job.State == extension.JobCanceling },
			})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			tt.h.interrupt = cancel
			tt.h.box = &apiv1alpha1.Revision{Id: "rev", ItemId: "box"}
			_, err := ext.Open(ctx, extension.OpenRequest{Revision: tt.h.box, Handle: tt.h})
			if !errors.Is(err, tt.want) || tt.h.submitted {
				t.Errorf("Open() error = %v, 投入し直したか = %t, want %v, false", err, tt.h.submitted, tt.want)
			}
		})
	}
}
