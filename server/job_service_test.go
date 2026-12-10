package server

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"

	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
	"github.com/yamaoki-lab/lyell/internal/jobqueue"
)

func TestJobService(t *testing.T) {
	_, hs, _ := startContentServer(t, nil)
	s := startJobServer(t, 2) // 人が待つジョブ以外が使えるのは 1 コア
	// 組み込む側がタイムアウトを設定していても, WatchJobs は続く.
	timed := httptest.NewUnstartedServer(nil)
	path, handler := newJobServiceHandler(s.jobs)
	if path == "/" {
		t.Fatal("JobService のパスが無い")
	}
	timed.Config.Handler = handler
	timed.Config.ReadTimeout, timed.Config.WriteTimeout = 200*time.Millisecond, 200*time.Millisecond
	timed.Start()
	defer timed.Close()
	c := apiv1alpha1connect.NewJobServiceClient(timed.Client(), timed.URL)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	watch, err := c.WatchJobs(ctx, connect.NewRequest(&apiv1alpha1.WatchJobsRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = watch.Close() }()
	next := func() *apiv1alpha1.WatchJobsResponse {
		t.Helper()
		if !watch.Receive() {
			t.Fatalf("WatchJobs が終わった: %v", watch.Err())
		}
		return watch.Msg()
	}
	if !next().GetRelist() {
		t.Error("WatchJobs の最初の応答が relist でない")
	}
	time.Sleep(300 * time.Millisecond)

	results := make(chan error)
	run := func(ctx context.Context, report func(float64, string)) error {
		report(0.5, "途中")
		select {
		case err := <-results:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	owner := s.jobs.Owner("lyell.test")
	for _, spec := range []jobqueue.Spec{
		{Key: []byte("a"), Text: "始め", Nice: 2, Run: run}, {Key: []byte("b"), Nice: jobqueue.NiceAwaited, Run: run}, {Key: []byte("c"), Cores: math.MaxInt, Run: run},
	} {
		if _, _, err := owner.Submit(spec); err != nil {
			t.Fatal(err)
		}
	}
	// 変更は起きた順に届く. ジョブは同時に進むので, 1 つ目のジョブの変更だけを見る.
	const waiting, running, blocked = apiv1alpha1.JobState_JOB_STATE_WAITING, apiv1alpha1.JobState_JOB_STATE_RUNNING, apiv1alpha1.JobState_JOB_STATE_BLOCKED
	var first *apiv1alpha1.Job
	nextFirst := func(state apiv1alpha1.JobState, text string, progress float64, reason string) {
		t.Helper()
		for {
			j := next().GetJob()
			if first == nil {
				first = j
			}
			if j.GetId() != first.GetId() {
				continue
			}
			if j.GetState() != state || j.GetText() != text || j.GetProgress() != progress || j.GetReason() != reason || j.GetNice() != 2 || j.GetCores() != 1 || j.GetOwner() != "lyell.test" {
				t.Errorf("変更 = %v, want %v, %s, %v, %q", j, state, text, progress, reason)
			}
			return
		}
	}
	nextFirst(waiting, "始め", 0, "")
	nextFirst(running, "始め", 0, "")
	nextFirst(running, "途中", 0.5, "")

	var listed []*apiv1alpha1.Job
	token := ""
	for pages := 1; ; pages++ {
		resp, err := c.ListJobs(ctx, connect.NewRequest(&apiv1alpha1.ListJobsRequest{PageSize: 2, PageToken: token}))
		if err != nil {
			t.Fatal(err)
		}
		listed = append(listed, resp.Msg.GetJobs()...)
		if token = resp.Msg.GetNextPageToken(); token == "" {
			if pages != 2 {
				t.Errorf("ページ数 = %d, want 2", pages)
			}
			break
		}
	}
	if len(listed) != 3 || listed[0].GetId() != first.GetId() || listed[1].GetNice() != jobqueue.NiceAwaited || listed[2].GetCores() != math.MaxInt32 || listed[2].GetState() != waiting || listed[1].GetPosition() >= listed[2].GetPosition() {
		t.Fatalf("ListJobs = %v, want 投入した 3 つ", listed)
	}

	for _, tt := range []struct {
		id   string
		want apiv1alpha1.JobState
	}{{listed[2].GetId(), apiv1alpha1.JobState_JOB_STATE_CANCELED}, {listed[1].GetId(), apiv1alpha1.JobState_JOB_STATE_CANCELING}} {
		if resp, err := c.CancelJob(ctx, connect.NewRequest(&apiv1alpha1.CancelJobRequest{Id: tt.id})); err != nil || resp.Msg.GetJob().GetState() != tt.want {
			t.Errorf("CancelJob() = %v, %v, want %v", resp, err, tt.want)
		}
	}
	results <- &jobqueue.BlockedError{Err: errors.New("ツールが無い")}
	nextFirst(blocked, "途中", 0.5, "ツールが無い")

	_, err = c.CancelJob(ctx, connect.NewRequest(&apiv1alpha1.CancelJobRequest{Id: "absent"}))
	if connect.CodeOf(err) != connect.CodeNotFound {
		t.Errorf("無いジョブの CancelJob() error = %v, want NOT_FOUND", err)
	}
	for _, req := range []*apiv1alpha1.ListJobsRequest{{PageSize: -1}, {PageToken: "!"}, {PageToken: "AA"}} {
		if _, err := c.ListJobs(ctx, connect.NewRequest(req)); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("ListJobs(%v) error = %v, want INVALID_ARGUMENT", req, err)
		}
	}
	// Register も, 同じサービスを登録する.
	if resp, err := apiv1alpha1connect.NewJobServiceClient(hs.Client(), hs.URL).ListJobs(ctx, connect.NewRequest(&apiv1alpha1.ListJobsRequest{})); err != nil || len(resp.Msg.GetJobs()) != 0 {
		t.Errorf("Register したサーバの ListJobs() = %v, %v, want 空", resp, err)
	}
}

// 受け取りが遅れて変更が捨てられると, 一覧を読み直すよう伝える.
func TestJobService_WatchRelistsAfterLoss(t *testing.T) {
	s := startJobServer(t, 0)
	_, handler := newJobServiceHandler(s.jobs)
	hs := httptest.NewServer(handler)
	defer hs.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	watch, err := apiv1alpha1connect.NewJobServiceClient(hs.Client(), hs.URL).WatchJobs(ctx, connect.NewRequest(&apiv1alpha1.WatchJobsRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = watch.Close() }()
	if !watch.Receive() {
		t.Fatal(watch.Err())
	}
	stop := make(chan struct{})
	defer close(stop)
	if _, _, err := s.jobs.Owner("lyell.test").Submit(jobqueue.Spec{Run: func(_ context.Context, report func(float64, string)) error {
		// 読むより速く変更し続ける.
		for {
			select {
			case <-stop:
				return nil
			default:
				report(0, string(make([]byte, 1024)))
			}
		}
	}}); err != nil {
		t.Fatal(err)
	}
	for watch.Receive() {
		if watch.Msg().GetRelist() {
			return
		}
	}
	t.Errorf("relist が届かない: %v", watch.Err())
}

func TestJobService_WatchClosesWatcher(t *testing.T) {
	q := jobqueue.New(jobqueue.Config{})
	defer q.Close()
	_, handler := newJobServiceHandler(q)
	exited := make(chan struct{})
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(exited)
		handler.ServeHTTP(w, r)
	}))
	defer hs.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	c := apiv1alpha1connect.NewJobServiceClient(hs.Client(), hs.URL)
	watch, err := c.WatchJobs(ctx, connect.NewRequest(&apiv1alpha1.WatchJobsRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = watch.Close() }()
	if !watch.Receive() || !watch.Msg().GetRelist() {
		t.Fatalf("WatchJobs の最初の応答 = %v, %v, want relist", watch.Msg(), watch.Err())
	}
	if got := q.WatcherCount(); got != 1 {
		t.Errorf("接続中の watcher = %d, want 1", got)
	}
	cancel()
	select {
	case <-exited:
	case <-time.After(20 * time.Second):
		t.Fatal("キャンセル後も WatchJobs が終わらない")
	}
	if got := q.WatcherCount(); got != 0 {
		t.Errorf("切断後の watcher = %d, want 0", got)
	}
}
