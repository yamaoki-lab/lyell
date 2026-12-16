//go:build unix

package child_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	pb "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
	"github.com/yamaoki-lab/lyell/internal/childproc"
	"github.com/yamaoki-lab/lyell/server"
)

type jobExtension struct{ testExtension }

var openHandle = make(chan extension.JobHandle, 1)

const unrelatedRevision = "0190a0b0-c0d0-7000-8000-000000000001"

func (jobExtension) Open(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
	key := req.Revision.GetContent().GetExtensionData()
	switch string(key) {
	case "fail":
		openHandle <- req.Handle
		h := req.Handle
		if _, err := h.Job(key); !errors.Is(err, extension.ErrNoJob) {
			return extension.OpenResult{}, fmt.Errorf("投入前の Job: %v", err)
		}
		if _, err := h.SubmitJob(ctx, extension.JobSpec{Key: key, RevisionID: req.Revision.GetId(), Nice: 3, Cores: 2}); err != nil {
			return extension.OpenResult{}, err
		}
		if _, err := h.WaitJob(ctx, key); err != nil {
			return extension.OpenResult{}, err
		}
		j, err := h.Job(key)
		if err != nil || string(j.Key) != "fail" || j.State != extension.JobFailed || j.Nice != 3 || j.Cores != 2 || j.Progress != .5 || j.Text != "half" || j.Err == nil || j.Err.Error() != "worker failed" {
			return extension.OpenResult{}, fmt.Errorf("失敗後の Job: %+v, %v", j, err)
		}
		return text("checked")
	case "stop":
		os.Exit(1)
	case "controls":
		if err := checkJobControls(ctx, req); err != nil {
			return extension.OpenResult{}, err
		}
		return text("controls passed")
	}
	spec := extension.JobSpec{Key: key, RevisionID: unrelatedRevision, Nice: extension.JobIdle}
	if _, err := req.Handle.SubmitJob(ctx, spec); !errors.Is(err, extension.ErrOutOfScope) {
		return extension.OpenResult{}, fmt.Errorf("対象範囲外の revision のジョブを投入: %v", err)
	}
	spec.RevisionID = req.Revision.GetId()
	if _, err := req.Handle.SubmitJob(ctx, spec); err != nil {
		return extension.OpenResult{}, err
	}
	return text("queued")
}

func checkJobControls(ctx context.Context, req extension.OpenRequest) error {
	h := req.Handle
	key := []byte("controls")
	job, err := h.SubmitJob(ctx, extension.JobSpec{Key: key, RevisionID: req.Revision.GetId(), Nice: math.MaxInt, Cores: math.MaxInt})
	if err != nil || job.Nice != 19 || job.Cores != math.MaxInt32 {
		return fmt.Errorf("SubmitJob: %+v, %v", job, err)
	}
	if got, err := h.Job(key); err != nil || got.State != extension.JobWaiting || got.Nice != 19 {
		return fmt.Errorf("Job: %+v, %v", got, err)
	}
	if got, err := h.SetJobNice(key, extension.JobIdle); err != nil || got.Nice != extension.JobIdle {
		return fmt.Errorf("SetJobNice: %+v, %v", got, err)
	}
	if got, err := h.CancelJob(key); err != nil || got.State != extension.JobCanceled {
		return fmt.Errorf("CancelJob: %+v, %v", got, err)
	}
	if got, err := h.WaitJob(ctx, key); err != nil || got.State != extension.JobCanceled {
		return fmt.Errorf("WaitJob: %+v, %v", got, err)
	}
	if _, err := h.RetryJob(key); err == nil {
		return errors.New("キャンセルされたジョブを RetryJob できた")
	}
	return nil
}

func (jobExtension) RunJob(ctx context.Context, req extension.JobRequest) error {
	if string(req.Key) == "fail" {
		// 存在しないキーなら, 待機を誤って許してもデッドロックしない.
		h := <-openHandle
		if _, err := h.WaitJob(ctx, []byte("missing")); !errors.Is(err, extension.ErrWaitInJob) {
			return fmt.Errorf("Open のハンドルで WaitJob: %v", err)
		}
		req.Report(.5, "half")
		return errors.New("worker failed")
	}
	if string(req.Key) == "crash" {
		os.Exit(1)
	}
	if req.OSNice != extension.JobIdle {
		return fmt.Errorf("OSNice = %d", req.OSNice)
	}
	target := &pb.LinkTarget{Id: &pb.LinkTarget_RevisionId{RevisionId: req.RevisionID}}
	if _, err := req.Handle.Read(ctx, target); err != nil {
		return err
	}
	if _, err := req.Handle.WaitJob(ctx, req.Key); !errors.Is(err, extension.ErrWaitInJob) {
		return fmt.Errorf("ジョブ内の WaitJob: %v", err)
	}
	req.Report(.5, "child progress")
	return nil
}

func buildTestChild(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "child")
	cmd := exec.CommandContext(t.Context(), "go", "test", "-c", "-o", path, ".")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("子プロセスをビルド: %v\n%s", err, output)
	}
	return path
}

func TestChildJobs(t *testing.T) {
	path := buildTestChild(t)

	t.Run("fail", func(t *testing.T) {
		f := start(t, server.ChildExtension{Path: path, Args: []string{"serve", name, "jobs"}})
		f.wantOpen(f.mustCreate("fail"), 200, "checked")
		client := apiv1alpha1connect.NewJobServiceClient(f.hs.Client(), f.hs.URL)
		resp, err := client.ListJobs(t.Context(), connect.NewRequest(&pb.ListJobsRequest{}))
		if err != nil {
			t.Fatal(err)
		}
		jobs := resp.Msg.GetJobs()
		if len(jobs) != 1 || jobs[0].GetState() != pb.JobState_JOB_STATE_FAILED || jobs[0].GetReason() != "worker failed" {
			t.Errorf("ListJobs = %v, want FAILED (worker failed)", jobs)
		}
	})

	t.Run("controls", func(t *testing.T) {
		f := start(t, server.ChildExtension{Path: path, Args: []string{"serve", name, "jobs"}})
		f.server.SetLowPower(true)
		f.wantOpen(f.mustCreate("controls"), 200, "controls passed")
	})

	const (
		waiting = pb.JobState_JOB_STATE_WAITING
		running = pb.JobState_JOB_STATE_RUNNING
	)
	for _, tc := range []struct {
		key  string
		want []pb.JobState
	}{
		{"work", []pb.JobState{waiting, running, pb.JobState_JOB_STATE_DONE}},
		{"crash", []pb.JobState{waiting, running, waiting, running, waiting, running, pb.JobState_JOB_STATE_FAILED}},
	} {
		t.Run(tc.key, func(t *testing.T) {
			var started atomic.Int32
			f := start(t, server.ChildExtension{Start: func(_ context.Context, output func(string)) (server.ChildProcess, error) {
				p, err := childproc.Start(childproc.Command{Path: path, Args: []string{"serve", name, "jobs"}, Output: output})
				if err != nil {
					return nil, err
				}
				started.Add(1)
				return process{p}, nil
			}})
			t.Cleanup(func() {
				if t.Failed() {
					t.Log(f.log.String())
				}
			})
			f.server.SetLowPower(true)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			client := apiv1alpha1connect.NewJobServiceClient(f.hs.Client(), f.hs.URL)
			updates, err := client.WatchJobs(ctx, connect.NewRequest(&pb.WatchJobsRequest{}))
			if err != nil || !updates.Receive() || !updates.Msg().GetRelist() {
				t.Fatalf("WatchJobs の開始: %v", err)
			}
			defer func() { _ = updates.Close() }()
			if f.wantOpen(f.mustCreate(tc.key), 200, "queued") != "queued" {
				return
			}
			f.wantOpen(f.mustCreate("stop"), 503, "応答しません")
			f.server.SetLowPower(false)
			var got []pb.JobState
			progress := false
			for updates.Receive() {
				j := updates.Msg().GetJob()
				state := j.GetState()
				if len(got) == 0 || got[len(got)-1] != state {
					got = append(got, state)
				}
				progress = progress || j.GetProgress() == .5 && j.GetText() == "child progress"
				if state == pb.JobState_JOB_STATE_BLOCKED || state >= pb.JobState_JOB_STATE_DONE || len(got) > len(tc.want) {
					break
				}
			}
			if !slices.Equal(got, tc.want) || int(started.Load()) != 1+(len(tc.want)-1)/2 || progress != (tc.key == "work") {
				t.Errorf("状態 = %v (want %v), 子プロセスの再起動回数 = %d, 進捗あり = %t, stream error = %v", got, tc.want, started.Load()-1, progress, updates.Err())
			}
		})
	}
}
