package childextension

import (
	"context"
	"errors"
	"io"
	"math"
	"time"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	pb "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/childcontract"
	"github.com/yamaoki-lab/lyell/internal/jobqueue"
)

func (p *Proxy) RunJob(ctx context.Context, req extension.JobRequest) error {
	c, id, end, err := p.begin(ctx, req.Handle)
	if err != nil {
		if wait, delayed := errors.AsType[restartWait](err); delayed {
			return &jobqueue.RetryAfter{Delay: wait.Duration}
		}
		return p.notResponding(ctx, err)
	}
	defer end()
	if !c.handles.worker.Load() {
		return extension.ErrNoWorker
	}
	stream, err := c.worker.RunJob(ctx, connect.NewRequest(&pb.RunJobRequest{
		CallId: id, Key: req.Key, RevisionId: req.RevisionID, OsNice: int32(req.OSNice),
	}))
	if err == nil {
		defer func() { _ = stream.Close() }()
		for stream.Receive() {
			update := stream.Msg()
			if result := update.GetResult(); result != nil {
				p.failures.Store(0)
				return childcontract.DecodeFailure(result.GetFailure())
			}
			if progress := update.GetProgress(); progress != nil {
				req.Report(progress.GetFraction(), progress.GetText())
			}
		}
		err = stream.Err()
	}
	if ctx.Err() == nil && c.broken.Load() {
		return &jobqueue.RetryAfter{Delay: p.crashDelay(ctx, c), Interrupted: p.notResponding(ctx, err)}
	}
	return p.notResponding(ctx, errors.Join(err, io.ErrUnexpectedEOF))
}

// crashDelay は, このプロセスのクラッシュを一度だけ数え, 実行枠の外で待つ時間を返す.
func (p *Proxy) crashDelay(ctx context.Context, c *child) time.Duration {
	select {
	case p.turn <- struct{}{}:
	case <-ctx.Done():
		return 0
	}
	defer func() { <-p.turn }()
	if p.current == c {
		p.current = nil
		p.failed()
	}
	return time.Until(p.retryAt)
}

func jobSnapshot(job extension.Job) *pb.JobSnapshot {
	return &pb.JobSnapshot{
		Key: job.Key, Nice: int32(min(max(job.Nice, math.MinInt32), math.MaxInt32)),
		Cores: int32(min(max(job.Cores, math.MinInt32), math.MaxInt32)), Text: job.Text, Progress: job.Progress,
		State: apiv1alpha1.JobState(job.State), Failure: childcontract.EncodeFailure(job.Err),
	}
}

func (s *handles) SubmitJob(ctx context.Context, req *connect.Request[pb.SubmitJobRequest]) (*connect.Response[pb.SubmitJobResponse], error) {
	h, err := handleOf[extension.JobHandle](s, req.Msg.GetCallId())
	if err != nil {
		return nil, err
	}
	if !s.worker.Load() {
		return nil, childcontract.EncodeError(extension.ErrNoWorker)
	}
	m := req.Msg
	job, err := h.SubmitJob(ctx, extension.JobSpec{
		Key: m.GetKey(), RevisionID: m.GetRevisionId(), Nice: int(m.GetNice()), Cores: int(m.GetCores()), Text: m.GetText(),
	})
	return respond(&pb.SubmitJobResponse{Job: jobSnapshot(job)}, err)
}

func (s *handles) GetJob(_ context.Context, req *connect.Request[pb.GetJobRequest]) (*connect.Response[pb.GetJobResponse], error) {
	h, err := handleOf[extension.JobHandle](s, req.Msg.GetCallId())
	if err != nil {
		return nil, err
	}
	job, err := h.Job(req.Msg.GetKey())
	return respond(&pb.GetJobResponse{Job: jobSnapshot(job)}, err)
}

func (s *handles) SetJobNice(_ context.Context, req *connect.Request[pb.SetJobNiceRequest]) (*connect.Response[pb.SetJobNiceResponse], error) {
	h, err := handleOf[extension.JobHandle](s, req.Msg.GetCallId())
	if err != nil {
		return nil, err
	}
	job, err := h.SetJobNice(req.Msg.GetKey(), int(req.Msg.GetNice()))
	return respond(&pb.SetJobNiceResponse{Job: jobSnapshot(job)}, err)
}

func (s *handles) CancelJob(_ context.Context, req *connect.Request[pb.CancelJobRequest]) (*connect.Response[pb.CancelJobResponse], error) {
	h, err := handleOf[extension.JobHandle](s, req.Msg.GetCallId())
	if err != nil {
		return nil, err
	}
	job, err := h.CancelJob(req.Msg.GetKey())
	return respond(&pb.CancelJobResponse{Job: jobSnapshot(job)}, err)
}

func (s *handles) RetryJob(_ context.Context, req *connect.Request[pb.RetryJobRequest]) (*connect.Response[pb.RetryJobResponse], error) {
	h, err := handleOf[extension.JobHandle](s, req.Msg.GetCallId())
	if err != nil {
		return nil, err
	}
	job, err := h.RetryJob(req.Msg.GetKey())
	return respond(&pb.RetryJobResponse{Job: jobSnapshot(job)}, err)
}

func (s *handles) WaitJob(ctx context.Context, req *connect.Request[pb.WaitJobRequest]) (*connect.Response[pb.WaitJobResponse], error) {
	h, err := handleOf[extension.JobHandle](s, req.Msg.GetCallId())
	if err != nil {
		return nil, err
	}
	job, err := h.WaitJob(ctx, req.Msg.GetKey())
	return respond(&pb.WaitJobResponse{Job: jobSnapshot(job)}, err)
}
