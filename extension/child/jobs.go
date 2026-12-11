package child

import (
	"context"
	"math"
	"sync"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	pb "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/childcontract"
)

// 別の呼び出しのハンドルを借りても, ジョブの中からは待てないようにする.
// context の値は Lyell への RPC をまたいで伝わらないので, 子プロセスで判定する.
type inJobKey struct{}

func (s *service) RunJob(ctx context.Context, req *connect.Request[pb.RunJobRequest], stream *connect.ServerStream[pb.RunJobResponse]) error {
	worker, ok := s.ext.(extension.Worker)
	if !ok {
		return childcontract.EncodeError(extension.ErrNoWorker)
	}
	var mu sync.Mutex
	finished := false
	err := worker.RunJob(context.WithValue(ctx, inJobKey{}, true), extension.JobRequest{
		Key: req.Msg.GetKey(), RevisionID: req.Msg.GetRevisionId(), OSNice: int(req.Msg.GetOsNice()), Handle: s.handle(ctx, req.Msg.GetCallId()),
		Report: func(progress float64, text string) {
			mu.Lock()
			defer mu.Unlock()
			if !finished {
				_ = stream.Send(&pb.RunJobResponse{Update: &pb.RunJobResponse_Progress{Progress: &pb.JobProgress{Fraction: progress, Text: text}}})
			}
		},
	})
	mu.Lock()
	defer mu.Unlock()
	finished = true
	return stream.Send(&pb.RunJobResponse{Update: &pb.RunJobResponse_Result{Result: &pb.JobResult{Failure: childcontract.EncodeFailure(err)}}})
}

func jobResult(resp interface{ GetJob() *pb.JobSnapshot }, err error) (extension.Job, error) {
	if err != nil {
		return extension.Job{}, err
	}
	job := resp.GetJob()
	return extension.Job{
		Key: job.GetKey(), Nice: int(job.GetNice()), Cores: int(job.GetCores()), Text: job.GetText(),
		State: extension.JobState(job.GetState()), Progress: job.GetProgress(), Err: childcontract.DecodeFailure(job.GetFailure()),
	}, nil
}

// jobInt32 は, 変換で大きな正の値が負になることを防ぐ.
func jobInt32(n int) int32 { return int32(min(max(n, math.MinInt32), math.MaxInt32)) }

func (h handle) SubmitJob(ctx context.Context, spec extension.JobSpec) (extension.Job, error) {
	return jobResult(call(ctx, h.client.SubmitJob, &pb.SubmitJobRequest{CallId: h.call, Key: spec.Key, RevisionId: spec.RevisionID, Nice: jobInt32(spec.Nice), Cores: jobInt32(spec.Cores), Text: spec.Text}))
}

func (h handle) Job(key []byte) (extension.Job, error) {
	return jobResult(call(h.ctx, h.client.GetJob, &pb.GetJobRequest{CallId: h.call, Key: key}))
}

func (h handle) SetJobNice(key []byte, nice int) (extension.Job, error) {
	return jobResult(call(h.ctx, h.client.SetJobNice, &pb.SetJobNiceRequest{CallId: h.call, Key: key, Nice: jobInt32(nice)}))
}

func (h handle) CancelJob(key []byte) (extension.Job, error) {
	return jobResult(call(h.ctx, h.client.CancelJob, &pb.CancelJobRequest{CallId: h.call, Key: key}))
}

func (h handle) RetryJob(key []byte) (extension.Job, error) {
	return jobResult(call(h.ctx, h.client.RetryJob, &pb.RetryJobRequest{CallId: h.call, Key: key}))
}

func (h handle) WaitJob(ctx context.Context, key []byte) (extension.Job, error) {
	if ctx.Value(inJobKey{}) != nil {
		return extension.Job{}, extension.ErrWaitInJob
	}
	return jobResult(call(ctx, h.client.WaitJob, &pb.WaitJobRequest{CallId: h.call, Key: key}))
}
