package server

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"math"
	"net/http"
	"time"

	"connectrpc.com/connect"

	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
	"github.com/yamaoki-lab/lyell/internal/jobqueue"
)

// jobService は, JobService の実装.
type jobService struct {
	jobs *jobqueue.Queue
}

// newJobServiceHandler は, JobService のパスとハンドラを返す.
func newJobServiceHandler(jobs *jobqueue.Queue) (string, http.Handler) {
	path, handler := apiv1alpha1connect.NewJobServiceHandler(&jobService{jobs: jobs}, connect.WithReadMaxBytes(maxMessageBytes))
	return path, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == apiv1alpha1connect.JobServiceWatchJobsProcedure {
			// 終わらないストリームのため, 組み込む側の http.Server の WriteTimeout を外す. 対応していない ResponseWriter では, そのまま送る.
			_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})
		}
		handler.ServeHTTP(w, r)
	})
}

func (s *jobService) ListJobs(_ context.Context, req *connect.Request[apiv1alpha1.ListJobsRequest]) (*connect.Response[apiv1alpha1.ListJobsResponse], error) {
	limit, err := pageSize(req.Msg.GetPageSize())
	if err != nil {
		return nil, invalidArgument("page_size", err)
	}
	after, err := decodeJobPageToken(req.Msg.GetPageToken())
	if err != nil {
		return nil, invalidArgument("page_token", err)
	}
	// 1 件多く読み, 続きがあるかを判定する.
	jobs := s.jobs.List(after, limit+1)
	resp := &apiv1alpha1.ListJobsResponse{}
	if len(jobs) > limit {
		jobs = jobs[:limit]
		resp.NextPageToken = encodeJobPageToken(jobs[limit-1].Position)
	}
	for _, j := range jobs {
		resp.Jobs = append(resp.Jobs, jobToProto(j))
	}
	return connect.NewResponse(resp), nil
}

func (s *jobService) CancelJob(_ context.Context, req *connect.Request[apiv1alpha1.CancelJobRequest]) (*connect.Response[apiv1alpha1.CancelJobResponse], error) {
	job, err := s.jobs.Cancel(req.Msg.GetId())
	if err != nil {
		return nil, connect.NewError(connect.CodeNotFound, err)
	}
	return connect.NewResponse(&apiv1alpha1.CancelJobResponse{Job: jobToProto(job)}), nil
}

func (s *jobService) WatchJobs(ctx context.Context, _ *connect.Request[apiv1alpha1.WatchJobsRequest], stream *connect.ServerStream[apiv1alpha1.WatchJobsResponse]) error {
	w := s.jobs.Watch()
	defer w.Close()
	// 変更を溜め始めてから, 一覧を読ませる.
	change := jobqueue.Change{Lost: true}
	for {
		resp := &apiv1alpha1.WatchJobsResponse{Change: &apiv1alpha1.WatchJobsResponse_Relist{Relist: true}}
		if !change.Lost {
			resp.Change = &apiv1alpha1.WatchJobsResponse_Job{Job: jobToProto(change.Job)}
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
		var err error
		if change, err = w.Next(ctx); err != nil {
			return err
		}
	}
}

// ジョブの page token は, 前ページの末尾のジョブの位置を base64 エンコードしたもの. クライアントには中身を公開しない (AIP-158).
func encodeJobPageToken(position int64) string {
	return base64.RawURLEncoding.EncodeToString(binary.BigEndian.AppendUint64(nil, uint64(position)))
}

func decodeJobPageToken(s string) (int64, error) {
	if s == "" {
		return 0, nil
	}
	b, err := base64.RawURLEncoding.Strict().DecodeString(s)
	if err != nil || len(b) != 8 {
		return 0, reject(apiv1alpha1.FieldViolationReason_FIELD_VIOLATION_REASON_PAGE_TOKEN_MALFORMED, errors.New("page token の形式が不正です"))
	}
	return int64(binary.BigEndian.Uint64(b)), nil
}

var jobProtoStates = map[jobqueue.State]apiv1alpha1.JobState{
	jobqueue.StateWaiting:   apiv1alpha1.JobState_JOB_STATE_WAITING,
	jobqueue.StateRunning:   apiv1alpha1.JobState_JOB_STATE_RUNNING,
	jobqueue.StateBlocked:   apiv1alpha1.JobState_JOB_STATE_BLOCKED,
	jobqueue.StateCanceling: apiv1alpha1.JobState_JOB_STATE_CANCELING,
	jobqueue.StateDone:      apiv1alpha1.JobState_JOB_STATE_DONE,
	jobqueue.StateFailed:    apiv1alpha1.JobState_JOB_STATE_FAILED,
	jobqueue.StateCanceled:  apiv1alpha1.JobState_JOB_STATE_CANCELED,
}

func jobToProto(j jobqueue.Job) *apiv1alpha1.Job {
	job := &apiv1alpha1.Job{
		Id: j.ID, Owner: j.Owner, Text: j.Text, State: jobProtoStates[j.State], Progress: j.Progress,
		Nice: int32(j.Nice), Cores: int32(min(j.Cores, math.MaxInt32)), Position: j.Position,
	}
	if j.Err != nil {
		job.Reason = j.Err.Error()
	}
	return job
}
