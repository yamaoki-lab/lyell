package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/internal/itemstore"
	"github.com/yamaoki-lab/lyell/internal/jobqueue"
)

// SetLowPower は, 省電力モードかを伝える. 有効な間は, 空いている時に実行すればよいジョブ (extension.JobIdle 以上) を開始しない. 実行中のジョブは止めない. 起動した時は無効.
func (s *Server) SetLowPower(on bool) { s.jobs.SetLowPower(on) }

// jobHandle は, extension.JobHandle の実装.
type jobHandle struct {
	service   *itemService
	extension string
	lease     *handle
	inJob     bool // ジョブに貸し出したか
}

func (h jobHandle) SubmitJob(ctx context.Context, spec extension.JobSpec) (extension.Job, error) {
	worker, ok := h.service.extensions[h.extension].(extension.Worker)
	if !ok {
		return extension.Job{}, extension.ErrNoWorker
	}
	// 対象範囲と, 貸し出しが終わっていないことを確かめる.
	id, err := h.lease.revisionInScope(spec.RevisionID)
	if err != nil {
		return extension.Job{}, err
	}
	rev, err := h.service.items.Revision(ctx, id)
	if err != nil {
		return extension.Job{}, notOnMachine(err)
	}
	item, err := h.service.items.Item(ctx, rev.ItemID)
	if err != nil {
		return extension.Job{}, notOnMachine(err)
	}
	if item.Extension != h.extension {
		return extension.Job{}, fmt.Errorf("revision %s は, 拡張機能 %q の item のものではありません", id, h.extension)
	}
	key := bytes.Clone(spec.Key) // 呼び出し側が後で書き換えても変わらないようにする
	owner := h.service.jobs.Owner(h.extension)
	job, _, err := owner.Submit(jobqueue.Spec{
		Key: key, Nice: spec.Nice, Cores: spec.Cores, Text: spec.Text,
		Run: func(ctx context.Context, report func(float64, string)) error {
			// 待っている間に変わることがあるので, 開始した時の nice 値を渡す.
			// キーを複製してあり, 実行中のジョブはキューに残るので, 検索は成功する.
			job, err := owner.Find(key)
			if err != nil {
				return err
			}
			return h.service.runJob(ctx, worker, h.extension, item.ID, id, extension.JobRequest{Key: key, RevisionID: spec.RevisionID, OSNice: max(job.Nice, 0), Report: report})
		},
	})
	return jobToExtension(job), err
}

// inJobKey は, ジョブに渡す context の印のキー. 他から借りたハンドルをジョブの中で使っても, WaitJob を断るために付ける.
type inJobKey struct{}

// runJob は, revision を開く時と同じハンドルを貸し出して, ジョブを実行させる. 待っている間に revision が削除されていても, 実行させて拡張機能に終わらせる.
func (s *itemService) runJob(ctx context.Context, worker extension.Worker, name string, itemID, id itemstore.ID, req extension.JobRequest) error {
	rev, err := s.items.Revision(ctx, id)
	if errors.Is(err, itemstore.ErrNotFound) {
		rev = itemstore.Revision{ID: id, ItemID: itemID}
	} else if err != nil {
		s.log.ErrorContext(ctx, "ジョブの revision を読めなかった", "extension", name, "revision", id, "err", err)
		return errors.New("内部エラー")
	}
	lent := s.newOpenHandle(name, rev)
	defer lent.close()
	lent.inJob = true
	req.Handle = lent
	err = worker.RunJob(context.WithValue(ctx, inJobKey{}, true), req)
	var unavailable *extension.UnavailableError
	if errors.As(err, &unavailable) {
		return &jobqueue.BlockedError{Err: err}
	}
	return err
}

// with は, 貸し出しが終わっていなければ, この拡張機能のジョブに f を行う.
func (h jobHandle) with(f func(jobqueue.Owner) (jobqueue.Job, error)) (extension.Job, error) {
	if err := h.lease.checkOpen(); err != nil {
		return extension.Job{}, err
	}
	job, err := f(h.service.jobs.Owner(h.extension))
	if errors.Is(err, jobqueue.ErrNotFound) {
		err = fmt.Errorf("%w: %w", extension.ErrNoJob, err)
	}
	return jobToExtension(job), err
}

func (h jobHandle) Job(key []byte) (extension.Job, error) {
	return h.with(func(o jobqueue.Owner) (jobqueue.Job, error) { return o.Find(key) })
}

func (h jobHandle) SetJobNice(key []byte, nice int) (extension.Job, error) {
	return h.with(func(o jobqueue.Owner) (jobqueue.Job, error) { return o.SetNice(key, nice) })
}

func (h jobHandle) CancelJob(key []byte) (extension.Job, error) {
	return h.with(func(o jobqueue.Owner) (jobqueue.Job, error) { return o.Cancel(key) })
}

func (h jobHandle) RetryJob(key []byte) (extension.Job, error) {
	return h.with(func(o jobqueue.Owner) (jobqueue.Job, error) { return o.Retry(key) })
}

func (h jobHandle) WaitJob(ctx context.Context, key []byte) (extension.Job, error) {
	if h.inJob || ctx.Value(inJobKey{}) != nil {
		return extension.Job{}, extension.ErrWaitInJob
	}
	return h.with(func(o jobqueue.Owner) (jobqueue.Job, error) { return o.Wait(ctx, key) })
}

var jobStates = map[jobqueue.State]extension.JobState{
	jobqueue.StateWaiting:   extension.JobWaiting,
	jobqueue.StateRunning:   extension.JobRunning,
	jobqueue.StateBlocked:   extension.JobBlocked,
	jobqueue.StateCanceling: extension.JobCanceling,
	jobqueue.StateDone:      extension.JobDone,
	jobqueue.StateFailed:    extension.JobFailed,
	jobqueue.StateCanceled:  extension.JobCanceled,
}

func jobToExtension(j jobqueue.Job) extension.Job {
	return extension.Job{
		Key: j.Key, Nice: j.Nice, Cores: j.Cores, Text: j.Text, State: jobStates[j.State], Err: j.Err, Progress: j.Progress,
	}
}
