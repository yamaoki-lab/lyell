package rendition_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/extension/rendition"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
)

// recordedReader は, 決まった 1 ページを返すリーダ. Progress の 1 回目は失敗する.
type recordedReader struct {
	extension.RecordedReader
	page     []extension.Recorded
	handle   extension.OpenHandle // nil なら貸し出さない
	returned int
	failed   bool
	after    []int64
	borrowed []string
	reported []int64
}

func (r *recordedReader) Progress(context.Context) (extension.Progress, error) {
	if !r.failed {
		r.failed = true
		return extension.Progress{}, errors.New("読めない")
	}
	return extension.Progress{Processed: 3}, nil
}

func (r *recordedReader) ReadAfter(_ context.Context, number int64) ([]extension.Recorded, error) {
	if r.after = append(r.after, number); len(r.after) > 1 {
		return nil, extension.ErrReaderClosed
	}
	return r.page, nil
}

func (r *recordedReader) Borrow(_ context.Context, revision string) (extension.Borrowed, error) {
	r.borrowed = append(r.borrowed, revision)
	if r.handle == nil {
		return extension.Borrowed{}, extension.ErrNotOnMachine
	}
	return extension.Borrowed{Handle: r.handle, Return: func() { r.returned++ }}, nil
}

func (r *recordedReader) ReportProcessed(_ context.Context, number int64) error {
	r.reported = append(r.reported, number)
	return nil
}

func TestNotify_ReadsInOrder(t *testing.T) {
	for _, tt := range []struct {
		name    string
		prepare func(context.Context, rendition.Box) bool
		want    []string
	}{
		{"Prepare がある", func(context.Context, rendition.Box) bool { return true }, []string{"b1", "a2"}},
		{"Prepare も実行中のジョブも無い", nil, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ext := register(t, rendition.App{Name: name, Key: joinKey, Make: makeJoined, Prepare: tt.prepare})
				r := &recordedReader{page: []extension.Recorded{
					{Number: 4, ItemID: "a", RevisionID: "a1"}, {Number: 5, ItemID: "b", RevisionID: "b1"},
					{Number: 6, ItemID: "a", RevisionID: "a2"}, {Number: 7, ItemID: "own", RevisionID: "own1", MadeBy: name},
				}}
				ext.(extension.Subscriber).Subscribe(extension.SubscribeRequest{Reader: r})
				// 失敗の後に読み直し, 閉じられた後は読まない.
				time.Sleep(time.Hour)
				synctest.Wait()
				if !slices.Equal(r.after, []int64{3, 7}) || !slices.Equal(r.borrowed, tt.want) || !slices.Equal(r.reported, []int64{7}) {
					t.Errorf("読んだ位置 = %v, 借りた revision = %v, 報告 = %v, want [3 7], %v, [7]", r.after, r.borrowed, r.reported, tt.want)
				}
			})
		})
	}
}

// boxHandle は, リンクの無い 1 つのボックスだけがある時の, ジョブの操作を数える.
type boxHandle struct {
	extension.OpenHandle
	output              bool // 出力の記録があるか
	state               extension.JobState
	submitted, canceled int
}

func (h *boxHandle) Read(_ context.Context, target *apiv1alpha1.LinkTarget) (*apiv1alpha1.Revision, error) {
	if id := target.GetRevisionId(); id != "" {
		return &apiv1alpha1.Revision{Id: id, ItemId: "box", Content: &apiv1alpha1.RevisionContent{}}, nil
	}
	return &apiv1alpha1.Revision{Id: "head", ItemId: "box"}, nil
}

func (h *boxHandle) OwnItems(context.Context, extension.OwnItemsRequest) ([]*apiv1alpha1.Revision, error) {
	return nil, nil
}

func (h *boxHandle) Record(_ context.Context, key []byte) (extension.Record, error) {
	if !h.output || string(key) != "head" {
		return extension.Record{}, extension.ErrNoRecord
	}
	return extension.Record{RevisionID: "output"}, nil
}

func (h *boxHandle) Job([]byte) (extension.Job, error) { return extension.Job{State: h.state}, nil }

func (h *boxHandle) CancelJob([]byte) (extension.Job, error) {
	h.canceled++
	return extension.Job{}, nil
}

func (h *boxHandle) SubmitJob(context.Context, extension.JobSpec) (extension.Job, error) {
	h.submitted++
	return extension.Job{}, nil
}

func (h *boxHandle) SetRecord(context.Context, []byte, string) error { return nil }

func TestNotify_JobOperations(t *testing.T) {
	unmet := func(context.Context, rendition.Box) error {
		return &extension.UnavailableError{Reason: extension.EnvironmentUnmet}
	}
	for _, tt := range []struct {
		name                string
		handle              *boxHandle
		canMake             func(context.Context, rendition.Box) error
		prepare             bool
		submitted, canceled int
	}{
		{"出力が無い", &boxHandle{state: extension.JobRunning}, nil, true, 1, 1},
		{"出力がある", &boxHandle{state: extension.JobRunning, output: true}, nil, true, 0, 1},
		{"このマシンで作れない", &boxHandle{state: extension.JobRunning}, unmet, true, 0, 1},
		{"前もって作らない", &boxHandle{state: extension.JobRunning}, nil, false, 0, 1},
		{"既にキャンセルされている", &boxHandle{state: extension.JobCanceling}, nil, false, 0, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				ext := register(t, rendition.App{
					Name: name, CanMake: tt.canMake, Prepare: func(context.Context, rendition.Box) bool { return tt.prepare },
					Key:  func(_ context.Context, box rendition.Box) ([]byte, error) { return []byte(box.Revision.GetId()), nil },
					Make: func(context.Context, rendition.MakeRequest) (string, error) { <-release; return "", nil },
				})
				go func() {
					_ = ext.(extension.Worker).RunJob(context.Background(), extension.JobRequest{Handle: tt.handle, RevisionID: "old", Key: []byte("old")})
				}()
				synctest.Wait()
				r := &recordedReader{page: []extension.Recorded{{Number: 4, ItemID: "box", RevisionID: "head", Extension: name}}, handle: tt.handle}
				ext.(extension.Subscriber).Subscribe(extension.SubscribeRequest{Reader: r})
				time.Sleep(time.Hour)
				synctest.Wait()
				if tt.handle.submitted != tt.submitted || tt.handle.canceled != tt.canceled || r.returned != 1 {
					t.Errorf("投入 = %d, キャンセル = %d, 返却 = %d, want %d, %d, 1", tt.handle.submitted, tt.handle.canceled, r.returned, tt.submitted, tt.canceled)
				}
				close(release)
			})
		})
	}
}
