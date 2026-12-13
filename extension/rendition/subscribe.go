package rendition

import (
	"context"
	"errors"
	"time"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
)

// retryDelay は, 記録を読めなかった後, 読み直すまでの時間.
const retryDelay = 10 * time.Second

// Subscribe は, 記録された revision を順に読み始める. リーダが閉じられると終わる.
func (b *base) Subscribe(req extension.SubscribeRequest) {
	go func() {
		for !errors.Is(b.follow(context.Background(), req.Reader), extension.ErrReaderClosed) {
			time.Sleep(retryDelay)
		}
	}()
}

// follow は, 前に報告した番号の続きから, リーダがエラーを返すまで読み続ける.
func (b *base) follow(ctx context.Context, reader extension.RecordedReader) error {
	progress, err := reader.Progress(ctx)
	if err != nil {
		return err
	}
	for after := progress.Processed; ; {
		page, err := reader.ReadAfter(ctx, after)
		if err != nil {
			return err
		}
		// 常に今の head で判断するので, 同じ item の続けての変更は, 最後の 1 回だけ扱う.
		last := make(map[string]int64)
		for _, rev := range page {
			last[rev.ItemID], after = rev.Number, rev.Number
		}
		for _, rev := range page {
			if last[rev.ItemID] == rev.Number {
				b.recorded(ctx, reader, rev)
			}
		}
		if err := reader.ReportProcessed(ctx, after); err != nil {
			return err
		}
	}
}

// recorded は, リンクの連鎖を辿って rev の item に到達するボックスごとに, 不要になったジョブをキャンセルし, 必要なら出力を前もって作る.
// 失敗しても, 開く時に出力を作れるので, 次の revision に進む.
func (b *base) recorded(ctx context.Context, reader extension.RecordedReader, rev extension.Recorded) {
	if rev.MadeBy == b.app.Name || b.app.Prepare == nil && !b.jobs.running() {
		return
	}
	borrowed, err := reader.Borrow(ctx, rev.RevisionID)
	if err != nil {
		return
	}
	defer borrowed.Return()
	boxes, err := b.boxesReaching(ctx, borrowed.Handle, rev)
	if err != nil {
		return
	}
	for _, box := range boxes {
		b.refresh(ctx, Box{Revision: box, Handle: borrowed.Handle})
	}
}

// boxesReaching は, リンクの連鎖を辿って rev の item に到達するボックスの head を返す. rev がボックスのものなら, それ自身も返す.
func (b *base) boxesReaching(ctx context.Context, h extension.Handle, rev extension.Recorded) ([]*apiv1alpha1.Revision, error) {
	target := &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_ItemId{ItemId: rev.ItemID}}
	own := make(map[string]*apiv1alpha1.Revision)
	var boxes []*apiv1alpha1.Revision
	if rev.Extension == b.app.Name {
		head, err := h.Read(ctx, target)
		if err != nil {
			return nil, err
		}
		own[rev.ItemID], boxes = head, append(boxes, head)
	}
	for after := ""; ; {
		page, err := h.OwnItems(ctx, extension.OwnItemsRequest{Target: target, After: after})
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			break
		}
		for _, item := range page {
			after = item.GetItemId()
			if own[after] == nil {
				own[after], boxes = item, append(boxes, item)
			}
		}
	}
	// OwnItems は, ボックスの出力も返す.
	n := 0
	for _, item := range boxes {
		if !isOutput(item, own) {
			boxes[n] = item
			n++
		}
	}
	return boxes[:n], nil
}

// isOutput は, item がボックスではなく, own のどれかの出力かを返す. 出力には, Lyell が, 元のボックスへの belongs_to のリンクを付けている.
// 自身の別のボックスに belongs_to で属するボックスも除いてしまうが, 開く時に作るので困らない.
func isOutput(item *apiv1alpha1.Revision, own map[string]*apiv1alpha1.Revision) bool {
	for _, link := range item.GetLinks().GetLinks() {
		if link.GetType() == apiv1alpha1.LinkType_LINK_TYPE_BELONGS_TO && own[link.GetTarget().GetItemId()] != nil {
			return true
		}
	}
	return false
}

// refresh は, 今の入力で box が必要とする出力に合わせて, 必要に応じてジョブをキャンセルし, 投入する.
func (b *base) refresh(ctx context.Context, box Box) {
	key, err := b.app.Key(ctx, box)
	if err != nil {
		return
	}
	for _, old := range b.jobs.outdated(box.Revision, key) {
		job, err := box.Handle.Job(old)
		if err != nil || job.State != extension.JobRunning || b.app.Outdated != nil && !b.app.Outdated(box, job) {
			continue
		}
		b.jobs.replace(old, key, func() { _, _ = box.Handle.CancelJob(old) })
	}
	if b.app.Prepare == nil || !b.app.Prepare(ctx, box) {
		return
	}
	if output, err := findOutput(ctx, box.Handle, key); err != nil || output != "" {
		return
	}
	if b.app.CanMake != nil && b.app.CanMake(ctx, box) != nil {
		return
	}
	_, _ = box.Handle.SubmitJob(ctx, b.jobSpec(box, key, extension.JobIdle))
}
