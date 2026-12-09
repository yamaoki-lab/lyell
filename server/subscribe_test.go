package server

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
	"github.com/yamaoki-lab/lyell/internal/itemstore"
)

// subscribingExtension は, 渡されたリーダを保持するだけの拡張機能.
type subscribingExtension struct {
	testExtension
	reader extension.RecordedReader
}

func (e *subscribingExtension) Subscribe(req extension.SubscribeRequest) { e.reader = req.Reader }

func newSubscribingExtension() *subscribingExtension {
	return &subscribingExtension{testExtension: func(context.Context, extension.ValidateRequest) error { return nil }}
}

type readResult struct {
	page []extension.Recorded
	err  error
}

// startRead は, 別の goroutine で ReadAfter を呼ぶ. 待ち続けた場合は, 10 秒で DeadlineExceeded になる.
func startRead(t *testing.T, r extension.RecordedReader, number int64) <-chan readResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	done := make(chan readResult, 1)
	go func() {
		page, err := r.ReadAfter(ctx, number)
		done <- readResult{page, err}
	}()
	return done
}

func wantRead(t *testing.T, done <-chan readResult, want ...extension.Recorded) {
	t.Helper()
	if got := <-done; got.err != nil || !slices.Equal(got.page, want) {
		t.Errorf("ReadAfter() = %+v, %v, want %+v", got.page, got.err, want)
	}
}

func wantReaderProgress(t *testing.T, r extension.RecordedReader, want extension.Progress) {
	t.Helper()
	if got, err := r.Progress(t.Context()); err != nil || got != want {
		t.Errorf("Progress() = %+v, %v, want %+v", got, err, want)
	}
}

func recordedAsset(number int64, rev *apiv1alpha1.Revision) extension.Recorded {
	return extension.Recorded{Number: number, ItemID: rev.GetItemId(), RevisionID: rev.GetId(), ItemKind: apiv1alpha1.ItemKind_ITEM_KIND_ASSET}
}

func TestSubscribe_ReadsRecordedRevisions(t *testing.T) {
	const name = "lyell.clock"
	// idle は, 最後まで読まない. 記録も他のリーダも待たせない.
	reader, idle := newSubscribingExtension(), newSubscribingExtension()
	dir := t.TempDir()
	cfg := Config{DBPath: dir + "/lyell.db", BlobDir: dir + "/blobs", Extensions: []extension.Registration{
		{Name: "lyell.idle", Extension: idle}, {Name: "lyell.plain", Extension: reader.testExtension}, {Name: name, Extension: reader},
	}}
	s, hs := startTestServerWithConfig(t, cfg)
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	wantReaderProgress(t, reader.reader, extension.Progress{})

	// 待っている拡張機能は, CreateItem と CommitRevision で起きる.
	done := startRead(t, reader.reader, 0)
	asset := createItem(t, s, c, "a").GetRevision()
	want := []extension.Recorded{recordedAsset(1, asset)}
	wantRead(t, done, want...)
	done = startRead(t, reader.reader, 1)
	// 拒否したリクエストと validate_only は, 読み取る対象を増やさない.
	req := &apiv1alpha1.CommitRevisionRequest{ItemId: asset.GetItemId(), ExpectedHead: asset.GetId()}
	_, err := c.CommitRevision(t.Context(), connect.NewRequest(req))
	wantViolation(t, "変更なし", err, "content", "REVISION_UNCHANGED")
	req.Content, req.ValidateOnly = &apiv1alpha1.RevisionContent{Name: "renamed"}, true
	if _, err := c.CommitRevision(t.Context(), connect.NewRequest(req)); err != nil {
		t.Fatal(err)
	}
	wantReaderProgress(t, reader.reader, extension.Progress{Latest: 1})
	req.ValidateOnly = false
	want = append(want, recordedAsset(2, commit(t, c, req)))
	wantRead(t, done, want[1])

	ext, err := c.CreateItem(t.Context(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: name}))
	if err != nil {
		t.Fatal(err)
	}
	item := ext.Msg.GetItem()
	want = append(want, extension.Recorded{Number: 3, ItemID: item.GetId(), RevisionID: item.GetHead(), ItemKind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: name})
	wantRead(t, startRead(t, reader.reader, 0), want...)

	// 1回でまとめて報告できる. 最新を超える値は拒否する.
	if err := reader.reader.ReportProcessed(t.Context(), 2); err != nil {
		t.Errorf("ReportProcessed(2) error = %v, want nil", err)
	}
	if err := reader.reader.ReportProcessed(t.Context(), 4); err == nil {
		t.Error("最新の番号を超える ReportProcessed(4) error = nil, want エラー")
	}

	// 閉じると, 待っている読み取りが終わり, リーダは使えなくなる.
	done = startRead(t, reader.reader, 3)
	hs.Close()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	_, progressErr := reader.reader.Progress(t.Context())
	_, readErr := reader.reader.ReadAfter(t.Context(), 0)
	for call, err := range map[string]error{
		"待っている ReadAfter": (<-done).err, "Progress": progressErr, "ReadAfter": readErr, "ReportProcessed": reader.reader.ReportProcessed(t.Context(), 3),
	} {
		if !errors.Is(err, extension.ErrReaderClosed) {
			t.Errorf("閉じた後の %s の error = %v, want ErrReaderClosed", call, err)
		}
	}

	// 開き直すと, 報告した番号から続けられる. 後から追加した拡張機能は, 最初から読む.
	added := newSubscribingExtension()
	cfg.Extensions = append(cfg.Extensions, extension.Registration{Name: "lyell.added", Extension: added})
	startTestServerWithConfig(t, cfg)
	wantReaderProgress(t, reader.reader, extension.Progress{Processed: 2, Latest: 3})
	wantRead(t, startRead(t, reader.reader, 2), want[2])
	for _, r := range []extension.RecordedReader{added.reader, idle.reader} {
		wantReaderProgress(t, r, extension.Progress{Latest: 3})
		wantRead(t, startRead(t, r, 0), want...)
	}
}

// fakeRecorded は, revision の数だけを持つ recordedStore. RecordedAfter は limit 件までを返す. afterRead は, 読み取った直後に呼ばれる.
type fakeRecorded struct {
	recordedStore
	count     int64
	afterRead func()
}

func (f *fakeRecorded) RecordedAfter(_ context.Context, number int64, limit int) ([]itemstore.Recorded, error) {
	var list []itemstore.Recorded
	for n := number + 1; n <= f.count && len(list) < limit; n++ {
		list = append(list, itemstore.Recorded{Number: n})
	}
	if f.afterRead != nil {
		f.afterRead()
	}
	return list, nil
}

// 1 ページは 1024 件で切れ, 最後の番号から次のページを読める. 件数は定数名ではなく数で確かめる (拡張機能から見える約束のため).
func TestReadAfter_SplitsPages(t *testing.T) {
	const size = 1024
	r := &recordedReader{items: &fakeRecorded{count: size + 1}, signal: newRecordedSignal()}
	page, err := r.ReadAfter(t.Context(), 0)
	if err != nil || len(page) != size || page[len(page)-1].Number != size {
		t.Fatalf("1 ページ目 = %d 件, %v, want %d 件 (最後の番号 %d)", len(page), err, size, size)
	}
	page, err = r.ReadAfter(t.Context(), page[len(page)-1].Number)
	if err != nil || len(page) != 1 || page[0].Number != size+1 {
		t.Errorf("2 ページ目 = %+v, %v, want 番号 %d の 1 件", page, err, size+1)
	}
}

// 空だと確かめた直後に記録されても, 取りこぼさない.
func TestReadAfter_SeesRevisionRecordedJustAfterEmptyRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		signal := newRecordedSignal()
		items := &fakeRecorded{}
		items.afterRead = func() {
			if items.count == 0 {
				items.count = 1
				signal.recorded()
			}
		}
		got := <-startRead(t, &recordedReader{items: items, signal: signal}, 0)
		if got.err != nil || len(got.page) != 1 || got.page[0].Number != 1 {
			t.Errorf("ReadAfter() = %+v, %v, want 番号 1", got.page, got.err)
		}
	})
}

// 1回の記録で, 待っている全てのリーダが起きる. ctx が終了した読み取りと, 閉じられたサーバの読み取りは終わる.
func TestReadAfter_WaitEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		signal := newRecordedSignal()
		items := &fakeRecorded{}
		reader := &recordedReader{items: items, signal: signal}
		first, second := startRead(t, reader, 0), startRead(t, reader, 0)
		synctest.Wait()
		if len(first)+len(second) != 0 {
			t.Fatal("記録の前に ReadAfter() が終わった")
		}
		items.count = 1
		signal.recorded()
		synctest.Wait()
		if len(first) != 1 || len(second) != 1 {
			t.Errorf("1回の記録で終わった ReadAfter() = %d, %d, want 1, 1", len(first), len(second))
		}
		if got := <-startRead(t, reader, 1); !errors.Is(got.err, context.DeadlineExceeded) {
			t.Errorf("ctx が終了した ReadAfter() error = %v, want DeadlineExceeded", got.err)
		}
		waiting := startRead(t, reader, 1)
		synctest.Wait()
		signal.close()
		if got := <-waiting; !errors.Is(got.err, extension.ErrReaderClosed) {
			t.Errorf("待っている間に閉じられた ReadAfter() error = %v, want ErrReaderClosed", got.err)
		}
	})
}
