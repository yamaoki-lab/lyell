package server

import (
	"context"
	"sync"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/internal/itemstore"
)

// recordedPageSize は, RecordedReader.ReadAfter の1ページの最大件数.
const recordedPageSize = 1024

// recordedSignal は, revision が記録されたことと, サーバが閉じられたことを, 待っている全てのリーダに伝える.
type recordedSignal struct {
	closeOnce sync.Once
	closed    chan struct{}

	mu   sync.Mutex
	next chan struct{} // 次に記録された時に閉じ, 新しいものに替える
}

func newRecordedSignal() *recordedSignal {
	return &recordedSignal{closed: make(chan struct{}), next: make(chan struct{})}
}

// wait は, 次に記録された時に閉じられるチャネルを返す. 記録されたものが無いことを確かめる前に呼ぶ. 後で呼ぶと, その間の記録を取りこぼす.
func (s *recordedSignal) wait() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.next
}

func (s *recordedSignal) recorded() {
	s.mu.Lock()
	defer s.mu.Unlock()
	close(s.next)
	s.next = make(chan struct{})
}

func (s *recordedSignal) close() {
	s.closeOnce.Do(func() { close(s.closed) })
}

// readerError は, サーバが閉じられた後のエラーを, DB のエラーではなく ErrReaderClosed にする.
func (s *recordedSignal) readerError(err error) error {
	if err == nil {
		return nil
	}
	select {
	case <-s.closed:
		return extension.ErrReaderClosed
	default:
		return err
	}
}

// recordedStore は, リーダが使う itemstore.Store の処理.
type recordedStore interface {
	Progress(ctx context.Context, extension string) (itemstore.Progress, error)
	RecordedAfter(ctx context.Context, number int64, limit int) ([]itemstore.Recorded, error)
	SetProcessed(ctx context.Context, extension string, number int64) error
}

// recordedReader は, extension.RecordedReader の実装.
type recordedReader struct {
	name   string
	items  recordedStore
	signal *recordedSignal
	// Borrow が使う.
	service *itemService
	loans   *loans
}

// subscribe は, 購読する拡張機能にリーダを渡す.
func subscribe(registrations []extension.Registration, service *itemService, signal *recordedSignal, loans *loans) {
	for _, registration := range registrations {
		if subscriber, ok := registration.Extension.(extension.Subscriber); ok {
			subscriber.Subscribe(extension.SubscribeRequest{Reader: &recordedReader{name: registration.Name, items: service.items, signal: signal, service: service, loans: loans}})
		}
	}
}

func (r *recordedReader) Progress(ctx context.Context) (extension.Progress, error) {
	p, err := r.items.Progress(ctx, r.name)
	return extension.Progress{Processed: p.Processed, Latest: p.Latest}, r.signal.readerError(err)
}

// HasRecordedAfter は, 新しい記録を待たずに, 未処理の revision が残っているかを返す.
func (r *recordedReader) HasRecordedAfter(ctx context.Context, number int64) (bool, error) {
	recorded, err := r.items.RecordedAfter(ctx, number, 1)
	return len(recorded) > 0, r.signal.readerError(err)
}

func (r *recordedReader) ReadAfter(ctx context.Context, number int64) ([]extension.Recorded, error) {
	for {
		wake := r.signal.wait()
		recorded, err := r.items.RecordedAfter(ctx, number, recordedPageSize)
		if err != nil {
			return nil, r.signal.readerError(err)
		}
		if len(recorded) > 0 {
			return recordedPage(recorded), nil
		}
		select {
		case <-wake:
		case <-r.signal.closed:
			return nil, extension.ErrReaderClosed
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (r *recordedReader) ReportProcessed(ctx context.Context, number int64) error {
	return r.signal.readerError(r.items.SetProcessed(ctx, r.name, number))
}

func recordedPage(recorded []itemstore.Recorded) []extension.Recorded {
	page := make([]extension.Recorded, len(recorded))
	for i, r := range recorded {
		page[i] = extension.Recorded{
			Number: r.Number, ItemID: r.ItemID.String(), RevisionID: r.RevisionID.String(), ItemKind: kindToProto(r.Kind),
			Extension: r.Extension, MadeBy: r.MadeBy,
		}
	}
	return page
}
