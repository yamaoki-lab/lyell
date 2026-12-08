package server

import (
	"context"
	"fmt"
	"sync"

	"github.com/yamaoki-lab/lyell/extension"
)

// loans は, リーダを通じて貸し出し中のハンドル. 呼び出しの終わりが無いので, 返却されなければ, サーバを閉じる時に終える.
type loans struct {
	mu     sync.Mutex
	closed bool
	open   map[*openHandle]bool
}

// add は, 貸し出しを始める. サーバが閉じられていれば false を返す.
func (l *loans) add(h *openHandle) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return false
	}
	if l.open == nil {
		l.open = make(map[*openHandle]bool)
	}
	l.open[h] = true
	return true
}

// end は, 貸し出しを終える. 既に終えていれば何もしない.
func (l *loans) end(h *openHandle) {
	l.mu.Lock()
	lent := l.open[h]
	delete(l.open, h)
	l.mu.Unlock()
	if lent {
		h.close()
	}
}

// close は, 全ての貸し出しを終え, 以後は貸し出さない.
func (l *loans) close() {
	l.mu.Lock()
	open := l.open
	l.closed, l.open = true, nil
	l.mu.Unlock()
	for h := range open {
		h.close()
	}
}

func (r *recordedReader) Borrow(ctx context.Context, revisionID string) (extension.Borrowed, error) {
	borrowed, err := r.borrow(ctx, revisionID)
	return borrowed, r.signal.readerError(err)
}

func (r *recordedReader) borrow(ctx context.Context, revisionID string) (extension.Borrowed, error) {
	id, err := parseID(revisionID)
	if err != nil {
		return extension.Borrowed{}, err
	}
	rev, err := r.service.items.Revision(ctx, id)
	if err != nil {
		return extension.Borrowed{}, notOnMachine(err)
	}
	h := r.service.newOpenHandle(r.name, rev)
	if !r.loans.add(h) {
		h.close()
		return extension.Borrowed{}, extension.ErrReaderClosed
	}
	// 借りた直後から OpenBlob と LendBlob を使えるよう, 読んだことにする.
	loaded, err := h.load(ctx, id)
	if err == nil && loaded.GetContent() == nil {
		err = fmt.Errorf("revision %s は間引かれています: %w", id, extension.ErrNotOnMachine)
	}
	if err != nil {
		r.loans.end(h)
		return extension.Borrowed{}, err
	}
	return extension.Borrowed{Revision: loaded, Handle: h, Return: func() { r.loans.end(h) }}, nil
}
