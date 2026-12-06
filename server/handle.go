package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"sync"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/blobstore"
	"github.com/yamaoki-lab/lyell/internal/itemstore"
)

// ownItemsPageSize は, OwnItems の1ページの件数. revision ごとに最大 16 KiB のデータを含むので, ListItems の既定値に合わせて小さくする.
const ownItemsPageSize = 128

// handle は, extension.Handle の実装. 1回の呼び出しごとに作る.
type handle struct {
	extension string
	items     *itemstore.Store
	blobs     *blobstore.Store

	mu     sync.Mutex
	closed bool
	scope  map[itemstore.LinkTarget]bool   // 対象範囲
	pinned map[itemstore.ID]itemstore.ID   // item ごとの, 最初に読んだ時点の head
	read   map[itemstore.ID]*blobstore.Sum // 読んだ revision の blob. 間引かれていれば nil, blob を持たなければゼロ値
}

// newHandle は, rev の親とリンク先を読めるハンドルを返す. 記録前の rev は ID を持たない.
func (s *itemService) newHandle(extensionName string, rev itemstore.Revision) *handle {
	h := &handle{
		extension: extensionName, items: s.items, blobs: s.blobs,
		scope: make(map[itemstore.LinkTarget]bool), pinned: make(map[itemstore.ID]itemstore.ID),
		read: make(map[itemstore.ID]*blobstore.Sum),
	}
	if rev.ID != (itemstore.ID{}) {
		h.scope[itemstore.LinkTarget{Revision: rev.ID}] = true
	}
	h.extend(rev)
	return h
}

// extend は, rev の親とリンク先を対象範囲に加える.
func (h *handle) extend(rev itemstore.Revision) {
	for _, parent := range rev.Parents {
		h.scope[itemstore.LinkTarget{Revision: parent}] = true
	}
	for _, link := range rev.Links {
		h.scope[link.Target] = true
	}
}

func (h *handle) close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
}

// target は, 拡張機能が指定した対象を, 対象範囲にあるか確かめて返す.
func (h *handle) target(target *apiv1alpha1.LinkTarget) (itemstore.LinkTarget, error) {
	parsed, err := parseLinkTarget("target", target)
	if err != nil {
		return itemstore.LinkTarget{}, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return itemstore.LinkTarget{}, extension.ErrHandleClosed
	}
	if !h.scope[parsed] {
		return itemstore.LinkTarget{}, extension.ErrOutOfScope
	}
	return parsed, nil
}

func (h *handle) Read(ctx context.Context, target *apiv1alpha1.LinkTarget) (*apiv1alpha1.Revision, error) {
	parsed, err := h.target(target)
	if err != nil {
		return nil, err
	}
	id := parsed.Revision
	if parsed.Item != (itemstore.ID{}) {
		item, err := h.items.Item(ctx, parsed.Item)
		if err != nil {
			return nil, notOnMachine(err)
		}
		id = h.pin(item)
	}
	return h.load(ctx, id)
}

// pin は, item の head を, この呼び出しで最初に読んだ時点のものに固定する.
func (h *handle) pin(item itemstore.Item) itemstore.ID {
	h.mu.Lock()
	defer h.mu.Unlock()
	if head, ok := h.pinned[item.ID]; ok {
		return head
	}
	h.pinned[item.ID] = item.Head
	return item.Head
}

// load は, revision を読み, その親とリンク先を対象範囲に加える.
func (h *handle) load(ctx context.Context, id itemstore.ID) (*apiv1alpha1.Revision, error) {
	protected, err := h.items.Protected(ctx, id)
	if err != nil {
		return nil, err
	}
	if !protected {
		return nil, fmt.Errorf("revision %s: %w", id, extension.ErrNotOnMachine)
	}
	rev, err := h.items.Revision(ctx, id)
	if err != nil {
		return nil, notOnMachine(err)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.scope[itemstore.LinkTarget{Revision: id}] = true
	h.extend(rev)
	h.read[id] = nil
	if rev.Content != nil {
		h.read[id] = &rev.Content.Blob
	}
	return revisionToProto(rev), nil
}

// readBlob は, 読んだ revision の blob の SHA-256 を返す.
func (h *handle) readBlob(revisionID string) (blobstore.Sum, error) {
	id, err := parseID(revisionID)
	if err != nil {
		return blobstore.Sum{}, err
	}
	h.mu.Lock()
	sum, read := h.read[id]
	closed := h.closed
	h.mu.Unlock()
	switch {
	case closed:
		return blobstore.Sum{}, extension.ErrHandleClosed
	case !read:
		return blobstore.Sum{}, extension.ErrOutOfScope
	case sum == nil:
		return blobstore.Sum{}, fmt.Errorf("revision %s は間引かれています: %w", id, extension.ErrNotOnMachine)
	case *sum == blobstore.Sum{}:
		return blobstore.Sum{}, extension.ErrNoBlob
	}
	return *sum, nil
}

func (h *handle) OpenBlob(ctx context.Context, revisionID string) (io.ReadCloser, error) {
	sum, err := h.readBlob(revisionID)
	if err != nil {
		return nil, err
	}
	f, err := h.blobs.Open(ctx, sum)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("blob %s: %w", sum, extension.ErrNotOnMachine)
	}
	return f, err
}

func (h *handle) OwnItems(ctx context.Context, req extension.OwnItemsRequest) ([]*apiv1alpha1.Revision, error) {
	target, err := h.target(req.Target)
	if err != nil {
		return nil, err
	}
	var after itemstore.ID
	if req.After != "" {
		if after, err = parseID(req.After); err != nil {
			return nil, err
		}
	}
	items, err := h.items.ExtensionItemsReaching(ctx, h.extension, target, after, ownItemsPageSize)
	if err != nil {
		return nil, err
	}
	revisions := make([]*apiv1alpha1.Revision, len(items))
	for i, item := range items {
		if revisions[i], err = h.load(ctx, h.pin(item)); err != nil {
			return nil, err
		}
	}
	return revisions, nil
}

// notOnMachine は, itemstore に無いことを, 拡張機能が判別できるエラーにする.
func notOnMachine(err error) error {
	if errors.Is(err, itemstore.ErrNotFound) {
		return fmt.Errorf("%w: %w", extension.ErrNotOnMachine, err)
	}
	return err
}
