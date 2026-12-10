package server

import (
	"context"
	"io"
	"time"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/blobstore"
	"github.com/yamaoki-lab/lyell/internal/itemstore"
)

// openHandle は, extension.OpenHandle の実装.
type openHandle struct {
	*handle
	recordHandle
	jobHandle
	service *itemService
	source  itemstore.ID // 開いている item
	files   *blobstore.Lease
}

// newOpenHandle は, rev を開く拡張機能に貸し出すハンドルを返す.
func (s *itemService) newOpenHandle(extensionName string, rev itemstore.Revision) *openHandle {
	lease := s.newHandle(extensionName, rev)
	h := &openHandle{
		handle: lease, recordHandle: recordHandle{extension: extensionName, items: s.items, lease: lease},
		jobHandle: jobHandle{service: s, extension: extensionName, lease: lease},
		service:   s, source: rev.ItemID, files: s.lending.NewLease(),
	}
	// 出力は item にリンクするので, OwnItems で探せるようにする.
	h.scope[itemstore.LinkTarget{Item: rev.ItemID}] = true
	return h
}

// revisionInScope は, 対象範囲にある revision の ID を読み取る.
func (h *handle) revisionInScope(id string) (itemstore.ID, error) {
	target, err := h.target(&apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_RevisionId{RevisionId: id}})
	return target.Revision, err
}

func (h *handle) checkOpen() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return extension.ErrHandleClosed
	}
	return nil
}

func (h *openHandle) WriteBlob(ctx context.Context, data io.Reader) (string, int64, error) {
	if err := h.checkOpen(); err != nil {
		return "", 0, err
	}
	sum, size, err := h.blobs.Write(ctx, data)
	if err != nil {
		return "", 0, err
	}
	return sum.String(), size, nil
}

func (h *openHandle) CreateItem(ctx context.Context, req *apiv1alpha1.CreateItemRequest) (*apiv1alpha1.CreateItemResponse, error) {
	if err := h.checkOpen(); err != nil {
		return nil, err
	}
	resp, err := h.service.createItem(ctx, req, h.handle.extension, h.source)
	if err != nil || req.GetValidateOnly() {
		return resp, err
	}
	item, err := parseID(resp.GetItem().GetId())
	if err != nil {
		return nil, err
	}
	head, err := parseID(resp.GetItem().GetHead())
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.scope[itemstore.LinkTarget{Item: item}] = true
	h.scope[itemstore.LinkTarget{Revision: head}] = true
	return resp, nil
}

func (h *openHandle) SetRecord(ctx context.Context, key []byte, revisionID string) error {
	if err := h.checkOpen(); err != nil {
		return err
	}
	id, err := parseID(revisionID)
	if err != nil {
		return err
	}
	return notOnMachine(h.service.items.SetExtensionRecord(ctx, h.handle.extension, key, id, time.Now()))
}

// Record は, 記録の revision を対象範囲に加える.
func (h *openHandle) Record(ctx context.Context, key []byte) (extension.Record, error) {
	record, err := h.recordHandle.Record(ctx, key)
	if err != nil {
		return extension.Record{}, err
	}
	id, err := parseID(record.RevisionID)
	if err != nil {
		return extension.Record{}, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.scope[itemstore.LinkTarget{Revision: id}] = true
	return record, nil
}
