package server

import (
	"context"
	"io"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/itemstore"
)

// openHandle は, extension.OpenHandle の実装.
type openHandle struct {
	*handle
	service *itemService
	source  itemstore.ID // 開いている item
}

// newOpenHandle は, rev を開く拡張機能に貸し出すハンドルを返す.
func (s *itemService) newOpenHandle(extensionName string, rev itemstore.Revision) *openHandle {
	h := &openHandle{handle: s.newHandle(extensionName, rev), service: s, source: rev.ItemID}
	// 出力は item にリンクするので, OwnItems で探せるようにする.
	h.scope[itemstore.LinkTarget{Item: rev.ItemID}] = true
	return h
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
	resp, err := h.service.createItem(ctx, req, h.extension, h.source)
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
