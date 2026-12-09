package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/internal/itemstore"
)

// recordHandle は, extension.RecordHandle の実装. lease が閉じられるまで使える.
type recordHandle struct {
	extension string
	items     *itemstore.Store
	lease     *handle
}

func (h recordHandle) Record(ctx context.Context, key []byte) (extension.Record, error) {
	if err := h.lease.checkOpen(); err != nil {
		return extension.Record{}, err
	}
	r, err := h.items.ExtensionRecord(ctx, h.extension, key)
	if err != nil {
		return extension.Record{}, noRecord(err)
	}
	return recordToExtension(r), nil
}

func (h recordHandle) MarkRecord(ctx context.Context, key []byte) error {
	if err := h.lease.checkOpen(); err != nil {
		return err
	}
	return noRecord(h.items.MarkExtensionRecord(ctx, h.extension, key, time.Now()))
}

func (h recordHandle) DeleteRecord(ctx context.Context, key []byte) error {
	if err := h.lease.checkOpen(); err != nil {
		return err
	}
	return h.items.DeleteExtensionRecord(ctx, h.extension, key)
}

func recordToExtension(r itemstore.ExtensionRecord) extension.Record {
	return extension.Record{Key: r.Key, RevisionID: r.Revision.String(), MarkTime: r.MarkedAt}
}

// noRecord は, 記録が無いことを, 拡張機能が判別できるエラーにする.
func noRecord(err error) error {
	if errors.Is(err, itemstore.ErrNotFound) {
		return fmt.Errorf("%w: %w", extension.ErrNoRecord, err)
	}
	return err
}
