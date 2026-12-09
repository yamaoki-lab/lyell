package server

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/internal/itemstore"
)

// ReviewOptions のフィールドがゼロの時の期間. 長い休みの間に使わなかっただけのものを, 候補にしない長さにする.
const (
	defaultUnmarkedFor     = 30 * 24 * time.Hour
	defaultUnregisteredFor = 90 * 24 * time.Hour
)

// recordReviewPageSize は, 拡張機能に1回で尋ねる記録の数.
const recordReviewPageSize = 128

// ReviewOptions は, ReviewExtensions の条件.
type ReviewOptions struct {
	// UnmarkedFor は, 記録について拡張機能に尋ねるまでの, 印の付いていない期間. ゼロなら 30 日.
	UnmarkedFor time.Duration
	// UnregisteredFor は, 拡張機能が作ったものを片付ける候補にするまでの, 登録されていない期間. ゼロなら 90 日.
	UnregisteredFor time.Duration
}

// CleanupCandidate は, 長い間登録されていない拡張機能. 記録と作った item を片付ける候補になる.
type CleanupCandidate struct {
	Extension string
	// LastRegistered は, 最後に登録を確かめた時刻. 登録されたことが無ければ, 作った item に最初に気付いた時刻.
	LastRegistered time.Time
	Records, Items int
}

// ReviewExtensions は, 長い間印の付いていない記録について各拡張機能に尋ね, 長い間登録されていない拡張機能を片付ける候補として返す. 候補は削除しない. 組み込む側が, 1日に1回等, 定期的に呼ぶ.
// 拡張機能がエラーを返しても, 他の拡張機能には尋ね, 候補も返す. エラーは最後にまとめて返す.
func (s *Server) ReviewExtensions(ctx context.Context, opts ReviewOptions) ([]CleanupCandidate, error) {
	if opts.UnmarkedFor == 0 {
		opts.UnmarkedFor = defaultUnmarkedFor
	}
	if opts.UnregisteredFor == 0 {
		opts.UnregisteredFor = defaultUnregisteredFor
	}
	now := time.Now()
	names := slices.Sorted(maps.Keys(s.extensions))
	if err := s.items.NoteExtensions(ctx, names, now); err != nil {
		return nil, err
	}
	var errs []error
	for _, name := range names {
		if err := s.reviewRecords(ctx, name, now.Add(-opts.UnmarkedFor)); err != nil {
			errs = append(errs, fmt.Errorf("拡張機能 %q の記録の確認: %w", name, err))
		}
	}
	absent, err := s.items.AbsentExtensions(ctx, now.Add(-opts.UnregisteredFor))
	if err != nil {
		return nil, errors.Join(append(errs, err)...)
	}
	candidates := make([]CleanupCandidate, len(absent))
	for i, a := range absent {
		candidates[i] = CleanupCandidate{Extension: a.Name, LastRegistered: a.LastSeen, Records: a.Records, Items: a.Items}
	}
	return candidates, errors.Join(errs...)
}

func (s *Server) reviewRecords(ctx context.Context, name string, before time.Time) error {
	var after []byte
	for {
		page, err := s.items.UnmarkedExtensionRecords(ctx, name, before, after, recordReviewPageSize)
		if err != nil || len(page) == 0 {
			return err
		}
		records := make([]extension.Record, len(page))
		for i, r := range page {
			records[i] = recordToExtension(r)
		}
		after = slices.Clone(page[len(page)-1].Key)
		lease := &handle{}
		err = s.extensions[name].ReviewRecords(ctx, extension.ReviewRequest{Records: records, Handle: recordHandle{extension: name, items: s.items, lease: lease}})
		lease.close()
		if err != nil {
			return err
		}
	}
}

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
