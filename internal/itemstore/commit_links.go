package itemstore

import (
	"context"
	"database/sql"
	"errors"
	"slices"
)

// ErrLinksUnavailable は, 間引かれた revision から親以外のリンクを引き継げない時のエラー.
var ErrLinksUnavailable = errors.New("expected_head が間引かれているためリンクを引き継げません")

// resolveRevisionLinks は, head を確認したトランザクション内で From のリンクを引き継ぐ.
func resolveRevisionLinks(ctx context.Context, tx *sql.Tx, r NewRevision) ([]Link, error) {
	if r.InheritLinks {
		var thinned bool
		if err := tx.QueryRowContext(ctx, "SELECT body IS NULL FROM revisions WHERE id = ?", r.From[:]).Scan(&thinned); err != nil {
			return nil, err
		}
		if thinned {
			return nil, ErrLinksUnavailable
		}
		return readLinks(ctx, tx, r.From)
	}
	if !r.PreserveUnknownLinks {
		return r.Links, nil
	}
	previous, err := readLinks(ctx, tx, r.From)
	if err != nil {
		return nil, err
	}
	links := r.Links
	for _, link := range previous {
		if link.Type.known() {
			continue
		}
		if _, exists := slices.BinarySearchFunc(r.Links, link, compareLinks); !exists {
			links = append(links, link)
		}
	}
	SortLinks(links)
	return links, nil
}
