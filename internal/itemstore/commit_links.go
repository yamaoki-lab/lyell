package itemstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
)

// ErrLinksUnavailable は, 間引かれた revision から親以外のリンクを引き継げない時のエラー. CommitRevision は *LinksUnavailableError を返す.
var ErrLinksUnavailable = errors.New("expected_head が間引かれているためリンクを引き継げません")

// LinksUnavailableError は, どの revision が間引かれていたかを持つ ErrLinksUnavailable.
type LinksUnavailableError struct{ Revision ID }

func (e *LinksUnavailableError) Error() string {
	return fmt.Sprintf("revision %s: %v", e.Revision, ErrLinksUnavailable)
}

// Is は, errors.Is(err, ErrLinksUnavailable) を真にする.
func (e *LinksUnavailableError) Is(target error) bool { return target == ErrLinksUnavailable }

// resolveRevisionLinks は, head を確認したトランザクション内で From の copyable なリンクを引き継ぐ.
func resolveRevisionLinks(ctx context.Context, tx *sql.Tx, r NewRevision) ([]Link, error) {
	if r.InheritLinks {
		var thinned bool
		if err := tx.QueryRowContext(ctx, "SELECT body IS NULL FROM revisions WHERE id = ?", r.From[:]).Scan(&thinned); err != nil {
			return nil, err
		}
		if thinned {
			return nil, &LinksUnavailableError{Revision: r.From}
		}
		return readRevisionLinks(ctx, tx, r.From, true)
	}
	if !r.PreserveUnknownLinks {
		return r.Links, nil
	}
	previous, err := readRevisionLinks(ctx, tx, r.From, true)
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
