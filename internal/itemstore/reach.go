package itemstore

import (
	"context"
	"database/sql"
	"fmt"
)

// Protected は, revision id が GC から保護されているかを返す. item の head と, そこからリンク先を保持する型 (link_types の keeps_target) のリンクを辿って届く revision が保護される. 親もリンク先を保持する型なので, head の祖先は保護される. 存在しなければ false を返す.
func (s *Store) Protected(ctx context.Context, id ID) (bool, error) {
	// id からリンク元へ遡り, head が1つ見つかれば終わる. item へのリンクは head を指し, head はそれ自体で保護されるので, revision へのリンクだけを遡る.
	// CROSS JOIN で, SQLite に keeper から先に読ませる. JOIN では items から読む計画が選ばれ, 先にリンク元をすべて集めるので, id 自体が head でもすぐに終わらない.
	var protected bool
	err := s.read.QueryRowContext(ctx, `WITH RECURSIVE keeper(id) AS (
			SELECT id FROM revisions WHERE id = ?
			UNION
			SELECT l.source_revision FROM keeper
			JOIN revision_links l ON l.target_revision = keeper.id
			JOIN link_types t ON t.name = l.type_name AND t.major = l.type_major AND t.keeps_target = 1
		)
		SELECT EXISTS (SELECT 1 FROM keeper CROSS JOIN items ON items.head = keeper.id)`, id[:]).Scan(&protected)
	return protected, err
}

// ExtensionItemsReaching は, 拡張機能 extension の item と, extension が作った item のうち, head から親以外のリンクを辿って target に届くものを, after より後の ID 順に最大 limit 件返す. item へのリンクは, その item の head に届く. target が item なら, その head に届くものも返す. target 自身は, 循環して届く時だけ含む. limit は1以上.
func (s *Store) ExtensionItemsReaching(ctx context.Context, extension string, target LinkTarget, after ID, limit int) ([]Item, error) {
	if err := target.validate(); err != nil {
		return nil, err
	}
	if limit < 1 {
		return nil, fmt.Errorf("%w: limit が %d です (1以上である必要があります)", ErrInvalid, limit)
	}
	// target が head の revision ならその item への, item ならその head へのリンクからも遡る. このマシンに無い item へのリンクからも遡れるよう, head だけに置き換えない.
	rows, err := s.read.QueryContext(ctx, `WITH RECURSIVE source(id) AS (
			SELECT source_revision FROM revision_links
			WHERE target_revision = coalesce(?1, (SELECT head FROM items WHERE id = ?2)) AND NOT (type_name = ?3 AND type_major = ?4)
			UNION
			SELECT source_revision FROM revision_links
			WHERE target_item = coalesce(?2, (SELECT id FROM items WHERE head = ?1))
			UNION
			SELECT l.source_revision FROM source
			JOIN revision_links l ON l.target_revision = source.id AND NOT (l.type_name = ?3 AND l.type_major = ?4)
			UNION
			SELECT l.source_revision FROM source
			JOIN items ON items.head = source.id
			JOIN revision_links l ON l.target_item = items.id
		)
		SELECT items.id, items.kind, items.extension, items.made_by, items.head FROM source JOIN items ON items.head = source.id
		WHERE (items.extension = ?5 OR items.made_by = ?5) AND items.id > ?6 ORDER BY items.id LIMIT ?7`,
		idColumn(target.Revision), idColumn(target.Item), LinkParent.Name, LinkParent.Major, extension, after[:], limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var items []Item
	for rows.Next() {
		var id, head []byte
		var kind string
		var name, madeBy sql.NullString
		if err := rows.Scan(&id, &kind, &name, &madeBy, &head); err != nil {
			return nil, err
		}
		item := Item{Kind: Kind(kind), Extension: name.String, MadeBy: madeBy.String}
		if err := scanID(id, &item.ID); err != nil {
			return nil, err
		}
		if err := scanID(head, &item.Head); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}
