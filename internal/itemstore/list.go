package itemstore

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Order は, ListItems における item の並び順.
type Order int

const (
	// OrderIDAscending は, ID の昇順 (作成した順). ゼロ値.
	OrderIDAscending Order = iota
	// OrderIDDescending は, ID の降順 (新しい順).
	OrderIDDescending
)

// ListOptions は, ListItems の検索条件. 条件を追加した際に呼び出し側のコード変更を不要にするため, 引数を並べずに構造体で受け取る. ゼロ値のフィールドは検索条件に含めない.
type ListOptions struct {
	// Kind は, 返す item の種類. 空ならすべての種類を返す.
	Kind Kind
	// UpdatedSince と UpdatedBefore は, head の revision の記録時刻 (最後に head を進めた時刻) の範囲. UpdatedSince は境界値を含み, UpdatedBefore は含まない. DB はミリ秒単位で保存するので, ミリ秒より細かい部分は切り上げて比較する.
	UpdatedSince, UpdatedBefore time.Time
	Order                       Order
	// StartAfter は, 前のページの最後の item の ID. Order の並び順に従ってその次の item から返す. ゼロ値なら先頭から返す.
	StartAfter ID
	// Limit は, 返す件数の上限. 1以上.
	Limit int
}

// ItemEntry は, ListItems が返す1件の要素. item と, その head の revision (親とリンクの一覧を含む).
type ItemEntry struct {
	Item Item
	Head Revision
}

// ItemList は, ListItems の結果.
type ItemList struct {
	Entries []ItemEntry
	// TotalSize は, StartAfter と Limit を除いた条件に合う item の数.
	TotalSize int
	// More は, Entries の後続にも条件に合致する item が存在するかどうか.
	More bool
}

// ListItems は, 条件に合う item を, head の revision と一緒に Order の順で返す. 条件が不正なら ErrInvalid を返す.
//
// 1ページ分の行, 全体の件数, 親とリンクの一覧は, 同じ時点のスナップショットから取得するため, 1つの読み取り専用トランザクションで読み取る. ページ間では異なるスナップショットになる.
func (s *Store) ListItems(ctx context.Context, o ListOptions) (ItemList, error) {
	if err := o.validate(); err != nil {
		return ItemList{}, err
	}
	where, args, usesRevisions := o.conditions()

	tx, err := s.read.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return ItemList{}, err
	}
	defer func() { _ = tx.Rollback() }()

	// 件数は, 条件が revisions の列を参照する場合のみ JOIN して数える. items の外部キーにより head は必ず revisions に存在するため, JOIN しなくても件数は変わらない. JOIN すると item ごとに revisions を参照することになる.
	countFrom := " FROM items"
	if usesRevisions {
		countFrom += " JOIN revisions ON revisions.id = items.head"
	}
	var list ItemList
	if err := tx.QueryRowContext(ctx, "SELECT count(*)"+countFrom+whereClause(where), args...).Scan(&list.TotalSize); err != nil {
		return ItemList{}, err
	}

	order := "ASC"
	cmp := ">"
	if o.Order == OrderIDDescending {
		order, cmp = "DESC", "<"
	}
	if o.StartAfter != (ID{}) {
		where = append(where, "items.id "+cmp+" ?")
		args = append(args, o.StartAfter[:])
	}
	page := " FROM items JOIN revisions ON revisions.id = items.head" + whereClause(where) +
		" ORDER BY items.id " + order + " LIMIT ?"
	// 1件多く読み, 続きがあるかを判定する.
	args = append(args, o.Limit+1)
	list.Entries, err = scanEntries(ctx, tx, "SELECT items.id, items.kind, items.extension, items.made_by, items.head, "+contentColumnList+page, args)
	if err != nil {
		return ItemList{}, err
	}
	if len(list.Entries) > o.Limit {
		list.Entries, list.More = list.Entries[:o.Limit], true
	}

	if len(list.Entries) != 0 {
		// 行をすべて読み終えてから, 同じトランザクションで親とリンクを読み取る. 続きの判定用に読んだ行は含めない.
		args[len(args)-1] = o.Limit
		if err := readPageLinks(ctx, tx, page, args, list.Entries); err != nil {
			return ItemList{}, err
		}
	}
	return list, nil
}

func readPageLinks(ctx context.Context, tx *sql.Tx, page string, args []any, entries []ItemEntry) error {
	// 同じページ条件で head を選ぶことで, ページの件数にかかわらずプレースホルダの数を一定にする.
	// 親は readParents と同様に, 同じ item, 別の item, マシンにない revision の順にし, その中では ID 順にする.
	rows, err := tx.QueryContext(ctx, `WITH page AS (SELECT items.head, items.id AS item_id`+page+`)
		SELECT l.source_revision, l.type_name, l.type_major, l.target_revision, l.target_item
		FROM page JOIN revision_links l ON l.source_revision = page.head
		LEFT JOIN revisions t ON t.id = l.target_revision AND l.type_name = ? AND l.type_major = ?
		ORDER BY t.item_id IS NOT page.item_id, t.item_id IS NULL, l.target_revision`,
		append(args, LinkParent.Name, LinkParent.Major)...)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()

	heads := make(map[ID]*Revision, len(entries))
	for i := range entries {
		head := &entries[i].Head
		heads[head.ID] = head
	}
	for rows.Next() {
		var link Link
		var source, rev, item []byte
		if err := rows.Scan(&source, &link.Type.Name, &link.Type.Major, &rev, &item); err != nil {
			return err
		}
		var id ID
		if err := scanID(source, &id); err != nil {
			return err
		}
		head, ok := heads[id]
		if !ok {
			return fmt.Errorf("リンク元の revision %s がページの head にありません", id)
		}
		if link.Type == LinkParent {
			var parent ID
			if err := scanID(rev, &parent); err != nil {
				return err
			}
			head.Parents = append(head.Parents, parent)
			continue
		}
		if rev != nil {
			if err := scanID(rev, &link.Target.Revision); err != nil {
				return err
			}
		}
		if item != nil {
			if err := scanID(item, &link.Target.Item); err != nil {
				return err
			}
		}
		head.Links = append(head.Links, link)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for i := range entries {
		slices.SortFunc(entries[i].Head.Links, compareLinks)
	}
	return nil
}

func (o ListOptions) validate() error {
	if o.Limit < 1 {
		return fmt.Errorf("%w: Limit が %d です (1以上である必要があります)", ErrInvalid, o.Limit)
	}
	if o.Kind != "" {
		if err := o.Kind.validate(); err != nil {
			return err
		}
	}
	switch o.Order {
	case OrderIDAscending, OrderIDDescending:
		return nil
	}
	return fmt.Errorf("%w: 並び順 %d は不明です", ErrInvalid, o.Order)
}

// conditions は, StartAfter を除いた条件を, WHERE 句の条件式と引数として返す. usesRevisions は, 条件が revisions の列を参照するかどうかを示す.
func (o ListOptions) conditions() (where []string, args []any, usesRevisions bool) {
	if o.Kind != "" {
		where = append(where, "items.kind = ?")
		args = append(args, string(o.Kind))
	}
	if !o.UpdatedSince.IsZero() {
		where = append(where, "revisions.created_at >= ?")
		args = append(args, ceilUnixMilli(o.UpdatedSince))
		usesRevisions = true
	}
	if !o.UpdatedBefore.IsZero() {
		where = append(where, "revisions.created_at < ?")
		args = append(args, ceilUnixMilli(o.UpdatedBefore))
		usesRevisions = true
	}
	return where, args, usesRevisions
}

func whereClause(where []string) string {
	if len(where) == 0 {
		return ""
	}
	return " WHERE " + strings.Join(where, " AND ")
}

// ceilUnixMilli は, t を Unix ミリ秒に切り上げる. created_at はミリ秒の整数なので, "created_at >= t" は "created_at >= 切り上げた t" と同じになる ("<" も同様).
func ceilUnixMilli(t time.Time) int64 {
	ms := t.UnixMilli()
	if t.After(time.UnixMilli(ms)) {
		ms++
	}
	return ms
}

func scanEntries(ctx context.Context, tx *sql.Tx, query string, args []any) ([]ItemEntry, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var entries []ItemEntry
	for rows.Next() {
		var (
			id, head          []byte
			kind              string
			extension, madeBy sql.NullString
			cols              contentColumns
		)
		if err := rows.Scan(append([]any{&id, &kind, &extension, &madeBy, &head}, cols.dest()...)...); err != nil {
			return nil, err
		}
		var e ItemEntry
		e.Item.Kind = Kind(kind)
		e.Item.Extension = extension.String
		e.Item.MadeBy = madeBy.String
		if err := scanID(id, &e.Item.ID); err != nil {
			return nil, err
		}
		if err := scanID(head, &e.Item.Head); err != nil {
			return nil, err
		}
		// head は自身の item の revision だけを指せることを, items の外部キーが保証している.
		e.Head = Revision{ID: e.Item.Head, ItemID: e.Item.ID}
		if e.Head.Content, err = cols.content(e.Head.ID); err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}
	return entries, rows.Err()
}
