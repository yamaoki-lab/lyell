package itemstore

import (
	"context"
	"database/sql"
	"fmt"
)

// Recorded は, このマシンに書き込まれた 1 つの revision.
type Recorded struct {
	// Number は, このマシンでの書き込み順の番号. 1 から始まり, 書き込むたびに 1 ずつ増える. 同期せず, 再利用もしない.
	Number     int64
	ItemID     ID
	RevisionID ID
	Kind       Kind
	// Extension は, item の中身を用意する拡張機能の名前. Kind が KindExtension の時だけ値を持つ.
	Extension string
	// MadeBy は, item を作った拡張機能の名前. 拡張機能が作った item だけが値を持つ.
	MadeBy string
}

// commitRecorded は, revision を記録するトランザクションをコミットし, 成功したら Config.Recorded を呼ぶ. revision を記録する処理は, 必ずこれでコミットする.
func (s *Store) commitRecorded(tx *sql.Tx) error {
	if err := tx.Commit(); err != nil {
		return err
	}
	if s.recorded != nil {
		s.recorded()
	}
	return nil
}

// RecordedAfter は, 番号が number より後の revision を, 番号順に最大 limit 件返す. 最後に返った番号を次の number にすると続きを読める. 間引かれた revision も返す.
func (s *Store) RecordedAfter(ctx context.Context, number int64, limit int) ([]Recorded, error) {
	if limit < 1 {
		return nil, fmt.Errorf("%w: limit が %d です (1 以上である必要があります)", ErrInvalid, limit)
	}
	rows, err := s.read.QueryContext(ctx, `SELECT r.number, r.item_id, r.id, i.kind, coalesce(i.extension, ''), coalesce(i.made_by, '')
		FROM revisions r JOIN items i ON i.id = r.item_id
		WHERE r.number > ? ORDER BY r.number LIMIT ?`, number, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var list []Recorded
	for rows.Next() {
		var r Recorded
		var item, revision []byte
		if err := rows.Scan(&r.Number, &item, &revision, &r.Kind, &r.Extension, &r.MadeBy); err != nil {
			return nil, err
		}
		if err := scanID(item, &r.ItemID); err != nil {
			return nil, err
		}
		if err := scanID(revision, &r.RevisionID); err != nil {
			return nil, err
		}
		list = append(list, r)
	}
	return list, rows.Err()
}
