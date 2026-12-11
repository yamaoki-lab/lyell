package itemstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// maxRecordKeyLen は, 記録のキーの長さの上限 (バイト). 上限は後から引き上げられるが, 引き下げられないので, 小さく始める.
const maxRecordKeyLen = 1 << 10

// ExtensionRecord は, 拡張機能がこのマシンで使う出力の記録. 同期しない.
type ExtensionRecord struct {
	Key      []byte
	Revision ID
	// MarkedAt は, 最後に使用中の印を付けた時刻. ミリ秒より細かい部分は切り捨てる.
	MarkedAt time.Time
}

// SetExtensionRecord は, 拡張機能 extension のキー key の記録を, revision を指すように書き, 使用中の印を付ける. revision は extension が作った item のものに限り, 他は ErrInvalid を, 存在しなければ ErrNotFound を返す.
func (s *Store) SetExtensionRecord(ctx context.Context, extension string, key []byte, revision ID, now time.Time) error {
	if len(key) == 0 || len(key) > maxRecordKeyLen {
		return fmt.Errorf("%w: 記録のキーが %d バイトです (1 バイト以上 %d バイト以下である必要があります)", ErrInvalid, len(key), maxRecordKeyLen)
	}
	tx, err := s.write.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var made bool
	err = tx.QueryRowContext(ctx, "SELECT items.made_by IS ? FROM revisions JOIN items ON items.id = revisions.item_id WHERE revisions.id = ?", extension, revision[:]).Scan(&made)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("revision %s: %w", revision, ErrNotFound)
	}
	if err != nil {
		return err
	}
	if !made {
		return fmt.Errorf("%w: revision %s は, 拡張機能 %q が作った item のものではありません", ErrInvalid, revision, extension)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO extension_records (extension, key, revision, marked_at) VALUES (?, ?, ?, ?)
		ON CONFLICT (extension, key) DO UPDATE SET revision = excluded.revision, marked_at = excluded.marked_at`,
		extension, key, revision[:], now.UnixMilli()); err != nil {
		return err
	}
	return tx.Commit()
}

// ExtensionRecord は, 記録を返す. 無ければ ErrNotFound を返す.
func (s *Store) ExtensionRecord(ctx context.Context, extension string, key []byte) (ExtensionRecord, error) {
	records, err := s.extensionRecords(ctx, "extension = ? AND key = ?", extension, key)
	if err != nil {
		return ExtensionRecord{}, err
	}
	if len(records) == 0 {
		return ExtensionRecord{}, recordNotFound(extension)
	}
	return records[0], nil
}

// UnmarkedExtensionRecords は, before より前から印の付いていない extension の記録を, after より後のキーの順に最大 limit 件返す.
func (s *Store) UnmarkedExtensionRecords(ctx context.Context, extension string, before time.Time, after []byte, limit int) ([]ExtensionRecord, error) {
	// キーは空にならないので, 最初のページでは空のキーより後の全てを返す. nil は NULL になり, 何とも比べられない.
	return s.extensionRecords(ctx, "extension = ? AND marked_at < ? AND key > ? ORDER BY key LIMIT ?", extension, before.UnixMilli(), append([]byte{}, after...), limit)
}

func (s *Store) extensionRecords(ctx context.Context, where string, args ...any) ([]ExtensionRecord, error) {
	rows, err := s.read.QueryContext(ctx, "SELECT key, revision, marked_at FROM extension_records WHERE "+where, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var records []ExtensionRecord
	for rows.Next() {
		var r ExtensionRecord
		var revision []byte
		var marked int64
		if err := rows.Scan(&r.Key, &revision, &marked); err != nil {
			return nil, err
		}
		if err := scanID(revision, &r.Revision); err != nil {
			return nil, err
		}
		r.MarkedAt = time.UnixMilli(marked)
		records = append(records, r)
	}
	return records, rows.Err()
}

// MarkExtensionRecord は, 記録に使用中の印を付ける. 無ければ ErrNotFound を返す.
func (s *Store) MarkExtensionRecord(ctx context.Context, extension string, key []byte, now time.Time) error {
	result, err := s.write.ExecContext(ctx, "UPDATE extension_records SET marked_at = ? WHERE extension = ? AND key = ?", now.UnixMilli(), extension, key)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n == 0 {
		err = recordNotFound(extension)
	}
	return err
}

// DeleteExtensionRecord は, 記録を削除する. 出力の item は削除しない. 無ければ何もしない.
func (s *Store) DeleteExtensionRecord(ctx context.Context, extension string, key []byte) error {
	_, err := s.write.ExecContext(ctx, "DELETE FROM extension_records WHERE extension = ? AND key = ?", extension, key)
	return err
}

func recordNotFound(extension string) error {
	return fmt.Errorf("拡張機能 %q の記録: %w", extension, ErrNotFound)
}

// NoteExtensions は, 登録されている拡張機能の時刻を now にする. 登録されていないが, 記録か, 作った item がある拡張機能は, 初めて見つけた時だけ now にする.
func (s *Store) NoteExtensions(ctx context.Context, registered []string, now time.Time) error {
	tx, err := s.write.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	for _, name := range registered {
		if _, err := tx.ExecContext(ctx, "INSERT INTO extension_registrations (name, last_seen) VALUES (?, ?) ON CONFLICT (name) DO UPDATE SET last_seen = excluded.last_seen", name, now.UnixMilli()); err != nil {
			return err
		}
	}
	// 記録は自身が作った item だけを指すので, 記録のある拡張機能は全て made_by に現れる.
	// DISTINCT で INSERT OR IGNORE に渡す行を拡張機能ごとに 1 行に減らす.
	if _, err := tx.ExecContext(ctx, "INSERT OR IGNORE INTO extension_registrations (name, last_seen) SELECT DISTINCT made_by, ? FROM items WHERE made_by IS NOT NULL", now.UnixMilli()); err != nil {
		return err
	}
	return tx.Commit()
}

// AbsentExtension は, 長い間登録されていない拡張機能と, 片付けの候補になるものの数.
type AbsentExtension struct {
	Name     string
	LastSeen time.Time
	Records  int // このマシンの記録
	Items    int // 作った item
}

// AbsentExtensions は, before より前から登録されておらず, 作った item が残っている拡張機能を, 名前の順に返す. 何も削除しない.
func (s *Store) AbsentExtensions(ctx context.Context, before time.Time) ([]AbsentExtension, error) {
	rows, err := s.read.QueryContext(ctx, `SELECT * FROM (
			SELECT name, last_seen,
				(SELECT count(*) FROM extension_records WHERE extension = name) AS records,
				(SELECT count(*) FROM items WHERE made_by = name) AS made
			FROM extension_registrations WHERE last_seen < ?
		) WHERE made > 0 ORDER BY name`, before.UnixMilli())
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var absent []AbsentExtension
	for rows.Next() {
		var a AbsentExtension
		var seen int64
		if err := rows.Scan(&a.Name, &seen, &a.Records, &a.Items); err != nil {
			return nil, err
		}
		a.LastSeen = time.UnixMilli(seen)
		absent = append(absent, a)
	}
	return absent, rows.Err()
}
