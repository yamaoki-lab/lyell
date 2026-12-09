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
