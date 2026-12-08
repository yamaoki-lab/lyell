package itemstore

import (
	"context"
	"fmt"
)

// Progress は, 記録された revision を順に読む拡張機能の位置. どちらも Recorded.Number で表す.
type Progress struct {
	// Processed は, 拡張機能が処理を終えた番号. まだ無ければ 0.
	Processed int64
	// Latest は, 最後に割り当てた番号. まだ無ければ 0. その revision が削除されても戻らない.
	Latest int64
}

// Progress は, extension の位置を返す.
func (s *Store) Progress(ctx context.Context, extension string) (Progress, error) {
	var p Progress
	// 最新の番号を revisions の最大値から求めると, 最後の revision を削除した時に値が戻ってしまい, その revision を処理し終えた拡張機能からの報告が拒否される. AUTOINCREMENT が保持するカウンタの値は戻らない.
	err := s.read.QueryRowContext(ctx, `SELECT
		coalesce((SELECT number FROM extension_progress WHERE extension = ?), 0),
		coalesce((SELECT seq FROM sqlite_sequence WHERE name = 'revisions'), 0)`, extension).Scan(&p.Processed, &p.Latest)
	return p, err
}

// SetProcessed は, extension が number まで処理を終えたことを保存する. 最新の番号を超える値と負の値は ErrInvalid で拒否する. 保存済みの番号以下なら, 何も書き込まずに nil を返す.
func (s *Store) SetProcessed(ctx context.Context, extension string, number int64) error {
	if err := ValidateExtensionName(extension); err != nil {
		return err
	}
	// 最新の番号も保存済みの番号も戻らないので, 書き込みの前に読んだ値で判断してよい.
	p, err := s.Progress(ctx, extension)
	if err != nil {
		return err
	}
	if number < 0 || number > p.Latest {
		return fmt.Errorf("%w: 指定された番号が %d です (0 以上, 最新の番号 %d 以下である必要があります)", ErrInvalid, number, p.Latest)
	}
	if number <= p.Processed {
		return nil
	}
	// 同時に呼ばれ, 先により大きい番号が保存されていれば, そのまま残す.
	_, err = s.write.ExecContext(ctx, `INSERT INTO extension_progress (extension, number) VALUES (?, ?)
		ON CONFLICT (extension) DO UPDATE SET number = max(number, excluded.number)`, extension, number)
	return err
}
