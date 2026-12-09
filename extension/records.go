package extension

import (
	"context"
	"errors"
	"time"
)

// ErrNoRecord は, 指定したキーの記録が無いこと.
var ErrNoRecord = errors.New("記録がありません")

// Record は, 拡張機能が自身で決めたキーの下に, このマシンでどの出力を使うかを残す記録. 別のマシンには運ばれない.
type Record struct {
	// Key は, 1 バイト以上 1024 バイト以下. Lyell は読まない.
	Key []byte
	// RevisionID は, この拡張機能が作った item の revision.
	RevisionID string
	// MarkTime は, 最後に使用中の印を付けた時刻.
	MarkTime time.Time
}

// RecordHandle は, 拡張機能自身の記録を扱う. 他の拡張機能の記録には届かない.
type RecordHandle interface {
	// Record は, 記録を返す. 無ければ ErrNoRecord を返す.
	Record(ctx context.Context, key []byte) (Record, error)
	// MarkRecord は, 記録に使用中の印を付ける. 無ければ ErrNoRecord を返す.
	MarkRecord(ctx context.Context, key []byte) error
	// DeleteRecord は, 記録を削除する. 出力の item は残る. 記録が無くても成功する.
	DeleteRecord(ctx context.Context, key []byte) error
}

// ReviewRequest は, 長い間印の付いていない記録について, 使用中かを尋ねる.
type ReviewRequest struct {
	Records []Record
	// Handle は, ReviewRecords が戻るまで使える.
	Handle RecordHandle
}
