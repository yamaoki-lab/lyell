package extension

import (
	"context"
	"errors"

	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
)

// Subscriber は, 記録された revision を順に読む拡張機能が, Extension に加えて実装する. 守るべき事項はパッケージのコメントを参照.
type Subscriber interface {
	// Subscribe は, サーバの起動時に1回だけ呼ばれる. すぐに戻り, 読み取りは自身の goroutine で行う.
	Subscribe(SubscribeRequest)
}

// SubscribeRequest は, 購読する拡張機能に渡すリーダ.
type SubscribeRequest struct {
	Reader RecordedReader
}

// ErrReaderClosed は, サーバが閉じられ, リーダを使えなくなったことを表す.
var ErrReaderClosed = errors.New("サーバが閉じられたので, リーダは使えません")

// RecordedReader は, 1つの拡張機能のリーダ. サーバが閉じられた後は ErrReaderClosed を返す.
type RecordedReader interface {
	// Progress は, 自身が処理を終えた番号と, 最新の番号を返す.
	Progress(context.Context) (Progress, error)
	// ReadAfter は, 番号が number より後の revision を, 番号順に1ページ返す. 最後の番号を渡すと次のページを読める. 1つも無ければ, 記録されるか, ctx が終了するか, サーバが閉じられるまで待つ.
	ReadAfter(ctx context.Context, number int64) ([]Recorded, error)
	// ReportProcessed は, number までの全ての revision の処理を終えたことを保存する. 最新の番号を超える値は拒否する. 保存済みの番号より小さい値では, 保存済みの番号は変わらない.
	ReportProcessed(ctx context.Context, number int64) error
}

// Progress は, 拡張機能がどこまで処理を終えたか.
type Progress struct {
	// Processed は, 処理を終えたと最後に報告した番号. 報告したことが無ければ 0.
	Processed int64
	// Latest は, このマシンで最後に割り当てられた番号. 何も記録されていなければ 0.
	Latest int64
}

// Recorded は, このマシンに記録された1つの revision.
type Recorded struct {
	// Number は, このマシンで revision を書き込んだ順の番号. 1 から始まって増える. 削除された revision の番号は欠番になる.
	Number     int64
	ItemID     string
	RevisionID string
	ItemKind   apiv1alpha1.ItemKind
	// Extension は, item の中身を用意する拡張機能の名前. ITEM_KIND_EXTENSION の item だけが持つ.
	Extension string
}
