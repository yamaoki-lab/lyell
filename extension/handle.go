package extension

import (
	"context"
	"errors"
	"io"

	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
)

// ハンドルのエラー. errors.Is で判別する.
var (
	// ErrOutOfScope は, 呼び出しの対象範囲に無いものを読もうとしたこと.
	ErrOutOfScope = errors.New("この呼び出しの対象範囲にありません")
	// ErrNotOnMachine は, リンク先, またはその中身がこのマシンに無いこと. GC の候補も, 無いものとして扱う.
	ErrNotOnMachine = errors.New("このマシンにありません")
	// ErrNoBlob は, revision が blob を持たないこと. 拡張機能の item は, データとリンクを読めるが, 開けない.
	ErrNoBlob = errors.New("revision は blob を持ちません")
	// ErrHandleClosed は, ハンドルを貸し出した呼び出しが終わったか, 借りたハンドルを返却したか, サーバが閉じられたこと.
	ErrHandleClosed = errors.New("ハンドルの貸し出しは終わっています")
)

// Handle は, 1回の呼び出しの間だけ貸し出す, 入力を読み取る手段. 複数の goroutine から同時に使える.
//
// 対象範囲は, 呼び出しの revision の親とリンク先から始まり, Read と OwnItems で読んだ revision の親とリンク先に広がる. これを繰り返して, 何段でも辿れる.
// Open では, 返したストリームを Lyell が閉じるまで使える. リクエストの context が終了すると, Lyell はすぐにストリームを閉じる. Validate では, Validate が戻るまで使える. RecordedReader の Borrow で借りたものは, 返却するまで使える.
type Handle interface {
	// Read は, 対象範囲の revision を返す. item を指定すると, この呼び出しで最初に読んだ時点の head を返し, 後で head が動いても同じ revision を返す. 間引かれた revision では Content が nil になる.
	Read(ctx context.Context, target *apiv1alpha1.LinkTarget) (*apiv1alpha1.Revision, error)
	// OpenBlob は, Read または OwnItems で読んだ revision の blob を開く. 呼び出し側が閉じる.
	OpenBlob(ctx context.Context, revisionID string) (io.ReadCloser, error)
	// OwnItems は, 対象範囲の target にリンクの連鎖で届く, この拡張機能の item と, この拡張機能が作った item の head を, item の ID 順に 1 ページ分返す. 親は辿らないので, 古い revision だけが持つリンクでは見つからない.
	OwnItems(ctx context.Context, req OwnItemsRequest) ([]*apiv1alpha1.Revision, error)
}

// OwnItemsRequest は, OwnItems の条件.
type OwnItemsRequest struct {
	Target *apiv1alpha1.LinkTarget
	// After は, 前のページの最後の item の ID. 空なら先頭から返す. 空のページが返れば, 続きは無い.
	After string
}

// OpenHandle は, Open に貸し出すハンドル. 読み取りに加えて, 出力を item として保存できる. 対象範囲には, 開いている item も入る. そのため, 古い revision を開いた時も, その item の今の head を読める.
//
// blob, item, 記録の順に書き込む. 途中で止まっても, どこからも参照されない blob か, リンクから見つけられる item が残るだけで済む.
type OpenHandle interface {
	Handle
	// RecordHandle の Record で読んだ記録の revision は, 対象範囲に入る.
	RecordHandle
	JobHandle
	FileHandle
	// SetRecord は, キー key の記録を, この拡張機能が作った item の revision を指すように書き, 使用中の印を付ける. 既にあれば置き換える.
	SetRecord(ctx context.Context, key []byte, revisionID string) error
	// WriteBlob は, data を最後まで読んで blob として保存し, CreateItem の blob_sha256 に渡す SHA-256 と, バイト数を返す. data の読み取りがエラーになれば, 何も保存しない.
	WriteBlob(ctx context.Context, data io.Reader) (sha256 string, size int64, err error)
	// CreateItem は, API の CreateItem と同じ検査をして, 出力の item を作る. Lyell は, 作った拡張機能の名前を item に記録し, 開いている item への derived_from と belongs_to のリンクを加える. 作った item は対象範囲に入る.
	// ITEM_KIND_EXTENSION の item では, その拡張機能の Validate を呼ぶ. 自身の item を作る時は, Open の中から自身の Validate が呼ばれる. 登録されていなければ失敗する.
	CreateItem(ctx context.Context, req *apiv1alpha1.CreateItemRequest) (*apiv1alpha1.CreateItemResponse, error)
}
