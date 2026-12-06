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
	// ErrHandleClosed は, ハンドルを貸し出した呼び出しが終わったこと.
	ErrHandleClosed = errors.New("ハンドルの貸し出しは終わっています")
)

// Handle は, 1回の呼び出しの間だけ貸し出す, 入力を読み取る手段. 複数の goroutine から同時に使える.
//
// 対象範囲は, 呼び出しの revision の親とリンク先から始まり, Read と OwnItems で読んだ revision の親とリンク先に広がる. これを繰り返して, 何段でも辿れる.
// Open では, 返したストリームを Lyell が閉じるまで使える. リクエストの context が終了すると, Lyell はすぐにストリームを閉じる. Validate では, Validate が戻るまで使える.
type Handle interface {
	// Read は, 対象範囲の revision を返す. item を指定すると, この呼び出しで最初に読んだ時点の head を返し, 後で head が動いても同じ revision を返す. 間引かれた revision では Content が nil になる.
	Read(ctx context.Context, target *apiv1alpha1.LinkTarget) (*apiv1alpha1.Revision, error)
	// OpenBlob は, Read または OwnItems で読んだ revision の blob を開く. 呼び出し側が閉じる.
	OpenBlob(ctx context.Context, revisionID string) (io.ReadCloser, error)
	// OwnItems は, 対象範囲の target にリンクの連鎖で届く, この拡張機能の item の head を, item の ID 順に 1 ページ分返す. 親は辿らないので, 古い revision だけが持つリンクでは見つからない.
	OwnItems(ctx context.Context, req OwnItemsRequest) ([]*apiv1alpha1.Revision, error)
}

// OwnItemsRequest は, OwnItems の条件.
type OwnItemsRequest struct {
	Target *apiv1alpha1.LinkTarget
	// After は, 前のページの最後の item の ID. 空なら先頭から返す. 空のページが返れば, 続きは無い.
	After string
}
