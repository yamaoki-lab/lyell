// Package extension は, Lyell を組み込むプロダクトが登録する拡張機能の契約を定義する.
//
// 拡張機能は, 返すメディアタイプとセキュリティポリシーに責任を持つ.
// 同時に複数のリクエストから呼び出されても安全でなければならない.
// ストリームが閉じられるか context がキャンセルされたら, 処理を終える.
// 入力は Lyell が貸し出すハンドルを通じてのみ読み取る. 他の方法で読み取った入力は GC から見えない.
//
// # 記録された revision を読む
//
// Subscriber を実装した拡張機能は, このマシンに記録された全ての revision を, 記録された順に読める. Lyell は拡張機能を呼び出して知らせない. 拡張機能は準備ができた時に読む. 読むのが遅れても, Lyell や他の拡張機能を待たせない.
// 処理を終えた番号を報告すると Lyell が保存するので, 再起動の後は RecordedReader.Progress の Processed から続ける.
//
//   - 報告の前に停止すると, 同じ revision をもう一度読む. 2回処理しても安全なように実装する.
//   - 後から追加した拡張機能は, 追加する前に記録された revision も全て読む. 不要なら, 最初に最新の番号を報告し, そこから読む.
//   - 処理を実行するキュー (yamaoki-lab/lyell#46) は, 再起動をまたいで残らない. 失われてはならない処理は, キューに入れた時ではなく, 完了した時に処理を終えたと報告する.
//   - 記録された revision を読む拡張機能は, 自身が作った revision も読む. 自身が引き起こした revision を無視しないと, 出力の作成と読み取りが終わらなくなる. 自身の出力は Recorded の MadeBy で判別できる.
//   - 中身は RecordedReader.Borrow で 1 つずつ借りて読む. 記録された revision を全て読めるハンドルは無い. リンクで宣言していない入力を読むと, GC から見えないため.
package extension

import (
	"context"
	"io"

	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
)

// Extension は, 新しい revision のデータの検査と, revision を開く処理を行う.
type Extension interface {
	// Validate は, データを受け入れるなら nil を返す. 拒否した場合, エラーメッセージは API の呼び出し側に返される.
	Validate(context.Context, ValidateRequest) error
	// Open は, revision の中身を読み取るストリームと, 応答のヘッダを返す. このマシンの状態のために開けない時は *UnavailableError を返す. それ以外のエラーは内部エラーになり, メッセージは API の呼び出し側に返されない.
	Open(context.Context, OpenRequest) (OpenResult, error)
	// ReviewRecords は, 長い間印の付いていない自身の記録について答える. 使用中の記録には印を付け, 不要な記録は削除する. どちらもしなかった記録は残り, 次の機会にもう一度尋ねられる.
	// 記録を使わない拡張機能では呼ばれないので, nil を返せばよい.
	ReviewRecords(context.Context, ReviewRequest) error
}

// Registration は, サーバ起動時に登録する拡張機能の名前と実装.
type Registration struct {
	Name      string
	Extension Extension
}

// ValidateRequest は, 保存前の revision の検査に渡す. Revision の ID は未割り当てで空.
type ValidateRequest struct {
	Revision *apiv1alpha1.Revision
	Handle   Handle
}

// OpenRequest は, 開く revision と, ヘッダのみが必要かどうかを示す.
type OpenRequest struct {
	Revision *apiv1alpha1.Revision
	HeadOnly bool
	// DerivedFromHeads は, Revision の derived_from のリンクのうち item を指すものについて, Open を呼ぶ前に1回だけ調べた head の revision の ID. キーは item の ID. このマシンに無い item は含まない. Handle の Read も同じ revision を返すので, 読んだ入力と, 出力の元として記録する入力が食い違わない.
	DerivedFromHeads map[string]string
	// AsItem は, Revision を item の head として開いたことを表す (items/{id}/content). false なら, revision の ID で開いたことを表す (revisions/{id}/content). 拡張機能の出力として続けて開く場合も false.
	AsItem bool
	Handle OpenHandle
}

// OpenResult は, 拡張機能が返すストリームと HTTP ヘッダの値, または保存済みの出力.
// HEAD では, ストリームがあっても読み取らずに閉じる. HEAD ではストリームが無くてもよい.
type OpenResult struct {
	// RevisionID は, Stream の代わりに返す出力で, この拡張機能が作った item の revision. Lyell が, 通常の revision と同じように開く. 出力が asset なら ContentType と ContentSecurityPolicy も使い, 拡張機能の item なら, その拡張機能が返す値を使う.
	RevisionID string
	// ETag は, Stream の中身を表す HTTP の ETag ("v1" や W/"v1" のように引用符を含める. コンマは使えない). 同じバイト列の時だけ同じ値にし, 意味だけが同じなら W/ を付ける. Lyell は同じバイト列であることを確かめない.
	// 空でなければ, クライアントは中身を保存し, 毎回 ETag で確かめる. 空なら保存しない.
	ETag string
	// Stream は終わらなくてもよい. 読み取りが返るたびに, 中身をクライアントへ送る. io.Seeker も実装し, Seek に成功するなら, Range に応答する.
	// クライアントが切断すると, 読み取りの途中でも別の goroutine から Close を呼ぶ. Close は, 待っている Read を終わらせなければならない.
	Stream io.ReadCloser
	// ContentType が空なら application/octet-stream を送る.
	ContentType string
	// ContentSecurityPolicy が nil なら既定のポリシーを送る. 空文字列を指すなら送らない.
	ContentSecurityPolicy *string
}
