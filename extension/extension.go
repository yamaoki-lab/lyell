// Package extension は, Lyell を組み込むプロダクトが登録する拡張機能の契約を定義する.
//
// 拡張機能は, 返すメディアタイプとセキュリティポリシーに責任を持つ.
// 同時に複数のリクエストから呼び出されても安全でなければならない.
// ストリームが閉じられるか context がキャンセルされたら, 処理を終える.
// 入力は Lyell が貸し出すハンドルを通じてのみ読み取る. 他の方法で読み取った入力は GC から見えない.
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
	// Open は, revision の中身を読み取るストリームと, 応答のヘッダを返す.
	Open(context.Context, OpenRequest) (OpenResult, error)
}

// Registration は, サーバ起動時に登録する拡張機能の名前と実装.
type Registration struct {
	Name      string
	Extension Extension
}

// ValidateRequest は, 保存前の revision の検査に渡す. Revision の ID は未割り当てで空.
type ValidateRequest struct {
	Revision *apiv1alpha1.Revision
}

// OpenRequest は, 開く revision と, ヘッダのみが必要かどうかを示す.
type OpenRequest struct {
	Revision *apiv1alpha1.Revision
	HeadOnly bool
}

// OpenResult は, 拡張機能が返すストリームと HTTP ヘッダの値.
// HEAD では, ストリームがあっても読み取らずに閉じる.
type OpenResult struct {
	Stream io.ReadCloser
	// ContentType が空なら application/octet-stream を送る.
	ContentType string
	// ContentSecurityPolicy が nil なら既定のポリシーを送る. 空文字列を指すなら送らない.
	ContentSecurityPolicy *string
}
