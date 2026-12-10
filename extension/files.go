package extension

import (
	"context"
	"os"
)

// LentFile は, ファイルとして貸し出した blob.
//
// 読み取り専用で, 書き込むと blob そのものが壊れることがある. 名前と場所は決まっていないので, 依存しない.
type LentFile struct {
	Path string
	// File は, 読み取り用に開いたファイル. パスに届かないプロセスにも渡せる.
	File *os.File
}

// FileHandle は, パスを読み書きするツールのために, 入力のファイルと作業ディレクトリを貸し出す.
//
// 貸し出したものは, ハンドルの貸し出しが終わると, Lyell が閉じて削除する. 必要な出力は, それまでに取り込む.
type FileHandle interface {
	// LendBlob は, Read または OwnItems で読んだ revision の blob を, ファイルとして貸し出す. blob がこのマシンに無ければ ErrNotOnMachine を返す.
	LendBlob(ctx context.Context, revisionID string) (LentFile, error)
	// WorkDir は, 出力を書き込む空のディレクトリを返す. 同じ呼び出しの中では, 同じディレクトリを返す.
	WorkDir() (string, error)
	// AdoptFile は, 作業ディレクトリのファイルを blob として取り込み, CreateItem の blob_sha256 に渡す SHA-256 と, バイト数を返す. name は, 作業ディレクトリからの相対パス. ファイルは作業ディレクトリから無くなる.
	// ファイルを閉じ, ツールの終了を待ってから呼ぶ. 書き込みが続いていると, blob が壊れる.
	AdoptFile(ctx context.Context, name string) (sha256 string, size int64, err error)
}
