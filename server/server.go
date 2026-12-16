// Package server は, Lyell の API (lyell.api.v1alpha1) を http.Handler として提供する.
//
// Lyell は単独のサーバではなく, 製品のバックエンドに組み込む部品である. HTTP サーバの管理 (http.Server, TLS) は組み込む側が行い, Lyell は Register で ServeMux に API のパスを登録することのみを担う. 登録するパスは全て /lyell で始まるため, 製品自身のパスとは重複しない.
//
//	srv, err := server.Open(ctx, server.Config{DBPath: "lyell.db", BlobDir: "blobs"})
//	if err != nil {
//		return err
//	}
//	defer srv.Close()
//	mux := http.NewServeMux()
//	srv.Register(mux)
package server

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"time"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
	"github.com/yamaoki-lab/lyell/internal/blobstore"
	"github.com/yamaoki-lab/lyell/internal/childextension"
	"github.com/yamaoki-lab/lyell/internal/childproc"
	"github.com/yamaoki-lab/lyell/internal/itemstore"
	"github.com/yamaoki-lab/lyell/internal/jobqueue"
)

// Config は, Open に渡す設定. DBPath と BlobDir は, 組にして使う. DB が参照する blob は BlobDir にしか無いので, 同じ DB をいつも同じ BlobDir で開き, 移動や複製の時も両方を揃える.
//
// フィールドを追加した時に呼び出し側のコードの変更を不要にするため, 引数を並べずに構造体で受け取る. 指定しなかったフィールドはゼロ値になる.
type Config struct {
	// DBPath は, item と revision を記録する SQLite の DB ファイル. 存在しなければ作成する. 実行中の子プロセスの記録も, 隣のディレクトリ (DBPath + "-children") に置く. 1 つの Server だけが DB を開くためのロックファイル (DBPath + "-lock") も隣に置き, 閉じた後も残す.
	DBPath string
	// BlobDir は, blob を保存するディレクトリ.
	BlobDir string
	// Logger は, 後から調べられるよう重要なイベント (schema version を上げた, 内部エラー等) を出力する先. nil なら出力しない.
	Logger *slog.Logger
	// Extensions は, 起動時に登録する拡張機能. 名前は重複できない.
	Extensions []extension.Registration
	// ChildExtensions は, 子プロセスで実行する拡張機能. 名前は, Extensions とも重複できない.
	ChildExtensions []ChildExtension
	// JobCores は, 拡張機能等のバックグラウンドのジョブが, 同時に使うコア数の上限. 1 未満なら, マシンのコア数.
	JobCores int
}

// Server は, 開いた DB と blob の保存先を持ち, API を提供する.
type Server struct {
	items      *itemstore.Store
	extensions map[string]extension.Extension
	service    *itemService
	blobs      *blobstore.Store
	log        *slog.Logger
	signal     *recordedSignal
	loans      *loans
	jobs       *jobqueue.Queue
	lending    *blobstore.Lending
	children   []*childextension.Proxy
	ledger     *childproc.Ledger
	unlock     func() error
}

// Open は, DB と blob の保存先を開く. DB の schema version が古ければ, 最新の schema version まで上げる. blob の保存先に中断した書き込みの古い一時ファイルが残っていれば消す (blobstore.LocalStore.RemoveStaleTemp). 落ちた Lyell が残した拡張機能の子プロセスがあれば, 止める. 最後に, 購読する拡張機能 (extension.Subscriber) にリーダを渡す.
//
// 1 つの Server が, Close するまで DB を専有する. 他の Server が開いていれば, 何も変えずに ErrInUse を返す. 記録の通知は Server ごとに独立しているので, 同じ DB を 2 つの Server で開くと, 一方の記録がもう一方に伝わらない.
func Open(ctx context.Context, cfg Config) (_ *Server, err error) {
	if cfg.DBPath == "" {
		return nil, errors.New("DB ファイル (DBPath) が指定されていません")
	}
	if cfg.BlobDir == "" {
		return nil, errors.New("blob の保存先 (BlobDir) が指定されていない")
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	ledgerDir := cfg.DBPath + "-children"
	ledger := childproc.NewLedger(ledgerDir)
	children, registrations := childExtensions(cfg.ChildExtensions, ledger, log)
	extensions, err := registerExtensions(slices.Concat(cfg.Extensions, registrations))
	if err != nil {
		return nil, err
	}
	// 以下の後片付けは, 他の Server が使っているものに触れないよう, ロックを取ってから行う.
	unlock, err := lockDB(cfg.DBPath)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, unlock())
		}
	}()
	// 残った子プロセスは, 新しく起動する子プロセスと同じファイルを使っていることがある.
	if err := childproc.StopLeftovers(ledgerDir); err != nil {
		log.WarnContext(ctx, "落ちた Lyell が残した子プロセスの後片付けに失敗した", "err", err)
	}
	local := blobstore.NewLocalStore(cfg.BlobDir)
	// 落ちた Put が残した書きかけの一時ファイルを消す. 消せなくても blob の読み書きには影響しないので, 記録して続ける.
	if err := local.RemoveStaleTemp(); err != nil {
		log.WarnContext(ctx, "blob の書きかけの一時ファイルを消せなかった", "err", err)
	}
	blobs := blobstore.New(local)
	signal := newRecordedSignal()
	lending := blobstore.NewLending(blobs)
	if err := lending.RemoveStale(); err != nil {
		log.WarnContext(ctx, "拡張機能に貸し出したファイルの残骸を消せなかった", "err", err)
	}
	items, err := itemstore.Open(ctx, itemstore.Config{Path: cfg.DBPath, Blobs: blobs, Logger: log, Recorded: signal.recorded})
	if err != nil {
		return nil, err
	}
	if err := items.NoteExtensions(ctx, slices.Collect(maps.Keys(extensions)), time.Now()); err != nil {
		return nil, errors.Join(err, items.Close())
	}
	jobs := jobqueue.New(jobqueue.Config{Cores: cfg.JobCores, Logger: log})
	service := &itemService{items: items, blobs: blobs, log: log, extensions: extensions, jobs: jobs, lending: lending}
	s := &Server{items: items, blobs: blobs, log: log, extensions: extensions, service: service, signal: signal, loans: &loans{}, jobs: jobs, lending: lending, children: children, ledger: ledger, unlock: unlock}
	// 拡張機能は, 渡されたリーダをすぐに使うことがある.
	subscribe(slices.Concat(cfg.Extensions, registrations), service, signal, s.loans)
	return s, nil
}

// maxMessageBytes は, ItemService が受け付けるメッセージの展開後のサイズの上限. blob のバイト列は blob の HTTP エンドポイントを経由するため, この上限は適用されない.
const maxMessageBytes = 1 << 20

// Register は, API のパスを mux に登録する. パスは API のバージョンだけで決まり, 製品ごとには変えられない. CORS のヘッダは付けないので, 必要なら, 組み込む側がミドルウェアで付ける.
func (s *Server) Register(mux *http.ServeMux) {
	// connect-go はデフォルトではメッセージのサイズを制限せず, gzip も受け付ける. 上限が無いと, 小さな gzip のリクエストであっても, バリデーションの前に極めて大きなメッセージが展開されてしまう.
	mux.Handle(apiv1alpha1connect.NewItemServiceHandler(s.service, connect.WithReadMaxBytes(maxMessageBytes)))
	mux.Handle(newJobServiceHandler(s.jobs))
	b := &blobHandler{blobs: s.blobs, log: s.log}
	// GET のパターンは HEAD にも一致する. 他のメソッドには, mux が 405 を返す.
	mux.HandleFunc("GET "+blobPath, b.get)
	mux.HandleFunc("PUT "+blobPath, b.put)
	c := &contentHandler{service: s.service, blobs: b, errors: connect.NewErrorWriter()}
	mux.HandleFunc("GET "+revisionsPath+"{id}/content", c.revision)
	mux.HandleFunc("GET "+itemsPath+"{id}/content", c.item)
}

// Close は, リーダと, それを通じて貸し出したハンドルを使えなくし, 実行中のジョブをキャンセルして終わるのを待ち, 拡張機能の子プロセスを止め, DB を閉じ, ロックを外して他の Server が開けるようにする. 処理中のリクエストが全て終了してから (http.Server.Shutdown の後で) 呼ぶ.
// 拡張機能のストリームと JobService の WatchJobs は終わらないことがあり, Shutdown はそれを待ち続ける. 組み込む側は, http.Server の BaseContext に渡した context をキャンセルして, それらを終わらせる.
func (s *Server) Close() error {
	// DB を閉じたことによるエラーを ErrReaderClosed にするため, 先にリーダを閉じる.
	s.signal.close()
	s.loans.close()
	s.jobs.Close()
	for _, child := range s.children {
		_ = child.Close()
	}
	return errors.Join(s.ledger.Close(), s.lending.Close(), s.items.Close(), s.unlock())
}

// anonymous は, 認証を経ない経路からの記録の author.
const anonymous = "anonymous"

// author は, リクエストの context から, 記録する利用者とマシンを決める. author を決める処理はここだけにし, 認証を実装する時はここを差し替える. 現在は認証が無いので, 常に anonymous を返す.
func author(context.Context) (user, machine string) {
	return anonymous, anonymous
}
