package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"sync"
	"time"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/internal/blobstore"
	"github.com/yamaoki-lab/lyell/internal/itemstore"
)

// revision と item の中身を開くパスの接頭辞. 後ろに <id>/content が続く.
const (
	revisionsPath = "/lyell/api/v1alpha1/revisions/"
	itemsPath     = "/lyell/api/v1alpha1/items/"
)

// headCacheControl は, item のパスで blob を返す時の Cache-Control. head の指す revision が変わるため, 保存した中身を ETag で毎回確かめさせる.
const headCacheControl = "private, no-cache"

// contentHandler は, revision の中身を HTTP で返す. blob を持つ revision はその blob を, 拡張機能の item の revision は拡張機能が開いたストリームを返す. エラーは, RPC と同じものを Connect の JSON で返す.
type contentHandler struct {
	service *itemService
	blobs   *blobHandler
	errors  *connect.ErrorWriter
}

// revision は, 指定された revision を開く.
func (h *contentHandler) revision(w http.ResponseWriter, r *http.Request) {
	id, err := parseID(r.PathValue("id"))
	if err != nil {
		h.fail(w, r, invalidArgument("id", err))
		return
	}
	h.open(w, r, id, blobCacheControl)
}

// item は, リクエストが届いた時点の item の head を開く. 最新の中身を 1 回のリクエストで返すため, リダイレクトしない.
func (h *contentHandler) item(w http.ResponseWriter, r *http.Request) {
	id, err := parseID(r.PathValue("id"))
	if err != nil {
		h.fail(w, r, invalidArgument("id", err))
		return
	}
	item, err := h.service.items.Item(r.Context(), id)
	if err != nil {
		h.fail(w, r, h.service.connectError(r.Context(), err))
		return
	}
	w.Header().Set("Content-Location", revisionsPath+item.Head.String()+"/content")
	h.open(w, r, item.Head, headCacheControl)
}

func (h *contentHandler) open(w http.ResponseWriter, r *http.Request, id itemstore.ID, blobCache string) {
	ctx := r.Context()
	rev, err := h.service.items.Revision(ctx, id)
	if err != nil {
		h.fail(w, r, h.service.connectError(ctx, err))
		return
	}
	if rev.Content == nil {
		h.fail(w, r, connect.NewError(connect.CodeNotFound, fmt.Errorf("revision %s は間引かれています", id)))
		return
	}
	if rev.Content.Blob != (blobstore.Sum{}) {
		err := h.blobs.serve(w, r, rev.Content.Blob, blobCache)
		if errors.Is(err, fs.ErrNotExist) {
			h.fail(w, r, connect.NewError(connect.CodeNotFound, fmt.Errorf("revision %s の blob はこのマシンにありません", id)))
		} else if err != nil {
			h.fail(w, r, h.service.connectError(ctx, err))
		}
		return
	}
	item, err := h.service.items.Item(ctx, rev.ItemID)
	if err != nil {
		h.fail(w, r, h.service.connectError(ctx, err))
		return
	}
	// ハンドルは, 拡張機能がストリームを閉じ終えるまで貸し出す.
	lent := h.service.newOpenHandle(item.Extension, rev)
	defer lent.close()
	result, err := h.service.openExtension(ctx, item.Extension, rev, r.Method == http.MethodHead, lent)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.stream(w, r, result)
}

// openExtension は, 拡張機能に revision を開かせる. HEAD 以外では, 必ずストリームがある.
func (s *itemService) openExtension(ctx context.Context, name string, rev itemstore.Revision, headOnly bool, lent extension.OpenHandle) (extension.OpenResult, error) {
	ext, err := s.extension(name)
	if err != nil {
		return extension.OpenResult{}, err
	}
	result, err := ext.Open(ctx, extension.OpenRequest{Revision: revisionToProto(rev), HeadOnly: headOnly, Handle: lent})
	if err == nil && result.Stream == nil && !headOnly {
		err = fmt.Errorf("拡張機能 %q がストリームを返しませんでした", name)
	}
	var unavailable *extension.UnavailableError
	if errors.As(err, &unavailable) {
		switch unavailable.Reason {
		case extension.EnvironmentUnmet:
			return extension.OpenResult{}, failedPrecondition("EXTENSION_ENVIRONMENT_UNMET", name, unavailable)
		case extension.InputMissing:
			return extension.OpenResult{}, failedPrecondition("EXTENSION_INPUT_MISSING", name, unavailable)
		}
	}
	if err != nil {
		return extension.OpenResult{}, s.connectError(ctx, err)
	}
	return result, nil
}

// stream は, 拡張機能が開いたストリームを返す. 開くたびに中身が変わるかは分からないため, キャッシュに保存させない.
func (h *contentHandler) stream(w http.ResponseWriter, r *http.Request, result extension.OpenResult) {
	if result.Stream != nil {
		closeStream := sync.OnceFunc(func() { _ = result.Stream.Close() })
		defer closeStream()
		// 読み取りを待っている間にクライアントが切断しても, 読み取りを終わらせる.
		defer context.AfterFunc(r.Context(), closeStream)()
	}
	hdr := w.Header()
	hdr.Set("Content-Type", "application/octet-stream")
	if result.ContentType != "" {
		hdr.Set("Content-Type", result.ContentType)
	}
	hdr.Set("X-Content-Type-Options", "nosniff")
	hdr.Set("Cache-Control", "no-store")
	// 拡張機能が返すページを, 組み込む側のオリジンとして実行させない.
	policy := "sandbox"
	if result.ContentSecurityPolicy != nil {
		policy = *result.ContentSecurityPolicy
	}
	if policy != "" {
		hdr.Set("Content-Security-Policy", policy)
	}
	if r.Method == http.MethodHead {
		return
	}

	// 終わらないストリームのため, 組み込む側の http.Server の WriteTimeout を外す. ReadTimeout は, 本文の無いリクエストでは net/http が外している. 対応していない ResponseWriter では, そのまま送る.
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})
	out := &flushWriter{w: w, rc: rc}
	if rs, ok := result.Stream.(io.ReadSeeker); ok {
		// パイプの *os.File のように, メソッドはあっても Seek できないものがある.
		if _, err := rs.Seek(0, io.SeekCurrent); err == nil {
			http.ServeContent(out, r, "", time.Time{}, rs)
			return
		}
	}
	// 最初の中身を待たずに, 開けたことをクライアントに伝える.
	_ = rc.Flush()
	// 読み取り側の WriterTo を使わせず, 読み取るたびに書き込む.
	_, err := io.Copy(out, struct{ io.Reader }{result.Stream})
	if err != nil && r.Context().Err() == nil {
		h.service.log.ErrorContext(r.Context(), "拡張機能のストリームの送信中のエラー", "path", r.URL.Path, "err", err)
		// 途中までの中身を, 最後まで送ったように見せない.
		panic(http.ErrAbortHandler)
	}
}

// flushWriter は, 書き込むたびにクライアントへ送る.
type flushWriter struct {
	w  http.ResponseWriter
	rc *http.ResponseController
}

func (f *flushWriter) Header() http.Header    { return f.w.Header() }
func (f *flushWriter) WriteHeader(status int) { f.w.WriteHeader(status) }

func (f *flushWriter) Write(p []byte) (int, error) {
	n, err := f.w.Write(p)
	if err == nil {
		_ = f.rc.Flush()
	}
	return n, err
}

func (h *contentHandler) fail(w http.ResponseWriter, r *http.Request, err error) {
	w.Header().Del("Content-Location")
	w.Header().Set("Cache-Control", "no-store")
	// 応答を書けないのは, クライアントが切断した時だけである.
	_ = h.errors.Write(w, r, err)
}
