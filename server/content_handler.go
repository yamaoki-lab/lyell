package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/blobstore"
	"github.com/yamaoki-lab/lyell/internal/itemstore"
)

// revision と item の中身を開くパスの接頭辞. 後ろに <id>/content が続く.
const (
	revisionsPath = "/lyell/api/v1alpha1/revisions/"
	itemsPath     = "/lyell/api/v1alpha1/items/"
)

// headCacheControl は, 同じパスの中身が変わりうる時の Cache-Control. item の head は動き, 拡張機能は後で別の出力を使うことがあるので, 保存した中身を ETag で毎回確かめさせる.
const headCacheControl = "private, no-cache"

// maxOutputHops は, 1回のリクエストで, 拡張機能が返した出力を続けて開く回数の上限. 出力も拡張機能の item でありうるので, 互いを返し続けても終わるようにする.
const maxOutputHops = 8

// entityTagPattern は, 拡張機能が返せる ETag の形式. If-None-Match をコンマで区切って読めるよう, コンマを含めない.
var entityTagPattern = regexp.MustCompile(`^(W/)?"[!#-+\--~]*"$`)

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
	h.open(w, r, id, false, blobCacheControl, nil, 0)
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
	h.open(w, r, item.Head, true, headCacheControl, nil, 0)
}

// open は, revision を開く. asItem は, item の head として開くかどうか. output は, 拡張機能の出力として開く時に, その拡張機能が返した結果. hops は, ここまでに開いた拡張機能の出力の数.
func (h *contentHandler) open(w http.ResponseWriter, r *http.Request, id itemstore.ID, asItem bool, blobCache string, output *extension.OpenResult, hops int) {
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
		contentType, variant := "", ""
		if output != nil {
			contentType = output.ContentType
			variant = headerVariant(contentType, setContentSecurityPolicy(w.Header(), *output))
		}
		err := h.blobs.serve(w, r, rev.Content.Blob, contentType, variant, blobCache)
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
	result, err := h.service.openExtension(ctx, item.Extension, rev, r.Method == http.MethodHead, asItem, lent)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	if result.RevisionID == "" {
		h.stream(w, r, result)
		return
	}
	outputID, err := h.service.outputRevision(ctx, item.Extension, result.RevisionID)
	if err == nil && hops == maxOutputHops {
		err = fmt.Errorf("拡張機能 %q の出力が %d 回より多く続きました", item.Extension, maxOutputHops)
	}
	if err != nil {
		h.fail(w, r, h.service.connectError(ctx, err))
		return
	}
	// 出力は revision の ID で返されるので, 記録された時の状態で開く.
	h.open(w, r, outputID, false, headCacheControl, &result, hops+1)
}

// outputRevision は, 拡張機能 name が返した出力の revision を, name が作った item のものか確かめて返す.
func (s *itemService) outputRevision(ctx context.Context, name, revisionID string) (itemstore.ID, error) {
	id, err := parseID(revisionID)
	if err != nil {
		return itemstore.ID{}, fmt.Errorf("拡張機能 %q が返した出力: %w", name, err)
	}
	rev, err := s.items.Revision(ctx, id)
	if err != nil {
		return itemstore.ID{}, err
	}
	item, err := s.items.Item(ctx, rev.ItemID)
	if err != nil {
		return itemstore.ID{}, err
	}
	if item.MadeBy != name {
		return itemstore.ID{}, fmt.Errorf("拡張機能 %q が, 自身が作っていない item の revision %s を返しました", name, id)
	}
	return id, nil
}

// derivedFromHeads は, derived_from が指す item の head を1回だけ調べ, ハンドルが返す revision もそれに固定する. このマシンに無い item は含めない.
func (h *handle) derivedFromHeads(ctx context.Context, links []itemstore.Link) (map[string]string, error) {
	heads := make(map[string]string)
	for _, link := range links {
		if link.Type != itemstore.LinkDerivedFrom || link.Target.Item == (itemstore.ID{}) {
			continue
		}
		item, err := h.items.Item(ctx, link.Target.Item)
		if errors.Is(err, itemstore.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		heads[item.ID.String()] = h.pin(item).String()
	}
	return heads, nil
}

// openExtension は, 拡張機能に revision を開かせる. HEAD 以外では, 必ずストリームがある.
func (s *itemService) openExtension(ctx context.Context, name string, rev itemstore.Revision, headOnly, asItem bool, lent *openHandle) (extension.OpenResult, error) {
	ext, err := s.extension(name)
	if err != nil {
		return extension.OpenResult{}, err
	}
	heads, err := lent.derivedFromHeads(ctx, rev.Links)
	if err != nil {
		return extension.OpenResult{}, s.connectError(ctx, err)
	}
	result, err := ext.Open(ctx, extension.OpenRequest{Revision: revisionToProto(rev), HeadOnly: headOnly, DerivedFromHeads: heads, AsItem: asItem, Handle: lent})
	if err == nil {
		if err = checkOpenResult(name, result, headOnly); err != nil && result.Stream != nil {
			_ = result.Stream.Close()
		}
	}
	var unavailable *extension.UnavailableError
	if errors.As(err, &unavailable) {
		switch unavailable.Reason {
		case extension.EnvironmentUnmet:
			return extension.OpenResult{}, failedPrecondition(apiv1alpha1.PreconditionViolationType_PRECONDITION_VIOLATION_TYPE_EXTENSION_ENVIRONMENT_UNMET, name, unavailable)
		case extension.InputMissing:
			return extension.OpenResult{}, failedPrecondition(apiv1alpha1.PreconditionViolationType_PRECONDITION_VIOLATION_TYPE_EXTENSION_INPUT_MISSING, name, unavailable)
		case extension.NotResponding:
			return extension.OpenResult{}, connect.NewError(connect.CodeUnavailable, unavailable)
		}
	}
	if err != nil {
		return extension.OpenResult{}, s.connectError(ctx, err)
	}
	return result, nil
}

func checkOpenResult(name string, result extension.OpenResult, headOnly bool) error {
	switch {
	case result.Stream != nil && result.RevisionID != "":
		return fmt.Errorf("拡張機能 %q がストリームと出力の revision の両方を返しました", name)
	case result.Stream == nil && result.RevisionID == "" && !headOnly:
		return fmt.Errorf("拡張機能 %q がストリームも出力の revision も返しませんでした", name)
	case result.ETag != "" && !entityTagPattern.MatchString(result.ETag):
		return fmt.Errorf("拡張機能 %q が返した ETag %q の形式が不正です", name, result.ETag)
	}
	return nil
}

// matchesETag は, If-None-Match の値に etag があるかを, 弱い比較 (W/ の有無を区別しない) で返す.
func matchesETag(r *http.Request, etag string) bool {
	for _, value := range r.Header.Values("If-None-Match") {
		for candidate := range strings.SplitSeq(value, ",") {
			candidate = strings.TrimSpace(candidate)
			if candidate == "*" || strings.TrimPrefix(candidate, "W/") == strings.TrimPrefix(etag, "W/") {
				return true
			}
		}
	}
	return false
}

// stream は, 拡張機能が開いたストリームを返す. ETag が無ければ, 開くたびに同じ中身かどうか分からないので, 保存させない.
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
	setContentSecurityPolicy(hdr, result)
	if result.ETag != "" {
		hdr.Set("Cache-Control", headCacheControl)
		hdr.Set("ETag", result.ETag)
		// Seek できないストリームと HEAD でも 304 を返すため, ServeContent に任せない.
		if matchesETag(r, result.ETag) {
			hdr.Del("Content-Type")
			w.WriteHeader(http.StatusNotModified)
			return
		}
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

// setContentSecurityPolicy は, 拡張機能が返すページを, 組み込む側のオリジンとして実行させない. 付けたポリシーを返す.
func setContentSecurityPolicy(hdr http.Header, result extension.OpenResult) string {
	policy := "sandbox"
	if result.ContentSecurityPolicy != nil {
		policy = *result.ContentSecurityPolicy
	}
	if policy != "" {
		hdr.Set("Content-Security-Policy", policy)
	}
	return policy
}

// headerVariant は, 拡張機能が出力に付ける Content-Type とポリシーを表す, ETag に足す文字列.
// 拡張機能は同じ blob に別の Content-Type やポリシーを付けることがあるので, blob の SHA-256 だけを ETag にすると, 保存済みのクライアントに 304 が返り, 古いヘッダが使われ続ける.
func headerVariant(contentType, policy string) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%q %q", contentType, policy))
	return hex.EncodeToString(sum[:8])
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
