//go:build unix

package child_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/childextension"
	"github.com/yamaoki-lab/lyell/server"
)

// outputKey は, output が書く記録のキー.
const outputKey = "output"

var errRead = errors.New("読み取りの失敗")

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errRead }

// output は, 入力の blob を 2 回つなげた出力の item を作って記録し, 次からは記録から返す.
func output(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
	key := []byte(outputKey)
	if record, err := req.Handle.Record(ctx, key); err == nil {
		return extension.OpenResult{RevisionID: record.RevisionID}, req.Handle.MarkRecord(ctx, key)
	}
	input, err := req.Handle.Read(ctx, req.Revision.GetLinks().GetLinks()[0].GetTarget())
	if err != nil {
		return extension.OpenResult{}, err
	}
	if head := req.DerivedFromHeads[input.GetItemId()]; head != input.GetId() {
		return extension.OpenResult{}, fmt.Errorf("DerivedFromHeads = %q, want %q", head, input.GetId())
	}
	var readers []io.Reader
	for range 2 {
		blob, err := req.Handle.OpenBlob(ctx, input.GetId())
		if err != nil {
			return extension.OpenResult{}, err
		}
		defer func() { _ = blob.Close() }()
		readers = append(readers, iotest.HalfReader(blob)) // 1 回に届いた分より小さく読む
	}
	sum, _, err := req.Handle.WriteBlob(ctx, io.MultiReader(readers...))
	if err != nil {
		return extension.OpenResult{}, err
	}
	made, err := req.Handle.CreateItem(ctx, &apiv1alpha1.CreateItemRequest{Kind: apiv1alpha1.ItemKind_ITEM_KIND_ASSET, Content: &apiv1alpha1.RevisionContent{BlobSha256: sum}})
	if err != nil {
		return extension.OpenResult{}, err
	}
	own, err := req.Handle.OwnItems(ctx, extension.OwnItemsRequest{Target: &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_ItemId{ItemId: req.Revision.GetItemId()}}})
	if err != nil || len(own) == 0 || own[len(own)-1].GetId() != made.GetRevision().GetId() {
		return extension.OpenResult{}, fmt.Errorf("OwnItems() = %v, %w", own, err)
	}
	return extension.OpenResult{RevisionID: made.GetRevision().GetId()}, req.Handle.SetRecord(ctx, key, made.GetRevision().GetId())
}

// handleErrors は, 接続越しでもハンドルのエラーを判別できるかを返す. item は, 対象範囲に無い item.
func handleErrors(ctx context.Context, h extension.OpenHandle, item string) (extension.OpenResult, error) {
	_, scope := h.Read(ctx, &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_ItemId{ItemId: item}})
	_, record := h.Record(ctx, []byte("missing"))
	_, _, write := h.WriteBlob(ctx, io.MultiReader(strings.NewReader("partial"), failingReader{}))
	_, create := h.CreateItem(ctx, &apiv1alpha1.CreateItemRequest{})
	_, job := h.SubmitJob(ctx, extension.JobSpec{})
	return text(fmt.Sprint(errors.Is(scope, extension.ErrOutOfScope), errors.Is(record, extension.ErrNoRecord), errors.Is(write, errRead),
		connect.CodeOf(create), errors.Is(job, extension.ErrNoWorker)))
}

func TestHandle_Errors(t *testing.T) {
	f := start(t, self())
	f.wantOpen(f.mustCreate("errors "+f.mustCreate("pid")), 200, "true true true invalid_argument true")
	// 終わった呼び出しの ID では, 何も読めない.
	f.mustCreate("keep")
	f.wantOpen(f.mustCreate("kept"), 200, "true")
}

func TestHandle_Output(t *testing.T) {
	f := start(t, self())
	// 1 回に運ぶ量より大きい入力.
	input := strings.Repeat("0123456789", 20_000)
	digest := sha256.Sum256([]byte(input))
	sum := hex.EncodeToString(digest[:])
	if resp := f.request(t.Context(), "PUT", "blobs/sha256/"+sum, input); resp.StatusCode >= 300 {
		t.Fatalf("PUT = %d", resp.StatusCode)
	}
	asset, err := f.client.CreateItem(t.Context(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{Kind: apiv1alpha1.ItemKind_ITEM_KIND_ASSET, Content: &apiv1alpha1.RevisionContent{BlobSha256: sum}}))
	if err != nil {
		t.Fatal(err)
	}
	box := f.mustCreate("output", &apiv1alpha1.Link{
		Type:   apiv1alpha1.LinkType_LINK_TYPE_DERIVED_FROM,
		Target: &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_ItemId{ItemId: asset.Msg.GetItem().GetId()}},
	})
	for range 2 {
		if got := f.wantOpen(box, 200, ""); got != input+input {
			t.Errorf("出力 = %d バイト, want %d", len(got), 2*len(input))
		}
	}
	wantAssets := func(when string, want int) {
		t.Helper()
		list, err := f.client.ListItems(t.Context(), connect.NewRequest(&apiv1alpha1.ListItemsRequest{Filter: "item.kind = ITEM_KIND_ASSET"}))
		if err != nil || len(list.Msg.GetEntries()) != want {
			t.Errorf("%s: asset = %v, %v, want %d 個", when, list, err, want)
		}
	}
	wantAssets("2 回開いた後", 2)
	// 子プロセスが記録を削除するので, 次に開くと作り直す.
	if _, err := f.server.ReviewExtensions(t.Context(), server.ReviewOptions{UnmarkedFor: -time.Hour}); err != nil {
		t.Fatal(err)
	}
	f.wantOpen(box, 200, "")
	wantAssets("記録の削除の後", 3)
}

// blobProbe は, 最初の部分が届くまで子が読み取りエラーを返すのを待たせる.
type blobProbe struct {
	extension.OpenHandle
	received chan struct{}
	finished chan error
	partial  string
}

func (h *blobProbe) OpenBlob(_ context.Context, id string) (io.ReadCloser, error) {
	if id == "missing" {
		return nil, extension.ErrOutOfScope
	}
	return io.NopCloser(io.MultiReader(strings.NewReader("first"), iotest.ErrReader(extension.ErrNoBlob))), nil
}

func (h *blobProbe) WriteBlob(_ context.Context, r io.Reader) (string, int64, error) {
	buf := make([]byte, len("partial"))
	_, err := io.ReadFull(r, buf)
	h.partial = string(buf)
	close(h.received)
	if err != nil || string(buf) != "partial" {
		h.finished <- err
		return "", 0, err
	}
	_, err = io.Copy(io.Discard, r)
	h.finished <- err
	return "", 0, err
}

func (h *blobProbe) Read(ctx context.Context, _ *apiv1alpha1.LinkTarget) (*apiv1alpha1.Revision, error) {
	select {
	case <-h.received:
		return revision("received"), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type uploadFailure struct {
	ctx context.Context
	h   extension.Handle
}

func (r uploadFailure) Read([]byte) (int, error) {
	if _, err := r.h.Read(r.ctx, &apiv1alpha1.LinkTarget{}); err != nil {
		return 0, err
	}
	return 0, errRead
}

func blobErrors(ctx context.Context, h extension.OpenHandle) (extension.OpenResult, error) {
	if _, err := h.OpenBlob(ctx, "missing"); !errors.Is(err, extension.ErrOutOfScope) {
		return extension.OpenResult{}, fmt.Errorf("開く時: %v", err)
	}
	blob, err := h.OpenBlob(ctx, "broken")
	if err != nil {
		return extension.OpenResult{}, err
	}
	defer func() { _ = blob.Close() }()
	data, err := io.ReadAll(blob)
	if string(data) != "first" || !errors.Is(err, extension.ErrNoBlob) {
		return extension.OpenResult{}, fmt.Errorf("読み取り中: %q, %v", data, err)
	}
	// Open が戻った時のキャンセルとは独立に, WriteBlob 自身が送信を中断する.
	_, _, err = h.WriteBlob(context.WithoutCancel(ctx), io.MultiReader(strings.NewReader("partial"), uploadFailure{ctx, h}))
	if !errors.Is(err, errRead) {
		return extension.OpenResult{}, fmt.Errorf("WriteBlob: %v", err)
	}
	return text("checked")
}

func TestHandle_BlobErrors(t *testing.T) {
	proxy, _ := newProxy(t, childextension.Config{}, os.Args[0], name)
	h := blobProbe{received: make(chan struct{}), finished: make(chan error, 1)}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	result, err := proxy.Open(ctx, extension.OpenRequest{Revision: revision("blob-errors"), Handle: &h})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = result.Stream.Close() }()
	select {
	case err := <-h.finished:
		if h.partial != "partial" {
			t.Fatalf("先頭のデータ = %q", h.partial)
		}
		if err == nil {
			t.Fatal("途中までのデータで WriteBlob が成功した")
		}
	case <-ctx.Done():
		t.Fatal("WriteBlob が中断されなかった")
	}
}
