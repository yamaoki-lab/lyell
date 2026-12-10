package server

import (
	"context"
	"errors"
	"io"
	"testing"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
)

// GET では, 拡張機能がストリームを閉じるまでハンドルを使える.
func TestHandle_LentWhileStreaming(t *testing.T) {
	var lent extension.Handle
	var target *apiv1alpha1.LinkTarget
	readErr := make(chan error, 1)
	s, hs, _ := startContentServer(t, func(_ context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
		lent = req.Handle
		return extension.OpenResult{Stream: &readingStream{read: func() {
			_, err := req.Handle.Read(context.Background(), target)
			readErr <- err
		}}}, nil
	})
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	asset := createItem(t, s, c, "input").GetRevision()
	target = revisionTarget(asset.GetId())
	root, err := c.CreateItem(t.Context(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{
		Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: contentExtension,
		Links: &apiv1alpha1.LinkList{Links: []*apiv1alpha1.Link{revisionLink(apiv1alpha1.LinkType_LINK_TYPE_REQUIRED, asset.GetId())}},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if resp, body := fetch(t, hs, "GET", itemsPath+root.Msg.GetItem().GetId()+"/content"); resp.StatusCode != 200 || body != "streamed" {
		t.Fatalf("GET = %d, %q, want 200, streamed", resp.StatusCode, body)
	}
	if err := <-readErr; err != nil {
		t.Errorf("ストリームの読み取り中の Read() error = %v, want nil", err)
	}
	if _, err := lent.Read(t.Context(), target); !errors.Is(err, extension.ErrHandleClosed) {
		t.Errorf("ストリームを閉じた後の Read() error = %v, want ErrHandleClosed", err)
	}
}

// readingStream は, 最初の読み取りで read を呼んでから, "streamed" を返すストリーム.
type readingStream struct {
	read func()
	done bool
}

func (r *readingStream) Read(p []byte) (int, error) {
	if r.done {
		return 0, io.EOF
	}
	r.read()
	r.done = true
	return copy(p, "streamed"), nil
}

func (r *readingStream) Close() error { return nil }
