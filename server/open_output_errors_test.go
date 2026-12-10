package server

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
)

// 上限に達した出力でも, その出力が開けなければ, 上限のエラーではなく, 出力を開けなかったエラーを返す.
func TestContent_OutputErrorAtLimit(t *testing.T) {
	opens := 0
	s, hs, _ := startContentServer(t, func(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
		opens++
		// "chain:n" は, 続けて n 回出力を返した後に, 存在しない revision を返す.
		n, err := strconv.Atoi(strings.TrimPrefix(string(req.Revision.GetContent().GetExtensionData()), "chain:"))
		if err != nil || n == 0 {
			return extension.OpenResult{RevisionID: uuid.NewString()}, err
		}
		resp, err := req.Handle.CreateItem(ctx, &apiv1alpha1.CreateItemRequest{
			Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: contentExtension,
			Content: &apiv1alpha1.RevisionContent{ExtensionData: fmt.Appendf(nil, "chain:%d", n-1)},
		})
		return extension.OpenResult{RevisionID: resp.GetRevision().GetId()}, err
	})
	for _, n := range []int{maxOutputHops - 1, maxOutputHops} {
		opens = 0
		head := createExtensionItem(t, s, contentExtension, fmt.Appendf(nil, "chain:%d", n)).Head.String()
		resp, body := fetch(t, hs, "GET", revisionsPath+head+"/content")
		wantContentError(t, fmt.Sprintf("%d 回目の出力が無い", n+1), resp, body, 404, "not_found", "")
		if opens != n+1 {
			t.Errorf("%d 回目の出力が無い: 開いた回数 = %d, want %d", n+1, opens, n+1)
		}
	}
}

// derived_from の item を読めなければ, Open を呼ばずにエラーを返す.
func TestContent_DerivedFromErrorSkipsOpen(t *testing.T) {
	opened := false
	s, hs, db := startContentServer(t, func(context.Context, extension.OpenRequest) (extension.OpenResult, error) {
		opened = true
		return extension.OpenResult{}, nil
	})
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	input := createItem(t, s, c, "input").GetRevision()
	created, err := c.CreateItem(t.Context(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{
		Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: contentExtension,
		Links: &apiv1alpha1.LinkList{Links: []*apiv1alpha1.Link{itemLink(apiv1alpha1.LinkType_LINK_TYPE_DERIVED_FROM, input.GetItemId())}},
	}))
	if err != nil {
		t.Fatal(err)
	}
	// head を 16 バイトでない値にして, Item の読み取りを ErrNotFound 以外のエラーで失敗させる.
	conn, err := sql.Open("sqlite", db)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	conn.SetMaxOpenConns(1)
	item := uuid.MustParse(input.GetItemId())
	if _, err := conn.Exec("PRAGMA ignore_check_constraints = ON"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec("UPDATE items SET head = x'00' WHERE id = ?", item[:]); err != nil {
		t.Fatal(err)
	}
	resp, body := fetch(t, hs, "GET", itemsPath+created.Msg.GetItem().GetId()+"/content")
	wantContentError(t, "derived_from の item を読めない", resp, body, 500, "internal", "")
	if opened {
		t.Error("derived_from の item を読めなかったのに, Open が呼ばれた")
	}
}
