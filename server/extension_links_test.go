package server

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
)

func TestCommitRevision_ValidatesExtensionWhenLinksChange(t *testing.T) {
	const name, required = "lyell.clock", apiv1alpha1.LinkType_LINK_TYPE_REQUIRED
	var calls int
	ext := testExtension(func(_ context.Context, req extension.ValidateRequest) error {
		calls++
		if len(req.Revision.GetLinks().GetLinks()) == 0 {
			return errors.New("リンクが必要です")
		}
		return nil
	})
	dir := t.TempDir()
	cfg := Config{DBPath: filepath.Join(dir, "lyell.db"), BlobDir: filepath.Join(dir, "blobs")}
	// 同じ DB を, 拡張機能を登録せずに開いたサーバ.
	_, plain := startTestServerWithConfig(t, cfg)
	cfg.Extensions = []extension.Registration{{Name: name, Extension: ext}}
	s, hs := startTestServerWithConfig(t, cfg)
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	without := apiv1alpha1connect.NewItemServiceClient(plain.Client(), plain.URL)

	a, b := createItem(t, s, c, "a").GetItem().GetId(), createItem(t, s, c, "b").GetItem().GetId()
	links := func(ids ...string) *apiv1alpha1.LinkList {
		list := &apiv1alpha1.LinkList{}
		for _, id := range ids {
			list.Links = append(list.Links, itemLink(required, id))
		}
		return list
	}
	created, err := c.CreateItem(t.Context(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{
		Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: name, Links: links(a, b),
		Content: &apiv1alpha1.RevisionContent{ExtensionData: []byte("data")},
	}))
	if err != nil {
		t.Fatal(err)
	}
	id, head := created.Msg.GetItem().GetId(), created.Msg.GetItem().GetHead()
	calls = 0

	for _, preview := range []bool{true, false} {
		req := &apiv1alpha1.CommitRevisionRequest{ItemId: id, ExpectedHead: head, Links: links(), ValidateOnly: preview}
		_, err = c.CommitRevision(t.Context(), connect.NewRequest(req))
		wantViolation(t, "リンクを消すコミット", err, "content.extension_data", "EXTENSION_DATA_REJECTED")
		_, err = without.CommitRevision(t.Context(), connect.NewRequest(req))
		wantCode(t, "未登録のままリンクを変えるコミット", err, connect.CodeFailedPrecondition)
	}
	// リンクの数が同じでも, リンク先が変われば検査する.
	for _, list := range []*apiv1alpha1.LinkList{links(a), links(b), links(b, a)} {
		head = commit(t, c, &apiv1alpha1.CommitRevisionRequest{ItemId: id, ExpectedHead: head, Links: list}).GetId()
	}
	if calls != 5 {
		t.Errorf("リンクを変えた時の検査回数 = %d, want 5", calls)
	}
	// 同じリンクを順序だけ変えて指定しても, 名前のみの変更なので, 登録を必要としない.
	for i, list := range []*apiv1alpha1.LinkList{nil, links(a, b), links(b, a)} {
		req := &apiv1alpha1.CommitRevisionRequest{
			ItemId: id, ExpectedHead: head, Links: list, ValidateOnly: true,
			Content: &apiv1alpha1.RevisionContent{Name: string(rune('a' + i))},
		}
		commit(t, without, req)
		req.ValidateOnly = false
		head = commit(t, without, req).GetId()
	}
}
