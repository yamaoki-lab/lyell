package server

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
)

// clientWithoutExtensions は, s と同じ DB を使い, 拡張機能を登録していないサーバのクライアントを返す.
func clientWithoutExtensions(t *testing.T, s *Server) apiv1alpha1connect.ItemServiceClient {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle(apiv1alpha1connect.NewItemServiceHandler(&itemService{items: s.items, blobs: s.blobs, log: s.log}))
	hs := httptest.NewServer(mux)
	t.Cleanup(hs.Close)
	return apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
}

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
	cfg.Extensions = []extension.Registration{{Name: name, Extension: ext}}
	s, hs := startTestServerWithConfig(t, cfg)
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	without := clientWithoutExtensions(t, s)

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

// TestCommitRevision_IgnoresDroppedNoncopyableLinks は, 引き継がれない未知の型のリンクが消えるだけなら, リンクの指定の仕方によらず, 拡張機能の登録を必要としないことを確かめる.
func TestCommitRevision_IgnoresDroppedNoncopyableLinks(t *testing.T) {
	const name, required = "lyell.clock", apiv1alpha1.LinkType_LINK_TYPE_REQUIRED
	var calls int
	ext := testExtension(func(context.Context, extension.ValidateRequest) error {
		calls++
		return nil
	})
	dir := t.TempDir()
	cfg := Config{DBPath: filepath.Join(dir, "lyell.db"), BlobDir: filepath.Join(dir, "blobs")}
	cfg.Extensions = []extension.Registration{{Name: name, Extension: ext}}
	s, hs := startTestServerWithConfig(t, cfg)
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	without := clientWithoutExtensions(t, s)
	db, err := sql.Open("sqlite", cfg.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec("INSERT INTO link_types (name, major, minor, patch, keeps_target, copyable) VALUES ('future', 1, 0, 0, 0, 0)"); err != nil {
		t.Fatal(err)
	}
	links := &apiv1alpha1.LinkList{Links: []*apiv1alpha1.Link{itemLink(required, createItem(t, s, c, "a").GetItem().GetId())}}

	for _, tt := range []struct {
		name  string
		links *apiv1alpha1.LinkList
	}{{"省略", nil}, {"同じリンク", links}} {
		t.Run(tt.name, func(t *testing.T) {
			created, err := c.CreateItem(t.Context(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{
				Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: name, Links: links,
				Content: &apiv1alpha1.RevisionContent{ExtensionData: []byte("data")},
			}))
			if err != nil {
				t.Fatal(err)
			}
			item := created.Msg.GetItem()
			head, target := uuid.MustParse(item.GetHead()), uuid.New()
			if _, err := db.Exec("INSERT INTO revision_links (source_revision, target_item, type_name, type_major) VALUES (?, ?, 'future', 1)", head[:], target[:]); err != nil {
				t.Fatal(err)
			}
			calls = 0
			for _, client := range []apiv1alpha1connect.ItemServiceClient{c, without} {
				commit(t, client, &apiv1alpha1.CommitRevisionRequest{
					ItemId: item.GetId(), ExpectedHead: item.GetHead(), Links: tt.links, ValidateOnly: true,
					Content: &apiv1alpha1.RevisionContent{Name: "b"},
				})
			}
			commit(t, without, &apiv1alpha1.CommitRevisionRequest{
				ItemId: item.GetId(), ExpectedHead: item.GetHead(), Links: tt.links, Content: &apiv1alpha1.RevisionContent{Name: "b"},
			})
			if calls != 0 {
				t.Errorf("検査回数 = %d, want 0", calls)
			}
		})
	}
}
