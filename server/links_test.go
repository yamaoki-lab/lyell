package server

import (
	"context"
	"database/sql"
	"path/filepath"
	"slices"
	"testing"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
)

func TestRevisionLinks(t *testing.T) {
	s, c := newTestServer(t)
	ctx := context.Background()
	other := createItem(t, s, c, "other")
	linkSet := func(rev, item string) *apiv1alpha1.LinkList {
		list := &apiv1alpha1.LinkList{}
		for _, typ := range []apiv1alpha1.LinkType{
			apiv1alpha1.LinkType_LINK_TYPE_DERIVED_FROM, apiv1alpha1.LinkType_LINK_TYPE_REQUIRED, apiv1alpha1.LinkType_LINK_TYPE_BELONGS_TO,
		} {
			list.Links = append(list.Links, revisionLink(typ, rev), itemLink(typ, item))
		}
		return list
	}
	create := &apiv1alpha1.CreateItemRequest{
		Kind: apiv1alpha1.ItemKind_ITEM_KIND_ASSET, Content: &apiv1alpha1.RevisionContent{BlobSha256: putBlob(t, s, "links")},
		Links: linkSet(other.GetRevision().GetId(), other.GetItem().GetId()), ValidateOnly: true,
	}
	preview, err := c.CreateItem(ctx, connect.NewRequest(create))
	if err != nil {
		t.Fatal(err)
	}
	assertLinks(t, preview.Msg.GetRevision(), create.GetLinks())
	create.ValidateOnly = false
	created, err := c.CreateItem(ctx, connect.NewRequest(create))
	if err != nil {
		t.Fatal(err)
	}
	r1 := created.Msg.GetRevision()
	assertLinks(t, r1, create.GetLinks())

	req := &apiv1alpha1.CommitRevisionRequest{ItemId: r1.GetItemId(), ExpectedHead: r1.GetId(), Content: &apiv1alpha1.RevisionContent{Name: "inherit"}}
	r2 := commit(t, c, req)
	assertLinks(t, r2, create.GetLinks())

	// 自身の item の別の revision と, このマシンに無い item を参照する.
	req.ExpectedHead, req.Content, req.Links = r2.GetId(), nil, linkSet(r1.GetId(), uuid.NewString())
	req.ValidateOnly = true
	checked, err := c.CommitRevision(ctx, connect.NewRequest(req))
	if err != nil {
		t.Fatal(err)
	}
	assertLinks(t, checked.Msg.GetRevision(), req.Links)
	req.ValidateOnly = false
	r3 := commit(t, c, req)
	assertLinks(t, r3, req.Links)

	got, err := c.GetRevision(ctx, connect.NewRequest(&apiv1alpha1.GetRevisionRequest{Id: r3.GetId()}))
	if err != nil {
		t.Fatal(err)
	}
	assertLinks(t, got.Msg.GetRevision(), req.Links)
	page, err := c.ListItems(ctx, connect.NewRequest(&apiv1alpha1.ListItemsRequest{Filter: "item.kind = ITEM_KIND_ASSET"}))
	if err != nil {
		t.Fatal(err)
	}
	entries := page.Msg.GetEntries()
	i := slices.IndexFunc(entries, func(entry *apiv1alpha1.ItemEntry) bool { return entry.GetItem().GetId() == r3.GetItemId() })
	if i == -1 {
		t.Fatal("ListItems: head がありません")
	}
	assertLinks(t, entries[i].GetHeadRevision(), req.Links)
	req.ExpectedHead = r3.GetId()
	slices.Reverse(req.Links.Links)
	_, err = c.CommitRevision(ctx, connect.NewRequest(req))
	wantViolation(t, "順序だけを変更", err, "content", "REVISION_UNCHANGED")
	req.Links = &apiv1alpha1.LinkList{}
	assertLinks(t, commit(t, c, req), req.Links)
}

func TestRevisionLinks_Rejections(t *testing.T) {
	s, c := newTestServer(t)
	ctx := context.Background()
	created := createItem(t, s, c, "invalid")
	r := created.GetRevision()
	typ := apiv1alpha1.LinkType_LINK_TYPE_REQUIRED
	valid := revisionLink(typ, uuid.NewString())
	limit := make([]*apiv1alpha1.Link, 129)
	for i := range limit {
		limit[i] = revisionLink(typ, uuid.NewString())
	}
	req := &apiv1alpha1.CommitRevisionRequest{
		ItemId: r.GetItemId(), ExpectedHead: r.GetId(), Links: &apiv1alpha1.LinkList{Links: limit[:128]}, ValidateOnly: true,
	}
	if _, err := c.CommitRevision(ctx, connect.NewRequest(req)); err != nil {
		t.Fatalf("リンク128個の確認に失敗しました: %v", err)
	}
	for _, tt := range []struct {
		reason, field string
		links         []*apiv1alpha1.Link
	}{
		{"ID_MALFORMED", "links.links[0].target", []*apiv1alpha1.Link{{Type: typ}}},
		{"ID_MALFORMED", "links.links[0].target.revision_id", []*apiv1alpha1.Link{revisionLink(typ, "bad")}},
		{"ID_MALFORMED", "links.links[0].target.item_id", []*apiv1alpha1.Link{itemLink(typ, uuid.Nil.String())}},
		{"LINK_TYPE_INVALID", "links.links[0].type", []*apiv1alpha1.Link{revisionLink(0, uuid.NewString())}},
		{"LINK_TYPE_INVALID", "links.links[0].type", []*apiv1alpha1.Link{revisionLink(99, uuid.NewString())}},
		{"LINK_DUPLICATE", "links.links[1]", []*apiv1alpha1.Link{valid, valid}},
		{"LINKS_TOO_MANY", "links.links", limit},
		{"LINK_SELF_ITEM", "links.links[0].target.item_id", []*apiv1alpha1.Link{itemLink(typ, r.GetItemId())}},
	} {
		req.Links.Links, req.ValidateOnly = tt.links, false
		_, err := c.CommitRevision(ctx, connect.NewRequest(req))
		wantViolation(t, "CommitRevision", err, tt.field, tt.reason)
		wantCommitValidationError(t, c, req, err)
		if tt.reason != "LINK_SELF_ITEM" {
			_, err = c.CreateItem(ctx, connect.NewRequest(&apiv1alpha1.CreateItemRequest{
				Kind: apiv1alpha1.ItemKind_ITEM_KIND_ASSET, ValidateOnly: true, Links: req.Links,
			}))
			wantViolation(t, "CreateItem(validate_only)", err, tt.field, tt.reason)
		}
	}
}

func TestRevisionLinks_Unknown(t *testing.T) {
	dir := t.TempDir()
	s, hs := startTestServerIn(t, dir)
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	r1 := createItem(t, s, c, "unknown").GetRevision()
	src := uuid.MustParse(r1.GetId())
	remote := uuid.New()
	db, err := sql.Open("sqlite", filepath.Join(dir, "lyell.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec("INSERT INTO link_types (name, major, minor, patch, keeps_target, copyable) VALUES ('future', 2, 0, 0, 0, 0)"); err != nil {
		t.Fatal(err)
	}
	for _, typ := range []struct {
		name  string
		major int
	}{{"future", 2}, {"required", 1}} {
		if _, err := db.Exec("INSERT INTO revision_links (source_revision, target_item, type_name, type_major, unknown_fields) VALUES (?, ?, ?, ?, x'A00601')",
			src[:], remote[:], typ.name, typ.major); err != nil {
			t.Fatal(err)
		}
	}
	req := &apiv1alpha1.CommitRevisionRequest{
		ItemId: r1.GetItemId(), ExpectedHead: r1.GetId(), Content: &apiv1alpha1.RevisionContent{Name: "replace"},
		Links: &apiv1alpha1.LinkList{Links: []*apiv1alpha1.Link{itemLink(apiv1alpha1.LinkType_LINK_TYPE_REQUIRED, remote.String())}},
	}
	r2 := commit(t, c, req)
	assertBytes := func(rev *apiv1alpha1.Revision, name string) {
		t.Helper()
		id := uuid.MustParse(rev.GetId())
		var unknown string
		err := db.QueryRow("SELECT hex(unknown_fields) FROM revision_links WHERE source_revision = ? AND type_name = ?", id[:], name).Scan(&unknown)
		if err != nil || unknown != "A00601" {
			t.Errorf("unknown_fields (%s) = %q, %v", name, unknown, err)
		}
	}
	assertBytes(r2, "future")
	assertBytes(r2, "required")
	req.ExpectedHead, req.Content, req.Links = r2.GetId(), nil, &apiv1alpha1.LinkList{}
	r3 := commit(t, c, req)
	assertBytes(r3, "future")
	assertLinks(t, r3, req.Links)

}

func revisionLink(typ apiv1alpha1.LinkType, id string) *apiv1alpha1.Link {
	return &apiv1alpha1.Link{Type: typ, Target: &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_RevisionId{RevisionId: id}}}
}

func itemLink(typ apiv1alpha1.LinkType, id string) *apiv1alpha1.Link {
	return &apiv1alpha1.Link{Type: typ, Target: &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_ItemId{ItemId: id}}}
}

func assertLinks(t *testing.T, rev *apiv1alpha1.Revision, want *apiv1alpha1.LinkList) {
	t.Helper()
	got := rev.GetLinks().GetLinks()
	if len(got) != len(want.GetLinks()) {
		t.Fatalf("links = %v, want %v", got, want)
	}
	for _, link := range want.GetLinks() {
		if !slices.ContainsFunc(got, func(l *apiv1alpha1.Link) bool { return proto.Equal(l, link) }) {
			t.Errorf("links に %v がありません: %v", link, got)
		}
	}
}
