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

	req := &apiv1alpha1.CommitRevisionRequest{ItemId: r1.GetItemId(), ExpectedHead: r1.GetId()}
	_, err = c.CommitRevision(ctx, connect.NewRequest(req))
	wantViolation(t, "引き継ぐだけで変更なし", err, "content", "REVISION_UNCHANGED")
	wantCommitValidationError(t, c, req, err)

	req.Content, req.ValidateOnly = &apiv1alpha1.RevisionContent{Name: "inherit"}, true
	inherited, err := c.CommitRevision(ctx, connect.NewRequest(req))
	if err != nil {
		t.Fatal(err)
	}
	assertLinks(t, inherited.Msg.GetRevision(), create.GetLinks())
	req.ValidateOnly = false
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
	if _, err := db.Exec("INSERT INTO link_types (name, major, minor, patch, keeps_target, copyable) VALUES ('future', 2, 0, 0, 0, 1)"); err != nil {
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
	if _, err := db.Exec("INSERT INTO revision_links (source_revision, target_revision, type_name, type_major, unknown_fields) VALUES (?, ?, 'required', 1, x'A00602')",
		src[:], remote[:]); err != nil {
		t.Fatal(err)
	}
	typ := apiv1alpha1.LinkType_LINK_TYPE_REQUIRED
	req := &apiv1alpha1.CommitRevisionRequest{
		ItemId: r1.GetItemId(), ExpectedHead: r1.GetId(),
		Links: &apiv1alpha1.LinkList{Links: []*apiv1alpha1.Link{itemLink(typ, remote.String()), revisionLink(typ, remote.String())}},
	}
	// 残した future のリンクも並べ直して比べるので, 同じリンクを指定しただけなら変更にならない.
	_, err = c.CommitRevision(context.Background(), connect.NewRequest(req))
	wantViolation(t, "同じリンクを指定", err, "content", "REVISION_UNCHANGED")
	wantCommitValidationError(t, c, req, err)

	req.Content = &apiv1alpha1.RevisionContent{Name: "replace"}
	r2 := commit(t, c, req)
	assertBytes := func(rev *apiv1alpha1.Revision, name string, byRevision bool, want string) {
		t.Helper()
		id := uuid.MustParse(rev.GetId())
		var unknown string
		err := db.QueryRow(`SELECT hex(unknown_fields) FROM revision_links
			WHERE source_revision = ? AND type_name = ? AND (target_revision IS NOT NULL) = ?`, id[:], name, byRevision).Scan(&unknown)
		if err != nil || unknown != want {
			t.Errorf("unknown_fields (%s, revision=%t) = %q, %v, want %q", name, byRevision, unknown, err, want)
		}
	}
	assertBytes(r2, "future", false, "A00601")
	assertBytes(r2, "required", false, "A00601")
	assertBytes(r2, "required", true, "A00602")
	req.ExpectedHead, req.Content, req.Links = r2.GetId(), nil, &apiv1alpha1.LinkList{}
	r3 := commit(t, c, req)
	assertBytes(r3, "future", false, "A00601")
	assertLinks(t, r3, req.Links)
}

func TestRevisionLinks_Noncopyable(t *testing.T) {
	dir := t.TempDir()
	s, hs := startTestServerIn(t, dir)
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	db, err := sql.Open("sqlite", filepath.Join(dir, "lyell.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(`INSERT INTO link_types (name, major, minor, patch, keeps_target, copyable)
		VALUES ('future', 1, 0, 0, 0, 0), ('future', 2, 0, 0, 0, 1)`); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name  string
		links *apiv1alpha1.LinkList
	}{{"引き継ぎ", nil}, {"置き換え", &apiv1alpha1.LinkList{}}} {
		t.Run(tt.name, func(t *testing.T) {
			source := createItem(t, s, c, tt.name).GetRevision()
			id, target := uuid.MustParse(source.GetId()), uuid.New()
			if _, err := db.Exec(`INSERT INTO revision_links (source_revision, target_item, type_name, type_major)
				VALUES (?1, ?2, 'future', 1), (?1, ?2, 'future', 2)`, id[:], target[:]); err != nil {
				t.Fatal(err)
			}
			// copyable でないリンクが消えるだけでも, 変更として受け付ける.
			req := &apiv1alpha1.CommitRevisionRequest{ItemId: source.GetItemId(), ExpectedHead: source.GetId(), Links: tt.links, ValidateOnly: true}
			if _, err := c.CommitRevision(context.Background(), connect.NewRequest(req)); err != nil {
				t.Fatalf("CommitRevision(validate_only) error = %v", err)
			}
			req.ValidateOnly = false
			head := uuid.MustParse(commit(t, c, req).GetId())
			var count, major int
			err := db.QueryRow("SELECT count(*), coalesce(max(type_major), 0) FROM revision_links WHERE source_revision = ? AND type_name = 'future'",
				head[:]).Scan(&count, &major)
			if err != nil || count != 1 || major != 2 {
				t.Errorf("future リンクの数と major = %d, %d (%v), want 1, 2", count, major, err)
			}
		})
	}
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
