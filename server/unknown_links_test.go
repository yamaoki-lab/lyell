package server

import (
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/itemstore"
)

func TestUnknownLinks(t *testing.T) {
	s, c := newTestServer(t)
	ctx := t.Context()
	remote := itemstore.ID(uuid.New())
	// future は知っている型より前に, required の major 2 は後に並ぶ. どちらも links には混ざらない.
	future, requiredV2 := itemstore.LinkType{Name: "future", Major: 3}, itemstore.LinkType{Name: "required", Major: 2}
	body, err := withInputFields(nil, "r1", nil)
	if err != nil {
		t.Fatal(err)
	}
	// API からは知らない型のリンクを作れないので, 他のマシンから届いた時のように itemstore に直接書く.
	content := itemstore.Content{CreatedAt: time.Now(), AuthorUser: "u", AuthorMachine: "m", Body: body}
	if content.Blob, err = parseSum(putBlob(t, s, "unknown")); err != nil {
		t.Fatal(err)
	}
	item, err := s.items.CreateItem(ctx, itemstore.NewItem{
		Kind: itemstore.KindAsset, Content: content, Data: strings.NewReader("unknown"),
		Links: []itemstore.Link{
			{Type: requiredV2, Target: itemstore.LinkTarget{Revision: remote}},
			{Type: itemstore.LinkRequired, Target: itemstore.LinkTarget{Item: remote}},
			{Type: future, Target: itemstore.LinkTarget{Item: remote}},
		},
		LinkTypes: []itemstore.LinkTypeDefinition{{LinkType: future, Copyable: true}, {LinkType: requiredV2, Copyable: true}},
	})
	if err != nil {
		t.Fatal(err)
	}
	known := &apiv1alpha1.LinkList{Links: []*apiv1alpha1.Link{itemLink(apiv1alpha1.LinkType_LINK_TYPE_REQUIRED, remote.String())}}
	unknown := []*apiv1alpha1.UnknownLink{
		{TypeName: "future", TypeMajor: 3, Target: &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_ItemId{ItemId: remote.String()}}},
		{TypeName: "required", TypeMajor: 2, Target: &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_RevisionId{RevisionId: remote.String()}}},
	}
	want := func(name string, rev *apiv1alpha1.Revision, links *apiv1alpha1.LinkList) {
		t.Helper()
		if !slices.EqualFunc(rev.GetUnknownLinks(), unknown, func(a, b *apiv1alpha1.UnknownLink) bool { return proto.Equal(a, b) }) {
			t.Errorf("%s: unknown_links = %v, want %v", name, rev.GetUnknownLinks(), unknown)
		}
		assertLinks(t, rev, links)
	}
	wantStored := func(id string, links *apiv1alpha1.LinkList) {
		t.Helper()
		got, err := c.GetRevision(ctx, connect.NewRequest(&apiv1alpha1.GetRevisionRequest{Id: id}))
		if err != nil {
			t.Fatal(err)
		}
		want("GetRevision", got.Msg.GetRevision(), links)
		page, err := c.ListItems(ctx, connect.NewRequest(&apiv1alpha1.ListItemsRequest{}))
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Msg.GetEntries()) != 1 || page.Msg.GetEntries()[0].GetHeadRevision().GetId() != id {
			t.Fatalf("ListItems() = %v, want head %s の 1 件", page.Msg.GetEntries(), id)
		}
		want("ListItems", page.Msg.GetEntries()[0].GetHeadRevision(), links)
	}
	wantStored(item.Head.String(), known)

	// 読み取った links をそのまま送り返しても, 別のリンクに置き換えても, すべて消しても, 知らない型のリンクは残る.
	head := item.Head.String()
	for _, tt := range []struct {
		name        string
		links, want *apiv1alpha1.LinkList
	}{
		{"引き継ぐ", nil, known},
		{"送り返す", known, known},
		{"置き換える", &apiv1alpha1.LinkList{Links: []*apiv1alpha1.Link{revisionLink(apiv1alpha1.LinkType_LINK_TYPE_DERIVED_FROM, head)}}, nil},
		{"消す", &apiv1alpha1.LinkList{}, nil},
	} {
		links := tt.want
		if links == nil {
			links = tt.links
		}
		req := &apiv1alpha1.CommitRevisionRequest{
			ItemId: item.ID.String(), ExpectedHead: head, Content: &apiv1alpha1.RevisionContent{Name: tt.name}, Links: tt.links, ValidateOnly: true,
		}
		checked, err := c.CommitRevision(ctx, connect.NewRequest(req))
		if err != nil {
			t.Fatal(err)
		}
		want(tt.name+" (validate_only)", checked.Msg.GetRevision(), links)
		req.ValidateOnly = false
		rev := commit(t, c, req)
		want(tt.name, rev, links)
		head = rev.GetId()
		wantStored(head, links)
	}
}
