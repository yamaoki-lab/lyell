package itemstore

import (
	"context"
	"database/sql"
	"slices"
	"testing"
)

func TestProtected(t *testing.T) {
	s, _ := openTestStore(t)
	items := createTestItems(t, s, 1)
	head := items[0].Head
	// head ← parent ← required ← derived_from の順に辿る revision を, どの item の head でもない状態で作る.
	parent, required, derived, cycle := ID(testID(1)), ID(testID(2)), ID(testID(3)), ID(testID(4))
	if err := inTx(t, s, func(tx *sql.Tx) error {
		for _, id := range []ID{parent, required, derived, cycle} {
			if err := insertTestRevision(tx, id[:], items[0].ID[:]); err != nil {
				return err
			}
		}
		for _, l := range []struct {
			source, target ID
			typ            string
		}{
			{head, parent, "parent"}, {parent, required, "required"}, {required, derived, "derived_from"},
			{derived, cycle, "required"}, {cycle, derived, "required"},
		} {
			if err := insertTestLink(tx, l.source[:], l.target[:], nil, l.typ); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name string
		id   ID
		want bool
	}{
		{"head", head, true}, {"親", parent, true}, {"親の required", required, true},
		{"derived_from だけで届く", derived, false}, {"保護されない循環", cycle, false}, {"存在しない", ID(testID(9)), false},
	} {
		if got, err := s.Protected(context.Background(), tt.id); err != nil || got != tt.want {
			t.Errorf("%s: Protected() = %t, %v, want %t", tt.name, got, err, tt.want)
		}
	}
}

func TestExtensionItemsReaching(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	asset := createTestItems(t, s, 1)[0]
	create := func(extension string, links ...Link) Item {
		t.Helper()
		item, err := s.CreateItem(ctx, NewItem{Kind: KindExtension, Extension: extension, Content: extensionContent(t, nil), Links: links})
		if err != nil {
			t.Fatal(err)
		}
		return item
	}
	toRevision := func(id ID) Link { return Link{Type: LinkDerivedFrom, Target: LinkTarget{Revision: id}} }
	toItem := func(id ID) Link { return Link{Type: LinkRequired, Target: LinkTarget{Item: id}} }
	byRevision := create("lyell.a", toRevision(asset.Head))
	byItem := create("lyell.a", toItem(asset.ID))
	middle := create("lyell.b", toRevision(asset.Head))
	viaItem := create("lyell.a", toItem(middle.ID))
	viaRevision := create("lyell.a", toRevision(middle.Head))
	unlinked := create("lyell.a", toRevision(asset.Head))
	dropped, err := s.CommitRevision(ctx, NewRevision{ItemID: unlinked.ID, From: unlinked.Head, Content: extensionContent(t, nil)})
	if err != nil {
		t.Fatal(err)
	}
	oldHead := unlinked.Head
	unlinked.Head = dropped
	// head でなくなった revision へは, item へのリンクでは届かない.
	viaUnlinked := create("lyell.a", toItem(unlinked.ID))
	// 循環しても終わる.
	if err := inTx(t, s, func(tx *sql.Tx) error {
		return insertTestLink(tx, middle.Head[:], nil, viaItem.ID[:], "required")
	}); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name      string
		extension string
		target    LinkTarget
		after     ID
		limit     int
		want      []Item
	}{
		{"revision", "lyell.a", LinkTarget{Revision: asset.Head}, ID{}, 10, []Item{byRevision, viaItem, viaRevision}},
		{"1 ページ目", "lyell.a", LinkTarget{Revision: asset.Head}, ID{}, 2, []Item{byRevision, viaItem}},
		{"続き", "lyell.a", LinkTarget{Revision: asset.Head}, viaItem.ID, 2, []Item{viaRevision}},
		{"item", "lyell.a", LinkTarget{Item: asset.ID}, ID{}, 10, []Item{byItem}},
		{"他の拡張機能", "lyell.b", LinkTarget{Revision: asset.Head}, ID{}, 10, []Item{middle}},
		{"親では届かない", "lyell.a", LinkTarget{Revision: oldHead}, ID{}, 10, nil},
		{"head へのリンク", "lyell.a", LinkTarget{Item: unlinked.ID}, ID{}, 10, []Item{viaUnlinked}},
	} {
		if got, err := s.ExtensionItemsReaching(ctx, tt.extension, tt.target, tt.after, tt.limit); err != nil || !slices.Equal(got, tt.want) {
			t.Errorf("%s: ExtensionItemsReaching() = %v, %v, want %v", tt.name, got, err, tt.want)
		}
	}
}
