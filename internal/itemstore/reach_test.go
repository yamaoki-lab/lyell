package itemstore

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"testing"
)

func TestProtected(t *testing.T) {
	s, _ := openTestStore(t)
	items := createTestItems(t, s, 1)
	head := items[0].Head
	// head ← parent ← required ← derived_from の順に辿る revision を, どの item の head でもない状態で作る.
	parent, required, derived, cycle := ID(testID(1)), ID(testID(2)), ID(testID(3)), ID(testID(4))
	absent, otherMajor := ID(testID(5)), ID(testID(6))
	if err := inTx(t, s, func(tx *sql.Tx) error {
		for _, id := range []ID{parent, required, derived, cycle, otherMajor} {
			if err := insertTestRevision(tx, id[:], items[0].ID[:]); err != nil {
				return err
			}
		}
		for _, l := range []struct {
			source, target ID
			typ            string
		}{
			{head, parent, "parent"}, {parent, required, "required"}, {required, derived, "derived_from"},
			{derived, cycle, "required"}, {cycle, derived, "required"}, {head, absent, "required"},
		} {
			if err := insertTestLink(tx, l.source[:], l.target[:], nil, l.typ); err != nil {
				return err
			}
		}
		// 同じ名前でも, major が異なれば別の型として扱う.
		if _, err := tx.Exec("INSERT INTO link_types (name, major, minor, patch, keeps_target, copyable) VALUES ('required', 2, 0, 0, 0, 0)"); err != nil {
			return err
		}
		_, err := tx.Exec("INSERT INTO revision_links (source_revision, target_revision, type_name, type_major) VALUES (?, ?, 'required', 2)", head[:], otherMajor[:])
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name string
		id   ID
		want bool
	}{
		{"head", head, true}, {"親", parent, true}, {"親の required", required, true},
		{"derived_from だけで届く", derived, false}, {"保護されない循環", cycle, false}, {"リンク先がこのマシンに無い", absent, false},
		{"リンク先を保持しない major", otherMajor, false},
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
	made, err := s.CreateItem(ctx, NewItem{Kind: KindExtension, Extension: "lyell.b", MadeBy: "lyell.c", Content: extensionContent(t, nil), Links: []Link{toRevision(asset.Head)}})
	if err != nil {
		t.Fatal(err)
	}
	// 拡張機能が作った asset も, Kind を asset のまま返す.
	madeAssetItem := newTestItem("made")
	madeAssetItem.MadeBy, madeAssetItem.Links = "lyell.c", []Link{toRevision(asset.Head)}
	madeAsset, err := s.CreateItem(ctx, madeAssetItem)
	if err != nil {
		t.Fatal(err)
	}
	viaRevision := create("lyell.a", toRevision(middle.Head))
	middleByItem := create("lyell.b", toItem(asset.ID))
	viaMiddleByItem := create("lyell.a", toRevision(middleByItem.Head))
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
	absent := ID(testID(9))
	if err := inTx(t, s, func(tx *sql.Tx) error {
		if err := insertTestLink(tx, byItem.Head[:], nil, absent[:], "derived_from"); err != nil {
			return err
		}
		return insertTestLink(tx, middle.Head[:], nil, viaItem.ID[:], "required")
	}); err != nil {
		t.Fatal(err)
	}
	reaching := []Item{byRevision, byItem, viaItem, viaRevision, viaMiddleByItem}
	for _, tt := range []struct {
		name      string
		extension string
		target    LinkTarget
		after     ID
		limit     int
		want      []Item
	}{
		{"revision", "lyell.a", LinkTarget{Revision: asset.Head}, ID{}, 10, reaching},
		{"item", "lyell.a", LinkTarget{Item: asset.ID}, ID{}, 10, reaching},
		{"1 ページ目", "lyell.a", LinkTarget{Revision: asset.Head}, ID{}, 2, reaching[:2]},
		{"続き", "lyell.a", LinkTarget{Revision: asset.Head}, reaching[1].ID, 2, reaching[2:4]},
		{"1 件ずつ", "lyell.a", LinkTarget{Revision: asset.Head}, reaching[0].ID, 1, reaching[1:2]},
		{"他の拡張機能", "lyell.b", LinkTarget{Revision: asset.Head}, ID{}, 10, []Item{middle, made, middleByItem}},
		{"作った item", "lyell.c", LinkTarget{Revision: asset.Head}, ID{}, 10, []Item{made, madeAsset}},
		{"リンクされていない target 自身", "lyell.a", LinkTarget{Revision: byRevision.Head}, ID{}, 10, nil},
		{"循環して届く target 自身", "lyell.b", LinkTarget{Revision: middle.Head}, ID{}, 10, []Item{middle}},
		{"このマシンに無い item", "lyell.a", LinkTarget{Item: absent}, ID{}, 10, []Item{byItem}},
		{"親では届かない", "lyell.a", LinkTarget{Revision: oldHead}, ID{}, 10, nil},
		{"head へのリンク", "lyell.a", LinkTarget{Item: unlinked.ID}, ID{}, 10, []Item{viaUnlinked}},
	} {
		if got, err := s.ExtensionItemsReaching(ctx, tt.extension, tt.target, tt.after, tt.limit); err != nil || !slices.Equal(got, tt.want) {
			t.Errorf("%s: ExtensionItemsReaching() = %v, %v, want %v", tt.name, got, err, tt.want)
		}
	}
	for _, tt := range []struct {
		name   string
		target LinkTarget
		limit  int
	}{
		{"target が無い", LinkTarget{}, 1},
		{"revision と item の両方", LinkTarget{Revision: asset.Head, Item: asset.ID}, 1},
		{"limit が 0", LinkTarget{Item: asset.ID}, 0},
		{"limit が負", LinkTarget{Item: asset.ID}, -1},
	} {
		if _, err := s.ExtensionItemsReaching(ctx, "lyell.a", tt.target, ID{}, tt.limit); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: ExtensionItemsReaching() error = %v, want ErrInvalid", tt.name, err)
		}
	}
}
