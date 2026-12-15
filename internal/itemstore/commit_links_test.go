package itemstore

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
)

func TestRevisionLinkInputs(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	item, err := s.CreateItem(ctx, newTestItem("a"))
	if err != nil {
		t.Fatal(err)
	}
	tooMany := make([]Link, MaxLinks+1)
	for i := range tooMany {
		tooMany[i] = Link{Type: LinkRequired, Target: LinkTarget{Revision: ID(testID(byte(i + 1)))}}
	}
	created := newTestItem("b")
	created.Links = tooMany
	if _, err := s.CreateItem(ctx, created); !errors.Is(err, ErrInvalid) {
		t.Errorf("CreateItem() error = %v, want ErrInvalid", err)
	}

	for _, tt := range []struct {
		name  string
		links []Link
	}{
		{"上限超過", tooMany},
		{"自身の item", []Link{{Type: LinkRequired, Target: LinkTarget{Item: item.ID}}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req := NewRevision{ItemID: item.ID, From: item.Head, Content: testContent("a"), Links: tt.links}
			if _, err := s.ValidateCommitRevision(ctx, req); !errors.Is(err, ErrInvalid) {
				t.Errorf("ValidateCommitRevision() error = %v, want ErrInvalid", err)
			}
			if _, err := s.CommitRevision(ctx, req); !errors.Is(err, ErrInvalid) {
				t.Errorf("CommitRevision() error = %v, want ErrInvalid", err)
			}
		})
	}
}

func TestRevisionLinks_RejectsThinnedInheritance(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	input := newTestItem("a")
	input.Links = []Link{{Type: LinkBelongsTo, Target: LinkTarget{Item: ID(testID(1))}}}
	item, err := s.CreateItem(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.write.Exec(`UPDATE revisions SET created_at = NULL, author_user = NULL,
		author_machine = NULL, blob_sha256 = NULL, blob_size = NULL, body = NULL WHERE id = ?`, item.Head[:]); err != nil {
		t.Fatal(err)
	}
	req := NewRevision{ItemID: item.ID, From: item.Head, Content: testContent("a"), InheritLinks: true}
	var unavailable *LinksUnavailableError
	if _, err := s.ValidateCommitRevision(ctx, req); !errors.Is(err, ErrLinksUnavailable) || !errors.As(err, &unavailable) || unavailable.Revision != item.Head {
		t.Errorf("ValidateCommitRevision() error = %v, want %s を指す ErrLinksUnavailable", err, item.Head)
	}
	if _, err := s.CommitRevision(ctx, req); !errors.Is(err, ErrLinksUnavailable) || !errors.As(err, &unavailable) || unavailable.Revision != item.Head {
		t.Errorf("CommitRevision() error = %v, want %s を指す ErrLinksUnavailable", err, item.Head)
	}
}

// linkFields は, source からの親以外のリンクごとに, 未知のフィールドのバイト列を返す.
func linkFields(t *testing.T, s *Store, source ID) map[Link]string {
	t.Helper()
	rows, err := s.read.Query(`SELECT type_name, type_major, target_revision, target_item, unknown_fields
		FROM revision_links WHERE source_revision = ? AND NOT (type_name = 'parent' AND type_major = 1)`, source[:])
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	fields := map[Link]string{}
	for rows.Next() {
		var link Link
		var rev, item, unknown []byte
		if err := rows.Scan(&link.Type.Name, &link.Type.Major, &rev, &item, &unknown); err != nil {
			t.Fatal(err)
		}
		copy(link.Target.Revision[:], rev)
		copy(link.Target.Item[:], item)
		fields[link] = string(unknown)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return fields
}

// 未知のフィールドは, 型の名前, major, リンク先がすべて同じ From の行からのみ引き継ぐ.
func TestRevisionLinks_KeepsUnknownFieldsOfSameLink(t *testing.T) {
	s, _ := openTestStore(t)
	// From より前と後に作った revision にも同じリンクを持たせ, どちらの行も選ばれないことを確かめる.
	items := createTestItems(t, s, 3)
	from := items[1]
	target := ID(testID(1))
	if err := inTx(t, s, func(tx *sql.Tx) error {
		if _, err := tx.Exec("INSERT INTO link_types (name, major, minor, patch, keeps_target, copyable) VALUES ('required', 2, 0, 0, 0, 1)"); err != nil {
			return err
		}
		value := byte(0)
		for _, item := range items {
			for _, typ := range []LinkType{LinkDerivedFrom, LinkRequired, {Name: "required", Major: 2}} {
				for _, to := range []LinkTarget{{Revision: target}, {Item: target}} {
					value++
					if _, err := tx.Exec("INSERT INTO revision_links (source_revision, target_revision, target_item, type_name, type_major, unknown_fields) VALUES (?, ?, ?, ?, ?, ?)",
						item.Head[:], idColumn(to.Revision), idColumn(to.Item), typ.Name, typ.Major, []byte{value}); err != nil {
						return err
					}
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	want := linkFields(t, s, from.Head)
	if len(want) != 6 {
		t.Fatalf("From のリンクの数 = %d, want 6", len(want))
	}
	head, err := s.CommitRevision(context.Background(), NewRevision{
		ItemID: from.ID, From: from.Head, Content: testContent("next"), Data: strings.NewReader("next"), InheritLinks: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := linkFields(t, s, head); !maps.Equal(got, want) {
		t.Errorf("引き継いだ未知のフィールド = %v, want %v", got, want)
	}
}

// Links に指定した未知の型のリンクが From にもあれば, 1 つだけ記録する.
func TestRevisionLinks_PreserveUnknownSkipsSpecified(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	future := LinkType{Name: "future", Major: 1}
	defs := []LinkTypeDefinition{{LinkType: future, Copyable: true}}
	links := []Link{
		{Type: future, Target: LinkTarget{Item: ID(testID(1))}},
		{Type: future, Target: LinkTarget{Item: ID(testID(2))}},
	}
	input := newTestItem("a")
	input.Links, input.LinkTypes = links, defs
	item, err := s.CreateItem(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	head, err := s.CommitRevision(ctx, NewRevision{
		ItemID: item.ID, From: item.Head, Content: testContent("b"), Data: strings.NewReader("b"),
		Links: links[1:], LinkTypes: defs, PreserveUnknownLinks: true,
	})
	if err != nil {
		t.Fatalf("CommitRevision() error = %v, want nil", err)
	}
	rev, err := s.Revision(ctx, head)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(rev.Links, links) {
		t.Errorf("Revision().Links = %+v, want %+v", rev.Links, links)
	}
}
