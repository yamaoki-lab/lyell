package itemstore

import (
	"context"
	"errors"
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
	if _, err := s.ValidateCommitRevision(ctx, req); !errors.Is(err, ErrLinksUnavailable) {
		t.Errorf("ValidateCommitRevision() error = %v, want ErrLinksUnavailable", err)
	}
	if _, err := s.CommitRevision(ctx, req); !errors.Is(err, ErrLinksUnavailable) {
		t.Errorf("CommitRevision() error = %v, want ErrLinksUnavailable", err)
	}
}
