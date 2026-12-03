package server

import (
	"context"
	"testing"

	"connectrpc.com/connect"

	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
)

func TestCommitRevision_RejectsAdditionalParentFromSameItem(t *testing.T) {
	s, c := newTestServer(t)
	ctx := context.Background()
	item := createItem(t, s, c, "first").GetItem()
	head := commit(t, c, &apiv1alpha1.CommitRevisionRequest{
		ItemId:       item.GetId(),
		ExpectedHead: item.GetHead(),
		Content:      &apiv1alpha1.RevisionContent{BlobSha256: putBlob(t, s, "head")},
	}).GetId()

	for _, test := range []struct {
		name         string
		parents      []string
		field        string
		validateOnly bool
	}{
		{name: "commit", parents: []string{head, item.GetHead()}, field: "parents[1]"},
		{name: "validate_only", parents: []string{item.GetHead(), head}, field: "parents[0]", validateOnly: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := c.CommitRevision(ctx, connect.NewRequest(&apiv1alpha1.CommitRevisionRequest{
				ItemId:       item.GetId(),
				ExpectedHead: head,
				Parents:      test.parents,
				ValidateOnly: test.validateOnly,
			}))
			wantViolation(t, "CommitRevision()", err, test.field, "PARENTS_SAME_ITEM")
		})
	}
}
