package collection

import (
	"context"
	"errors"
	"fmt"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
	collectionv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/collection/v1alpha1"
)

// Heads は, item の現在の head の revision の ID を返す. item がこのマシンに無ければ extension.ErrNotOnMachine を返す.
type Heads func(ctx context.Context, itemID string) (revisionID string, err error)

// ClientHeads は, API のクライアントが使う Heads を返す.
func ClientHeads(client apiv1alpha1connect.ItemServiceClient) Heads {
	return func(ctx context.Context, itemID string) (string, error) {
		resp, err := client.GetItem(ctx, connect.NewRequest(&apiv1alpha1.GetItemRequest{Id: itemID}))
		if connect.CodeOf(err) == connect.CodeNotFound {
			return "", fmt.Errorf("%w: %w", extension.ErrNotOnMachine, err)
		}
		if err != nil {
			return "", err
		}
		return resp.Msg.GetItem().GetHead(), nil
	}
}

// HandleHeads は, コレクションを出力する拡張機能が使う Heads を返す. 参照先の item は, ハンドルの対象範囲にある必要がある.
func HandleHeads(h extension.Handle) Heads {
	return func(ctx context.Context, itemID string) (string, error) {
		rev, err := h.Read(ctx, itemTarget(itemID))
		return rev.GetId(), err
	}
}

// Build は, コレクションの新しい revision の extension_data と, 合わせて指定する必須リンクを返す.
// item への参照は heads で解決し直すので, resolved_revision_id を指定する必要は無い. 前の revision の参照をそのまま渡してもよい.
func Build(ctx context.Context, heads Heads, format string, references []*collectionv1alpha1.Reference) ([]byte, []*apiv1alpha1.Link, error) {
	data := proto.CloneOf(&collectionv1alpha1.Collection{Format: format, References: references})
	for i, ref := range data.GetReferences() {
		item := ref.GetItem()
		if item == nil {
			continue
		}
		head, err := heads(ctx, item.GetItemId())
		if errors.Is(err, extension.ErrNotOnMachine) {
			head = ""
		} else if err != nil {
			return nil, nil, fmt.Errorf("references[%d] の item %s を解決できません: %w", i, item.GetItemId(), err)
		}
		item.ResolvedRevisionId = head
	}
	encoded, err := proto.Marshal(data)
	if err != nil {
		return nil, nil, err
	}
	var links []*apiv1alpha1.Link
	for target := range targets(data) {
		link := &apiv1alpha1.Link{Type: apiv1alpha1.LinkType_LINK_TYPE_REQUIRED, Target: revisionTarget(target.id)}
		if target.item {
			link.Target = itemTarget(target.id)
		}
		links = append(links, link)
	}
	return encoded, links, nil
}

// targetKey は, 比較できる形のリンク先.
type targetKey struct {
	item bool
	id   string
}

func keyOf(target *apiv1alpha1.LinkTarget) targetKey {
	if id := target.GetItemId(); id != "" {
		return targetKey{item: true, id: id}
	}
	return targetKey{id: target.GetRevisionId()}
}

// targets は, 参照の一覧が必要とする全てのリンク先を返す. item への参照は, item と解決先の revision の両方を必要とする.
func targets(data *collectionv1alpha1.Collection) map[targetKey]bool {
	found := make(map[targetKey]bool)
	for _, ref := range data.GetReferences() {
		item := ref.GetItem()
		if item == nil {
			found[targetKey{id: ref.GetRevisionId()}] = true
			continue
		}
		found[targetKey{item: true, id: item.GetItemId()}] = true
		if item.GetResolvedRevisionId() != "" {
			found[targetKey{id: item.GetResolvedRevisionId()}] = true
		}
	}
	return found
}

func revisionTarget(id string) *apiv1alpha1.LinkTarget {
	return &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_RevisionId{RevisionId: id}}
}

func itemTarget(id string) *apiv1alpha1.LinkTarget {
	return &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_ItemId{ItemId: id}}
}
