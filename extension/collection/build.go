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

// Snapshot は, API のクライアント client で, コレクションの item itemID の現在の状態を記録した revision の ID を返す.
// head の revision に記録された解決先が全て対応する item の現在の head と同じなら, revision を追加せずに head を返す. そうでなければ, 同じ参照を持ち, 現在の head を解決先として記録した revision を追加する. item への参照は, その後も head に追従する.
// 記録するのは直接の参照だけである. 入れ子になったコレクションは, その現在の head の revision を記録するので, 中の item は, その revision に記録されたものになる. 内側のコレクションの現在の状態も必要なら, 最も内側のコレクションから順に呼ぶ.
// 参照先の item がこのマシンに無ければ, Build と同じく, 解決先なしとして記録する. 前の revision に解決先の記録があれば, 違いがあるものとして revision を追加する.
// 必須リンク以外のリンク, 名前, 形式, タグは引き継ぐ. 途中で別の更新が入って head が動いたら, 新しい head からやり直す.
func Snapshot(ctx context.Context, client apiv1alpha1connect.ItemServiceClient, itemID string) (string, error) {
	for {
		item, err := client.GetItem(ctx, connect.NewRequest(&apiv1alpha1.GetItemRequest{Id: itemID}))
		if err != nil {
			return "", err
		}
		if ext := item.Msg.GetItem().GetExtension(); ext != Name {
			return "", fmt.Errorf("item %s は, コレクションではなく %q の item です", itemID, ext)
		}
		head := item.Msg.GetItem().GetHead()
		rev, err := client.GetRevision(ctx, connect.NewRequest(&apiv1alpha1.GetRevisionRequest{Id: head}))
		if err != nil {
			return "", err
		}
		recorded, err := parse(rev.Msg.GetRevision())
		if err != nil {
			return "", err
		}
		data, links, err := Build(ctx, ClientHeads(client), recorded.GetFormat(), recorded.GetReferences())
		if err != nil {
			return "", err
		}
		current := &collectionv1alpha1.Collection{}
		if err := proto.Unmarshal(data, current); err != nil {
			return "", err
		}
		if sameResolved(recorded, current) {
			return head, nil
		}
		for _, link := range rev.Msg.GetRevision().GetLinks().GetLinks() {
			if link.GetType() != apiv1alpha1.LinkType_LINK_TYPE_REQUIRED {
				links = append(links, link)
			}
		}
		// extension_data だけを変え, 名前は引き継ぐ.
		committed, err := client.CommitRevision(ctx, connect.NewRequest(&apiv1alpha1.CommitRevisionRequest{
			ItemId: itemID, ExpectedHead: head, Content: &apiv1alpha1.RevisionContent{ExtensionData: data}, Links: &apiv1alpha1.LinkList{Links: links},
		}))
		if connect.CodeOf(err) == connect.CodeAborted {
			continue
		}
		if err != nil {
			return "", err
		}
		return committed.Msg.GetRevision().GetId(), nil
	}
}

// sameResolved は, 同じ参照の一覧である a と b で, item への参照の解決先が全て同じかを返す.
func sameResolved(a, b *collectionv1alpha1.Collection) bool {
	for i, ref := range a.GetReferences() {
		if ref.GetItem().GetResolvedRevisionId() != b.GetReferences()[i].GetItem().GetResolvedRevisionId() {
			return false
		}
	}
	return true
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
