// Package collection は, 他の item への参照の一覧を持つ item (コレクション) の, 公式の拡張機能を提供する.
//
// 参照は, 特定の revision に固定されたものか, item の head に追従するもののどちらかである. 固定された参照の参照先は変わらない. item への参照は, コレクションを item として開くと (items/{id}/content), その item の現在の head に解決される.
// コレクションの revision には, 作成した時点で item への参照がどの revision に解決されたかも記録する. revision の ID で開くと (revisions/{id}/content), その revision がコレクションの head であっても, 記録された revision に解決される. そのため, コレクションの revision に固定した参照から, 作成当時の状態を再現できる. 拡張機能が出力として返したコレクションも, revision の ID で開いたものとして扱う.
// コレクションの最新の内容は, items/{id}/content で読む.
//
// 参照先は, 必須リンクとしても宣言する. GC や転送は, コレクションを知らなくても, リンクだけで参照先を保持できる.
//
// フォーマットとタグは, この拡張機能では読み取らない. フォーマットの要件は, そのフォーマットのコレクションを組み立てる側が検証する.
//
// コレクションは他のコレクションを参照でき, 参照は循環してもよい. 開いた時は, 一覧に含めるだけで, 連鎖的には開かない.
// 1 つの revision が持てるリンクの数には上限があり, item への参照は, 解決されていればリンクを 2 つ使う. 上限を超える数の item は, コレクションを重ねて表す.
package collection

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	collectionv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/collection/v1alpha1"
)

// Name は, コレクションの item が持つ拡張機能の名前.
const Name = "lyell.collection"

// Registration は, server.Config の Extensions に渡す登録を返す.
func Registration() extension.Registration {
	return extension.Registration{Name: Name, Extension: collection{}}
}

type collection struct{}

func (collection) ReviewRecords(context.Context, extension.ReviewRequest) error { return nil }

func (collection) Validate(ctx context.Context, req extension.ValidateRequest) error {
	data, err := parse(req.Revision)
	if err != nil {
		return err
	}
	want := targets(data)
	declared := 0
	for _, link := range req.Revision.GetLinks().GetLinks() {
		if link.GetType() != apiv1alpha1.LinkType_LINK_TYPE_REQUIRED {
			continue
		}
		if target := keyOf(link.GetTarget()); !want[target] {
			return fmt.Errorf("必須リンクの %s は, 参照の一覧にありません", target.id)
		}
		declared++
	}
	// Lyell は重複するリンクと空のリンク先を拒否するので, 数が同じなら過不足は無く, 参照先の無い参照も無い.
	if declared != len(want) {
		return fmt.Errorf("参照先 %d 個のうち, 必須リンクがあるのは %d 個です", len(want), declared)
	}
	for i, ref := range data.GetReferences() {
		resolved := ref.GetItem().GetResolvedRevisionId()
		if resolved == "" {
			if err := checkUnresolved(ctx, req.Handle, ref); err != nil {
				return fmt.Errorf("references[%d]: %w", i, err)
			}
			continue
		}
		rev, err := req.Handle.Read(ctx, revisionTarget(resolved))
		if err != nil {
			return fmt.Errorf("references[%d] の解決先の revision %s を確かめられません: %w", i, resolved, err)
		}
		// 作成してから記録するまでに head が動いてもよいよう, 現在の head であることは求めない.
		if rev.GetItemId() != ref.GetItem().GetItemId() {
			return fmt.Errorf("references[%d] の解決先の revision %s は, item %s のものではありません", i, resolved, ref.GetItem().GetItemId())
		}
	}
	return nil
}

// checkUnresolved は, 解決先の無い参照が, 解決できない参照であることを確かめる. 作成時の head は後から分からないので, 解決できるのに記録しないと, 古い revision を開いた時に当時の状態を再現できなくなる.
func checkUnresolved(ctx context.Context, h extension.Handle, ref *collectionv1alpha1.Reference) error {
	item := ref.GetItem()
	if item == nil {
		return nil
	}
	_, err := h.Read(ctx, itemTarget(item.GetItemId()))
	if errors.Is(err, extension.ErrNotOnMachine) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("item %s がこのマシンにあるかを確かめられません: %w", item.GetItemId(), err)
	}
	return fmt.Errorf("item %s はこのマシンにあるので, resolved_revision_id が必要です", item.GetItemId())
}

func (collection) Open(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
	result := extension.OpenResult{ContentType: "application/json"}
	if req.HeadOnly {
		return result, nil
	}
	data, err := parse(req.Revision)
	if err != nil {
		return extension.OpenResult{}, err
	}
	listing := &collectionv1alpha1.Listing{Format: data.GetFormat()}
	for _, ref := range data.GetReferences() {
		entry, err := list(ctx, req.Handle, ref, req.AsItem)
		if err != nil {
			return extension.OpenResult{}, err
		}
		listing.Entries = append(listing.Entries, entry)
	}
	body, err := protojson.MarshalOptions{EmitUnpopulated: true}.Marshal(listing)
	if err != nil {
		return extension.OpenResult{}, err
	}
	result.Stream = io.NopCloser(bytes.NewReader(body))
	return result, nil
}

// list は, 参照を解決して一覧の要素にする. current なら, item への参照を現在の head に解決する.
func list(ctx context.Context, h extension.Handle, ref *collectionv1alpha1.Reference, current bool) (*collectionv1alpha1.ListingEntry, error) {
	entry := &collectionv1alpha1.ListingEntry{Tags: ref.GetTags()}
	var target *apiv1alpha1.LinkTarget
	if item := ref.GetItem(); item != nil {
		entry.ItemId = item.GetItemId()
		if current {
			target = itemTarget(item.GetItemId())
		} else {
			entry.RevisionId = item.GetResolvedRevisionId()
			target = revisionTarget(entry.RevisionId)
		}
	} else {
		entry.Pinned, entry.RevisionId = true, ref.GetRevisionId()
		target = revisionTarget(entry.RevisionId)
	}
	if !current && entry.GetRevisionId() == "" {
		return entry, nil
	}
	rev, err := h.Read(ctx, target)
	if errors.Is(err, extension.ErrNotOnMachine) {
		return entry, nil
	}
	if err != nil {
		return nil, err
	}
	entry.ItemId, entry.RevisionId = rev.GetItemId(), rev.GetId()
	// 間引かれた revision は, 中身の記録を持たない.
	if content := rev.GetContent(); content != nil {
		entry.Available, entry.Name = true, content.GetName()
		// blob を持たないのは, 拡張機能の item の revision だけである.
		entry.Kind = apiv1alpha1.ItemKind_ITEM_KIND_ASSET
		if content.GetBlobSha256() == "" {
			entry.Kind = apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION
		}
	}
	return entry, nil
}

func parse(rev *apiv1alpha1.Revision) (*collectionv1alpha1.Collection, error) {
	data := &collectionv1alpha1.Collection{}
	if err := proto.Unmarshal(rev.GetContent().GetExtensionData(), data); err != nil {
		return nil, fmt.Errorf("コレクションのデータとして読み取れません: %w", err)
	}
	return data, nil
}
