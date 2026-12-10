package server

import (
	"errors"
	"fmt"
	"slices"

	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/itemstore"
)

var linkTypes = map[apiv1alpha1.LinkType]itemstore.LinkType{
	apiv1alpha1.LinkType_LINK_TYPE_REQUIRED:     itemstore.LinkRequired,
	apiv1alpha1.LinkType_LINK_TYPE_DERIVED_FROM: itemstore.LinkDerivedFrom,
	apiv1alpha1.LinkType_LINK_TYPE_BELONGS_TO:   itemstore.LinkBelongsTo,
}

func parseLinks(list *apiv1alpha1.LinkList, itemID itemstore.ID) ([]itemstore.Link, error) {
	input := list.GetLinks()
	if len(input) > itemstore.MaxLinks {
		return nil, tooManyLinks()
	}
	links := make([]itemstore.Link, 0, len(input))
	seen := make(map[itemstore.Link]bool, len(input))
	for i, message := range input {
		field := fmt.Sprintf("links.links[%d]", i)
		typ, ok := linkTypes[message.GetType()]
		if !ok {
			return nil, invalidArgument(field+".type", reject(apiv1alpha1.FieldViolationReason_FIELD_VIOLATION_REASON_LINK_TYPE_INVALID, errors.New("リンクの型が未指定か未対応です")))
		}
		target, err := parseLinkTarget(field+".target", message.GetTarget())
		if err != nil {
			return nil, err
		}
		if itemID != (itemstore.ID{}) && target.Item == itemID {
			return nil, invalidArgument(field+".target.item_id", reject(apiv1alpha1.FieldViolationReason_FIELD_VIOLATION_REASON_LINK_SELF_ITEM, errors.New("自身の item にはリンクできません")))
		}
		link := itemstore.Link{Type: typ, Target: target}
		if seen[link] {
			return nil, invalidArgument(field, reject(apiv1alpha1.FieldViolationReason_FIELD_VIOLATION_REASON_LINK_DUPLICATE, errors.New("同じ型とリンク先が重複しています")))
		}
		seen[link] = true
		links = append(links, link)
	}
	itemstore.SortLinks(links)
	return links, nil
}

func parseLinkTarget(field string, target *apiv1alpha1.LinkTarget) (itemstore.LinkTarget, error) {
	var out itemstore.LinkTarget
	var err error
	switch id := target.GetId().(type) {
	case *apiv1alpha1.LinkTarget_RevisionId:
		field += ".revision_id"
		out.Revision, err = parseID(id.RevisionId)
	case *apiv1alpha1.LinkTarget_ItemId:
		field += ".item_id"
		out.Item, err = parseID(id.ItemId)
	}
	if err != nil {
		return out, invalidArgument(field, err)
	}
	if out == (itemstore.LinkTarget{}) {
		return out, invalidArgument(field, reject(apiv1alpha1.FieldViolationReason_FIELD_VIOLATION_REASON_ID_MALFORMED, errors.New("有効なリンク先 ID を指定してください")))
	}
	return out, nil
}

// addProtoLinks は, API の LinkType にある型のリンクを links に, それ以外の型のリンクを unknown_links に追加する.
func addProtoLinks(rev *apiv1alpha1.Revision, links []itemstore.Link) {
	for _, link := range links {
		target := linkTargetToProto(link.Target)
		typ := linkTypeToProto(link.Type)
		if typ == apiv1alpha1.LinkType_LINK_TYPE_UNSPECIFIED {
			rev.UnknownLinks = append(rev.UnknownLinks, &apiv1alpha1.UnknownLink{
				TypeName: link.Type.Name, TypeMajor: int64(link.Type.Major), Target: target,
			})
			continue
		}
		if rev.Links == nil {
			rev.Links = &apiv1alpha1.LinkList{}
		}
		rev.Links.Links = append(rev.Links.Links, &apiv1alpha1.Link{Type: typ, Target: target})
	}
}

// linkTypeToProto は, API の LinkType に無い型なら LINK_TYPE_UNSPECIFIED を返す.
func linkTypeToProto(t itemstore.LinkType) apiv1alpha1.LinkType {
	for apiType, storeType := range linkTypes {
		if storeType == t {
			return apiType
		}
	}
	return apiv1alpha1.LinkType_LINK_TYPE_UNSPECIFIED
}

func linkTargetToProto(target itemstore.LinkTarget) *apiv1alpha1.LinkTarget {
	if target.Item != (itemstore.ID{}) {
		return &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_ItemId{ItemId: target.Item.String()}}
	}
	return &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_RevisionId{RevisionId: target.Revision.String()}}
}

// tooManyLinks は, リンクの数が上限を超えた時のエラーを返す.
func tooManyLinks() error {
	return invalidArgument("links.links", reject(apiv1alpha1.FieldViolationReason_FIELD_VIOLATION_REASON_LINKS_TOO_MANY, fmt.Errorf("リンクは%d個以下である必要があります", itemstore.MaxLinks)))
}

// withSourceLinks は, 出力から元の item へのリンクのうち, 拡張機能が指定しなかったものを加える. belongs_to により, 出力は元の item と一緒に削除される.
func withSourceLinks(links []itemstore.Link, source itemstore.ID) []itemstore.Link {
	for _, typ := range []itemstore.LinkType{itemstore.LinkDerivedFrom, itemstore.LinkBelongsTo} {
		link := itemstore.Link{Type: typ, Target: itemstore.LinkTarget{Item: source}}
		if !slices.Contains(links, link) {
			links = append(links, link)
		}
	}
	itemstore.SortLinks(links)
	return links
}
