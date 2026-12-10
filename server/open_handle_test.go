package server

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
	"github.com/yamaoki-lab/lyell/internal/itemstore"
)

func TestOpenHandle_CreatesOutputs(t *testing.T) {
	const asset, ext = apiv1alpha1.ItemKind_ITEM_KIND_ASSET, apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION
	const derivedFrom, belongsTo = apiv1alpha1.LinkType_LINK_TYPE_DERIVED_FROM, apiv1alpha1.LinkType_LINK_TYPE_BELONGS_TO
	var during func(ctx context.Context, h extension.OpenHandle)
	var lent extension.OpenHandle
	open := openingExtension(func(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
		lent = req.Handle
		during(ctx, req.Handle)
		return extension.OpenResult{}, nil
	})
	var validated *apiv1alpha1.Revision
	errRejected := errors.New("rejected")
	dir := t.TempDir()
	_, hs := startTestServerWithConfig(t, Config{DBPath: filepath.Join(dir, "lyell.db"), BlobDir: filepath.Join(dir, "blobs"), Extensions: []extension.Registration{
		{Name: contentExtension, Extension: open},
		{Name: "lyell.output", Extension: testExtension(func(_ context.Context, req extension.ValidateRequest) error {
			validated = req.Revision
			if string(req.Revision.GetContent().GetExtensionData()) == "bad" {
				return errRejected
			}
			return nil
		})},
	}})
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	created, err := c.CreateItem(t.Context(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{Kind: ext, Extension: contentExtension}))
	if err != nil {
		t.Fatal(err)
	}
	source := created.Msg.GetItem()
	if source.GetMadeBy() != "" {
		t.Errorf("クライアントが作った item の made_by = %q, want 空", source.GetMadeBy())
	}
	wantLinks := func(name string, rev *apiv1alpha1.Revision) {
		t.Helper()
		// 読み取り時と同じく, 型の名前の順に並ぶ.
		want := []*apiv1alpha1.Link{itemLink(belongsTo, source.GetId()), itemLink(derivedFrom, source.GetId())}
		if got := rev.GetLinks().GetLinks(); !slices.EqualFunc(got, want, func(a, b *apiv1alpha1.Link) bool { return proto.Equal(a, b) }) {
			t.Errorf("%s のリンク = %v, want 開いている item への belongs_to と derived_from", name, got)
		}
	}

	var outputs []*apiv1alpha1.Item
	// during は HTTP サーバの goroutine で動くので, t.Fatal ではなく t.Errorf と return を使う.
	during = func(ctx context.Context, h extension.OpenHandle) {
		sum, size, err := h.WriteBlob(ctx, strings.NewReader("output"))
		if err != nil || size != 6 {
			t.Errorf("WriteBlob() = %s, %d, %v, want 6 バイト", sum, size, err)
			return
		}
		for _, req := range []*apiv1alpha1.CreateItemRequest{
			{Kind: asset, Content: &apiv1alpha1.RevisionContent{BlobSha256: sum}},
			// 拡張機能が同じリンクを指定しても, 重複させない.
			{Kind: ext, Extension: "lyell.output", Links: &apiv1alpha1.LinkList{Links: []*apiv1alpha1.Link{itemLink(derivedFrom, source.GetId())}}},
		} {
			resp, err := h.CreateItem(ctx, req)
			if err != nil {
				t.Errorf("%s: CreateItem() error = %v", req.GetKind(), err)
				return
			}
			wantLinks(req.GetKind().String(), resp.GetRevision())
			if got := resp.GetItem().GetMadeBy(); got != contentExtension {
				t.Errorf("出力の made_by = %q, want %q", got, contentExtension)
			}
			for _, target := range []*apiv1alpha1.LinkTarget{revisionTarget(resp.GetItem().GetHead()), itemTarget(resp.GetItem().GetId())} {
				if _, err := h.Read(ctx, target); err != nil {
					t.Errorf("作った item の Read(%v) error = %v", target, err)
				}
			}
			outputs = append(outputs, resp.GetItem())
		}
		wantLinks("Validate に渡す revision", validated)

		preview, err := h.CreateItem(ctx, &apiv1alpha1.CreateItemRequest{Kind: asset, ValidateOnly: true, Links: &apiv1alpha1.LinkList{Links: []*apiv1alpha1.Link{itemLink(derivedFrom, source.GetId())}}})
		if err != nil || preview.GetItem().GetId() != "" || preview.GetItem().GetMadeBy() != contentExtension {
			t.Errorf("validate_only の CreateItem() = %v, %v, want ID の無い item", preview, err)
		}
		wantLinks("validate_only の revision", preview.GetRevision())
		for name, tt := range map[string]struct {
			req  *apiv1alpha1.CreateItemRequest
			want connect.Code
		}{
			"拡張機能が拒否":  {&apiv1alpha1.CreateItemRequest{Kind: ext, Extension: "lyell.output", Content: &apiv1alpha1.RevisionContent{ExtensionData: []byte("bad")}}, connect.CodeInvalidArgument},
			"登録されていない": {&apiv1alpha1.CreateItemRequest{Kind: ext, Extension: "lyell.absent"}, connect.CodeFailedPrecondition},
		} {
			if _, err := h.CreateItem(ctx, tt.req); connect.CodeOf(err) != tt.want {
				t.Errorf("%s: CreateItem() error = %v, want %v", name, err, tt.want)
			}
		}
	}
	path := itemsPath + source.GetId() + "/content"
	fetch(t, hs, "HEAD", path)
	if len(outputs) != 2 {
		t.Fatalf("出力 = %v, want 2 個", outputs)
	}
	if _, _, err := lent.WriteBlob(t.Context(), strings.NewReader("late")); !errors.Is(err, extension.ErrHandleClosed) {
		t.Errorf("呼び出しの後の WriteBlob() error = %v, want ErrHandleClosed", err)
	}
	if _, err := lent.CreateItem(t.Context(), &apiv1alpha1.CreateItemRequest{Kind: ext, Extension: "lyell.output"}); !errors.Is(err, extension.ErrHandleClosed) {
		t.Errorf("呼び出しの後の CreateItem() error = %v, want ErrHandleClosed", err)
	}

	// 次に開いた時, 開いている item から出力を探せる.
	during = func(ctx context.Context, h extension.OpenHandle) {
		found, err := h.OwnItems(ctx, extension.OwnItemsRequest{Target: itemTarget(source.GetId())})
		if err != nil || len(found) != 2 || found[0].GetId() != outputs[0].GetHead() || found[1].GetId() != outputs[1].GetHead() {
			t.Errorf("OwnItems() = %v, %v, want 作った出力", found, err)
		}
	}
	fetch(t, hs, "HEAD", path)

	// 作った拡張機能の名前は, 読み直しても, revision を追加しても変わらない.
	commit(t, c, &apiv1alpha1.CommitRevisionRequest{ItemId: outputs[0].GetId(), ExpectedHead: outputs[0].GetHead(), Content: &apiv1alpha1.RevisionContent{Name: "renamed"}})
	got, err := c.GetItem(t.Context(), connect.NewRequest(&apiv1alpha1.GetItemRequest{Id: outputs[0].GetId()}))
	if err != nil || got.Msg.GetItem().GetMadeBy() != contentExtension {
		t.Errorf("GetItem() = %v, %v, want made_by %q", got, err, contentExtension)
	}
	list, err := c.ListItems(t.Context(), connect.NewRequest(&apiv1alpha1.ListItemsRequest{}))
	if err != nil || len(list.Msg.GetEntries()) != 3 {
		t.Fatalf("ListItems() = %v, %v, want 元の item と 2 個の出力", list, err)
	}
	for _, e := range list.Msg.GetEntries() {
		want := contentExtension
		if e.GetItem().GetId() == source.GetId() {
			want = ""
		}
		if e.GetItem().GetMadeBy() != want {
			t.Errorf("ListItems の item %s の made_by = %q, want %q", e.GetItem().GetId(), e.GetItem().GetMadeBy(), want)
		}
	}
}

// Lyell が加えるリンクも, リンクの数の上限に数える.
func TestOpenHandle_CreateItemCountsSourceLinks(t *testing.T) {
	type key struct {
		links        int // 拡張機能が指定するリンクの数
		validateOnly bool
	}
	errs := make(map[key]error)
	_, hs, _ := startContentServer(t, func(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
		for _, n := range []int{itemstore.MaxLinks - 2, itemstore.MaxLinks - 1, itemstore.MaxLinks} {
			links := &apiv1alpha1.LinkList{}
			for range n {
				id, _ := itemstore.NewID()
				links.Links = append(links.Links, itemLink(apiv1alpha1.LinkType_LINK_TYPE_DERIVED_FROM, id.String()))
			}
			for _, validateOnly := range []bool{true, false} {
				_, err := req.Handle.CreateItem(ctx, &apiv1alpha1.CreateItemRequest{Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: contentExtension, Links: links, ValidateOnly: validateOnly})
				errs[key{n, validateOnly}] = err
			}
		}
		return extension.OpenResult{}, nil
	})
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	source, createErr := c.CreateItem(t.Context(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: contentExtension}))
	if createErr != nil {
		t.Fatal(createErr)
	}
	fetch(t, hs, "HEAD", itemsPath+source.Msg.GetItem().GetId()+"/content")
	if len(errs) != 6 {
		t.Fatalf("試した要求 = %d 件, want 6", len(errs))
	}
	// Lyell が加える derived_from と belongs_to の 2 つも上限に数える.
	for k, err := range errs {
		name := fmt.Sprintf("リンク %d 個, validate_only = %t の CreateItem()", k.links, k.validateOnly)
		if k.links <= itemstore.MaxLinks-2 {
			if err != nil {
				t.Errorf("%s error = %v, want nil", name, err)
			}
			continue
		}
		wantViolation(t, name, err, "links.links", "LINKS_TOO_MANY")
	}
}
