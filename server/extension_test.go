package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
	storagev1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/storage/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/blobstore"
	"github.com/yamaoki-lab/lyell/internal/itemstore"
)

// createExtensionItem は, 拡張機能の登録なしで extension の item を作成する.
func createExtensionItem(t *testing.T, s *Server, name string, data []byte) itemstore.Item {
	t.Helper()
	body, err := proto.Marshal(&storagev1alpha1.RevisionBody{ExtensionData: data})
	if err != nil {
		t.Fatal(err)
	}
	item, err := s.items.CreateItem(context.Background(), itemstore.NewItem{
		Kind: itemstore.KindExtension, Extension: name,
		Content: itemstore.Content{CreatedAt: time.Now(), AuthorUser: "u", AuthorMachine: "m", Body: body},
	})
	if err != nil {
		t.Fatalf("itemstore.CreateItem() error = %v, want nil", err)
	}
	return item
}

func TestExtensionItem_ReturnedThroughAPI(t *testing.T) {
	s, c := newTestServer(t)
	ctx := context.Background()
	data := []byte{1, 2, 3}
	ext := createExtensionItem(t, s, "lyell.clock", data)
	createItem(t, s, c, "asset")

	got, err := c.GetItem(ctx, connect.NewRequest(&apiv1alpha1.GetItemRequest{Id: ext.ID.String()}))
	if err != nil {
		t.Fatalf("GetItem() error = %v", err)
	}
	if got.Msg.Item.Kind != apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION || got.Msg.Item.Extension != "lyell.clock" {
		t.Errorf("GetItem() item = %v, want extension kind with lyell.clock", got.Msg.Item)
	}

	rev, err := c.GetRevision(ctx, connect.NewRequest(&apiv1alpha1.GetRevisionRequest{Id: ext.Head.String()}))
	if err != nil {
		t.Fatalf("GetRevision() error = %v", err)
	}
	if !bytes.Equal(rev.Msg.Revision.Content.ExtensionData, data) || rev.Msg.Revision.Content.BlobSha256 != "" {
		t.Errorf("GetRevision() content = %v, want extension_data %v without blob", rev.Msg.Revision.Content, data)
	}

	list, err := c.ListItems(ctx, connect.NewRequest(&apiv1alpha1.ListItemsRequest{Filter: "item.kind = ITEM_KIND_EXTENSION"}))
	if err != nil {
		t.Fatalf("ListItems() error = %v", err)
	}
	if len(list.Msg.Entries) != 1 {
		t.Fatalf("ListItems() = %d 件, want 1", len(list.Msg.Entries))
	}
	e := list.Msg.Entries[0]
	if e.Item.Extension != "lyell.clock" || e.Item.Kind != apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION {
		t.Errorf("ListItems() item = %v, want extension lyell.clock", e.Item)
	}
	if e.HeadRevision.Content == nil || e.HeadRevision.Content.ExtensionData != nil {
		t.Errorf("ListItems() content = %v, want content without extension_data", e.HeadRevision.Content)
	}
}

func TestCreateItem_RejectsExtensionFieldsForAsset(t *testing.T) {
	s, c := newTestServer(t)
	sha := putBlob(t, s, "a")
	asset := apiv1alpha1.ItemKind_ITEM_KIND_ASSET
	for _, validateOnly := range []bool{false, true} {
		_, err := c.CreateItem(context.Background(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{Kind: asset, Extension: "lyell.clock", Content: &apiv1alpha1.RevisionContent{BlobSha256: sha}, ValidateOnly: validateOnly}))
		wantViolation(t, "CreateItem(extension)", err, "extension", "EXTENSION_FOR_ASSET")
		_, err = c.CreateItem(context.Background(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{Kind: asset, Content: &apiv1alpha1.RevisionContent{BlobSha256: sha, ExtensionData: []byte{1}}, ValidateOnly: validateOnly}))
		wantViolation(t, "CreateItem(extension_data)", err, "content.extension_data", "EXTENSION_DATA_FOR_ASSET")
	}
	// asset では引き続き blob が必須.
	_, err := c.CreateItem(context.Background(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{Kind: asset, Content: &apiv1alpha1.RevisionContent{}}))
	wantViolation(t, "CreateItem(blob なし)", err, "content.blob_sha256", "BLOB_SHA256_REQUIRED")
}

func TestCommitRevision_RejectsExtensionDataForAsset(t *testing.T) {
	s, c := newTestServer(t)
	created := createItem(t, s, c, "a")
	base := func() *apiv1alpha1.CommitRevisionRequest {
		return &apiv1alpha1.CommitRevisionRequest{ItemId: created.Item.Id, ExpectedHead: created.Item.Head}
	}
	tests := []struct {
		name   string
		modify func(*apiv1alpha1.CommitRevisionRequest)
	}{
		{"値を設定", func(r *apiv1alpha1.CommitRevisionRequest) {
			r.Content = &apiv1alpha1.RevisionContent{ExtensionData: []byte{1}}
		}},
		{"update_mask で指定", func(r *apiv1alpha1.CommitRevisionRequest) {
			r.Content = &apiv1alpha1.RevisionContent{Name: "x", ExtensionData: []byte{1}}
			r.UpdateMask = &fieldmaskpb.FieldMask{Paths: []string{"name", "extension_data"}}
		}},
		{"update_mask で空にする", func(r *apiv1alpha1.CommitRevisionRequest) {
			r.Content = &apiv1alpha1.RevisionContent{Name: "x"}
			r.UpdateMask = &fieldmaskpb.FieldMask{Paths: []string{"name", "extension_data"}}
		}},
		{"validate_only", func(r *apiv1alpha1.CommitRevisionRequest) {
			r.Content = &apiv1alpha1.RevisionContent{ExtensionData: []byte{1}}
			r.ValidateOnly = true
		}},
	}
	for _, tt := range tests {
		req := base()
		tt.modify(req)
		_, err := c.CommitRevision(context.Background(), connect.NewRequest(req))
		wantViolation(t, "CommitRevision("+tt.name+")", err, "content.extension_data", "EXTENSION_DATA_FOR_ASSET")
	}
	// asset では引き続き blob を空にできない.
	req := base()
	req.UpdateMask = &fieldmaskpb.FieldMask{Paths: []string{"blob_sha256"}}
	_, err := c.CommitRevision(context.Background(), connect.NewRequest(req))
	wantViolation(t, "CommitRevision(blob を空に)", err, "content.blob_sha256", "BLOB_SHA256_REQUIRED")
}

// TestCommitRevision_RejectsCollection は, collection へのコミットを拒否することを確かめる. collection の item は API から作れないので, itemstore を直接呼んで作る.
func TestCommitRevision_RejectsCollection(t *testing.T) {
	s, c := newTestServer(t)
	ctx := context.Background()
	collection, err := s.items.CreateItem(ctx, itemstore.NewItem{
		Kind: itemstore.KindCollection,
		Content: itemstore.Content{
			CreatedAt: time.Now(), AuthorUser: "u", AuthorMachine: "m",
			Blob: blobstore.Sum(sha256.Sum256([]byte("c"))),
		},
		Data: strings.NewReader("c"),
	})
	if err != nil {
		t.Fatalf("itemstore.CreateItem(collection) error = %v, want nil", err)
	}
	for _, item := range []itemstore.Item{collection} {
		t.Run(string(item.Kind), func(t *testing.T) {
			// 名前だけを変更する場合も拒否する.
			for _, content := range []*apiv1alpha1.RevisionContent{{ExtensionData: []byte{9}}, {Name: "x"}} {
				for _, validateOnly := range []bool{false, true} {
					_, err := c.CommitRevision(ctx, connect.NewRequest(&apiv1alpha1.CommitRevisionRequest{
						ItemId: item.ID.String(), ExpectedHead: item.Head.String(), Content: content, ValidateOnly: validateOnly,
					}))
					wantViolation(t, "CommitRevision("+string(item.Kind)+" の item)", err, "item_id", "KIND_UNSUPPORTED")
				}
			}
			got, err := s.items.Item(ctx, item.ID)
			if err != nil {
				t.Fatal(err)
			}
			if got.Head != item.Head {
				t.Errorf("拒否後の head = %s, want %s", got.Head, item.Head)
			}
		})
	}
}

type testExtension func(context.Context, extension.ValidateRequest) error

func (validate testExtension) Validate(ctx context.Context, req extension.ValidateRequest) error {
	return validate(ctx, req)
}

func (testExtension) Open(context.Context, extension.OpenRequest) (extension.OpenResult, error) {
	return extension.OpenResult{}, errors.New("未実装")
}

func TestOpen_ExtensionRegistration(t *testing.T) {
	ext := testExtension(func(context.Context, extension.ValidateRequest) error { return nil })
	for _, tt := range []struct {
		name string
		regs []extension.Registration
	}{
		{"名前の形式", []extension.Registration{{Name: "invalid", Extension: ext}}},
		{"名前の長さ", []extension.Registration{{Name: "lyell." + strings.Repeat("a", 123), Extension: ext}}},
		{"名前の重複", []extension.Registration{{Name: "lyell.test", Extension: ext}, {Name: "lyell.test", Extension: ext}}},
		{"実装なし", []extension.Registration{{Name: "lyell.test"}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			s, err := Open(t.Context(), Config{DBPath: filepath.Join(dir, "test.db"), BlobDir: dir, Extensions: tt.regs})
			if err == nil {
				_ = s.Close()
				t.Fatal("Open() は失敗する必要があります")
			}
		})
	}
}

func TestExtensionItem_CreateAndCommit(t *testing.T) {
	type contextKey struct{}
	ctx := context.WithValue(t.Context(), contextKey{}, "request")
	const name = "lyell.clock"
	var validated []*apiv1alpha1.Revision
	ext := testExtension(func(ctx context.Context, req extension.ValidateRequest) error {
		if got := ctx.Value(contextKey{}); got != "request" {
			t.Errorf("Validate に渡されたコンテキストの値は %v ですが, request である必要があります", got)
		}
		validated = append(validated, req.Revision)
		if string(req.Revision.GetContent().GetExtensionData()) == "拒否" {
			return errors.New("このデータは使えません")
		}
		return nil
	})
	dir := t.TempDir()
	s, err := Open(ctx, Config{
		DBPath: filepath.Join(dir, "test.db"), BlobDir: dir,
		Extensions: []extension.Registration{{Name: name, Extension: ext}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	svc := &itemService{items: s.items, log: s.log, extensions: s.extensions}

	create := func(extensionName, sha, data string, preview bool) (*connect.Response[apiv1alpha1.CreateItemResponse], error) {
		return svc.CreateItem(ctx, connect.NewRequest(&apiv1alpha1.CreateItemRequest{
			Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: extensionName, ValidateOnly: preview,
			Content: &apiv1alpha1.RevisionContent{BlobSha256: sha, ExtensionData: []byte(data)},
		}))
	}
	_, err = create("", "", "初期値", false)
	wantViolation(t, "作成: 拡張機能名なし", err, "extension", "EXTENSION_REQUIRED")
	_, err = create(name, "blob", "初期値", false)
	wantViolation(t, "作成: blob", err, "content.blob_sha256", "BLOB_FOR_EXTENSION")
	_, err = create("lyell.missing", "", "初期値", false)
	var ce *connect.Error
	if !errors.As(err, &ce) || ce.Code() != connect.CodeFailedPrecondition || len(ce.Details()) != 1 {
		t.Fatalf("未登録: %v", err)
	}
	detail, err := ce.Details()[0].Value()
	failure, ok := detail.(*errdetails.PreconditionFailure)
	if err != nil || !ok || len(failure.Violations) != 1 || failure.Violations[0].Type != "EXTENSION_NOT_REGISTERED" || failure.Violations[0].Subject != "lyell.missing" {
		t.Fatalf("未登録の詳細: %v, %v", detail, err)
	}
	_, err = create(name, "", "拒否", true)
	wantViolation(t, "作成: 検査で拒否", err, "content.extension_data", "EXTENSION_DATA_REJECTED")
	if err == nil || !strings.Contains(err.Error(), "このデータは使えません") {
		t.Errorf("拡張機能のメッセージがありません: %v", err)
	}
	preview, err := create(name, "", "初期値", true)
	if err != nil || preview.Msg.Item.Id != "" || preview.Msg.Item.Extension != name {
		t.Fatalf("作成の検証: %v, %v", preview, err)
	}
	created, err := create(name, "", "初期値", false)
	if err != nil {
		t.Fatal(err)
	}
	id, head := created.Msg.Item.Id, created.Msg.Item.Head
	commit := func(service *itemService, content *apiv1alpha1.RevisionContent, mask ...string) (*connect.Response[apiv1alpha1.CommitRevisionResponse], error) {
		return service.CommitRevision(ctx, connect.NewRequest(&apiv1alpha1.CommitRevisionRequest{
			ItemId: id, ExpectedHead: head, Content: content, UpdateMask: &fieldmaskpb.FieldMask{Paths: mask},
		}))
	}
	withoutExtension := &itemService{items: s.items, log: s.log}
	renamed, err := commit(withoutExtension, &apiv1alpha1.RevisionContent{Name: "new name"})
	if err != nil || string(renamed.Msg.Revision.Content.ExtensionData) != "初期値" {
		t.Fatalf("未登録のまま名前を変更: %v, %v", renamed, err)
	}
	head = renamed.Msg.Revision.Id
	_, err = commit(svc, &apiv1alpha1.RevisionContent{ExtensionData: []byte("初期値")})
	wantViolation(t, "コミット: 中身に変更なし", err, "content", "REVISION_UNCHANGED")
	_, err = commit(svc, &apiv1alpha1.RevisionContent{BlobSha256: "blob"})
	wantViolation(t, "コミット: blob", err, "content.blob_sha256", "BLOB_FOR_EXTENSION")
	_, err = commit(withoutExtension, &apiv1alpha1.RevisionContent{ExtensionData: []byte("変更")})
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("コミット: 未登録: %v", err)
	}
	_, err = svc.CommitRevision(ctx, connect.NewRequest(&apiv1alpha1.CommitRevisionRequest{
		ItemId: id, ExpectedHead: head, ValidateOnly: true,
		Content: &apiv1alpha1.RevisionContent{ExtensionData: []byte("拒否")},
	}))
	wantViolation(t, "コミット: 検査で拒否", err, "content.extension_data", "EXTENSION_DATA_REJECTED")
	changed, err := commit(svc, &apiv1alpha1.RevisionContent{ExtensionData: []byte("変更")})
	if err != nil || string(changed.Msg.Revision.Content.ExtensionData) != "変更" {
		t.Fatalf("データの変更: %v, %v", changed, err)
	}
	if got := validated[len(validated)-1].Parents; len(got) != 1 || got[0] != head {
		t.Errorf("検査に渡した親 = %v, want [%s]", got, head)
	}
	head = changed.Msg.Revision.Id
	cleared, err := commit(svc, &apiv1alpha1.RevisionContent{}, "extension_data")
	if err != nil || len(cleared.Msg.Revision.Content.ExtensionData) != 0 {
		t.Fatalf("データの消去: %v, %v", cleared, err)
	}
	if len(validated) != 6 {
		t.Errorf("検査回数 = %d, want 6", len(validated))
	}
}

func TestCommitRevision_AssetIgnoresUnmaskedExtensionData(t *testing.T) {
	s, c := newTestServer(t)
	created := createItem(t, s, c, "a")
	rev := commit(t, c, &apiv1alpha1.CommitRevisionRequest{
		ItemId: created.Item.Id, ExpectedHead: created.Item.Head,
		Content:    &apiv1alpha1.RevisionContent{Name: "renamed", ExtensionData: []byte("ignored")},
		UpdateMask: mask("name"),
	})
	if content := rev.GetContent(); content.GetName() != "renamed" || len(content.GetExtensionData()) != 0 {
		t.Errorf("コミットされた content は %v ですが, extension_data なしで名前が変更されている必要があります", content)
	}
}

func TestExtensionItem_ValidatesThroughAPI(t *testing.T) {
	ctx := t.Context()
	const name = "lyell.clock"
	calls := make(chan *apiv1alpha1.Revision, 4)
	ext := testExtension(func(_ context.Context, req extension.ValidateRequest) error {
		select {
		case calls <- req.Revision:
			return nil
		default:
			return errors.New("Validate の呼び出し回数が多すぎます")
		}
	})
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "lyell.db")
	_, hs := startTestServerWithConfig(t, Config{
		DBPath: dbPath, BlobDir: filepath.Join(dir, "blobs"),
		Extensions: []extension.Registration{{Name: name, Extension: ext}},
	})
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	create := func(data []byte) (*connect.Response[apiv1alpha1.CreateItemResponse], error) {
		return c.CreateItem(ctx, connect.NewRequest(&apiv1alpha1.CreateItemRequest{
			Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: name,
			Content: &apiv1alpha1.RevisionContent{ExtensionData: data},
		}))
	}
	wantCall := func(itemID, data string) {
		t.Helper()
		select {
		case got := <-calls:
			if got.GetId() != "" || got.GetItemId() != itemID || string(got.GetContent().GetExtensionData()) != data {
				t.Errorf("Validate に渡された revision は %v ですが, ID なし, item_id %q, extension_data %q である必要があります", got, itemID, data)
			}
		default:
			t.Error("Validate が呼び出されませんでした")
		}
	}
	wantNoCall := func() {
		t.Helper()
		select {
		case got := <-calls:
			t.Errorf("Validate が呼び出されました: item_id = %q, extension_data の長さ = %d", got.GetItemId(), len(got.GetContent().GetExtensionData()))
		default:
		}
	}

	_, err := create(make([]byte, (16<<10)+1))
	wantCode(t, "CreateItem (extension_data が上限超過)", err, connect.CodeInvalidArgument)
	wantNoCall()

	created, err := create([]byte("initial"))
	if err != nil {
		t.Fatal(err)
	}
	id, head := created.Msg.GetItem().GetId(), created.Msg.GetItem().GetHead()
	wantCall("", "initial")
	changed := commit(t, c, &apiv1alpha1.CommitRevisionRequest{
		ItemId: id, ExpectedHead: head,
		Content: &apiv1alpha1.RevisionContent{ExtensionData: []byte("changed")},
	})
	wantCall(id, "changed")

	head = changed.GetId()
	thinRevision(t, dbPath, head)
	_, err = c.CommitRevision(ctx, connect.NewRequest(&apiv1alpha1.CommitRevisionRequest{
		ItemId: id, ExpectedHead: head,
		Content: &apiv1alpha1.RevisionContent{Name: "renamed"},
		Links:   &apiv1alpha1.LinkList{},
	}))
	wantCode(t, "間引かれた head から extension_data を継承する CommitRevision()", err, connect.CodeFailedPrecondition)
	wantNoCall()

	// extension item は blob を持たないため, name と extension_data のみでその content が構成される.
	cleared := commit(t, c, &apiv1alpha1.CommitRevisionRequest{
		ItemId: id, ExpectedHead: head,
		Content:    &apiv1alpha1.RevisionContent{Name: "renamed"},
		UpdateMask: mask("name", "extension_data"),
		Links:      &apiv1alpha1.LinkList{},
	})
	wantCall(id, "")
	if content := cleared.GetContent(); content.GetName() != "renamed" || len(content.GetExtensionData()) != 0 {
		t.Errorf("コミットされた content は %v ですが, extension_data なしで名前が変更されている必要があります", content)
	}

	commit(t, c, &apiv1alpha1.CommitRevisionRequest{
		ItemId: id, ExpectedHead: cleared.GetId(),
		Content:    &apiv1alpha1.RevisionContent{Name: "renamed again"},
		UpdateMask: mask("name", "blob_sha256"),
	})
	wantNoCall()
}

// 作成時に指定したリンクも, コミットで引き継ぐリンクも, 拡張機能の検査に渡る.
func TestExtensionItem_ValidateReceivesLinks(t *testing.T) {
	const name = "lyell.clock"
	calls := make(chan *apiv1alpha1.Revision, 2)
	ext := testExtension(func(_ context.Context, req extension.ValidateRequest) error {
		calls <- req.Revision
		return nil
	})
	dir := t.TempDir()
	_, hs := startTestServerWithConfig(t, Config{
		DBPath: filepath.Join(dir, "lyell.db"), BlobDir: filepath.Join(dir, "blobs"),
		Extensions: []extension.Registration{{Name: name, Extension: ext}},
	})
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	links := &apiv1alpha1.LinkList{Links: []*apiv1alpha1.Link{itemLink(apiv1alpha1.LinkType_LINK_TYPE_REQUIRED, uuid.NewString())}}
	created, err := c.CreateItem(t.Context(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{
		Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: name, Links: links,
	}))
	if err != nil {
		t.Fatal(err)
	}
	assertLinks(t, <-calls, links)
	commit(t, c, &apiv1alpha1.CommitRevisionRequest{
		ItemId: created.Msg.GetItem().GetId(), ExpectedHead: created.Msg.GetItem().GetHead(),
		Content: &apiv1alpha1.RevisionContent{ExtensionData: []byte("changed")},
	})
	assertLinks(t, <-calls, links)
}

func TestValidateExtension_PropagatesContextErrors(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code connect.Code
	}{
		{context.Canceled, connect.CodeCanceled},
		{context.DeadlineExceeded, connect.CodeDeadlineExceeded},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			const name = "lyell.clock"
			ext := testExtension(func(context.Context, extension.ValidateRequest) error {
				return fmt.Errorf("検証が停止されました: %w", tc.err)
			})
			svc := &itemService{extensions: map[string]extension.Extension{name: ext}}
			err := svc.validateExtension(t.Context(), name, itemstore.Revision{})
			wantCode(t, "Validate", err, tc.code)
		})
	}
}
