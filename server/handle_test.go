package server

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
)

func revisionTarget(id string) *apiv1alpha1.LinkTarget { return revisionLink(0, id).GetTarget() }
func itemTarget(id string) *apiv1alpha1.LinkTarget     { return itemLink(0, id).GetTarget() }

func TestHandle(t *testing.T) {
	const required, derivedFrom = apiv1alpha1.LinkType_LINK_TYPE_REQUIRED, apiv1alpha1.LinkType_LINK_TYPE_DERIVED_FROM
	var lent extension.Handle
	var opened *apiv1alpha1.Revision
	var during func(h extension.Handle) // Open の中で行う確認
	s, hs, db := startContentServer(t, func(_ context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
		lent, opened = req.Handle, req.Revision
		during(req.Handle)
		return extension.OpenResult{}, nil
	})
	ctx := t.Context()
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	asset := createItem(t, s, c, "input").GetRevision()
	outside := createItem(t, s, c, "outside").GetRevision()
	missing, missingItem := uuid.NewString(), uuid.NewString()
	create := func(links ...*apiv1alpha1.Link) *apiv1alpha1.Revision {
		t.Helper()
		resp, err := c.CreateItem(ctx, connect.NewRequest(&apiv1alpha1.CreateItemRequest{
			Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: contentExtension, Links: &apiv1alpha1.LinkList{Links: links},
		}))
		if err != nil {
			t.Fatal(err)
		}
		return resp.Msg.GetRevision()
	}
	collection := create(itemLink(required, asset.GetItemId()), revisionLink(derivedFrom, missing), itemLink(derivedFrom, missingItem))
	root := create(itemLink(required, collection.GetItemId()))
	read := func(h extension.Handle, target *apiv1alpha1.LinkTarget, want string) {
		t.Helper()
		if got, err := h.Read(ctx, target); err != nil || got.GetId() != want {
			t.Errorf("Read(%v) = %s, %v, want %s", target, got.GetId(), err, want)
		}
	}
	wantErr := func(name string, err, want error) {
		t.Helper()
		if !errors.Is(err, want) {
			t.Errorf("%s: error = %v, want %v", name, err, want)
		}
	}
	readErr := func(h extension.Handle, name string, target *apiv1alpha1.LinkTarget, want error) {
		t.Helper()
		_, err := h.Read(ctx, target)
		wantErr(name, err, want)
	}
	blobErr := func(h extension.Handle, name, id string, want error) {
		t.Helper()
		_, err := h.OpenBlob(ctx, id)
		wantErr(name, err, want)
	}
	// move は, item の head を動かす. Open の中で呼ぶので, t.Fatal を使わない.
	move := func(itemID, head string) {
		t.Helper()
		if _, err := c.CommitRevision(ctx, connect.NewRequest(&apiv1alpha1.CommitRevisionRequest{
			ItemId: itemID, ExpectedHead: head, Content: &apiv1alpha1.RevisionContent{Name: "moved"},
		})); err != nil {
			t.Errorf("CommitRevision(%s) error = %v", itemID, err)
		}
	}

	during = func(h extension.Handle) {
		read(h, revisionTarget(root.GetId()), root.GetId())
		// 途中の item を読むまで, その先は対象範囲に入らない.
		readErr(h, "まだ辿っていないリンク先", itemTarget(asset.GetItemId()), extension.ErrOutOfScope)
		read(h, itemTarget(collection.GetItemId()), collection.GetId())
		// item として読んだ head は, revision としても読める.
		read(h, revisionTarget(collection.GetId()), collection.GetId())
		readErr(h, "マシンに無い item", itemTarget(missingItem), extension.ErrNotOnMachine)
		blobErr(h, "読んでいない revision の blob", asset.GetId(), extension.ErrOutOfScope)
		read(h, itemTarget(asset.GetItemId()), asset.GetId())
		readErr(h, "範囲外", revisionTarget(outside.GetId()), extension.ErrOutOfScope)
		readErr(h, "マシンに無いリンク先", revisionTarget(missing), extension.ErrNotOnMachine)
		blobErr(h, "拡張機能の item を開く", collection.GetId(), extension.ErrNoBlob)
		f, err := h.OpenBlob(ctx, asset.GetId())
		if err != nil {
			t.Errorf("OpenBlob() error = %v", err)
			return
		}
		defer func() { _ = f.Close() }()
		if data, err := io.ReadAll(f); err != nil || string(data) != "input" {
			t.Errorf("OpenBlob() = %q, %v, want input", data, err)
		}

		// head が動いても, この呼び出しでは同じ revision を返す.
		move(asset.GetItemId(), asset.GetId())
		read(h, itemTarget(asset.GetItemId()), asset.GetId())

		// OwnItems も, 先に読んで固定した head を返す.
		move(collection.GetItemId(), collection.GetId())

		// 自身の item を, 対象範囲のリンク先から探せる.
		found, err := h.OwnItems(ctx, extension.OwnItemsRequest{Target: itemTarget(asset.GetItemId())})
		if err != nil || len(found) != 2 || found[0].GetId() != collection.GetId() || found[1].GetId() != root.GetId() {
			t.Errorf("OwnItems() = %v, %v, want collection と root", found, err)
		}
		found, err = h.OwnItems(ctx, extension.OwnItemsRequest{Target: itemTarget(asset.GetItemId()), After: collection.GetItemId()})
		if err != nil || len(found) != 1 || found[0].GetId() != root.GetId() {
			t.Errorf("続きの OwnItems() = %v, %v, want root", found, err)
		}
		_, err = h.OwnItems(ctx, extension.OwnItemsRequest{Target: itemTarget(outside.GetItemId())})
		wantErr("範囲外の OwnItems", err, extension.ErrOutOfScope)
	}
	open := func() {
		t.Helper()
		if resp, _ := fetch(t, hs, "HEAD", revisionsPath+root.GetId()+"/content"); resp.StatusCode != 200 || opened.GetId() != root.GetId() {
			t.Fatalf("開いた結果 = %d, revision = %s, want 200, %s", resp.StatusCode, opened.GetId(), root.GetId())
		}
	}
	open()
	readErr(lent, "呼び出しの後の Read", revisionTarget(root.GetId()), extension.ErrHandleClosed)
	blobErr(lent, "呼び出しの後の OpenBlob", asset.GetId(), extension.ErrHandleClosed)

	// 次の呼び出しでは新しい head を返し, 親も読める. 間引かれた親は中身を持たない.
	thinRevision(t, db, asset.GetId())
	if err := os.RemoveAll(filepath.Join(filepath.Dir(db), "blobs", "sha256")); err != nil {
		t.Fatal(err)
	}
	during = func(h extension.Handle) {
		if got, err := h.Read(ctx, itemTarget(collection.GetItemId())); err != nil || got.GetContent().GetName() != "moved" {
			t.Errorf("次の呼び出しの collection の Read() = %v, %v, want 新しい head", got, err)
		}
		moved, err := h.Read(ctx, itemTarget(asset.GetItemId()))
		if err != nil || moved.GetContent().GetName() != "moved" {
			t.Errorf("次の呼び出しの Read() = %v, %v, want 新しい head", moved, err)
			return
		}
		blobErr(h, "blob が無い", moved.GetId(), extension.ErrNotOnMachine)
		read(h, revisionTarget(asset.GetId()), asset.GetId())
		blobErr(h, "間引かれた revision の blob", asset.GetId(), extension.ErrNotOnMachine)
	}
	open()
}

// GC の候補は, 行が残っていても読ませない.
func TestHandle_HidesUnprotectedRevision(t *testing.T) {
	var err error
	var target *apiv1alpha1.LinkTarget
	s, hs, db := startContentServer(t, func(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
		_, err = req.Handle.Read(ctx, target)
		return extension.OpenResult{}, nil
	})
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	first := createItem(t, s, c, "first").GetRevision()
	head := commit(t, c, &apiv1alpha1.CommitRevisionRequest{ItemId: first.GetItemId(), ExpectedHead: first.GetId(), Content: &apiv1alpha1.RevisionContent{Name: "head"}})
	target = revisionTarget(head.GetId())
	root, createErr := c.CreateItem(t.Context(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{
		Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: contentExtension,
		Links: &apiv1alpha1.LinkList{Links: []*apiv1alpha1.Link{revisionLink(apiv1alpha1.LinkType_LINK_TYPE_DERIVED_FROM, head.GetId())}},
	}))
	if createErr != nil {
		t.Fatal(createErr)
	}
	// head を戻し, どこからも保持されない revision を作る.
	conn, sqlErr := sql.Open("sqlite", db)
	if sqlErr != nil {
		t.Fatal(sqlErr)
	}
	defer func() { _ = conn.Close() }()
	old, item := uuid.MustParse(first.GetId()), uuid.MustParse(first.GetItemId())
	if _, err := conn.Exec("UPDATE items SET head = ? WHERE id = ?", old[:], item[:]); err != nil {
		t.Fatal(err)
	}
	fetch(t, hs, "HEAD", itemsPath+root.Msg.GetItem().GetId()+"/content")
	if !errors.Is(err, extension.ErrNotOnMachine) {
		t.Errorf("保護されていない revision の Read() error = %v, want ErrNotOnMachine", err)
	}
}

// Validate では, 記録前の revision のリンク先を読める. 戻った後は使えない.
func TestHandle_Validate(t *testing.T) {
	var lent extension.Handle
	var got string
	var err error
	target := &apiv1alpha1.LinkTarget{}
	ext := testExtension(func(ctx context.Context, req extension.ValidateRequest) error {
		lent = req.Handle
		rev, readErr := lent.Read(ctx, target)
		got, err = rev.GetId(), readErr
		return nil
	})
	dir := t.TempDir()
	s, hs := startTestServerWithConfig(t, Config{
		DBPath: filepath.Join(dir, "lyell.db"), BlobDir: filepath.Join(dir, "blobs"),
		Extensions: []extension.Registration{{Name: contentExtension, Extension: ext}},
	})
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	asset := createItem(t, s, c, "input").GetRevision()
	link := revisionLink(apiv1alpha1.LinkType_LINK_TYPE_REQUIRED, asset.GetId())
	target.Id = link.GetTarget().GetId()
	if _, err := c.CreateItem(t.Context(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{
		Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: contentExtension, Links: &apiv1alpha1.LinkList{Links: []*apiv1alpha1.Link{link}},
	})); err != nil {
		t.Fatal(err)
	}
	if err != nil || got != asset.GetId() {
		t.Errorf("Validate の中の Read() = %s, %v, want %s", got, err, asset.GetId())
	}
	if _, err := lent.Read(t.Context(), target); !errors.Is(err, extension.ErrHandleClosed) {
		t.Errorf("Validate の後の Read() error = %v, want ErrHandleClosed", err)
	}
}
