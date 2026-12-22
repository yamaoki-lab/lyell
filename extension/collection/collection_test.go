package collection_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/extension/collection"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
	collectionv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/collection/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/blobstore"
	"github.com/yamaoki-lab/lyell/internal/itemstore"
	"github.com/yamaoki-lab/lyell/server"
)

const (
	asset         = apiv1alpha1.ItemKind_ITEM_KIND_ASSET
	extensionKind = apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION
)

type fixture struct {
	t      *testing.T
	dir    string
	hs     *httptest.Server
	client apiv1alpha1connect.ItemServiceClient
	// stop は, サーバを止めて DB を閉じる. テストの終わりにも呼ぶ.
	stop func()
}

// start は, dir の DB を開いたサーバを起動する.
func start(t *testing.T, dir string, extensions ...extension.Registration) fixture {
	t.Helper()
	s, err := server.Open(t.Context(), server.Config{DBPath: filepath.Join(dir, "lyell.db"), BlobDir: filepath.Join(dir, "blobs"), Extensions: extensions})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	s.Register(mux)
	hs := httptest.NewServer(mux)
	stop := sync.OnceFunc(func() {
		hs.Close()
		_ = s.Close()
	})
	t.Cleanup(stop)
	return fixture{t, dir, hs, apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL), stop}
}

func (f fixture) do(method, path, body string) (*http.Response, []byte) {
	f.t.Helper()
	req, err := http.NewRequestWithContext(f.t.Context(), method, f.hs.URL+"/lyell/api/v1alpha1/"+path, strings.NewReader(body))
	if err != nil {
		f.t.Fatal(err)
	}
	resp, err := f.hs.Client().Do(req)
	if err != nil {
		f.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	got, err := io.ReadAll(resp.Body)
	if err != nil {
		f.t.Fatal(err)
	}
	return resp, got
}

func (f fixture) asset(name string) *apiv1alpha1.Item {
	f.t.Helper()
	sum := sha256.Sum256([]byte(name))
	sha := hex.EncodeToString(sum[:])
	if resp, body := f.do("PUT", "blobs/sha256/"+sha, name); resp.StatusCode >= 300 {
		f.t.Fatalf("PUT = %d %s", resp.StatusCode, body)
	}
	resp, err := f.client.CreateItem(f.t.Context(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{Kind: asset, Content: &apiv1alpha1.RevisionContent{BlobSha256: sha, Name: name}}))
	if err != nil {
		f.t.Fatal(err)
	}
	return resp.Msg.GetItem()
}

func (f fixture) commit(req *apiv1alpha1.CommitRevisionRequest) string {
	f.t.Helper()
	resp, err := f.client.CommitRevision(f.t.Context(), connect.NewRequest(req))
	if err != nil {
		f.t.Fatal(err)
	}
	return resp.Msg.GetRevision().GetId()
}

func (f fixture) build(refs ...*collectionv1alpha1.Reference) (*apiv1alpha1.RevisionContent, *apiv1alpha1.LinkList) {
	f.t.Helper()
	data, links, err := collection.Build(f.t.Context(), collection.ClientHeads(f.client), "test.session", refs)
	if err != nil {
		f.t.Fatal(err)
	}
	return &apiv1alpha1.RevisionContent{ExtensionData: data}, &apiv1alpha1.LinkList{Links: links}
}

func (f fixture) create(content *apiv1alpha1.RevisionContent, links *apiv1alpha1.LinkList) (*apiv1alpha1.Item, error) {
	resp, err := f.client.CreateItem(f.t.Context(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{Kind: extensionKind, Extension: collection.Name, Content: content, Links: links}))
	if err != nil {
		return nil, err
	}
	return resp.Msg.GetItem(), nil
}

func (f fixture) mustCreate(refs ...*collectionv1alpha1.Reference) *apiv1alpha1.Item {
	f.t.Helper()
	item, err := f.create(f.build(refs...))
	if err != nil {
		f.t.Fatal(err)
	}
	return item
}

// wantListing は, path ("revisions/{id}" か "items/{id}") の中身を開いて得られる一覧を確かめる.
func (f fixture) wantListing(name, path string, want ...*collectionv1alpha1.ListingEntry) {
	f.t.Helper()
	resp, body := f.do("GET", path+"/content", "")
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "application/json" {
		f.t.Fatalf("%s: 応答 = %d %q %s", name, resp.StatusCode, resp.Header.Get("Content-Type"), body)
	}
	got := &collectionv1alpha1.Listing{}
	if err := protojson.Unmarshal(body, got); err != nil {
		f.t.Fatal(err)
	}
	if wanted := (&collectionv1alpha1.Listing{Format: "test.session", Entries: want}); !proto.Equal(got, wanted) {
		f.t.Errorf("%s:\n got %v\nwant %v", name, got, wanted)
	}
}

// exec は, API では作れない状態を DB に直接作る.
func (f fixture) exec(query string, ids ...string) {
	f.t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(f.dir, "lyell.db"))
	if err != nil {
		f.t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	args := make([]any, len(ids))
	for i, id := range ids {
		raw := uuid.MustParse(id)
		args[i] = raw[:]
	}
	if _, err := db.Exec(query, args...); err != nil {
		f.t.Fatal(err)
	}
}

func pinned(id string, tags ...string) *collectionv1alpha1.Reference {
	return &collectionv1alpha1.Reference{Target: &collectionv1alpha1.Reference_RevisionId{RevisionId: id}, Tags: tags}
}

func following(id string, tags ...string) *collectionv1alpha1.Reference {
	return resolved(id, "", tags...)
}

func resolved(id, revision string, tags ...string) *collectionv1alpha1.Reference {
	return &collectionv1alpha1.Reference{Target: &collectionv1alpha1.Reference_Item{Item: &collectionv1alpha1.ItemReference{ItemId: id, ResolvedRevisionId: revision}}, Tags: tags}
}

func TestCollection_Listing(t *testing.T) {
	f := start(t, t.TempDir(), collection.Registration())
	a, missingItem, missingRevision := f.asset("a"), uuid.NewString(), uuid.NewString()
	refs := []*collectionv1alpha1.Reference{
		following(a.GetId(), "main", "main"), pinned(a.GetHead()), following(a.GetId()), following(missingItem), pinned(missingRevision),
	}
	c := f.mustCreate(refs...)
	if refs[0].GetItem().GetResolvedRevisionId() != "" {
		t.Error("Build() が引数の参照を変更した")
	}
	entry := func(revision, name string, pinned bool, tags ...string) *collectionv1alpha1.ListingEntry {
		return &collectionv1alpha1.ListingEntry{ItemId: a.GetId(), RevisionId: revision, Pinned: pinned, Tags: tags, Available: true, Kind: asset, Name: name}
	}
	absent := []*collectionv1alpha1.ListingEntry{{ItemId: missingItem}, {RevisionId: missingRevision, Pinned: true}}
	listing := func(revision, name string) []*collectionv1alpha1.ListingEntry {
		return append([]*collectionv1alpha1.ListingEntry{
			entry(revision, name, false, "main", "main"), entry(a.GetHead(), "a", true), entry(revision, name, false),
		}, absent...)
	}
	created := listing(a.GetHead(), "a")
	f.wantListing("作成直後の revision", "revisions/"+c.GetHead(), created...)
	f.wantListing("作成直後の item", "items/"+c.GetId(), created...)

	// revision の ID で開くと, それがコレクションの head でも, 記録された revision を示す. item として開くと, 現在の head を示す. 固定された参照は, どちらでも元の revision を示す.
	moved := f.commit(&apiv1alpha1.CommitRevisionRequest{ItemId: a.GetId(), ExpectedHead: a.GetHead(), Content: &apiv1alpha1.RevisionContent{Name: "moved"}})
	f.wantListing("参照先の更新後の head の revision", "revisions/"+c.GetHead(), created...)
	f.wantListing("参照先の更新後の item", "items/"+c.GetId(), listing(moved, "moved")...)

	// コレクションの revision を追加しても, 前の revision は同じ revision を示す.
	content, links := f.build(following(a.GetId()))
	next := f.commit(&apiv1alpha1.CommitRevisionRequest{ItemId: c.GetId(), ExpectedHead: c.GetHead(), Content: content, Links: links})
	f.wantListing("コレクションの新しい head", "revisions/"+next, entry(moved, "moved", false))
	f.wantListing("コレクションの古い revision", "revisions/"+c.GetHead(), created...)
	again := f.commit(&apiv1alpha1.CommitRevisionRequest{ItemId: a.GetId(), ExpectedHead: moved, Content: &apiv1alpha1.RevisionContent{Name: "again"}})
	f.wantListing("もう一度更新した後の新しい head の revision", "revisions/"+next, entry(moved, "moved", false))
	f.wantListing("もう一度更新した後の item", "items/"+c.GetId(), entry(again, "again", false))

	f.exec("UPDATE revisions SET created_at = NULL, author_user = NULL, author_machine = NULL, blob_sha256 = NULL, blob_size = NULL, body = NULL WHERE id = ?", a.GetHead())
	thinned := func(pinned bool, tags ...string) *collectionv1alpha1.ListingEntry {
		return &collectionv1alpha1.ListingEntry{ItemId: a.GetId(), RevisionId: a.GetHead(), Pinned: pinned, Tags: tags}
	}
	f.wantListing("間引かれた参照先", "revisions/"+c.GetHead(), append([]*collectionv1alpha1.ListingEntry{thinned(false, "main", "main"), thinned(true), thinned(false)}, absent...)...)

	if resp, body := f.do("HEAD", "items/"+c.GetId()+"/content", ""); resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "application/json" || len(body) != 0 {
		t.Errorf("HEAD = %d %q %q", resp.StatusCode, resp.Header.Get("Content-Type"), body)
	}
}

func TestCollection_ListingIncludesFalseValues(t *testing.T) {
	f := start(t, t.TempDir(), collection.Registration())
	c := f.mustCreate(following(uuid.NewString()))
	resp, body := f.do("GET", "items/"+c.GetId()+"/content", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET = %d, %s", resp.StatusCode, body)
	}
	var listing struct{ Entries []map[string]json.RawMessage }
	if err := json.Unmarshal(body, &listing); err != nil || len(listing.Entries) != 1 {
		t.Fatalf("一覧の JSON = %s, %v, want 1 件", body, err)
	}
	for _, field := range []string{"available", "pinned"} {
		if got := string(listing.Entries[0][field]); got != "false" {
			t.Errorf("%s = %q, want false", field, got)
		}
	}
}

func TestCollection_HeadOnlyHasNoStream(t *testing.T) {
	// 一覧を作ろうとすると, この revision のデータの読み取りに失敗する.
	rev := &apiv1alpha1.Revision{Content: &apiv1alpha1.RevisionContent{ExtensionData: []byte{0xff}}}
	result, err := collection.Registration().Extension.Open(t.Context(), extension.OpenRequest{Revision: rev, HeadOnly: true})
	if err != nil || result.Stream != nil || result.ContentType != "application/json" {
		t.Errorf("HeadOnly の Open() = %+v, %v, want application/json のみ", result, err)
	}
}

func TestCollection_Cycle(t *testing.T) {
	f := start(t, t.TempDir(), collection.Registration())
	first := f.mustCreate()
	second := f.mustCreate(following(first.GetId()))
	content, links := f.build(following(second.GetId()))
	head := f.commit(&apiv1alpha1.CommitRevisionRequest{ItemId: first.GetId(), ExpectedHead: first.GetHead(), Content: content, Links: links})
	f.wantListing("1 つ目", "revisions/"+head, &collectionv1alpha1.ListingEntry{ItemId: second.GetId(), RevisionId: second.GetHead(), Available: true, Kind: extensionKind})
	// 2 つ目を作った時の 1 つ目の head を示す.
	f.wantListing("2 つ目の revision", "revisions/"+second.GetHead(), &collectionv1alpha1.ListingEntry{ItemId: first.GetId(), RevisionId: first.GetHead(), Available: true, Kind: extensionKind})
	f.wantListing("2 つ目の item", "items/"+second.GetId(), &collectionv1alpha1.ListingEntry{ItemId: first.GetId(), RevisionId: head, Available: true, Kind: extensionKind})
}

func TestCollection_Validate(t *testing.T) {
	f := start(t, t.TempDir(), collection.Registration())
	a, b := f.asset("a"), f.asset("b")
	required := func(target *apiv1alpha1.LinkTarget) *apiv1alpha1.Link {
		return &apiv1alpha1.Link{Type: apiv1alpha1.LinkType_LINK_TYPE_REQUIRED, Target: target}
	}
	item := func(id string) *apiv1alpha1.LinkTarget {
		return &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_ItemId{ItemId: id}}
	}
	revision := func(id string) *apiv1alpha1.LinkTarget {
		return &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_RevisionId{RevisionId: id}}
	}
	missing := uuid.NewString()
	moved := f.commit(&apiv1alpha1.CommitRevisionRequest{ItemId: a.GetId(), ExpectedHead: a.GetHead(), Content: &apiv1alpha1.RevisionContent{Name: "moved"}})
	one := func(refs ...*collectionv1alpha1.Reference) []byte {
		data, err := proto.Marshal(&collectionv1alpha1.Collection{References: refs})
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	for _, tt := range []struct {
		name  string
		data  []byte
		links []*apiv1alpha1.Link
		ok    bool
	}{
		{name: "空", ok: true},
		{name: "現在の head", data: one(resolved(a.GetId(), moved)), links: []*apiv1alpha1.Link{required(item(a.GetId())), required(revision(moved))}, ok: true},
		{name: "head でなくなった revision", data: one(resolved(a.GetId(), a.GetHead())), links: []*apiv1alpha1.Link{required(item(a.GetId())), required(revision(a.GetHead()))}, ok: true},
		{name: "マシンに無い item", data: one(following(missing)), links: []*apiv1alpha1.Link{required(item(missing))}, ok: true},
		{name: "マシンにある item の解決先が無い", data: one(following(a.GetId())), links: []*apiv1alpha1.Link{required(item(a.GetId()))}},
		{name: "マシンに無い item の後に, 解決先の無い参照がある", data: one(following(missing), following(a.GetId())), links: []*apiv1alpha1.Link{required(item(missing)), required(item(a.GetId()))}},
		{name: "他の種類のリンク", data: one(pinned(moved)), links: []*apiv1alpha1.Link{required(revision(moved)), {Type: apiv1alpha1.LinkType_LINK_TYPE_BELONGS_TO, Target: item(b.GetId())}}, ok: true},
		{name: "メッセージでない", data: []byte{0xff}},
		{name: "参照先が無い", data: one(&collectionv1alpha1.Reference{Tags: []string{"main"}})},
		{name: "リンクが足りない", data: one(resolved(a.GetId(), moved)), links: []*apiv1alpha1.Link{required(item(a.GetId()))}},
		{name: "リンクが余分", data: one(pinned(moved)), links: []*apiv1alpha1.Link{required(revision(moved)), required(item(b.GetId()))}},
		{name: "リンクの種類が違う", data: one(pinned(moved)), links: []*apiv1alpha1.Link{{Type: apiv1alpha1.LinkType_LINK_TYPE_DERIVED_FROM, Target: revision(moved)}}},
		{name: "item と revision の取り違え", data: one(pinned(a.GetId())), links: []*apiv1alpha1.Link{required(item(a.GetId()))}},
		{name: "別の item の revision", data: one(resolved(a.GetId(), b.GetHead())), links: []*apiv1alpha1.Link{required(item(a.GetId())), required(revision(b.GetHead()))}},
		{name: "確かめられない解決先", data: one(resolved(a.GetId(), missing)), links: []*apiv1alpha1.Link{required(item(a.GetId())), required(revision(missing))}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := f.create(&apiv1alpha1.RevisionContent{ExtensionData: tt.data}, &apiv1alpha1.LinkList{Links: tt.links})
			if tt.ok && err != nil || !tt.ok && connect.CodeOf(err) != connect.CodeInvalidArgument {
				t.Errorf("CreateItem() error = %v, want 受理 = %t", err, tt.ok)
			}
		})
	}

	c := f.mustCreate(following(a.GetId()))
	_, err := f.client.CommitRevision(t.Context(), connect.NewRequest(&apiv1alpha1.CommitRevisionRequest{ItemId: c.GetId(), ExpectedHead: c.GetHead(), Links: &apiv1alpha1.LinkList{}}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("リンクだけを消す CommitRevision() error = %v, want INVALID_ARGUMENT", err)
	}
}

func TestBuild_ReturnsOtherErrors(t *testing.T) {
	want := errors.New("通信の失敗")
	_, _, err := collection.Build(t.Context(), func(context.Context, string) (string, error) { return "", want }, "", []*collectionv1alpha1.Reference{following(uuid.NewString())})
	if !errors.Is(err, want) {
		t.Errorf("Build() error = %v, want %v", err, want)
	}
}

func TestBuild_ClearsHeadWhenNotOnMachine(t *testing.T) {
	itemID := uuid.NewString()
	refs := []*collectionv1alpha1.Reference{following(itemID)}
	data, _, err := collection.Build(t.Context(), func(context.Context, string) (string, error) {
		return uuid.NewString(), extension.ErrNotOnMachine
	}, "", refs)
	if err != nil {
		t.Fatal(err)
	}
	var built collectionv1alpha1.Collection
	if err := proto.Unmarshal(data, &built); err != nil || len(built.GetReferences()) != 1 {
		t.Fatalf("Build() のデータ = %v, %v, want 参照 1 件", &built, err)
	}
	if ref := built.GetReferences()[0].GetItem(); ref.GetItemId() != itemID || ref.GetResolvedRevisionId() != "" {
		t.Errorf("解決できなかった参照 = %v, want item_id のみ", ref)
	}
}

// maker は, 開いた時に, リンク先をまとめたコレクションを出力する拡張機能.
type maker struct{}

func (maker) Validate(context.Context, extension.ValidateRequest) error { return nil }

func (maker) ReviewRecords(context.Context, extension.ReviewRequest) error { return nil }

func (maker) Open(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
	var refs []*collectionv1alpha1.Reference
	for _, link := range req.Revision.GetLinks().GetLinks() {
		refs = append(refs, following(link.GetTarget().GetItemId()))
	}
	data, links, err := collection.Build(ctx, collection.HandleHeads(req.Handle), "test.session", refs)
	if err != nil {
		return extension.OpenResult{}, err
	}
	made, err := req.Handle.CreateItem(ctx, &apiv1alpha1.CreateItemRequest{
		Kind: extensionKind, Extension: collection.Name,
		Content: &apiv1alpha1.RevisionContent{ExtensionData: data}, Links: &apiv1alpha1.LinkList{Links: links},
	})
	return extension.OpenResult{RevisionID: made.GetRevision().GetId()}, err
}

func TestCollection_MadeByExtension(t *testing.T) {
	f := start(t, t.TempDir(), collection.Registration(), extension.Registration{Name: "test.maker", Extension: maker{}})
	a, missing := f.asset("a"), uuid.NewString()
	list := &apiv1alpha1.LinkList{}
	for _, id := range []string{a.GetId(), missing} {
		list.Links = append(list.Links, &apiv1alpha1.Link{Type: apiv1alpha1.LinkType_LINK_TYPE_REQUIRED, Target: &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_ItemId{ItemId: id}}})
	}
	source, err := f.client.CreateItem(t.Context(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{Kind: extensionKind, Extension: "test.maker", Links: list}))
	if err != nil {
		t.Fatal(err)
	}
	resp, body := f.do("GET", "items/"+source.Msg.GetItem().GetId()+"/content", "")
	got := &collectionv1alpha1.Listing{}
	if err := protojson.Unmarshal(body, got); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("開いた結果 = %d %s, %v", resp.StatusCode, body, err)
	}
	available := map[string]bool{}
	for _, entry := range got.GetEntries() {
		available[entry.GetItemId()] = entry.GetAvailable()
	}
	if len(available) != 2 || !available[a.GetId()] || available[missing] {
		t.Errorf("一覧 = %v, want a だけがこのマシンにある 2 件", got)
	}
}

// TestCollection_WithoutExtension は, 拡張機能を登録しなくても, 参照先がリンクで保持され, 辿られることを確かめる.
func TestCollection_WithoutExtension(t *testing.T) {
	dir := t.TempDir()
	with := start(t, dir, collection.Registration())
	a := with.asset("a")
	kept := with.commit(&apiv1alpha1.CommitRevisionRequest{ItemId: a.GetId(), ExpectedHead: a.GetHead(), Content: &apiv1alpha1.RevisionContent{Name: "kept"}})
	c := with.mustCreate(following(a.GetId()))
	// head を戻し, コレクションの記録だけが kept を参照する状態にする.
	with.exec("UPDATE items SET head = ? WHERE id = ?", a.GetHead(), a.GetId())
	with.stop()

	f := start(t, dir)
	if _, err := f.create(f.build(following(a.GetId()))); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("CreateItem() error = %v, want FAILED_PRECONDITION", err)
	}
	if resp, body := f.do("GET", "items/"+c.GetId()+"/content", ""); resp.StatusCode == http.StatusOK {
		t.Errorf("開いた結果 = 200 %s, want 失敗", body)
	}
	items, err := itemstore.Open(t.Context(), itemstore.Config{Path: filepath.Join(dir, "lyell.db"), Blobs: blobstore.New(blobstore.NewLocalStore(filepath.Join(dir, "blobs")))})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = items.Close() }()
	if protected, err := items.Protected(t.Context(), itemstore.ID(uuid.MustParse(kept))); err != nil || !protected {
		t.Errorf("Protected() = %t, %v, want true", protected, err)
	}
	found, err := items.ExtensionItemsReaching(t.Context(), collection.Name, itemstore.LinkTarget{Item: itemstore.ID(uuid.MustParse(a.GetId()))}, itemstore.ID{}, 10)
	if err != nil || len(found) != 1 || found[0].ID.String() != c.GetId() {
		t.Errorf("ExtensionItemsReaching() = %v, %v, want コレクション", found, err)
	}
}

// brokenHandle は, 読み取りが常に失敗するハンドル.
type brokenHandle struct{ extension.Handle }

func (brokenHandle) Read(context.Context, *apiv1alpha1.LinkTarget) (*apiv1alpha1.Revision, error) {
	return nil, io.ErrUnexpectedEOF
}

// item がマシンにあるかを確かめられなければ, マシンに無いとはみなさない.
func TestCollection_ValidateReturnsLookupError(t *testing.T) {
	refs := []*collectionv1alpha1.Reference{following(uuid.NewString())}
	data, links, err := collection.Build(t.Context(), func(context.Context, string) (string, error) { return "", extension.ErrNotOnMachine }, "", refs)
	if err != nil {
		t.Fatal(err)
	}
	rev := &apiv1alpha1.Revision{Content: &apiv1alpha1.RevisionContent{ExtensionData: data}, Links: &apiv1alpha1.LinkList{Links: links}}
	err = collection.Registration().Extension.Validate(t.Context(), extension.ValidateRequest{Revision: rev, Handle: brokenHandle{}})
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("Validate() error = %v, want %v", err, io.ErrUnexpectedEOF)
	}
}

// racingClient は, 最初の GetRevision の後に race を呼ぶ.
type racingClient struct {
	apiv1alpha1connect.ItemServiceClient
	race func()
}

func (c *racingClient) GetRevision(ctx context.Context, req *connect.Request[apiv1alpha1.GetRevisionRequest]) (*connect.Response[apiv1alpha1.GetRevisionResponse], error) {
	resp, err := c.ItemServiceClient.GetRevision(ctx, req)
	if c.race != nil {
		c.race()
		c.race = nil
	}
	return resp, err
}

func (f fixture) head(itemID string) string {
	f.t.Helper()
	resp, err := f.client.GetItem(f.t.Context(), connect.NewRequest(&apiv1alpha1.GetItemRequest{Id: itemID}))
	if err != nil {
		f.t.Fatal(err)
	}
	return resp.Msg.GetItem().GetHead()
}

func (f fixture) revision(id string) *apiv1alpha1.Revision {
	f.t.Helper()
	resp, err := f.client.GetRevision(f.t.Context(), connect.NewRequest(&apiv1alpha1.GetRevisionRequest{Id: id}))
	if err != nil {
		f.t.Fatal(err)
	}
	return resp.Msg.GetRevision()
}

func TestSnapshot(t *testing.T) {
	f := start(t, t.TempDir(), collection.Registration())
	a, b, missing := f.asset("a"), f.asset("b"), uuid.NewString()
	// 変わる参照を最後に置き, 全ての参照を比べることを確かめる.
	content, links := f.build(pinned(b.GetHead()), following(missing), following(a.GetId(), "main"))
	content.Name = "session"
	derived := &apiv1alpha1.Link{Type: apiv1alpha1.LinkType_LINK_TYPE_DERIVED_FROM, Target: &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_ItemId{ItemId: b.GetId()}}}
	links.Links = append(links.Links, derived)
	c, err := f.create(content, links)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := func(client apiv1alpha1connect.ItemServiceClient) string {
		t.Helper()
		id, err := collection.Snapshot(t.Context(), client, c.GetId())
		if err != nil {
			t.Fatal(err)
		}
		if head := f.head(c.GetId()); id != head {
			t.Errorf("Snapshot() = %s, want コレクションの head %s", id, head)
		}
		return id
	}
	if got := snapshot(f.client); got != c.GetHead() {
		t.Errorf("何も変わっていない時の Snapshot() = %s, want 元の head %s", got, c.GetHead())
	}

	moved := f.commit(&apiv1alpha1.CommitRevisionRequest{ItemId: a.GetId(), ExpectedHead: a.GetHead(), Content: &apiv1alpha1.RevisionContent{Name: "moved"}})
	recorded := snapshot(f.client)
	if recorded == c.GetHead() {
		t.Fatal("参照先が更新されても, revision が追加されません")
	}
	entry := func(revision, name string, pinned bool, tags ...string) *collectionv1alpha1.ListingEntry {
		return &collectionv1alpha1.ListingEntry{ItemId: revisionItem(f, revision), RevisionId: revision, Pinned: pinned, Tags: tags, Available: true, Kind: asset, Name: name}
	}
	listing := []*collectionv1alpha1.ListingEntry{entry(b.GetHead(), "b", true), {ItemId: missing}, entry(moved, "moved", false, "main")}
	f.wantListing("記録した revision", "revisions/"+recorded, listing...)
	rev := f.revision(recorded)
	if rev.GetContent().GetName() != "session" || len(rev.GetLinks().GetLinks()) != len(links.GetLinks()) || !slices.ContainsFunc(rev.GetLinks().GetLinks(), func(l *apiv1alpha1.Link) bool { return proto.Equal(l, derived) }) {
		t.Errorf("記録した revision = %v, want 名前と必須リンク以外のリンクを引き継ぐ", rev)
	}
	// 参照は, その後も head に追従する.
	again := f.commit(&apiv1alpha1.CommitRevisionRequest{ItemId: a.GetId(), ExpectedHead: moved, Content: &apiv1alpha1.RevisionContent{Name: "again"}})
	f.wantListing("記録した後の item", "items/"+c.GetId(), entry(b.GetHead(), "b", true), &collectionv1alpha1.ListingEntry{ItemId: missing}, entry(again, "again", false, "main"))

	// 途中でコレクションが更新されたら, 新しい head からやり直す.
	var renamed string
	racing := &racingClient{ItemServiceClient: f.client, race: func() {
		renamed = f.commit(&apiv1alpha1.CommitRevisionRequest{ItemId: c.GetId(), ExpectedHead: recorded, Content: &apiv1alpha1.RevisionContent{Name: "renamed"}})
	}}
	last := snapshot(racing)
	if rev := f.revision(last); !slices.Equal(rev.GetParents(), []string{renamed}) || rev.GetContent().GetName() != "renamed" {
		t.Errorf("途中で更新された時に記録した revision = %v, want %s の子で名前 renamed", rev, renamed)
	}
	f.wantListing("途中で更新された時に記録した revision", "revisions/"+last, entry(b.GetHead(), "b", true), &collectionv1alpha1.ListingEntry{ItemId: missing}, entry(again, "again", false, "main"))
}

func revisionItem(f fixture, revision string) string {
	f.t.Helper()
	return f.revision(revision).GetItemId()
}

func TestSnapshot_NotCollection(t *testing.T) {
	f := start(t, t.TempDir(), collection.Registration())
	if _, err := collection.Snapshot(t.Context(), f.client, f.asset("a").GetId()); err == nil {
		t.Error("asset の Snapshot() がエラーを返しません")
	}
}
