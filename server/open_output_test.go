package server

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
)

// closingStream は, 閉じられたことを記録する.
type closingStream struct {
	io.Reader
	closed *bool
}

func (s closingStream) Close() error { *s.closed = true; return nil }

func TestContent_ExtensionETag(t *testing.T) {
	closed := false
	s, hs, _ := startContentServer(t, func(_ context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
		etag := string(req.Revision.GetContent().GetExtensionData())
		closed = false
		return extension.OpenResult{Stream: closingStream{strings.NewReader("data"), &closed}, ETag: etag}, nil
	})
	path := func(etag string) string {
		return itemsPath + createExtensionItem(t, s, contentExtension, []byte(etag)).ID.String() + "/content"
	}
	for _, tt := range []struct {
		name, etag, match string
		status            int
	}{
		{"無条件", `"v1"`, "", 200},
		{"一致", `"v1"`, `"v1"`, 304},
		{"一覧の中の一致", `"v1"`, `"v0", W/"v1"`, 304},
		{"2 行目の一致", `"v1"`, "\"v0\"\n\"v1\"", 304}, // 改行で区切った値は, 別のヘッダ行で送る
		{"弱い ETag", `W/"v1"`, `"v1"`, 304},
		{"*", `"v1"`, "*", 304},
		{"不一致", `"v1"`, `"v2"`, 200},
	} {
		p := path(tt.etag)
		for _, method := range []string{"GET", "HEAD"} {
			var header []string
			if tt.match != "" {
				for line := range strings.SplitSeq(tt.match, "\n") {
					header = append(header, "If-None-Match", line)
				}
			}
			want := ""
			if method == "GET" && tt.status == 200 {
				want = "data"
			}
			resp, body := fetch(t, hs, method, p, header...)
			wantResponse(t, method+" "+tt.name, resp, body, tt.status, want, "ETag", tt.etag, "Cache-Control", "private, no-cache")
			if !closed {
				t.Errorf("%s %s: ストリームが閉じられていない", method, tt.name)
			}
		}
	}
	for _, etag := range []string{"v1", `"v1`, `"a,b"`, `"a"b"`, "\"a\nb\""} {
		resp, body := fetch(t, hs, "GET", path(etag))
		wantContentError(t, "不正な ETag "+etag, resp, body, 500, "internal", "")
		if !closed {
			t.Errorf("不正な ETag %q: ストリームが閉じられていない", etag)
		}
	}
}

func TestContent_ExtensionOutput(t *testing.T) {
	const asset, ext = apiv1alpha1.ItemKind_ITEM_KIND_ASSET, apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION
	closed := false
	var foreign string
	opens := 0
	s, hs, _ := startContentServer(t, func(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
		opens++
		create := func(msg *apiv1alpha1.CreateItemRequest) (extension.OpenResult, error) {
			resp, err := req.Handle.CreateItem(ctx, msg)
			return extension.OpenResult{RevisionID: resp.GetRevision().GetId()}, err
		}
		data := string(req.Revision.GetContent().GetExtensionData())
		switch data {
		case "asset", "both", "typed", "open policy":
			sum, _, err := req.Handle.WriteBlob(ctx, strings.NewReader("output"))
			if err != nil {
				return extension.OpenResult{}, err
			}
			result, err := create(&apiv1alpha1.CreateItemRequest{Kind: asset, Content: &apiv1alpha1.RevisionContent{BlobSha256: sum}})
			switch data {
			case "both":
				result.Stream = closingStream{strings.NewReader(""), &closed}
			case "typed":
				result.ContentType = "image/png"
			case "open policy":
				result.ContentSecurityPolicy = new(string)
			}
			return result, err
		case "extension":
			result, err := create(&apiv1alpha1.CreateItemRequest{Kind: ext, Extension: contentExtension, Content: &apiv1alpha1.RevisionContent{ExtensionData: []byte("asset")}})
			result.ContentType, result.ContentSecurityPolicy = "text/html", new(string)
			return result, err
		case "extension stream":
			return create(&apiv1alpha1.CreateItemRequest{Kind: ext, Extension: contentExtension, Content: &apiv1alpha1.RevisionContent{ExtensionData: []byte("stream")}})
		case "endless":
			return create(&apiv1alpha1.CreateItemRequest{Kind: ext, Extension: contentExtension, Content: &apiv1alpha1.RevisionContent{ExtensionData: []byte("endless")}})
		case "foreign":
			return extension.OpenResult{RevisionID: foreign}, nil
		case "absent":
			return extension.OpenResult{RevisionID: uuid.NewString()}, nil
		case "malformed":
			return extension.OpenResult{RevisionID: "bad"}, nil
		}
		return extension.OpenResult{Stream: io.NopCloser(strings.NewReader(data))}, nil
	})
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	foreign = createItem(t, s, c, "foreign").GetRevision().GetId()
	head := func(data string) string {
		return createExtensionItem(t, s, contentExtension, []byte(data)).Head.String()
	}

	// 中身が変わりうるので, revision のパスでも毎回確かめさせる.
	path := revisionsPath + head("asset") + "/content"
	resp, body := fetch(t, hs, "GET", path)
	etag := resp.Header.Get("ETag")
	wantResponse(t, "asset の出力", resp, body, 200, "output", "Cache-Control", "private, no-cache")
	if sum := putBlob(t, s, "output"); !strings.HasPrefix(etag, `"`+sum+".") {
		t.Errorf("asset の出力の ETag = %s, want blob の SHA-256 %s で始まる", etag, sum)
	}
	for _, tt := range []struct{ data, contentType, policy string }{
		{"asset", "application/octet-stream", "sandbox"},
		{"typed", "image/png", "sandbox"},
		{"open policy", "application/octet-stream", ""},
		{"extension", "application/octet-stream", "sandbox"}, // 途中の拡張機能が返した値は使わない
	} {
		resp, body := fetch(t, hs, "GET", revisionsPath+head(tt.data)+"/content")
		wantResponse(t, tt.data+" のヘッダ", resp, body, 200, "output", "Content-Type", tt.contentType, "Content-Security-Policy", tt.policy, "X-Content-Type-Options", "nosniff")
	}
	resp, body = fetch(t, hs, "GET", path, "Range", "bytes=1-2")
	wantResponse(t, "出力の Range", resp, body, 206, "ut")
	resp, body = fetch(t, hs, "GET", path, "If-None-Match", etag)
	wantResponse(t, "出力の If-None-Match", resp, body, 304, "")
	// 同じ blob でも, Content-Type かポリシーが違えば, 保存済みの中身を使わせない.
	for _, data := range []string{"typed", "open policy"} {
		resp, body = fetch(t, hs, "GET", revisionsPath+head(data)+"/content", "If-None-Match", etag)
		wantResponse(t, data+" の If-None-Match", resp, body, 200, "output")
	}
	resp, body = fetch(t, hs, "HEAD", path)
	wantResponse(t, "出力の HEAD", resp, body, 200, "", "Content-Length", "6")
	resp, body = fetch(t, hs, "GET", revisionsPath+head("extension stream")+"/content")
	wantResponse(t, "拡張機能の item の出力", resp, body, 200, "stream", "Cache-Control", "no-store")

	for _, tt := range []struct {
		data   string
		status int
		code   string
	}{
		{"both", 500, "internal"}, {"foreign", 500, "internal"}, {"malformed", 500, "internal"}, {"endless", 500, "internal"}, {"absent", 404, "not_found"},
	} {
		opens = 0
		resp, body := fetch(t, hs, "GET", revisionsPath+head(tt.data)+"/content")
		wantContentError(t, tt.data, resp, body, tt.status, tt.code, "")
	}
	if !closed {
		t.Error("出力の revision と一緒に返したストリームが閉じられていない")
	}
	opens = 0
	if fetch(t, hs, "GET", revisionsPath+head("endless")+"/content"); opens != maxOutputHops+1 {
		t.Errorf("続く出力を開いた回数 = %d, want %d", opens, maxOutputHops+1)
	}
}

func TestContent_ResolvesDerivedFromOnce(t *testing.T) {
	const required, derivedFrom = apiv1alpha1.LinkType_LINK_TYPE_REQUIRED, apiv1alpha1.LinkType_LINK_TYPE_DERIVED_FROM
	var c apiv1alpha1connect.ItemServiceClient
	var input *apiv1alpha1.Revision
	var heads map[string]string
	s, hs, _ := startContentServer(t, func(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
		heads = req.DerivedFromHeads
		// Open の実行中に head が動いても, 渡された revision を読む.
		// Open は HTTP サーバの goroutine で動くので, t.Fatal を使う commit ではなく, t.Errorf と return を使う.
		if _, err := c.CommitRevision(ctx, connect.NewRequest(&apiv1alpha1.CommitRevisionRequest{ItemId: input.GetItemId(), ExpectedHead: input.GetId(), Content: &apiv1alpha1.RevisionContent{Name: "moved"}})); err != nil {
			t.Errorf("CommitRevision() error = %v", err)
			return extension.OpenResult{}, nil
		}
		if got, err := req.Handle.Read(ctx, itemTarget(input.GetItemId())); err != nil || got.GetId() != input.GetId() {
			t.Errorf("Read() = %s, %v, want %s", got.GetId(), err, input.GetId())
		}
		return extension.OpenResult{}, nil
	})
	c = apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	input = createItem(t, s, c, "input").GetRevision()
	other := createItem(t, s, c, "other").GetRevision()
	created, err := c.CreateItem(t.Context(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{
		Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: contentExtension,
		Links: &apiv1alpha1.LinkList{Links: []*apiv1alpha1.Link{
			itemLink(derivedFrom, input.GetItemId()), itemLink(derivedFrom, uuid.NewString()), revisionLink(derivedFrom, other.GetId()), itemLink(required, other.GetItemId()),
		}},
	}))
	if err != nil {
		t.Fatal(err)
	}
	resp, _ := fetch(t, hs, "HEAD", itemsPath+created.Msg.GetItem().GetId()+"/content")
	if resp.StatusCode != 200 || len(heads) != 1 || heads[input.GetItemId()] != input.GetId() {
		t.Errorf("開いた結果 = %d, DerivedFromHeads = %v, want 200, %s だけ", resp.StatusCode, heads, input.GetItemId())
	}
}

// 拡張機能に, item として開いたかを伝える. 出力は revision の ID で返されるので, item として開いたものとしない.
func TestContent_ExtensionAsItem(t *testing.T) {
	s, hs, _ := startContentServer(t, func(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
		if string(req.Revision.GetContent().GetExtensionData()) == "output" {
			resp, err := req.Handle.CreateItem(ctx, &apiv1alpha1.CreateItemRequest{Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: contentExtension})
			return extension.OpenResult{RevisionID: resp.GetRevision().GetId()}, err
		}
		return extension.OpenResult{Stream: io.NopCloser(strings.NewReader(fmt.Sprint(req.AsItem)))}, nil
	})
	plain, output := createExtensionItem(t, s, contentExtension, nil), createExtensionItem(t, s, contentExtension, []byte("output"))
	for _, tt := range []struct{ name, path, want string }{
		{"item", itemsPath + plain.ID.String(), "true"},
		{"revision", revisionsPath + plain.Head.String(), "false"},
		{"item の出力", itemsPath + output.ID.String(), "false"},
	} {
		resp, body := fetch(t, hs, "GET", tt.path+"/content")
		wantResponse(t, tt.name, resp, body, 200, tt.want)
	}
}
