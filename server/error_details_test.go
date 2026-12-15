package server

import (
	"context"
	"crypto/sha256"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
	"github.com/yamaoki-lab/lyell/internal/blobstore"
	"github.com/yamaoki-lab/lyell/internal/itemstore"
)

const detailsExtension = "lyell.details"

// newDetailsServer は, 何も拒否しない拡張機能 detailsExtension を登録したサーバを dir に起動する.
func newDetailsServer(t *testing.T, dir string) (*Server, apiv1alpha1connect.ItemServiceClient) {
	t.Helper()
	s, hs := startTestServerWithConfig(t, Config{
		DBPath: filepath.Join(dir, "lyell.db"), BlobDir: filepath.Join(dir, "blobs"),
		Extensions: []extension.Registration{{Name: detailsExtension, Extension: testExtension(func(context.Context, extension.ValidateRequest) error { return nil })}},
	})
	return s, apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
}

// extensionItem は, 拡張機能 name の item を作るリクエストを返す.
func extensionItem(name string, dataLen int) *apiv1alpha1.CreateItemRequest {
	return &apiv1alpha1.CreateItemRequest{
		Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: name,
		Content: &apiv1alpha1.RevisionContent{ExtensionData: make([]byte, dataLen)},
	}
}

func TestCreateItem_ExtensionViolations(t *testing.T) {
	_, c := newDetailsServer(t, t.TempDir())
	for _, tt := range []struct {
		name          string
		req           *apiv1alpha1.CreateItemRequest
		field, reason string
	}{
		{"名前の部分が 1 つ", extensionItem("lyell", 0), "extension", "EXTENSION_MALFORMED"},
		{"名前に大文字", extensionItem("lyell.Details", 0), "extension", "EXTENSION_MALFORMED"},
		{"名前が長い", extensionItem("lyell."+strings.Repeat("a", 123), 0), "extension", "EXTENSION_MALFORMED"},
		{"データが大きい", extensionItem(detailsExtension, 16<<10+1), "content.extension_data", "EXTENSION_DATA_TOO_LARGE"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := c.CreateItem(t.Context(), connect.NewRequest(tt.req))
			wantViolation(t, "CreateItem()", err, tt.field, tt.reason)
			wantCreateValidationError(t, c, tt.req, err)
		})
	}
	if _, err := c.CreateItem(t.Context(), connect.NewRequest(extensionItem(detailsExtension, 16<<10))); err != nil {
		t.Errorf("上限ちょうどのデータの CreateItem() error = %v, want nil", err)
	}
}

func TestCommitRevision_ExtensionDataTooLarge(t *testing.T) {
	_, c := newDetailsServer(t, t.TempDir())
	created, err := c.CreateItem(t.Context(), connect.NewRequest(extensionItem(detailsExtension, 1)))
	if err != nil {
		t.Fatal(err)
	}
	item := created.Msg.GetItem()
	req := &apiv1alpha1.CommitRevisionRequest{
		ItemId: item.GetId(), ExpectedHead: item.GetHead(),
		Content: &apiv1alpha1.RevisionContent{ExtensionData: make([]byte, 16<<10+1)},
	}
	_, err = c.CommitRevision(t.Context(), connect.NewRequest(req))
	wantViolation(t, "CommitRevision()", err, "content.extension_data", "EXTENSION_DATA_TOO_LARGE")
	wantCommitValidationError(t, c, req, err)
}

// wantPrecondition は, err が FAILED_PRECONDITION で, 詳細情報が type と subject の組を 1 つだけ持つ PreconditionFailure のみであることを確かめる.
func wantPrecondition(t *testing.T, name string, err error, violation, subject string) {
	t.Helper()
	wantCode(t, name, err, connect.CodeFailedPrecondition)
	var ce *connect.Error
	if !errors.As(err, &ce) {
		return
	}
	var got []*errdetails.PreconditionFailure_Violation
	for _, d := range ce.Details() {
		if v, err := d.Value(); err == nil {
			if failure, ok := v.(*errdetails.PreconditionFailure); ok {
				got = append(got, failure.GetViolations()...)
			}
		}
	}
	if len(ce.Details()) != 1 || len(got) != 1 || got[0].GetType() != violation || got[0].GetSubject() != subject || got[0].GetDescription() == "" {
		t.Errorf("%s の PreconditionFailure = %v, want type %q, subject %q で空でない description を持つ 1 件", name, got, violation, subject)
	}
}

// type は公開した後に変えられないので, enum の値の名前を変えただけで変わらないよう, すべてを文字列で固定する.
func TestPreconditionViolationType_Names(t *testing.T) {
	want := map[apiv1alpha1.PreconditionViolationType]string{
		1: "EXTENSION_NOT_REGISTERED",
		2: "EXTENSION_ENVIRONMENT_UNMET",
		3: "EXTENSION_INPUT_MISSING",
		4: "BLOB_NOT_FOUND",
		5: "REVISION_THINNED",
	}
	if got := len(apiv1alpha1.PreconditionViolationType_name) - 1; got != len(want) {
		t.Errorf("type の数 = %d, want %d", got, len(want))
	}
	for v, name := range want {
		wantPrecondition(t, name, failedPrecondition(v, "対象", errors.New("説明")), name, "対象")
	}
}

func TestMissingBlob_PreconditionFailure(t *testing.T) {
	s, c := newTestServer(t)
	missing := blobstore.Sum(sha256.Sum256([]byte("missing"))).String()
	content := &apiv1alpha1.RevisionContent{BlobSha256: missing}

	create := &apiv1alpha1.CreateItemRequest{Kind: apiv1alpha1.ItemKind_ITEM_KIND_ASSET, Content: content}
	_, err := c.CreateItem(t.Context(), connect.NewRequest(create))
	wantPrecondition(t, "CreateItem()", err, "BLOB_NOT_FOUND", missing)
	wantCreateValidationError(t, c, create, err)

	item := createItem(t, s, c, "r1").GetItem()
	commit := &apiv1alpha1.CommitRevisionRequest{ItemId: item.GetId(), ExpectedHead: item.GetHead(), Content: content}
	_, err = c.CommitRevision(t.Context(), connect.NewRequest(commit))
	wantPrecondition(t, "CommitRevision()", err, "BLOB_NOT_FOUND", missing)
	wantCommitValidationError(t, c, commit, err)
}

func TestThinnedExpectedHead_PreconditionFailure(t *testing.T) {
	dir := t.TempDir()
	s, c := newDetailsServer(t, dir)
	asset := createItem(t, s, c, "r1").GetItem()
	created, err := c.CreateItem(t.Context(), connect.NewRequest(extensionItem(detailsExtension, 1)))
	if err != nil {
		t.Fatal(err)
	}
	ext := created.Msg.GetItem()
	blob := putBlob(t, s, "r2")
	for _, tt := range []struct {
		name    string
		item    *apiv1alpha1.Item
		content *apiv1alpha1.RevisionContent
		mask    []string
		links   *apiv1alpha1.LinkList
	}{
		{"blob を引き継ぐ", asset, &apiv1alpha1.RevisionContent{Name: "new"}, nil, &apiv1alpha1.LinkList{}},
		{"name を引き継ぐ", asset, &apiv1alpha1.RevisionContent{BlobSha256: blob}, nil, &apiv1alpha1.LinkList{}},
		{"リンクを引き継ぐ", asset, &apiv1alpha1.RevisionContent{BlobSha256: blob}, []string{"blob_sha256", "name"}, nil},
		{"extension_data を引き継ぐ", ext, &apiv1alpha1.RevisionContent{Name: "new"}, nil, &apiv1alpha1.LinkList{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			thinRevision(t, filepath.Join(dir, "lyell.db"), tt.item.GetHead())
			req := &apiv1alpha1.CommitRevisionRequest{ItemId: tt.item.GetId(), ExpectedHead: tt.item.GetHead(), Content: tt.content, Links: tt.links}
			if tt.mask != nil {
				req.UpdateMask = mask(tt.mask...)
			}
			_, err := c.CommitRevision(t.Context(), connect.NewRequest(req))
			wantPrecondition(t, "CommitRevision()", err, "REVISION_THINNED", tt.item.GetHead())
			wantCommitValidationError(t, c, req, err)
		})
	}
}

// expected_head を読んでから記録するまでの間に間引かれた時は, itemstore が拒否する. これら 2 つの処理の間に割り込めないため, 変換だけを確かめる.
func TestConnectError_LinksUnavailable(t *testing.T) {
	s, _ := newTestServer(t)
	id, err := itemstore.NewID()
	if err != nil {
		t.Fatal(err)
	}
	svc := &itemService{items: s.items, log: s.log}
	wantPrecondition(t, "connectError()", svc.connectError(t.Context(), &itemstore.LinksUnavailableError{Revision: id}), "REVISION_THINNED", id.String())
}
