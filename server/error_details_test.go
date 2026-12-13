package server

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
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
