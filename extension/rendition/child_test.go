//go:build unix

package rendition_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/extension/child"
	"github.com/yamaoki-lab/lyell/extension/collection"
	"github.com/yamaoki-lab/lyell/extension/rendition"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
	"github.com/yamaoki-lab/lyell/server"
)

// TestMain は, このテスト自身を rendition の拡張機能の子プロセスとしても使う.
func TestMain(m *testing.M) {
	if len(os.Args) == 3 && os.Args[1] == "serve-rendition" {
		os.Exit(serveRendition(os.Args[2]))
	}
	os.Exit(m.Run())
}

// serveRendition は, 子プロセスで join の拡張機能を動かす. dir の名前付きパイプでテストと順序を合わせる.
// データが "block" のボックスの Make は, パイプ release が閉じられるまで待つ. データが "signal" のボックスの最初のキーの計算は, パイプ keyed に知らせる.
func serveRendition(dir string) int {
	var signaled sync.Once
	registration, err := rendition.New(rendition.App{
		Name: name,
		Key: func(ctx context.Context, box rendition.Box) ([]byte, error) {
			if string(box.Revision.GetContent().GetExtensionData()) == "signal" {
				signaled.Do(func() { closePipe(filepath.Join(dir, "keyed"), os.O_WRONLY) })
			}
			return joinKey(ctx, box)
		},
		Make: func(ctx context.Context, req rendition.MakeRequest) (string, error) {
			if string(req.Revision.GetContent().GetExtensionData()) == "block" {
				closePipe(filepath.Join(dir, "release"), os.O_RDONLY)
			}
			return makeJoined(ctx, req)
		},
	})
	if err == nil {
		err = child.Serve(name, registration.Extension)
	}
	if err != nil {
		fmt.Println(err)
		return 1
	}
	return 0
}

// closePipe は, 名前付きパイプの相手が開くまで待ち, 読み込みなら相手が閉じるまで待つ.
func closePipe(path string, flag int) {
	f, err := os.OpenFile(path, flag, 0)
	if err != nil {
		fmt.Println(err)
		return
	}
	if flag == os.O_RDONLY {
		_, _ = io.Copy(io.Discard, f)
	}
	_ = f.Close()
}

// startChild は, start と同じ拡張機能を子プロセスで動かす. 名前付きパイプ keyed と release を作る.
func startChild(t *testing.T) fixture {
	t.Helper()
	f := fixture{t: t, dir: t.TempDir(), made: &atomic.Int32{}}
	for _, pipe := range []string{"keyed", "release"} {
		if err := syscall.Mkfifo(filepath.Join(f.dir, pipe), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	s, err := server.Open(t.Context(), server.Config{
		DBPath: filepath.Join(f.dir, "lyell.db"), BlobDir: filepath.Join(f.dir, "blobs"), JobCores: 1,
		Extensions:      []extension.Registration{collection.Registration()},
		ChildExtensions: []server.ChildExtension{{Name: name, Path: os.Args[0], Args: []string{"serve-rendition", f.dir}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	mux := http.NewServeMux()
	s.Register(mux)
	f.hs = httptest.NewServer(mux)
	t.Cleanup(f.hs.Close)
	f.client = apiv1alpha1connect.NewItemServiceClient(f.hs.Client(), f.hs.URL)
	return f
}

// 子プロセスでも, 順番を待つ間に入力が変わると, 待っていた Open が新しい入力の出力を返す.
func TestOpen_FollowsInputChangedInChild(t *testing.T) {
	f := startChild(t)
	a, other := f.asset("old"), f.asset("other")
	content := f.blob("new")
	box := func(data string, input string) string {
		return f.create(&apiv1alpha1.CreateItemRequest{
			Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: name, Content: &apiv1alpha1.RevisionContent{ExtensionData: []byte(data)},
			Links: &apiv1alpha1.LinkList{Links: []*apiv1alpha1.Link{{
				Type: apiv1alpha1.LinkType_LINK_TYPE_DERIVED_FROM, Target: &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_ItemId{ItemId: input}},
			}}},
		}).GetId()
	}
	blocking, signaling := box("block", other.GetId()), box("signal", a.GetId())
	// 1 つしか無い実行枠を占有する. 開くと, Make が始まったことが分かる.
	first := f.openAsync(blocking)
	release, err := os.OpenFile(filepath.Join(f.dir, "release"), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = release.Close() }()
	second := f.openAsync(signaling)
	// 2 つ目の Open が, 古い入力でキーを計算するのを待つ.
	closePipe(filepath.Join(f.dir, "keyed"), os.O_RDONLY)
	if _, err := f.client.CommitRevision(t.Context(), connect.NewRequest(&apiv1alpha1.CommitRevisionRequest{ItemId: a.GetId(), ExpectedHead: a.GetHead(), Content: content})); err != nil {
		t.Fatal(err)
	}
	_ = release.Close()
	if got := receive(t, first); got != "other" {
		t.Errorf("1 つ目 = %s, want other", got)
	}
	if got := receive(t, second); got != "new" {
		t.Errorf("2 つ目 = %s, want new", got)
	}
}
