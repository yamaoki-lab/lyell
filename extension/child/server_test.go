//go:build unix

package child_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
	"github.com/yamaoki-lab/lyell/internal/childproc"
	"github.com/yamaoki-lab/lyell/server"
)

type fixture struct {
	t      *testing.T
	server *server.Server
	hs     *httptest.Server
	client apiv1alpha1connect.ItemServiceClient
	log    *logBuffer
}

func start(t *testing.T, ext server.ChildExtension) fixture {
	t.Helper()
	dir, log := t.TempDir(), &logBuffer{}
	ext.Name = name
	s, err := server.Open(t.Context(), server.Config{
		DBPath: filepath.Join(dir, "lyell.db"), BlobDir: filepath.Join(dir, "blobs"),
		Logger: slog.New(slog.NewTextHandler(log, nil)), ChildExtensions: []server.ChildExtension{ext},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	mux := http.NewServeMux()
	s.Register(mux)
	hs := httptest.NewServer(mux)
	t.Cleanup(hs.Close)
	return fixture{t, s, hs, apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL), log}
}

func self() server.ChildExtension {
	return server.ChildExtension{Path: os.Args[0], Args: []string{"serve", name}}
}

func (f fixture) create(data string, links ...*apiv1alpha1.Link) (string, error) {
	resp, err := f.client.CreateItem(f.t.Context(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{
		Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: name,
		Content: &apiv1alpha1.RevisionContent{ExtensionData: []byte(data)}, Links: &apiv1alpha1.LinkList{Links: links},
	}))
	if err != nil {
		return "", err
	}
	return resp.Msg.GetItem().GetId(), nil
}

func (f fixture) mustCreate(data string, links ...*apiv1alpha1.Link) string {
	f.t.Helper()
	id, err := f.create(data, links...)
	if err != nil {
		f.t.Fatal(err)
	}
	return id
}

func (f fixture) request(ctx context.Context, method, path, body string) *http.Response {
	f.t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, f.hs.URL+"/lyell/api/v1alpha1/"+path, strings.NewReader(body))
	if err != nil {
		f.t.Fatal(err)
	}
	resp, err := f.hs.Client().Do(req)
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func (f fixture) wantOpen(item string, status int, want string) string {
	f.t.Helper()
	resp := f.request(f.t.Context(), "GET", "items/"+item+"/content", "")
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != status || !strings.Contains(string(body), want) {
		f.t.Errorf("応答 = %d %s, %v, want %d %s", resp.StatusCode, body, err, status, want)
	}
	return string(body)
}

func TestServer_ValidateAndOpen(t *testing.T) {
	f := start(t, self())
	if _, err := f.create("reject"); connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), "このデータは使えません") {
		t.Errorf("拒否するデータの CreateItem() error = %v", err)
	}
	pid := f.mustCreate("pid")
	resp := f.request(t.Context(), "HEAD", "items/"+pid+"/content", "")
	if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "text/plain" || resp.Header.Get("ETag") != `"v1"` {
		t.Errorf("HEAD = %d %v", resp.StatusCode, resp.Header)
	}
	f.wantOpen(f.mustCreate("unmet"), 400, "ツールがありません")
	f.wantOpen(f.mustCreate("crash"), 503, "応答しません")

	child, err := strconv.Atoi(f.wantOpen(pid, 200, ""))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.server.Close(); err != nil {
		t.Fatal(err)
	}
	if !gone(child)() {
		t.Errorf("サーバを閉じた後も, 子プロセス %d が残っている", child)
	}
}

func TestServer_ClosesStreamWhenClientLeaves(t *testing.T) {
	f := start(t, self())
	closed := filepath.Join(t.TempDir(), "closed")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	resp := f.request(ctx, "GET", "items/"+f.mustCreate("endless "+closed)+"/content", "")
	if _, err := io.ReadFull(resp.Body, make([]byte, 5)); err != nil {
		t.Fatal(err)
	}
	cancel()
	eventually(t, "子プロセスのストリームが閉じられない", func() bool {
		_, err := os.Stat(closed)
		return err == nil
	})
}

func TestServer_StartsChild(t *testing.T) {
	t.Run("起動できない", func(t *testing.T) {
		f := start(t, server.ChildExtension{Path: filepath.Join(t.TempDir(), "missing")})
		if _, err := f.create("pid"); connect.CodeOf(err) != connect.CodeUnavailable {
			t.Errorf("CreateItem() error = %v, want UNAVAILABLE", err)
		}
	})
	t.Run("プロダクトが子プロセスを起動する", func(t *testing.T) {
		started := make(chan context.Context, 1)
		f := start(t, server.ChildExtension{Start: func(ctx context.Context, output func(string)) (server.ChildProcess, error) {
			started <- ctx
			p, err := childproc.Start(childproc.Command{Path: os.Args[0], Args: []string{"serve", name}, Output: output})
			if err != nil {
				return nil, err
			}
			return process{p}, nil
		}})
		item := f.mustCreate("pid")
		ctx := <-started
		if _, ok := ctx.Deadline(); !ok {
			t.Error("起動 context に期限がない")
		}
		if ctx.Err() != context.Canceled {
			t.Errorf("起動後の context = %v, want Canceled", ctx.Err())
		}
		f.wantOpen(item, 200, "")
		select {
		case <-started:
			t.Error("起動 context の終了後に子プロセスが起動し直された")
		default:
		}
	})
	t.Run("名前の重複", func(t *testing.T) {
		dir := t.TempDir()
		s, err := server.Open(t.Context(), server.Config{
			DBPath: filepath.Join(dir, "lyell.db"), BlobDir: filepath.Join(dir, "blobs"),
			Extensions: []extension.Registration{{Name: name, Extension: testExtension{}}}, ChildExtensions: []server.ChildExtension{{Name: name}},
		})
		if err == nil {
			_ = s.Close()
			t.Error("Extensions と同じ名前の ChildExtensions を登録できた")
		}
	})
}

func TestChildEnvironment(t *testing.T) {
	t.Setenv("LYELL_PARENT", "private")
	ext := self()
	ext.Env = []string{"LYELL_CHILD=only"}
	f := start(t, ext)
	if got := f.wantOpen(f.mustCreate("env"), 200, "LYELL_CHILD=only"); got != "LYELL_CHILD=only" {
		t.Errorf("子プロセスの環境変数 = %q", got)
	}
	if _, err := f.create("environment-unmet"); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("Validate が EnvironmentUnmet を返した時の CreateItem = %v", err)
	}
}
