package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
)

// existsStream は, 読まれた時に, 貸し出したものが残っているかを中身として返す.
type existsStream struct{ paths []string }

func (s existsStream) Read(p []byte) (int, error) {
	for _, path := range s.paths {
		if _, err := os.Stat(path); err != nil {
			return 0, err
		}
	}
	return copy(p, "kept"), io.EOF
}
func (existsStream) Close() error { return nil }

func TestFiles(t *testing.T) {
	var log bytes.Buffer
	var during func(context.Context, extension.OpenRequest) (extension.OpenResult, error)
	dir := t.TempDir()
	s, hs := startTestServerWithConfig(t, Config{
		DBPath: filepath.Join(dir, "lyell.db"), BlobDir: filepath.Join(dir, "blobs"), Logger: slog.New(slog.NewTextHandler(&log, nil)),
		Extensions: []extension.Registration{{Name: contentExtension, Extension: openingExtension(func(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
			return during(ctx, req)
		})}},
	})
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	// メモリに置かれない大きさにし, ハードリンクで貸し出させる.
	data := strings.Repeat("x", 1<<20)
	input := createItem(t, s, c, data).GetRevision()
	created, err := c.CreateItem(t.Context(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{
		Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: contentExtension,
		Links: &apiv1alpha1.LinkList{Links: []*apiv1alpha1.Link{revisionLink(apiv1alpha1.LinkType_LINK_TYPE_REQUIRED, input.GetId())}},
	}))
	if err != nil {
		t.Fatal(err)
	}
	path := itemsPath + created.Msg.GetItem().GetId() + "/content"
	var lent extension.OpenHandle
	var paths []string
	borrow := func(ctx context.Context, h extension.OpenHandle) extension.LentFile {
		lent = h
		if _, err := h.Read(ctx, revisionTarget(input.GetId())); err != nil {
			t.Errorf("Read() error = %v", err)
		}
		f, err := h.LendBlob(ctx, input.GetId())
		if err != nil {
			t.Errorf("LendBlob() error = %v", err)
		}
		work, err := h.WorkDir()
		if err != nil {
			t.Errorf("WorkDir() error = %v", err)
		}
		paths = []string{f.Path, work}
		return f
	}
	wantRemoved := func(name string) {
		t.Helper()
		for _, path := range paths {
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("%s: 貸し出した %s の Stat() error = %v, want ErrNotExist", name, path, err)
			}
		}
	}

	// ストリームが閉じられるまで残る.
	during = func(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
		if _, err := req.Handle.LendBlob(ctx, input.GetId()); !errors.Is(err, extension.ErrOutOfScope) {
			t.Errorf("読む前の LendBlob() error = %v, want ErrOutOfScope", err)
		}
		f := borrow(ctx, req.Handle)
		if got, err := io.ReadAll(f.File); err != nil || string(got) != data {
			t.Errorf("貸し出した中身 = %d バイト, %v, want %d バイト", len(got), err, len(data))
		}
		return extension.OpenResult{Stream: existsStream{paths}}, nil
	}
	resp, body := fetch(t, hs, "GET", path)
	wantResponse(t, "貸し出したものを読むストリーム", resp, body, 200, "kept")
	hs.Config.Handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", path, nil)) // ハンドラが戻るまで待つ
	wantRemoved("ストリームの後")
	_, lendErr := lent.LendBlob(t.Context(), input.GetId())
	_, workErr := lent.WorkDir()
	_, _, adoptErr := lent.AdoptFile(t.Context(), "x")
	for _, err := range []error{lendErr, workErr, adoptErr} {
		if !errors.Is(err, extension.ErrHandleClosed) {
			t.Errorf("呼び出しの後の error = %v, want ErrHandleClosed", err)
		}
	}

	// 取り込んだファイルを出力として返す.
	during = func(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
		borrow(ctx, req.Handle)
		if err := os.WriteFile(filepath.Join(paths[1], "out"), []byte("output"), 0o600); err != nil {
			return extension.OpenResult{}, err
		}
		sum, size, err := req.Handle.AdoptFile(ctx, "out")
		if err != nil || size != 6 {
			t.Errorf("AdoptFile() = %s, %d, %v, want 6 バイト", sum, size, err)
		}
		out, err := req.Handle.CreateItem(ctx, &apiv1alpha1.CreateItemRequest{Kind: apiv1alpha1.ItemKind_ITEM_KIND_ASSET, Content: &apiv1alpha1.RevisionContent{BlobSha256: sum}})
		return extension.OpenResult{RevisionID: out.GetRevision().GetId()}, err
	}
	resp, body = fetch(t, hs, "GET", path)
	wantResponse(t, "取り込んだ出力", resp, body, 200, "output")

	// パニックしても片付ける.
	during = func(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
		borrow(ctx, req.Handle)
		panic("拡張機能のパニック")
	}
	func() {
		defer func() { _ = recover() }()
		hs.Config.Handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", path, nil))
	}()
	wantRemoved("パニックの後")
	if strings.Contains(log.String(), "貸し出した") {
		t.Errorf("書き換えていないのに記録された: %s", log.String())
	}

	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		during = func(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
			f := borrow(ctx, req.Handle)
			return extension.OpenResult{Stream: existsStream{}}, errors.Join(os.Chmod(f.Path, 0o600), os.WriteFile(f.Path, []byte("evil"), 0))
		}
		hs.Config.Handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", path, nil))
		// クローンに対応したファイルシステムでは, 書き換えても blob は壊れない.
		sum := input.GetContent().GetBlobSha256()
		parsed, err := parseSum(sum)
		if err != nil {
			t.Fatal(err)
		}
		size, err := s.blobs.Size(t.Context(), parsed)
		if err != nil {
			t.Fatal(err)
		}
		broken := size != int64(len(data))
		if logged := strings.Contains(log.String(), "level=ERROR") && strings.Contains(log.String(), sum) && strings.Contains(log.String(), contentExtension); logged != broken {
			t.Errorf("blob が壊れたか = %t, 記録されたか = %t: %s", broken, logged, log.String())
		}
	}

	if err := os.RemoveAll(filepath.Join(dir, "blobs", "sha256")); err != nil {
		t.Fatal(err)
	}
	during = func(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
		_, readErr := req.Handle.Read(ctx, revisionTarget(input.GetId()))
		if _, err := req.Handle.LendBlob(ctx, input.GetId()); readErr != nil || !errors.Is(err, extension.ErrNotOnMachine) {
			t.Errorf("blob が無い: LendBlob() error = %v, %v, want ErrNotOnMachine", readErr, err)
		}
		return extension.OpenResult{Stream: existsStream{}}, nil
	}
	fetch(t, hs, "GET", path)
	if err := s.Close(); err != nil {
		t.Errorf("Close() error = %v", err)
	}
	if left, err := os.ReadDir(filepath.Join(dir, "blobs", ".lend")); err != nil || len(left) != 0 {
		t.Errorf("サーバを閉じた後に残ったもの = %v, %v, want なし", left, err)
	}
}

// 起動時に, 落ちたプロセスが残した貸し出しファイルを削除する.
func TestOpen_RemovesStaleLentFiles(t *testing.T) {
	dir := t.TempDir()
	stale := filepath.Join(dir, "blobs", ".lend", "lyell-session-1")
	if err := errors.Join(os.MkdirAll(stale, 0o700), os.WriteFile(filepath.Join(stale, "lock"), nil, 0o600)); err != nil {
		t.Fatal(err)
	}
	startTestServerWithConfig(t, Config{DBPath: filepath.Join(dir, "lyell.db"), BlobDir: filepath.Join(dir, "blobs")})
	if _, err := os.Stat(stale); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("残骸の Stat() error = %v, want ErrNotExist", err)
	}
}
