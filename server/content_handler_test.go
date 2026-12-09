package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
)

// openingExtension は, 関数で開く拡張機能. どのデータも受け入れる.
type openingExtension func(context.Context, extension.OpenRequest) (extension.OpenResult, error)

func (openingExtension) Validate(context.Context, extension.ValidateRequest) error { return nil }

func (open openingExtension) Open(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
	return open(ctx, req)
}

func (openingExtension) ReviewRecords(context.Context, extension.ReviewRequest) error { return nil }

const contentExtension = "lyell.test"

// startContentServer は, open で開く拡張機能を contentExtension として登録したサーバを起動する.
func startContentServer(t *testing.T, open openingExtension) (*Server, *httptest.Server, string) {
	t.Helper()
	dir := t.TempDir()
	db := filepath.Join(dir, "lyell.db")
	s, hs := startTestServerWithConfig(t, Config{
		DBPath: db, BlobDir: filepath.Join(dir, "blobs"),
		Extensions: []extension.Registration{{Name: contentExtension, Extension: open}},
	})
	return s, hs, db
}

func fetch(t *testing.T, hs *httptest.Server, method, path string, header ...string) (*http.Response, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, hs.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	resp, err := hs.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp, string(body)
}

// wantResponse は, ステータス, 中身, ヘッダ (名前と値の組. 空なら無いこと) を確かめる.
func wantResponse(t *testing.T, name string, resp *http.Response, got string, status int, body string, header ...string) {
	t.Helper()
	if resp.StatusCode != status || got != body {
		t.Errorf("%s: 応答 = %d %q, want %d %q", name, resp.StatusCode, got, status, body)
	}
	for i := 0; i < len(header); i += 2 {
		if v := resp.Header.Values(header[i]); strings.Join(v, ", ") != header[i+1] || header[i+1] == "" && len(v) != 0 {
			t.Errorf("%s: %s = %q, want %q", name, header[i], v, header[i+1])
		}
	}
}

// wantContentError は, Connect の JSON のエラーと, PreconditionFailure の type を確かめる.
func wantContentError(t *testing.T, name string, resp *http.Response, body string, status int, code, violation string) {
	t.Helper()
	var e struct {
		Code    string
		Details []struct {
			Type  string
			Debug struct {
				Violations []struct{ Type, Subject, Description string }
			}
		}
	}
	if err := json.Unmarshal([]byte(body), &e); err != nil {
		t.Fatalf("%s: 応答 %q を読めません: %v", name, body, err)
	}
	got := ""
	if len(e.Details) == 1 && e.Details[0].Type == "google.rpc.PreconditionFailure" && len(e.Details[0].Debug.Violations) == 1 {
		got = e.Details[0].Debug.Violations[0].Type
		if e.Details[0].Debug.Violations[0].Description == "" {
			t.Errorf("%s: violation の Description がありません", name)
		}
	}
	if resp.StatusCode != status || e.Code != code || got != violation {
		t.Errorf("%s: エラー = %d %s %q, want %d %s %q", name, resp.StatusCode, e.Code, got, status, code, violation)
	}
	if v := resp.Header.Get("Content-Location"); v != "" || resp.Header.Get("Cache-Control") != "no-store" {
		t.Errorf("%s: Content-Location = %q, Cache-Control = %q, want 無し, no-store", name, v, resp.Header.Get("Cache-Control"))
	}
}

func TestContent_Asset(t *testing.T) {
	s, hs, db := startContentServer(t, nil)
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	r1 := createItem(t, s, c, "first").GetRevision()
	sha := putBlob(t, s, "second")
	r2 := commit(t, c, &apiv1alpha1.CommitRevisionRequest{ItemId: r1.GetItemId(), ExpectedHead: r1.GetId(), Content: &apiv1alpha1.RevisionContent{BlobSha256: sha}})
	itemPath := itemsPath + r1.GetItemId() + "/content"
	r1Path, r2Path := revisionsPath+r1.GetId()+"/content", revisionsPath+r2.GetId()+"/content"
	common := []string{"Content-Type", "application/octet-stream", "X-Content-Type-Options", "nosniff", "ETag", `"` + sha + `"`}

	resp, body := fetch(t, hs, "GET", r1Path)
	wantResponse(t, "古い revision", resp, body, 200, "first", "Content-Location", "")
	resp, body = fetch(t, hs, "GET", r2Path)
	wantResponse(t, "revision", resp, body, 200, "second", append(common, "Cache-Control", blobCacheControl, "Content-Location", "")...)
	for method, want := range map[string]string{"GET": "second", "HEAD": ""} {
		resp, body = fetch(t, hs, method, itemPath)
		wantResponse(t, "item の "+method, resp, body, 200, want, append(common, "Cache-Control", "private, no-cache", "Content-Location", r2Path, "Content-Length", "6")...)
	}
	resp, body = fetch(t, hs, "GET", itemPath, "Range", "bytes=1-2")
	wantResponse(t, "Range", resp, body, 206, "ec")
	resp, body = fetch(t, hs, "GET", itemPath, "If-None-Match", `"`+sha+`"`)
	wantResponse(t, "If-None-Match", resp, body, 304, "")

	for _, path := range []string{revisionsPath, itemsPath} {
		resp, body = fetch(t, hs, "GET", path+"bad/content")
		wantContentError(t, path+" の不正な ID", resp, body, 400, "invalid_argument", "")
		resp, body = fetch(t, hs, "GET", path+uuid.NewString()+"/content")
		wantContentError(t, path+" に無い ID", resp, body, 404, "not_found", "")
	}
	thinRevision(t, db, r1.GetId())
	resp, body = fetch(t, hs, "GET", r1Path)
	wantContentError(t, "間引かれた revision", resp, body, 404, "not_found", "")
	if err := os.RemoveAll(filepath.Join(filepath.Dir(db), "blobs", "sha256")); err != nil {
		t.Fatal(err)
	}
	resp, body = fetch(t, hs, "GET", itemPath)
	wantContentError(t, "blob が無い", resp, body, 404, "not_found", "")
}

type seekableStream struct{ *strings.Reader }

func (seekableStream) Close() error { return nil }

func TestContent_Extension(t *testing.T) {
	empty, custom := "", "default-src 'self'"
	// データの値ごとに, 開いた結果を変える.
	s, hs, _ := startContentServer(t, func(_ context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
		data := string(req.Revision.GetContent().GetExtensionData())
		plain := io.NopCloser(strings.NewReader(data))
		switch data {
		case "typed":
			return extension.OpenResult{Stream: plain, ContentType: "text/html", ContentSecurityPolicy: &custom}, nil
		case "no policy":
			return extension.OpenResult{Stream: plain, ContentSecurityPolicy: &empty}, nil
		case "seekable":
			return extension.OpenResult{Stream: seekableStream{strings.NewReader(data)}}, nil
		case "pipe":
			r, w, err := os.Pipe()
			if err != nil {
				return extension.OpenResult{}, err
			}
			_, _ = w.WriteString(data)
			return extension.OpenResult{Stream: r}, w.Close()
		case "head":
			if req.HeadOnly {
				return extension.OpenResult{ContentType: "text/plain"}, nil
			}
			return extension.OpenResult{}, nil
		case "environment":
			return extension.OpenResult{}, &extension.UnavailableError{Reason: extension.EnvironmentUnmet, Message: "ツールがありません"}
		case "input":
			return extension.OpenResult{}, &extension.UnavailableError{Reason: extension.InputMissing, Message: "入力がありません"}
		case "secret":
			return extension.OpenResult{}, errors.New("secret")
		}
		return extension.OpenResult{Stream: plain}, nil
	})
	path := func(name, data string) string {
		return itemsPath + createExtensionItem(t, s, name, []byte(data)).ID.String() + "/content"
	}
	for _, tt := range []struct{ data, contentType, policy string }{
		{"plain", "application/octet-stream", "sandbox"},
		{"typed", "text/html", custom},
		{"no policy", "application/octet-stream", ""},
		{"seekable", "application/octet-stream", "sandbox"},
		{"pipe", "application/octet-stream", "sandbox"},
	} {
		p := path(contentExtension, tt.data)
		for method, want := range map[string]string{"GET": tt.data, "HEAD": ""} {
			resp, body := fetch(t, hs, method, p)
			wantResponse(t, method+" "+tt.data, resp, body, 200, want, "Content-Type", tt.contentType, "Content-Security-Policy", tt.policy,
				"X-Content-Type-Options", "nosniff", "Cache-Control", "no-store", "ETag", "")
			if !strings.HasPrefix(resp.Header.Get("Content-Location"), revisionsPath) {
				t.Errorf("%s: Content-Location = %q, want 開いた revision のパス", tt.data, resp.Header.Get("Content-Location"))
			}
		}
	}
	resp, body := fetch(t, hs, "GET", path(contentExtension, "seekable"), "Range", "bytes=0-3")
	wantResponse(t, "Seek できるストリームの Range", resp, body, 206, "seek")
	resp, body = fetch(t, hs, "GET", path(contentExtension, "plain"), "Range", "bytes=0-3")
	wantResponse(t, "Seek できないストリームの Range", resp, body, 200, "plain")
	resp, body = fetch(t, hs, "HEAD", path(contentExtension, "head"))
	wantResponse(t, "ストリームの無い HEAD", resp, body, 200, "", "Content-Type", "text/plain")

	for _, tt := range []struct {
		name, data      string
		status          int
		code, violation string
	}{
		{"lyell.missing", "", 400, "failed_precondition", "EXTENSION_NOT_REGISTERED"},
		{contentExtension, "environment", 400, "failed_precondition", "EXTENSION_ENVIRONMENT_UNMET"},
		{contentExtension, "input", 400, "failed_precondition", "EXTENSION_INPUT_MISSING"},
		{contentExtension, "secret", 500, "internal", ""},
		{contentExtension, "head", 500, "internal", ""},
	} {
		resp, body := fetch(t, hs, "GET", path(tt.name, tt.data))
		wantContentError(t, tt.name+" "+tt.data, resp, body, tt.status, tt.code, tt.violation)
		if strings.Contains(body, "secret") {
			t.Errorf("内部エラーの詳細が応答に含まれています: %s", body)
		}
	}
}

// notifyingPipe は, 閉じられたことを伝える.
type notifyingPipe struct {
	*io.PipeReader
	closed chan struct{}
}

func (p notifyingPipe) Close() error {
	close(p.closed)
	return p.PipeReader.Close()
}

func TestContent_EndlessStream(t *testing.T) {
	pr, pw := io.Pipe()
	closed := make(chan struct{})
	s, hs, _ := startContentServer(t, func(context.Context, extension.OpenRequest) (extension.OpenResult, error) {
		return extension.OpenResult{Stream: notifyingPipe{pr, closed}}, nil
	})
	// 組み込む側がタイムアウトを設定していても, ストリームは続く.
	timed := httptest.NewUnstartedServer(hs.Config.Handler)
	timed.Config.ReadTimeout, timed.Config.WriteTimeout = 200*time.Millisecond, 200*time.Millisecond
	timed.Start()
	defer timed.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", timed.URL+itemsPath+createExtensionItem(t, s, contentExtension, nil).ID.String()+"/content", nil)
	if err != nil {
		t.Fatal(err)
	}
	// 最初の中身より前に, ヘッダが届く.
	resp, err := timed.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	for _, want := range []string{"one", "two"} {
		if _, err := io.WriteString(pw, want); err != nil {
			t.Fatal(err)
		}
		got := make([]byte, len(want))
		if _, err := io.ReadFull(resp.Body, got); err != nil || string(got) != want {
			t.Fatalf("届いた中身 = %q, %v, want %q", got, err, want)
		}
		time.Sleep(300 * time.Millisecond)
	}
	// 読み取りを待っている間にクライアントが切断すると, ストリームが閉じられる.
	cancel()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("切断してもストリームが閉じられません")
	}
}

// 途中で失敗したストリームは, 最後まで届いたようには見えない.
func TestContent_FailedStreamIsAborted(t *testing.T) {
	s, hs, _ := startContentServer(t, func(context.Context, extension.OpenRequest) (extension.OpenResult, error) {
		pr, pw := io.Pipe()
		go func() {
			_, _ = io.WriteString(pw, "part")
			_ = pw.CloseWithError(errors.New("失敗"))
		}()
		return extension.OpenResult{Stream: pr}, nil
	})
	resp, err := hs.Client().Get(hs.URL + itemsPath + createExtensionItem(t, s, contentExtension, nil).ID.String() + "/content")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if body, err := io.ReadAll(resp.Body); err == nil || string(body) != "part" {
		t.Errorf("途中で失敗したストリーム = %q, %v, want part とエラー", body, err)
	}
}
