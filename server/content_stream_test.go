package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yamaoki-lab/lyell/extension"
)

// countingStream は, 呼ばれた回数を数える. WriteTo は, 呼ばれてはならない.
type countingStream struct {
	io.ReadCloser
	reads, closes, writeTos atomic.Int32
}

func (s *countingStream) Read(p []byte) (int, error) {
	s.reads.Add(1)
	return s.ReadCloser.Read(p)
}

func (s *countingStream) Close() error {
	s.closes.Add(1)
	return s.ReadCloser.Close()
}

func (s *countingStream) WriteTo(io.Writer) (int64, error) {
	s.writeTos.Add(1)
	return 0, errors.New("WriteTo が呼ばれました")
}

// 拡張機能がプロセスやデバイスを開いていても残らないよう, どの終わり方でもストリームをちょうど1回閉じる.
func TestContent_ClosesStreamOnce(t *testing.T) {
	for _, tt := range []struct {
		name, method string
		disconnect   bool
	}{
		{"最後まで読む", "GET", false},
		{"HEAD", "HEAD", false},
		{"切断", "GET", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pr, pw := io.Pipe()
			stream := &countingStream{ReadCloser: pr}
			var log bytes.Buffer
			dir := t.TempDir()
			open := func(context.Context, extension.OpenRequest) (extension.OpenResult, error) {
				return extension.OpenResult{Stream: stream}, nil
			}
			s, hs := startTestServerWithConfig(t, Config{
				DBPath: filepath.Join(dir, "lyell.db"), BlobDir: filepath.Join(dir, "blobs"), Logger: slog.New(slog.NewTextHandler(&log, &slog.HandlerOptions{Level: slog.LevelError})),
				Extensions: []extension.Registration{{Name: contentExtension, Extension: openingExtension(open)}},
			})
			path := itemsPath + createExtensionItem(t, s, contentExtension, nil).ID.String() + "/content"
			// 応答が届いた後もハンドラは動いているので, 終わるのを待ってから数える.
			finished := make(chan struct{})
			watched := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(finished)
				hs.Config.Handler.ServeHTTP(w, r)
			}))
			defer watched.Close()
			defer func() { _ = pw.Close() }()

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, tt.method, watched.URL+path, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := watched.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = resp.Body.Close() }()
			if tt.method == "GET" {
				if _, err := io.WriteString(pw, "data"); err != nil {
					t.Fatal(err)
				}
				body := make([]byte, 4)
				if _, err := io.ReadFull(resp.Body, body); err != nil || string(body) != "data" {
					t.Errorf("中身 = %q, %v, want data", body, err)
				}
				if tt.disconnect {
					cancel()
				} else {
					_ = pw.Close()
				}
			}
			select {
			case <-finished:
			case <-time.After(10 * time.Second):
				t.Fatal("ハンドラが終わりません")
			}
			if n := stream.closes.Load(); n != 1 {
				t.Errorf("Close の回数 = %d, want 1", n)
			}
			if n := stream.reads.Load(); (n == 0) != (tt.method == "HEAD") {
				t.Errorf("Read の回数 = %d, want HEAD の場合のみ 0", n)
			}
			if n := stream.writeTos.Load(); n != 0 {
				t.Errorf("WriteTo の回数 = %d, want 0", n)
			}
			// クライアントの切断は, エラーとして記録しない.
			if log.Len() != 0 {
				t.Errorf("エラーのログ = %s, want 無し", &log)
			}
		})
	}
}

// pausingSeeker は, 最初の3バイトの後, resume が閉じられるまで読み取りを待たせる.
type pausingSeeker struct {
	*strings.Reader
	resume chan struct{}
}

func (s pausingSeeker) Read(p []byte) (int, error) {
	if s.Len() == int(s.Size()) {
		return s.Reader.Read(p[:min(len(p), 3)])
	}
	<-s.resume
	return s.Reader.Read(p)
}

func (pausingSeeker) Close() error { return nil }

// Seek できるストリームも, 続きを待たずに, 読み取った分を送る.
func TestContent_FlushesSeekableStream(t *testing.T) {
	resume := make(chan struct{})
	s, hs, _ := startContentServer(t, func(context.Context, extension.OpenRequest) (extension.OpenResult, error) {
		return extension.OpenResult{Stream: pausingSeeker{strings.NewReader("onetwo"), resume}}, nil
	})
	defer close(resume)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", hs.URL+itemsPath+createExtensionItem(t, s, contentExtension, nil).ID.String()+"/content", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := hs.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	got := make([]byte, 3)
	if _, err := io.ReadFull(resp.Body, got); err != nil || string(got) != "one" {
		t.Errorf("続きより前に届いた中身 = %q, %v, want one", got, err)
	}
}
