package server

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
)

// recordServer は, lyell.a と lyell.b を登録したサーバと, それらの拡張機能の item を開く関数を持つ.
type recordServer struct {
	*Server
	db     string
	during func(context.Context, *apiv1alpha1.Revision, extension.OpenHandle)
	open   func(name string, during func(ctx context.Context, rev *apiv1alpha1.Revision, h extension.OpenHandle))
}

func startRecordServer(t *testing.T) *recordServer {
	t.Helper()
	dir := t.TempDir()
	s := &recordServer{db: filepath.Join(dir, "lyell.db")}
	cfg := Config{DBPath: s.db, BlobDir: filepath.Join(dir, "blobs")}
	for _, name := range []string{"lyell.a", "lyell.b"} {
		cfg.Extensions = append(cfg.Extensions, extension.Registration{Name: name, Extension: openingExtension(func(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
			s.during(ctx, req.Revision, req.Handle)
			return extension.OpenResult{}, nil
		})})
	}
	server, hs := startTestServerWithConfig(t, cfg)
	s.Server = server
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	s.open = func(name string, during func(context.Context, *apiv1alpha1.Revision, extension.OpenHandle)) {
		t.Helper()
		created, err := c.CreateItem(t.Context(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: name}))
		if err != nil {
			t.Fatal(err)
		}
		called := false
		s.during = func(ctx context.Context, rev *apiv1alpha1.Revision, h extension.OpenHandle) {
			called = true
			during(ctx, rev, h)
		}
		if fetch(t, hs, "HEAD", itemsPath+created.Msg.GetItem().GetId()+"/content"); !called {
			t.Fatalf("%s の Open が呼ばれなかった", name)
		}
	}
	return s
}

// exec は, DB で query を実行する. Open の中で呼ぶので, 失敗しても t.Errorf にとどめる.
func (s *recordServer) exec(t *testing.T, query string, args ...any) {
	t.Helper()
	conn, err := sql.Open("sqlite", s.db)
	if err != nil {
		t.Errorf("sql.Open() error = %v", err)
		return
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.Exec(query, args...); err != nil {
		t.Errorf("%s: %v", query, err)
	}
}

// makeOutput は, 拡張機能 name の item を出力として作り, その revision の ID を返す. 失敗すれば空を返す.
// Open の中 (HTTP サーバの goroutine) で呼ぶので, t.Fatal ではなく t.Errorf を使う. 以下のテストの Open の中も同じ.
func makeOutput(ctx context.Context, t *testing.T, h extension.OpenHandle, name string) string {
	t.Helper()
	resp, err := h.CreateItem(ctx, &apiv1alpha1.CreateItemRequest{Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: name})
	if err != nil {
		t.Errorf("CreateItem() error = %v", err)
		return ""
	}
	return resp.GetRevision().GetId()
}

func TestRecords(t *testing.T) {
	s := startRecordServer(t)
	key := []byte("key")
	var first, second string
	var lent extension.OpenHandle
	s.open("lyell.a", func(ctx context.Context, rev *apiv1alpha1.Revision, h extension.OpenHandle) {
		lent = h
		first, second = makeOutput(ctx, t, h, "lyell.a"), makeOutput(ctx, t, h, "lyell.a")
		if _, err := h.Record(ctx, key); !errors.Is(err, extension.ErrNoRecord) {
			t.Errorf("書く前の Record() error = %v, want ErrNoRecord", err)
		}
		if err := h.MarkRecord(ctx, key); !errors.Is(err, extension.ErrNoRecord) {
			t.Errorf("書く前の MarkRecord() error = %v, want ErrNoRecord", err)
		}
		for _, id := range []string{first, second} {
			s.exec(t, "UPDATE extension_records SET marked_at = 0")
			if err := h.SetRecord(ctx, key, id); err != nil {
				t.Errorf("SetRecord() error = %v", err)
				return
			}
			if r, err := h.Record(ctx, key); err != nil || r.RevisionID != id || !bytes.Equal(r.Key, key) || time.Since(r.MarkTime) > time.Minute {
				t.Errorf("Record() = %v, %v, want revision %s", r, err, id)
			}
		}
		s.exec(t, "UPDATE extension_records SET marked_at = 0")
		if err := h.MarkRecord(ctx, key); err != nil {
			t.Errorf("MarkRecord() error = %v", err)
			return
		}
		if r, err := h.Record(ctx, key); err != nil || time.Since(r.MarkTime) > time.Minute {
			t.Errorf("印を付けた後の Record() = %v, %v, want 今の MarkTime", r, err)
		}
		for name, tt := range map[string]struct {
			key      []byte
			revision string
		}{
			"空のキー": {[]byte{}, first}, "長いキー": {make([]byte, 1025), first}, "自身が作っていない item": {key, rev.GetId()}, "存在しない revision": {key, rev.GetItemId()},
		} {
			if err := h.SetRecord(ctx, tt.key, tt.revision); err == nil {
				t.Errorf("%s: SetRecord() error = nil, want error", name)
			}
		}
		if err := h.SetRecord(ctx, make([]byte, 1024), first); err != nil {
			t.Errorf("上限の長さのキー: SetRecord() error = %v", err)
		}
	})
	for name, err := range map[string]error{
		"SetRecord": lent.SetRecord(t.Context(), key, first), "MarkRecord": lent.MarkRecord(t.Context(), key), "DeleteRecord": lent.DeleteRecord(t.Context(), key),
		"Record": func() error { _, err := lent.Record(t.Context(), key); return err }(),
	} {
		if !errors.Is(err, extension.ErrHandleClosed) {
			t.Errorf("呼び出しの後の %s() error = %v, want ErrHandleClosed", name, err)
		}
	}

	// 別の拡張機能からは, 同じキーでも届かない.
	s.open("lyell.b", func(ctx context.Context, _ *apiv1alpha1.Revision, h extension.OpenHandle) {
		if _, err := h.Record(ctx, key); !errors.Is(err, extension.ErrNoRecord) {
			t.Errorf("別の拡張機能の Record() error = %v, want ErrNoRecord", err)
		}
		if err := h.MarkRecord(ctx, key); !errors.Is(err, extension.ErrNoRecord) {
			t.Errorf("別の拡張機能の MarkRecord() error = %v, want ErrNoRecord", err)
		}
		if err := h.DeleteRecord(ctx, key); err != nil {
			t.Errorf("無い記録の DeleteRecord() error = %v", err)
		}
		if err := h.SetRecord(ctx, key, first); err == nil {
			t.Error("別の拡張機能が作った item への SetRecord() error = nil, want error")
		}
	})

	// 別の item を開いた時も, 記録から出力を読める.
	s.open("lyell.a", func(ctx context.Context, _ *apiv1alpha1.Revision, h extension.OpenHandle) {
		if _, err := h.Read(ctx, revisionTarget(second)); !errors.Is(err, extension.ErrOutOfScope) {
			t.Errorf("記録を読む前の Read() error = %v, want ErrOutOfScope", err)
		}
		if r, err := h.Record(ctx, key); err != nil || r.RevisionID != second {
			t.Errorf("Record() = %v, %v, want revision %s", r, err, second)
		}
		if _, err := h.Read(ctx, revisionTarget(second)); err != nil {
			t.Errorf("記録を読んだ後の Read() error = %v", err)
		}
		if err := h.DeleteRecord(ctx, key); err != nil {
			t.Errorf("DeleteRecord() error = %v", err)
			return
		}
		if _, err := h.Record(ctx, key); !errors.Is(err, extension.ErrNoRecord) {
			t.Errorf("削除した後の Record() error = %v, want ErrNoRecord", err)
		}
	})
}
