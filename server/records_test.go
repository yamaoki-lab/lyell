package server

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
)

// recordingExtension は, 開く処理と, 記録について答える処理を関数で行う拡張機能.
type recordingExtension struct {
	openingExtension
	review func(context.Context, extension.ReviewRequest) error
}

func (e recordingExtension) ReviewRecords(ctx context.Context, req extension.ReviewRequest) error {
	return e.review(ctx, req)
}

// recordServer は, lyell.a と lyell.b を登録したサーバと, それらの拡張機能の item を開く関数を持つ.
type recordServer struct {
	*Server
	db     string
	during func(context.Context, *apiv1alpha1.Revision, extension.OpenHandle)
	review map[string]func(context.Context, extension.ReviewRequest) error
	open   func(name string, during func(ctx context.Context, rev *apiv1alpha1.Revision, h extension.OpenHandle))
}

func startRecordServer(t *testing.T) *recordServer {
	t.Helper()
	dir := t.TempDir()
	s := &recordServer{db: filepath.Join(dir, "lyell.db"), review: map[string]func(context.Context, extension.ReviewRequest) error{}}
	cfg := Config{DBPath: s.db, BlobDir: filepath.Join(dir, "blobs")}
	for _, name := range []string{"lyell.a", "lyell.b"} {
		cfg.Extensions = append(cfg.Extensions, extension.Registration{Name: name, Extension: recordingExtension{
			openingExtension: func(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
				s.during(ctx, req.Revision, req.Handle)
				return extension.OpenResult{}, nil
			},
			review: func(ctx context.Context, req extension.ReviewRequest) error {
				if s.review[name] == nil {
					t.Errorf("%s の ReviewRecords が呼ばれた: %v", name, req.Records)
					return nil
				}
				return s.review[name](ctx, req)
			},
		}})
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
		// MarkTime は, DB に書き込まれた時刻を読む.
		s.exec(t, "UPDATE extension_records SET marked_at = 1000")
		if r, err := h.Record(ctx, key); err != nil || !r.MarkTime.Equal(time.UnixMilli(1000)) {
			t.Errorf("marked_at を書き換えた後の Record() = %v, %v, want MarkTime %v", r, err, time.UnixMilli(1000))
		}
		for name, tt := range map[string]struct {
			key      []byte
			revision string
			missing  bool // ErrNotOnMachine を返すか
		}{
			"空のキー": {[]byte{}, first, false}, "長いキー": {make([]byte, 1025), first, false}, "自身が作っていない item": {key, rev.GetId(), false}, "存在しない revision": {key, rev.GetItemId(), true},
		} {
			if err := h.SetRecord(ctx, tt.key, tt.revision); err == nil || errors.Is(err, extension.ErrNotOnMachine) != tt.missing {
				t.Errorf("%s: SetRecord() error = %v, want ErrNotOnMachine か %t", name, err, tt.missing)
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

func TestReviewExtensions_AsksAboutUnmarkedRecords(t *testing.T) {
	s := startRecordServer(t)
	// 2 ページに分かれる数の記録を作る.
	const count = recordReviewPageSize + 2
	for _, name := range []string{"lyell.a", "lyell.b"} {
		s.open(name, func(ctx context.Context, _ *apiv1alpha1.Revision, h extension.OpenHandle) {
			output := makeOutput(ctx, t, h, name)
			for i := range count {
				if err := h.SetRecord(ctx, fmt.Appendf(nil, "%03d", i), output); err != nil {
					t.Errorf("SetRecord() error = %v", err)
					return
				}
			}
		})
	}
	review := func() error {
		t.Helper()
		candidates, err := s.ReviewExtensions(t.Context(), ReviewOptions{})
		if len(candidates) != 0 {
			t.Errorf("候補 = %v, want なし", candidates)
		}
		return err
	}
	// 印が新しければ尋ねない. review が無いので, 呼ばれるとテストが失敗する.
	s.exec(t, "UPDATE extension_records SET marked_at = ?", time.Now().Add(-29*24*time.Hour).UnixMilli())
	if err := review(); err != nil {
		t.Fatal(err)
	}

	s.exec(t, "UPDATE extension_records SET marked_at = ? WHERE key <> ?", time.Now().Add(-31*24*time.Hour).UnixMilli(), []byte("005"))
	errReview := errors.New("review")
	s.review["lyell.a"] = func(context.Context, extension.ReviewRequest) error { return errReview }
	var asked []string
	var pages []int
	var lent extension.RecordHandle
	s.review["lyell.b"] = func(ctx context.Context, req extension.ReviewRequest) error {
		lent = req.Handle
		pages = append(pages, len(req.Records))
		for _, r := range req.Records {
			asked = append(asked, string(r.Key))
			var err error
			switch string(r.Key) {
			case "000":
				err = req.Handle.DeleteRecord(ctx, r.Key)
			case "001": // 答えない
			default:
				err = req.Handle.MarkRecord(ctx, r.Key)
			}
			if err != nil {
				return err
			}
		}
		// 渡されたキーを変えても, 次のページは元のキーの続きから始まる.
		copy(req.Records[len(req.Records)-1].Key, "999")
		return nil
	}
	// 1つの拡張機能がエラーを返しても, 他の拡張機能には尋ねる.
	if err := review(); !errors.Is(err, errReview) {
		t.Errorf("ReviewExtensions() error = %v, want 拡張機能のエラー", err)
	}
	if !slices.Equal(pages, []int{recordReviewPageSize, 1}) {
		t.Errorf("呼び出しごとの記録数 = %v, want [%d 1]", pages, recordReviewPageSize)
	}
	if len(asked) != count-1 || asked[0] != "000" || asked[len(asked)-1] != fmt.Sprintf("%03d", count-1) {
		t.Errorf("尋ねた記録 = %v, want 005 以外の %d 個", asked, count-1)
	}
	if err := lent.MarkRecord(t.Context(), []byte("001")); !errors.Is(err, extension.ErrHandleClosed) {
		t.Errorf("呼び出しの後の MarkRecord() error = %v, want ErrHandleClosed", err)
	}
	// 答えなかった記録だけを, もう一度尋ねる.
	asked = nil
	if err := review(); !errors.Is(err, errReview) || len(asked) != 1 || asked[0] != "001" {
		t.Errorf("2 回目に尋ねた記録 = %v, %v, want 001", asked, err)
	}
}

func TestReviewExtensions_ListsAbsentExtensions(t *testing.T) {
	s := startRecordServer(t)
	s.open("lyell.a", func(ctx context.Context, _ *apiv1alpha1.Revision, h extension.OpenHandle) {
		if err := h.SetRecord(ctx, []byte("key"), makeOutput(ctx, t, h, "lyell.a")); err != nil {
			t.Errorf("SetRecord() error = %v", err)
			return
		}
		makeOutput(ctx, t, h, "lyell.a")
	})
	s.open("lyell.b", func(ctx context.Context, _ *apiv1alpha1.Revision, h extension.OpenHandle) {
		makeOutput(ctx, t, h, "lyell.b")
	})
	// 登録されたことの無い拡張機能が作ったものにする. lyell.a の出力 2 個は lyell.gone に移し, 登録中の lyell.a にも出力を残す.
	s.exec(t, "UPDATE items SET made_by = 'lyell.gone' WHERE made_by = 'lyell.a'")
	s.exec(t, "UPDATE extension_records SET extension = 'lyell.gone'")
	s.exec(t, "UPDATE items SET made_by = 'lyell.earlier' WHERE made_by = 'lyell.b'")
	s.open("lyell.a", func(ctx context.Context, _ *apiv1alpha1.Revision, h extension.OpenHandle) {
		makeOutput(ctx, t, h, "lyell.a")
	})
	review := func(want ...CleanupCandidate) {
		t.Helper()
		got, err := s.ReviewExtensions(t.Context(), ReviewOptions{})
		if err != nil || len(got) != len(want) {
			t.Fatalf("ReviewExtensions() = %v, %v, want %v", got, err, want)
		}
		for i := range got {
			if !got[i].LastRegistered.Equal(want[i].LastRegistered) {
				t.Errorf("LastRegistered = %v, want %v", got[i].LastRegistered, want[i].LastRegistered)
			}
			got[i].LastRegistered = want[i].LastRegistered
			if got[i] != want[i] {
				t.Errorf("候補 = %v, want %v", got[i], want[i])
			}
		}
	}
	review() // 気付いたばかりなので, まだ候補にならない
	s.exec(t, "UPDATE extension_registrations SET last_seen = ?", time.Now().Add(-89*24*time.Hour).UnixMilli())
	review() // 既定の 90 日より短い
	seen := time.UnixMilli(time.Now().Add(-91 * 24 * time.Hour).UnixMilli())
	// 作ったものの無い拡張機能と, 登録されている拡張機能は, 時刻が古くても候補にならない.
	s.exec(t, "INSERT INTO extension_registrations (name, last_seen) VALUES ('lyell.empty', 0)")
	s.exec(t, "UPDATE extension_registrations SET last_seen = ?", seen.UnixMilli())
	// last_seen のインデックスがあると, 主キーの走査順に頼って名前順を保証できなくなる.
	s.exec(t, "CREATE INDEX test_extension_last_seen ON extension_registrations(last_seen)")
	later := seen.Add(time.Hour)
	s.exec(t, "UPDATE extension_registrations SET last_seen = ? WHERE name = 'lyell.earlier'", later.UnixMilli())
	earlier := CleanupCandidate{Extension: "lyell.earlier", LastRegistered: later, Items: 1}
	gone := CleanupCandidate{Extension: "lyell.gone", LastRegistered: seen, Records: 1, Items: 2}
	review(earlier, gone)
	review(earlier, gone) // 何も削除されない
}

func TestReviewExtensions_ReturnsStoreErrors(t *testing.T) {
	s := startRecordServer(t)
	// 登録を更新する書き込みだけを失敗させる.
	s.exec(t, "CREATE TRIGGER test_note_extensions BEFORE UPDATE ON extension_registrations BEGIN SELECT RAISE(ABORT, 'test note failure'); END")
	if _, err := s.ReviewExtensions(t.Context(), ReviewOptions{}); err == nil || !strings.Contains(err.Error(), "test note failure") {
		t.Errorf("NoteExtensions の失敗: ReviewExtensions() error = %v", err)
	}
	s.exec(t, "DROP TRIGGER test_note_extensions")
	delete(s.extensions, "lyell.b")
	s.open("lyell.a", func(ctx context.Context, _ *apiv1alpha1.Revision, h extension.OpenHandle) {
		if err := h.SetRecord(ctx, []byte("key"), makeOutput(ctx, t, h, "lyell.a")); err != nil {
			t.Errorf("SetRecord() error = %v", err)
		}
	})
	// NoteExtensions が終わった後に取り消して, AbsentExtensions を失敗させる.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	errReviewDone := errors.New("記録の確認を終える")
	s.review["lyell.a"] = func(context.Context, extension.ReviewRequest) error {
		cancel()
		return errReviewDone
	}
	if _, err := s.ReviewExtensions(ctx, ReviewOptions{UnmarkedFor: -time.Hour}); !errors.Is(err, context.Canceled) {
		t.Errorf("AbsentExtensions の失敗: ReviewExtensions() error = %v, want Canceled", err)
	}
}

// 起動した時にも, 登録を記録する.
func TestOpen_NotesExtensions(t *testing.T) {
	s := startRecordServer(t)
	absent, err := s.items.AbsentExtensions(t.Context(), time.Now().Add(time.Hour))
	if err != nil || len(absent) != 0 {
		t.Fatalf("AbsentExtensions() = %v, %v, want なし", absent, err)
	}
	s.open("lyell.a", func(ctx context.Context, _ *apiv1alpha1.Revision, h extension.OpenHandle) {
		makeOutput(ctx, t, h, "lyell.a")
	})
	absent, err = s.items.AbsentExtensions(t.Context(), time.Now().Add(time.Hour))
	if err != nil || len(absent) != 1 || absent[0].Name != "lyell.a" {
		t.Errorf("AbsentExtensions() = %v, %v, want 起動時に記録した lyell.a", absent, err)
	}
}
