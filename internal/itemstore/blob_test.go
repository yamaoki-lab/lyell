package itemstore

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/yamaoki-lab/lyell/internal/blobstore"
)

// assertNoDanglingBlobs は, 間引かれていない全ての revision が指す blob が blobstore にあることを確かめる. 記録が無い blob を指していたら, 書く順序が崩れている.
func assertNoDanglingBlobs(t *testing.T, s *Store) {
	t.Helper()
	rows, err := s.read.Query("SELECT id, blob_sha256 FROM revisions WHERE body IS NOT NULL")
	if err != nil {
		t.Fatalf("revision を読めない: %v", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id, raw []byte
		if err := rows.Scan(&id, &raw); err != nil {
			t.Fatalf("revision を読めない: %v", err)
		}
		var sum blobstore.Sum
		copy(sum[:], raw)
		ok, err := s.blobs.Exists(context.Background(), sum)
		if err != nil {
			t.Fatalf("Exists() error = %v, want nil", err)
		}
		if !ok {
			t.Errorf("revision %x が, 無い blob %s を指している", id, sum)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("revision を読めない: %v", err)
	}
}

func countRows(t *testing.T, s *Store) int {
	t.Helper()
	var n int
	if err := s.read.QueryRow("SELECT (SELECT count(*) FROM items) + (SELECT count(*) FROM revisions)").Scan(&n); err != nil {
		t.Fatalf("数を読めない: %v", err)
	}
	return n
}

func TestCreateItem_WritesBlobThenRecords(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	content := testContent("hello")

	if _, err := s.CreateItem(ctx, NewItem{Kind: KindAsset, Content: content, Data: strings.NewReader("hello")}); err != nil {
		t.Fatalf("CreateItem() error = %v, want nil", err)
	}

	r, err := s.blobs.Open(ctx, content.Blob)
	if err != nil {
		t.Fatalf("blob を開けない: %v", err)
	}
	defer func() { _ = r.Close() }()
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("blob を読めない: %v", err)
	}
	if string(got) != "hello" {
		t.Errorf("blob の中身 = %q, want %q", got, "hello")
	}
	assertNoDanglingBlobs(t, s)
}

func TestCreateItem_RejectsInvalidLinksBeforeWritingBlob(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	item := newTestItem("invalid link")
	item.Links = []Link{{Type: LinkRequired}} // リンク先が無い.
	if _, err := s.CreateItem(ctx, item); !errors.Is(err, ErrInvalid) {
		t.Fatalf("CreateItem() error = %v, want ErrInvalid", err)
	}

	exists, err := s.blobs.Exists(ctx, item.Content.Blob)
	if err != nil {
		t.Fatalf("Exists() error = %v, want nil", err)
	}
	if exists {
		t.Error("リンクが不正なのに blob が保存されました")
	}
}

func TestCreateItem_BlobFailureRecordsNothing(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	content := testContent("hello")

	// 中身が名前 (SHA-256) と合わない.
	_, err := s.CreateItem(ctx, NewItem{Kind: KindAsset, Content: content, Data: strings.NewReader("goodbye")})
	var mismatch *blobstore.MismatchError
	if !errors.As(err, &mismatch) {
		t.Errorf("合わない中身の CreateItem() error = %v, want *blobstore.MismatchError", err)
	}

	// 中身を読む途中で失敗する.
	if _, err := s.CreateItem(ctx, NewItem{Kind: KindAsset, Content: content, Data: io.MultiReader(strings.NewReader("hel"), errReader{})}); err == nil {
		t.Errorf("読む途中で失敗する CreateItem() error = nil, want error")
	}

	if n := countRows(t, s); n != 0 {
		t.Errorf("blob を書けなかったのに, 行が %d 件記録された", n)
	}
	if ok, _ := s.blobs.Exists(ctx, content.Blob); ok {
		t.Errorf("書けなかった blob が置かれている")
	}
}

func TestCreateItem_RecordFailureLeavesOnlyOrphanBlob(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	content := testContent("hello")

	// blob を書いた後の記録を失敗させるため, 書き込み用の DB を先に閉じておく.
	if err := s.write.Close(); err != nil {
		t.Fatalf("Close() error = %v, want nil", err)
	}
	if _, err := s.CreateItem(ctx, NewItem{Kind: KindAsset, Content: content, Data: strings.NewReader("hello")}); err == nil {
		t.Fatalf("記録に失敗する CreateItem() error = nil, want error")
	}

	// blob は残るが, それを指す記録は無い. 孤立した blob は無害で, 後の GC で回収する.
	if ok, _ := s.blobs.Exists(ctx, content.Blob); !ok {
		t.Errorf("先に書いたはずの blob が無い")
	}
	if n := countRows(t, s); n != 0 {
		t.Errorf("記録に失敗したのに, 行が %d 件ある", n)
	}
}

func TestCommitRevision_RejectedLeavesOnlyOrphanBlob(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	item, err := s.CreateItem(ctx, newTestItem("r1"))
	if err != nil {
		t.Fatalf("CreateItem() error = %v, want nil", err)
	}
	if _, err := s.CommitRevision(ctx, NewRevision{ItemID: item.ID, From: item.Head, Parents: []ID{item.Head}, Content: testContent("r2"), Data: strings.NewReader("r2")}); err != nil {
		t.Fatalf("CommitRevision() error = %v, want nil", err)
	}
	before := countRows(t, s)

	// 古い head を前提にして断られても, 先に書いた blob は孤立して残るだけ.
	stale := testContent("stale")
	if _, err := s.CommitRevision(ctx, NewRevision{ItemID: item.ID, From: item.Head, Parents: []ID{item.Head}, Content: stale, Data: strings.NewReader("stale")}); !errors.Is(err, ErrNotFastForward) {
		t.Fatalf("CommitRevision() error = %v, want ErrNotFastForward", err)
	}
	if ok, _ := s.blobs.Exists(ctx, stale.Blob); !ok {
		t.Errorf("先に書いたはずの blob が無い")
	}
	if after := countRows(t, s); after != before {
		t.Errorf("断った時の行の数 = %d, want %d", after, before)
	}
	assertNoDanglingBlobs(t, s)
}

// errReader は, 読むと必ず失敗する.
type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("読み取りに失敗した") }

// requiredOption は, LocalStore が扱えない必須の書き込みの選択肢.
type requiredOption struct{}

func (requiredOption) Required() bool { return true }

func TestCreateItem_PassesPutOptionsToBlobstore(t *testing.T) {
	s, _ := openTestStore(t)
	n := newTestItem("hello")
	n.PutOptions = []blobstore.PutOption{requiredOption{}}

	_, err := s.CreateItem(context.Background(), n)
	var unsupported *blobstore.UnsupportedOptionError
	if !errors.As(err, &unsupported) {
		t.Fatalf("扱えない必須の選択肢での CreateItem() error = %v, want *blobstore.UnsupportedOptionError", err)
	}
	if n := countRows(t, s); n != 0 {
		t.Errorf("blob を断られたのに, 行が %d 件記録された", n)
	}
}

type failingBlobSyncBackend struct {
	blobstore.Backend
	err  error
	sums []blobstore.Sum
}

func (b *failingBlobSyncBackend) Sync(_ context.Context, sum blobstore.Sum) error {
	b.sums = append(b.sums, sum)
	return b.err
}

func TestCreateItemAndCommitRevision_SyncBlobBeforeRecording(t *testing.T) {
	ctx := context.Background()
	s, _ := openTestStore(t)
	backend := &failingBlobSyncBackend{Backend: blobstore.NewLocalStore(t.TempDir())}
	s.blobs = blobstore.New(backend)
	parent := newTestItem("parent")
	item, err := s.CreateItem(ctx, parent)
	if err != nil {
		t.Fatal(err)
	}
	content := testContent("already transferred")
	if _, err := s.blobs.Put(ctx, content.Blob, strings.NewReader("already transferred")); err != nil {
		t.Fatal(err)
	}

	backend.err = errors.New("sync failed")
	for _, tc := range []struct {
		name   string
		record func() error
	}{
		{"create", func() error {
			_, err := s.CreateItem(ctx, NewItem{Kind: KindAsset, Content: content})
			return err
		}},
		{"commit", func() error {
			_, err := s.CommitRevision(ctx, NewRevision{ItemID: item.ID, From: item.Head, Content: content})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend.sums = nil
			if err := tc.record(); !errors.Is(err, backend.err) {
				t.Errorf("記録の error = %v, want %v", err, backend.err)
			}
			if len(backend.sums) != 1 {
				t.Errorf("Sync の回数 = %d, want 1", len(backend.sums))
			}
			if got := countRows(t, s); got != 2 {
				t.Fatalf("item と revision の合計 = %d, want 2", got)
			}
			if got, err := s.Item(ctx, item.ID); err != nil || got.Head != item.Head {
				t.Fatalf("Item() = %+v, %v, want head %s", got, err, item.Head)
			}
		})
	}
}

func TestItemstore_SkipsBlobSyncForValidationMissingAndInheritedBlobs(t *testing.T) {
	ctx := context.Background()
	s, _ := openTestStore(t)
	backend := &failingBlobSyncBackend{Backend: blobstore.NewLocalStore(t.TempDir())}
	s.blobs = blobstore.New(backend)
	parent := newTestItem("parent")
	item, err := s.CreateItem(ctx, parent)
	if err != nil {
		t.Fatal(err)
	}
	changed := newTestItem("changed")
	if _, err := s.blobs.Put(ctx, changed.Content.Blob, changed.Data); err != nil {
		t.Fatal(err)
	}

	backend.err = errors.New("sync failed")
	backend.sums = nil
	if _, err := s.ValidateCreateItem(ctx, changed.Kind, changed.Extension, changed.Content, true); err != nil {
		t.Errorf("ValidateCreateItem() error = %v, want nil", err)
	}
	r := NewRevision{ItemID: item.ID, From: item.Head, Content: changed.Content}
	if _, err := s.ValidateCommitRevision(ctx, r); err != nil {
		t.Errorf("ValidateCommitRevision() error = %v, want nil", err)
	}
	missing := testContent("missing")
	if _, err := s.CreateItem(ctx, NewItem{Kind: KindAsset, Content: missing}); !errors.Is(err, ErrBlobNotFound) {
		t.Errorf("無い blob での CreateItem() error = %v, want ErrBlobNotFound", err)
	}
	r.Content = parent.Content
	r.Content.Body = bodyWith(t, "renamed")
	head, err := s.CommitRevision(ctx, r)
	if err != nil {
		t.Fatalf("同じ blob での CommitRevision() error = %v, want nil", err)
	}
	// data を渡すと Put が名前を永続化するので, 記録する側では Sync しない.
	uploaded := NewRevision{ItemID: item.ID, From: head, Content: testContent("new upload"), Data: strings.NewReader("new upload")}
	if _, err := s.CommitRevision(ctx, uploaded); err != nil {
		t.Errorf("data を渡した CommitRevision() error = %v, want nil", err)
	}
	if len(backend.sums) != 0 {
		t.Errorf("Sync の回数 = %d, want 0", len(backend.sums))
	}
}
