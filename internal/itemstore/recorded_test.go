package itemstore

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// openRecordedStore は, Config.Recorded に f を渡した Store を開く.
func openRecordedStore(t *testing.T, f func()) *Store {
	t.Helper()
	s, err := Open(context.Background(), Config{Path: filepath.Join(t.TempDir(), "lyell.db"), Blobs: newTestBlobs(t), Recorded: f})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func wantRecordedAfter(t *testing.T, s *Store, number int64, limit int, want []Recorded) {
	t.Helper()
	got, err := s.RecordedAfter(context.Background(), number, limit)
	if err != nil || !slices.Equal(got, want) {
		t.Errorf("RecordedAfter(%d, %d) = %+v, %v, want %+v", number, limit, got, err, want)
	}
}

func TestRecorded_NumbersFollowWrites(t *testing.T) {
	var s *Store
	calls := 0
	s = openRecordedStore(t, func() {
		calls++
		// 呼ばれた時点で, 書き込みトランザクションは終わっていて, 記録した revision を読める.
		if inUse := s.write.Stats().InUse; inUse != 0 {
			t.Errorf("Recorded の時点で使用中の書き込み接続 = %d, want 0", inUse)
		}
		if n := countRevisions(t, s); n != calls {
			t.Errorf("Recorded の %d 回目の時点の revision の数 = %d, want %d", calls, n, calls)
		}
	})
	ctx := context.Background()
	asset, err := s.CreateItem(ctx, newTestItem("a"))
	if err != nil {
		t.Fatal(err)
	}
	// 拒否されたリクエストと, 番号を割り当てた後にロールバックしたトランザクションは, 番号を消費しない.
	if _, err := s.CommitRevision(ctx, NewRevision{ItemID: asset.ID, From: asset.Head, Content: testContent("a")}); !errors.Is(err, ErrUnchanged) {
		t.Fatalf("CommitRevision() error = %v, want ErrUnchanged", err)
	}
	tx, err := s.write.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if err := insertRevision(ctx, tx, ID(testID(1)), asset.ID, testContent("a")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	ext, err := s.CreateItem(ctx, NewItem{Kind: KindExtension, Extension: "lyell.clock", Content: extensionContent(t, nil)})
	if err != nil {
		t.Fatal(err)
	}
	head, err := s.CommitRevision(ctx, NewRevision{ItemID: asset.ID, From: asset.Head, Content: testContent("b"), Data: strings.NewReader("b")})
	if err != nil {
		t.Fatal(err)
	}
	extHead, err := s.CommitRevision(ctx, NewRevision{ItemID: ext.ID, From: ext.Head, Content: extensionContent(t, []byte("x"))})
	if err != nil {
		t.Fatal(err)
	}
	if calls != 4 {
		t.Errorf("Recorded が呼ばれた回数 = %d, want 4", calls)
	}

	// 間引いても番号は残る.
	if _, err := s.write.Exec(`UPDATE revisions SET created_at = NULL, author_user = NULL,
		author_machine = NULL, blob_sha256 = NULL, blob_size = NULL, body = NULL WHERE id = ?`, asset.Head[:]); err != nil {
		t.Fatal(err)
	}
	want := []Recorded{
		{Number: 1, ItemID: asset.ID, RevisionID: asset.Head, Kind: KindAsset},
		{Number: 2, ItemID: ext.ID, RevisionID: ext.Head, Kind: KindExtension, Extension: "lyell.clock"},
		{Number: 3, ItemID: asset.ID, RevisionID: head, Kind: KindAsset},
		{Number: 4, ItemID: ext.ID, RevisionID: extHead, Kind: KindExtension, Extension: "lyell.clock"},
	}
	wantRecordedAfter(t, s, 0, 3, want[:3])
	wantRecordedAfter(t, s, 3, 3, want[3:])
	wantRecordedAfter(t, s, 4, 3, nil)
	if _, err := s.RecordedAfter(ctx, 0, 0); !errors.Is(err, ErrInvalid) {
		t.Errorf("limit が 0 の RecordedAfter() error = %v, want ErrInvalid", err)
	}
}

// deleteTestItem は, item とその revision を DB から直接削除する. 削除する処理はまだ無い.
func deleteTestItem(t *testing.T, s *Store, id ID) {
	t.Helper()
	if err := inTx(t, s, func(tx *sql.Tx) error {
		_, itemErr := tx.Exec("DELETE FROM items WHERE id = ?", id[:])
		_, revisionErr := tx.Exec("DELETE FROM revisions WHERE item_id = ?", id[:])
		return errors.Join(itemErr, revisionErr)
	}); err != nil {
		t.Fatal(err)
	}
}

// 最後に書き込んだ revision を削除しても, その番号を別の revision に使わない.
func TestRecorded_NumberIsNotReused(t *testing.T) {
	s := openRecordedStore(t, nil)
	items := createTestItems(t, s, 2)
	deleteTestItem(t, s, items[1].ID)
	next, err := s.CreateItem(context.Background(), newTestItem("next"))
	if err != nil {
		t.Fatal(err)
	}
	// 他のマシンで先に作られた revision を受け取った時のように, ID が小さくても, 書き込んだ順に並ぶ.
	received := ID(testID(1))
	if err := inTx(t, s, func(tx *sql.Tx) error { return insertTestRevision(tx, received[:], next.ID[:]) }); err != nil {
		t.Fatal(err)
	}
	wantRecordedAfter(t, s, 1, 10, []Recorded{
		{Number: 3, ItemID: next.ID, RevisionID: next.Head, Kind: KindAsset},
		{Number: 4, ItemID: next.ID, RevisionID: received, Kind: KindAsset},
	})
}
