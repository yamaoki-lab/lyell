package itemstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func countRevisions(t *testing.T, s *Store) int {
	t.Helper()
	var n int
	if err := s.read.QueryRow("SELECT count(*) FROM revisions").Scan(&n); err != nil {
		t.Fatalf("revision の数を読めない: %v", err)
	}
	return n
}

func TestCommitRevision_AdvancesHead(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	item, err := s.CreateItem(ctx, newTestItem("r1"))
	if err != nil {
		t.Fatalf("CreateItem() error = %v, want nil", err)
	}

	r2, err := s.CommitRevision(ctx, NewRevision{ItemID: item.ID, From: item.Head, Parents: []ID{item.Head}, Content: testContent("r2"), Data: strings.NewReader("r2")})
	if err != nil {
		t.Fatalf("CommitRevision() error = %v, want nil", err)
	}

	got, err := s.Item(ctx, item.ID)
	if err != nil {
		t.Fatalf("Item() error = %v, want nil", err)
	}
	if got.Head != r2 {
		t.Errorf("head = %s, want 追加した revision %s", got.Head, r2)
	}
	rev, err := s.Revision(ctx, r2)
	if err != nil {
		t.Fatalf("Revision() error = %v, want nil", err)
	}
	if len(rev.Parents) != 1 || rev.Parents[0] != item.Head {
		t.Errorf("追加した revision の親 = %v, want [%s]", rev.Parents, item.Head)
	}
}

func TestCommitRevision_RejectsStaleHeadWithoutWriting(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	item, err := s.CreateItem(ctx, newTestItem("r1"))
	if err != nil {
		t.Fatalf("CreateItem() error = %v, want nil", err)
	}
	r1 := item.Head
	r2, err := s.CommitRevision(ctx, NewRevision{ItemID: item.ID, From: r1, Parents: []ID{r1}, Content: testContent("r2"), Data: strings.NewReader("r2")})
	if err != nil {
		t.Fatalf("CommitRevision() error = %v, want nil", err)
	}
	before := countRevisions(t, s)

	// head は r2 に進んでいるが, 古い r1 を前提として追加しようとする.
	_, err = s.CommitRevision(ctx, NewRevision{ItemID: item.ID, From: r1, Parents: []ID{r1}, Content: testContent("stale"), Data: strings.NewReader("stale")})
	if !errors.Is(err, ErrNotFastForward) {
		t.Fatalf("古い head を前提にした CommitRevision() error = %v, want ErrNotFastForward", err)
	}
	// 呼び出し側が読み直さずに統合の処理へ進めるよう, 拒否した時点の head を取得できる.
	var nff *NotFastForwardError
	if !errors.As(err, &nff) {
		t.Fatalf("error = %T, want *NotFastForwardError", err)
	}
	if nff.ItemID != item.ID || nff.From != r1 || nff.Head != r2 {
		t.Errorf("NotFastForwardError = {ItemID: %s, From: %s, Head: %s}, want {%s, %s, %s}", nff.ItemID, nff.From, nff.Head, item.ID, r1, r2)
	}

	if got, _ := s.Item(ctx, item.ID); got.Head != r2 {
		t.Errorf("head = %s, want 動かずに %s", got.Head, r2)
	}
	if after := countRevisions(t, s); after != before {
		t.Errorf("拒否した時の revision の数 = %d, want %d (残らない)", after, before)
	}
}

func TestCommitRevision_OnlyOneOfConcurrentWritersWins(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	item, err := s.CreateItem(ctx, newTestItem("r1"))
	if err != nil {
		t.Fatalf("CreateItem() error = %v, want nil", err)
	}

	// 同じ head を前提とした書き込みを, 複数同時に実行する.
	const writers = 8
	var (
		wg    sync.WaitGroup
		start = make(chan struct{})
		errs  = make(chan error, writers)
	)
	for range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := s.CommitRevision(ctx, NewRevision{ItemID: item.ID, From: item.Head, Parents: []ID{item.Head}, Content: testContent("concurrent"), Data: strings.NewReader("concurrent")})
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(errs)

	var won, lost int
	for err := range errs {
		switch {
		case err == nil:
			won++
		case errors.Is(err, ErrNotFastForward):
			lost++
		default:
			t.Errorf("CommitRevision() error = %v, want nil か ErrNotFastForward", err)
		}
	}
	if won != 1 || lost != writers-1 {
		t.Errorf("成功した数 = %d, 拒否された数 = %d, want 1, %d", won, lost, writers-1)
	}
	if n := countRevisions(t, s); n != 2 {
		t.Errorf("revision の数 = %d, want 2 (最初の revision と, 成功した1つ)", n)
	}
}

// TestCommitRevision_MergeMayHaveParentInAnotherItem は, 統合の revision が別の item の revision を親に持てること, および親を同じ item の親から先に返すことを確かめる. 親の順序は ID の大小に依らないので, 別の item の親の ID が小さい場合と大きい場合の両方で確かめる.
func TestCommitRevision_MergeMayHaveParentInAnotherItem(t *testing.T) {
	for _, otherFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("別の item を先に作る=%v", otherFirst), func(t *testing.T) {
			s, _ := openTestStore(t)
			ctx := context.Background()
			// ID は作った順に大きくなるので, 作る順で別の item の親の ID の大小を決める.
			var a, b Item
			var from ID
			create := func(data string) Item {
				item, err := s.CreateItem(ctx, newTestItem(data))
				if err != nil {
					t.Fatalf("CreateItem(%s) error = %v, want nil", data, err)
				}
				return item
			}
			commitB := func() {
				var err error
				if from, err = s.CommitRevision(ctx, NewRevision{ItemID: b.ID, From: b.Head, Content: testContent("b2"), Data: strings.NewReader("b2")}); err != nil {
					t.Fatalf("CommitRevision(b2) error = %v, want nil", err)
				}
			}
			if otherFirst {
				a, b = create("a"), create("b")
				commitB()
			} else {
				b = create("b")
				commitB()
				a = create("a")
			}
			if (bytes.Compare(a.Head[:], from[:]) < 0) != otherFirst {
				t.Fatalf("別の item の親 %s と %s の大小が想定と違う", a.Head, from)
			}
			want := []ID{from, a.Head}

			// b に a を統合する: 新しい revision は, b の head と a の head の両方を親に持つ. 渡す順序に依らず, 同じ item の親が先になる.
			// 検証だけの時は blob が保存済みである必要があるので, 保存済みの b2 の中身で確かめる.
			input := NewRevision{ItemID: b.ID, From: from, Parents: []ID{a.Head, from}, Content: testContent("b2")}
			preview, err := s.ValidateCommitRevision(ctx, input)
			if err != nil {
				t.Fatalf("統合の ValidateCommitRevision() error = %v, want nil", err)
			}
			if !reflect.DeepEqual(preview.Parents, want) {
				t.Errorf("ValidateCommitRevision().Parents = %v, want %v", preview.Parents, want)
			}
			input.Content, input.Data = testContent("merged"), strings.NewReader("merged")
			merged, err := s.CommitRevision(ctx, input)
			if err != nil {
				t.Fatalf("統合の CommitRevision() error = %v, want nil", err)
			}
			rev, err := s.Revision(ctx, merged)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(rev.Parents, want) {
				t.Errorf("Revision().Parents = %v, want %v", rev.Parents, want)
			}
			list, err := s.ListItems(ctx, ListOptions{Limit: 10})
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range list.Entries {
				if e.Item.ID == b.ID && !reflect.DeepEqual(e.Head.Parents, want) {
					t.Errorf("ListItems() の head の親 = %v, want %v", e.Head.Parents, want)
				}
			}

			// このマシンに無い親は, item が分からないので後ろに置く. 同じ item の親の ID より小さくても後ろになる.
			if _, err := s.write.Exec("INSERT INTO revision_links (source_revision, target_revision, type_name, type_major) VALUES (?, ?, 'parent', 1)", merged[:], testID(1)); err != nil {
				t.Fatal(err)
			}
			rev, err = s.Revision(ctx, merged)
			if err != nil {
				t.Fatal(err)
			}
			if want := append(want, ID(testID(1))); !reflect.DeepEqual(rev.Parents, want) {
				t.Errorf("無い親を足した Revision().Parents = %v, want %v", rev.Parents, want)
			}
		})
	}
}

func TestCommitRevision_RejectsBadInput(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	item, err := s.CreateItem(ctx, newTestItem("r1"))
	if err != nil {
		t.Fatalf("CreateItem() error = %v, want nil", err)
	}
	other := ID(testID(99))
	// 上限を超える parents は全て実在する revision を指定し, 件数のみで拒否されることを確認する.
	tooMany := []ID{item.Head}
	for len(tooMany) <= maxParents {
		another, err := s.CreateItem(ctx, newTestItem("another"))
		if err != nil {
			t.Fatalf("CreateItem() error = %v, want nil", err)
		}
		tooMany = append(tooMany, another.Head)
	}

	tests := []struct {
		name    string
		itemID  ID
		from    ID
		parents []ID
		want    error
		// wantParents は, 親の指定が不正な場合に期待する *ParentsError の Problem と Index. 親の指定が不正でなければ nil.
		wantParents *ParentsError
	}{
		{name: "親を指定したが前提の head が含まれていない", itemID: item.ID, from: item.Head, parents: []ID{other}, want: ErrInvalid, wantParents: &ParentsError{Problem: ParentsMissingFrom, Index: -1}},
		{name: "親が重複している", itemID: item.ID, from: item.Head, parents: []ID{item.Head, item.Head}, want: ErrInvalid, wantParents: &ParentsError{Problem: ParentsDuplicate, Index: 1}},
		{name: "parents の数が上限を超える", itemID: item.ID, from: item.Head, parents: tooMany, want: ErrInvalid, wantParents: &ParentsError{Problem: ParentsTooMany, Index: -1}},
		{name: "存在しない revision を親にする", itemID: item.ID, from: item.Head, parents: []ID{item.Head, other}, want: ErrNotFound},
		{name: "存在しない item", itemID: other, from: item.Head, parents: []ID{item.Head}, want: ErrNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := countRevisions(t, s)
			// API は, 呼び出し側の誤り (ErrInvalid, ErrNotFound) を DB の故障と区別して返すので, エラーの種類まで確認する.
			_, err := s.CommitRevision(ctx, NewRevision{ItemID: tt.itemID, From: tt.from, Parents: tt.parents, Content: testContent("bad"), Data: strings.NewReader("bad")})
			if !errors.Is(err, tt.want) {
				t.Errorf("CommitRevision() error = %v, want %v", err, tt.want)
			}
			// API は, どの親がどの決まりに反したかを返すので, Problem と Index まで確認する.
			var pe *ParentsError
			if got := errors.As(err, &pe); got != (tt.wantParents != nil) {
				t.Errorf("CommitRevision() error = %v, *ParentsError であるか = %v, want %v", err, got, tt.wantParents != nil)
			} else if got && (pe.Problem != tt.wantParents.Problem || pe.Index != tt.wantParents.Index) {
				t.Errorf("ParentsError = {Problem: %v, Index: %d}, want {Problem: %v, Index: %d}", pe.Problem, pe.Index, tt.wantParents.Problem, tt.wantParents.Index)
			}
			if after := countRevisions(t, s); after != before {
				t.Errorf("拒否した時の revision の数 = %d, want %d", after, before)
			}
		})
	}
}

func TestCommitRevision_EmptyParentsMeansFastForwardFromHead(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	item, err := s.CreateItem(ctx, newTestItem("r1"))
	if err != nil {
		t.Fatalf("CreateItem() error = %v, want nil", err)
	}

	// Parents を指定しなければ, From だけが親になる.
	r2, err := s.CommitRevision(ctx, NewRevision{ItemID: item.ID, From: item.Head, Content: testContent("r2"), Data: strings.NewReader("r2")})
	if err != nil {
		t.Fatalf("CommitRevision() error = %v, want nil", err)
	}
	rev, err := s.Revision(ctx, r2)
	if err != nil {
		t.Fatalf("Revision() error = %v, want nil", err)
	}
	if len(rev.Parents) != 1 || rev.Parents[0] != item.Head {
		t.Errorf("親 = %v, want [%s]", rev.Parents, item.Head)
	}
}

// API では, blob を RPC とは別に先に保存し, 記録時は SHA-256 だけを渡す. その場合 Data は nil になる.
func TestCreateItem_WithoutDataUsesPlacedBlob(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	content := testContent("placed")

	// 存在しない blob を指して作成しようとしても, 何も残らない. 残すと, 存在しない blob を指す revision ができてしまう.
	if _, err := s.CreateItem(ctx, NewItem{Kind: KindAsset, Content: content}); !errors.Is(err, ErrBlobNotFound) {
		t.Fatalf("blob の無い CreateItem() error = %v, want ErrBlobNotFound", err)
	}
	if n := countRows(t, s); n != 0 {
		t.Errorf("拒否した後に行が %d 件ある, want 0", n)
	}

	if _, err := s.blobs.Put(ctx, content.Blob, strings.NewReader("placed")); err != nil {
		t.Fatalf("blob を保存できない: %v", err)
	}
	item, err := s.CreateItem(ctx, NewItem{Kind: KindAsset, Content: content})
	if err != nil {
		t.Fatalf("保存した blob を指す CreateItem() error = %v, want nil", err)
	}
	rev, err := s.Revision(ctx, item.Head)
	if err != nil {
		t.Fatalf("Revision() error = %v, want nil", err)
	}
	if rev.Content.Blob != content.Blob || rev.Content.BlobSize != int64(len("placed")) {
		t.Errorf("記録した blob = %s (%d バイト), want %s (%d バイト)", rev.Content.Blob, rev.Content.BlobSize, content.Blob, len("placed"))
	}
}

func TestCommitRevision_WithoutDataUsesPlacedBlob(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	item, err := s.CreateItem(ctx, newTestItem("r1"))
	if err != nil {
		t.Fatalf("CreateItem() error = %v, want nil", err)
	}
	content := testContent("r2")
	before := countRevisions(t, s)

	if _, err := s.CommitRevision(ctx, NewRevision{ItemID: item.ID, From: item.Head, Content: content}); !errors.Is(err, ErrBlobNotFound) {
		t.Fatalf("blob の無い CommitRevision() error = %v, want ErrBlobNotFound", err)
	}
	if got, _ := s.Item(ctx, item.ID); got.Head != item.Head {
		t.Errorf("拒否した後の head = %s, want 動かずに %s", got.Head, item.Head)
	}
	if after := countRevisions(t, s); after != before {
		t.Errorf("拒否した後の revision の数 = %d, want %d", after, before)
	}

	if _, err := s.blobs.Put(ctx, content.Blob, strings.NewReader("r2")); err != nil {
		t.Fatalf("blob を保存できない: %v", err)
	}
	r2, err := s.CommitRevision(ctx, NewRevision{ItemID: item.ID, From: item.Head, Content: content})
	if err != nil {
		t.Fatalf("保存した blob を指す CommitRevision() error = %v, want nil", err)
	}
	rev, err := s.Revision(ctx, r2)
	if err != nil {
		t.Fatalf("Revision() error = %v, want nil", err)
	}
	if rev.Content.BlobSize != int64(len("r2")) {
		t.Errorf("記録した blob のサイズ = %d, want %d", rev.Content.BlobSize, len("r2"))
	}
}

func TestCommitRevision_RejectsAdditionalParentFromSameItem(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	item, err := s.CreateItem(ctx, newTestItem("first"))
	if err != nil {
		t.Fatal(err)
	}
	head, err := s.CommitRevision(ctx, NewRevision{ItemID: item.ID, From: item.Head, Content: testContent("head"), Data: strings.NewReader("head")})
	if err != nil {
		t.Fatal(err)
	}

	input := NewRevision{ItemID: item.ID, From: head, Parents: []ID{item.Head, head}, Content: testContent("head")}
	check := func(name string, err error) {
		t.Helper()
		var pe *ParentsError
		if !errors.Is(err, ErrInvalid) || !errors.As(err, &pe) || pe.Problem != ParentsSameItem || pe.Index != 0 {
			t.Errorf("%s error = %v, want ParentsSameItem at parents[0]", name, err)
		}
	}
	_, err = s.ValidateCommitRevision(ctx, input)
	check("ValidateCommitRevision()", err)
	_, err = s.CommitRevision(ctx, input)
	check("CommitRevision()", err)

	got, err := s.Item(ctx, item.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Head != head {
		t.Errorf("拒否後の head = %s, want %s", got.Head, head)
	}
	if count := countRevisions(t, s); count != 2 {
		t.Errorf("拒否後の revision の数 = %d, want 2", count)
	}
}
