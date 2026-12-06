package itemstore

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// createTestItems は, asset を n 個作成し, 作成した順に返す.
func createTestItems(t *testing.T, s *Store, n int) []Item {
	t.Helper()
	var items []Item
	for i := range n {
		item, err := s.CreateItem(context.Background(), newTestItem(strings.Repeat("x", i+1)))
		if err != nil {
			t.Fatalf("CreateItem() error = %v, want nil", err)
		}
		items = append(items, item)
	}
	return items
}

// listAll は, Limit 件ずつページを読み進め, 返った item の ID を順に返す. 各ページの TotalSize が want と一致し, 最後のページだけ More が false であることも確認する.
func listAll(t *testing.T, s *Store, o ListOptions, wantTotal int) []ID {
	t.Helper()
	var ids []ID
	for page := 0; ; page++ {
		got, err := s.ListItems(context.Background(), o)
		if err != nil {
			t.Fatalf("%d ページ目の ListItems() error = %v, want nil", page, err)
		}
		if got.TotalSize != wantTotal {
			t.Errorf("%d ページ目の TotalSize = %d, want %d", page, got.TotalSize, wantTotal)
		}
		for _, e := range got.Entries {
			ids = append(ids, e.Item.ID)
		}
		if !got.More {
			return ids
		}
		if len(got.Entries) == 0 {
			t.Fatalf("%d ページ目が空なのに More = true です", page)
		}
		o.StartAfter = got.Entries[len(got.Entries)-1].Item.ID
	}
}

func itemIDs(items []Item) []ID {
	ids := make([]ID, len(items))
	for i, item := range items {
		ids[i] = item.ID
	}
	return ids
}

func TestListItems_PagesInIDOrder(t *testing.T) {
	s, _ := openTestStore(t)
	items := createTestItems(t, s, 5)
	want := itemIDs(items)

	// 件数が割り切れない場合 (5 = 2 + 2 + 1) と, 割り切れる場合 (5 = 5) の両方を確認する.
	for _, limit := range []int{2, 5} {
		if got := listAll(t, s, ListOptions{Limit: limit}, 5); !reflect.DeepEqual(got, want) {
			t.Errorf("Limit %d で昇順に取得した ID = %v, want %v", limit, got, want)
		}
	}

	reversed := make([]ID, len(want))
	for i, id := range want {
		reversed[len(want)-1-i] = id
	}
	if got := listAll(t, s, ListOptions{Order: OrderIDDescending, Limit: 2}, 5); !reflect.DeepEqual(got, reversed) {
		t.Errorf("降順に取得した ID = %v, want %v", got, reversed)
	}
}

func TestListItems_EmptyStore(t *testing.T) {
	s, _ := openTestStore(t)
	got, err := s.ListItems(context.Background(), ListOptions{Limit: 10})
	if err != nil {
		t.Fatalf("ListItems() error = %v, want nil", err)
	}
	if len(got.Entries) != 0 || got.TotalSize != 0 || got.More {
		t.Errorf("ListItems() = %+v, want 空", got)
	}
}

func TestListItems_ReturnsHeadRevision(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	item := createTestItems(t, s, 1)[0]
	r2, err := s.CommitRevision(ctx, NewRevision{ItemID: item.ID, From: item.Head, Content: testContent("r2"), Data: strings.NewReader("r2")})
	if err != nil {
		t.Fatalf("CommitRevision() error = %v, want nil", err)
	}

	got, err := s.ListItems(ctx, ListOptions{Limit: 10})
	if err != nil {
		t.Fatalf("ListItems() error = %v, want nil", err)
	}
	if len(got.Entries) != 1 {
		t.Fatalf("件数 = %d, want 1", len(got.Entries))
	}
	// 一覧の head の revision は, Revision で読んだものと一致する (親の一覧も含む).
	want, err := s.Revision(ctx, r2)
	if err != nil {
		t.Fatalf("Revision() error = %v, want nil", err)
	}
	if e := got.Entries[0]; e.Item.Head != r2 || !reflect.DeepEqual(e.Head, want) {
		t.Errorf("取得した item = %+v, want head %s の revision %+v", e, r2, want)
	}
}

func TestListItems_HeadRelationsAcrossPages(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	items := createTestItems(t, s, 4)

	// 別の item の親の ID を先に生成し, 親の順序が単なる ID 順ではないことを確かめる.
	wantParents := []ID{items[1].Head, items[0].Head}
	wantLinks := []Link{
		{Type: LinkDerivedFrom, Target: LinkTarget{Item: items[0].ID}},
		{Type: LinkDerivedFrom, Target: LinkTarget{Item: items[3].ID}},
		{Type: LinkDerivedFrom, Target: LinkTarget{Revision: items[3].Head}},
		{Type: LinkRequired, Target: LinkTarget{Revision: items[0].Head}},
	}
	merge, err := s.CommitRevision(ctx, NewRevision{
		ItemID: items[1].ID, From: items[1].Head,
		Parents: []ID{items[0].Head, items[1].Head},
		Links:   []Link{wantLinks[3], wantLinks[2], wantLinks[1], wantLinks[0]},
		Content: testContent("merge"), Data: strings.NewReader("merge"),
	})
	if err != nil {
		t.Fatal(err)
	}

	missing := ID(testID(1))
	otherLink := Link{Type: LinkRequired, Target: LinkTarget{Item: items[1].ID}}
	next, err := s.CommitRevision(ctx, NewRevision{
		ItemID: items[2].ID, From: items[2].Head,
		Links: []Link{otherLink}, Content: testContent("next"), Data: strings.NewReader("next"),
	})
	if err != nil {
		t.Fatal(err)
	}
	// 降順の最初のページにだけ含まれる head にもリンクを持たせ, ページの向きを間違えると失敗するようにする.
	lastLink := Link{Type: LinkRequired, Target: LinkTarget{Revision: items[0].Head}}
	// 親の行だけが届いていて, 親の revision がこのマシンにない状態を作る.
	if err := inTx(t, s, func(tx *sql.Tx) error {
		if err := insertTestLink(tx, items[3].Head[:], items[0].Head[:], nil, LinkRequired.Name); err != nil {
			return err
		}
		return insertTestLink(tx, next[:], missing[:], nil, LinkParent.Name)
	}); err != nil {
		t.Fatal(err)
	}

	heads := []ID{items[0].Head, merge, next, items[3].Head}
	parents := [][]ID{nil, wantParents, {items[2].Head, missing}, nil}
	links := [][]Link{nil, wantLinks, {otherLink}, {lastLink}}
	want := make([]ItemEntry, len(items))
	for i, item := range items {
		head, err := s.Revision(ctx, heads[i])
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(head.Parents, parents[i]) || !reflect.DeepEqual(head.Links, links[i]) {
			t.Fatalf("Revision(%s) の親 = %v, リンク = %v, want %v, %v", head.ID, head.Parents, head.Links, parents[i], links[i])
		}
		item.Head = heads[i]
		want[i] = ItemEntry{Item: item, Head: head}
	}
	reversed := slices.Clone(want)
	slices.Reverse(reversed)

	for _, tt := range []struct {
		name  string
		order Order
		limit int
		want  []ItemEntry
	}{
		{"昇順でページをまたぐ", OrderIDAscending, 2, want},
		{"降順で1ページに複数のリンク元を含む", OrderIDDescending, 3, reversed},
	} {
		t.Run(tt.name, func(t *testing.T) {
			opts := ListOptions{Order: tt.order, Limit: tt.limit}
			for start := 0; start < len(tt.want); start += tt.limit {
				end := min(start+tt.limit, len(tt.want))
				page, err := s.ListItems(ctx, opts)
				if err != nil {
					t.Fatal(err)
				}
				if page.TotalSize != len(tt.want) || page.More != (end < len(tt.want)) {
					t.Errorf("開始位置 %d: TotalSize = %d, More = %t, want %d, %t", start, page.TotalSize, page.More, len(tt.want), end < len(tt.want))
				}
				if !reflect.DeepEqual(page.Entries, tt.want[start:end]) {
					t.Errorf("開始位置 %d: Entries = %+v, want %+v", start, page.Entries, tt.want[start:end])
				}
				opts.StartAfter = tt.want[end-1].Item.ID
			}
		})
	}
}

// wantHead は, Revision と ListItems の両方が, head の親とリンクを want のとおりに返すことを確かめる.
func wantHead(t *testing.T, s *Store, head ID, parents []ID, links []Link) {
	t.Helper()
	rev, err := s.Revision(context.Background(), head)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(rev.Parents, parents) || !slices.Equal(rev.Links, links) {
		t.Errorf("Revision() の親 = %v, リンク = %+v, want %v, %+v", rev.Parents, rev.Links, parents, links)
	}
	list, err := s.ListItems(context.Background(), ListOptions{Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(list.Entries, func(e ItemEntry) bool { return e.Head.ID == head })
	if i == -1 {
		t.Fatalf("ListItems() に head %s がありません", head)
	}
	if got := list.Entries[i].Head; !slices.Equal(got.Parents, parents) || !slices.Equal(got.Links, links) {
		t.Errorf("ListItems() の親 = %v, リンク = %+v, want %v, %+v", got.Parents, got.Links, parents, links)
	}
}

// 同じ item の親, 別の item の親, このマシンにない親の順に並び, 同じ順位の親は ID 順に並ぶ.
func TestListItems_OrdersParents(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	items := createTestItems(t, s, 2)
	item, foreign := items[0], items[1].Head
	older := item.Head
	newer, err := s.CommitRevision(ctx, NewRevision{ItemID: item.ID, From: older, Content: testContent("newer"), Data: strings.NewReader("newer")})
	if err != nil {
		t.Fatal(err)
	}
	head, err := s.CommitRevision(ctx, NewRevision{ItemID: item.ID, From: newer, Content: testContent("head"), Data: strings.NewReader("head")})
	if err != nil {
		t.Fatal(err)
	}
	// missing の ID は他のどの親よりも小さい. 行は, 期待する並びと異なる順に挿入する.
	missing := ID(testID(1))
	if err := inTx(t, s, func(tx *sql.Tx) error {
		for _, parent := range []ID{missing, foreign, older} {
			if err := insertTestLink(tx, head[:], parent[:], nil, LinkParent.Name); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	wantHead(t, s, head, []ID{older, newer, foreign, missing}, nil)
}

// 名前が parent でも major が 1 でない型は, 親ではなくリンクとして返す.
func TestListItems_ReturnsOtherParentMajorAsLink(t *testing.T) {
	s, _ := openTestStore(t)
	items := createTestItems(t, s, 2)
	parentV2 := LinkType{Name: LinkParent.Name, Major: 2}
	links := []Link{{Type: parentV2, Target: LinkTarget{Revision: items[1].Head}}}
	head, err := s.CommitRevision(context.Background(), NewRevision{
		ItemID: items[0].ID, From: items[0].Head, Content: testContent("head"), Data: strings.NewReader("head"),
		Links: links, LinkTypes: []LinkTypeDefinition{{LinkType: parentV2}},
	})
	if err != nil {
		t.Fatal(err)
	}
	wantHead(t, s, head, []ID{items[0].Head}, links)
}

func TestListItems_FiltersByKind(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	assets := createTestItems(t, s, 3)
	collection, err := s.CreateItem(ctx, NewItem{Kind: KindCollection, Content: testContent("c"), Data: strings.NewReader("c")})
	if err != nil {
		t.Fatalf("CreateItem(collection) error = %v, want nil", err)
	}

	if got := listAll(t, s, ListOptions{Kind: KindAsset, Limit: 2}, 3); !reflect.DeepEqual(got, itemIDs(assets)) {
		t.Errorf("asset で絞り込んだ ID = %v, want %v", got, itemIDs(assets))
	}
	if got := listAll(t, s, ListOptions{Kind: KindCollection, Limit: 2}, 1); !reflect.DeepEqual(got, []ID{collection.ID}) {
		t.Errorf("collection で絞り込んだ ID = %v, want [%s]", got, collection.ID)
	}
}

func TestListItems_FiltersByHeadUpdateTime(t *testing.T) {
	s, _ := openTestStore(t)
	ctx := context.Background()
	base := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)

	// 3つの item を, 1時間ずつずらした時刻で作成する. 最初の item だけ, 後から head を5時間後に進める.
	var items []Item
	for i := range 3 {
		n := newTestItem(strings.Repeat("x", i+1))
		n.Content.CreatedAt = base.Add(time.Duration(i) * time.Hour)
		item, err := s.CreateItem(ctx, n)
		if err != nil {
			t.Fatalf("CreateItem() error = %v, want nil", err)
		}
		items = append(items, item)
	}
	c := testContent("later")
	c.CreatedAt = base.Add(5 * time.Hour)
	if _, err := s.CommitRevision(ctx, NewRevision{ItemID: items[0].ID, From: items[0].Head, Content: c, Data: strings.NewReader("later")}); err != nil {
		t.Fatalf("CommitRevision() error = %v, want nil", err)
	}

	tests := []struct {
		name          string
		since, before time.Time
		want          []Item
	}{
		{name: "以降は境界を含む", since: base.Add(1 * time.Hour), want: items},
		{name: "head を進めた item は新しい時刻で判定する", since: base.Add(4 * time.Hour), want: items[:1]},
		{name: "より前は境界を含まない", before: base.Add(2 * time.Hour), want: items[1:2]},
		{name: "範囲", since: base.Add(1 * time.Hour), before: base.Add(3 * time.Hour), want: items[1:]},
		// DB はミリ秒単位なので, 1ナノ秒後は次のミリ秒に切り上げて比較する.
		{name: "以降のミリ秒未満は切り上げる", since: base.Add(2*time.Hour + time.Nanosecond), want: items[:1]},
		{name: "より前のミリ秒未満は切り上げる", before: base.Add(1*time.Hour + time.Nanosecond), want: items[1:2]},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want := itemIDs(tt.want)
			if got := listAll(t, s, ListOptions{UpdatedSince: tt.since, UpdatedBefore: tt.before, Limit: 10}, len(want)); !reflect.DeepEqual(got, want) {
				t.Errorf("ID = %v, want %v", got, want)
			}
		})
	}
}

func TestListItems_RejectsInvalidOptions(t *testing.T) {
	s, _ := openTestStore(t)
	tests := []struct {
		name string
		o    ListOptions
	}{
		{name: "Limit が0", o: ListOptions{}},
		{name: "不明な種類", o: ListOptions{Kind: "unknown", Limit: 1}},
		{name: "不明な並び順", o: ListOptions{Order: Order(99), Limit: 1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := s.ListItems(context.Background(), tt.o); !errors.Is(err, ErrInvalid) {
				t.Errorf("ListItems() error = %v, want ErrInvalid", err)
			}
		})
	}
}
