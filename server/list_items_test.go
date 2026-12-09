package server

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
)

// listItemIDs は, req から開始して next_page_token が空になるまでページを読み進め, 取得した item の ID を順に返す. 各ページの total_size が wantTotal と一致することも確認する.
func listItemIDs(t *testing.T, c apiv1alpha1connect.ItemServiceClient, req *apiv1alpha1.ListItemsRequest, wantTotal int32) []string {
	t.Helper()
	var ids []string
	for page := 0; ; page++ {
		res, err := c.ListItems(context.Background(), connect.NewRequest(req))
		if err != nil {
			t.Fatalf("%d ページ目の ListItems() error = %v, want nil", page, err)
		}
		if got := res.Msg.GetTotalSize(); got != wantTotal {
			t.Errorf("%d ページ目の total_size = %d, want %d", page, got, wantTotal)
		}
		for _, e := range res.Msg.GetEntries() {
			ids = append(ids, e.GetItem().GetId())
		}
		next := res.Msg.GetNextPageToken()
		if next == "" {
			return ids
		}
		req = proto.CloneOf(req)
		req.PageToken = next
	}
}

func TestListItems_PagesNewestFirstByDefault(t *testing.T) {
	s, c := newTestServer(t)
	var created []*apiv1alpha1.CreateItemResponse
	var oldestFirst []string
	for _, data := range []string{"a", "b", "c"} {
		res := createItem(t, s, c, data)
		created = append(created, res)
		oldestFirst = append(oldestFirst, res.GetItem().GetId())
	}
	newestFirst := slices.Clone(oldestFirst)
	slices.Reverse(newestFirst)

	if got := listItemIDs(t, c, &apiv1alpha1.ListItemsRequest{PageSize: 2}, 3); !slices.Equal(got, newestFirst) {
		t.Errorf("order_by 未指定時の ID = %v, want 新しい順 %v", got, newestFirst)
	}
	if got := listItemIDs(t, c, &apiv1alpha1.ListItemsRequest{PageSize: 2, OrderBy: "item.id"}, 3); !slices.Equal(got, oldestFirst) {
		t.Errorf(`order_by "item.id" の ID = %v, want 古い順 %v`, got, oldestFirst)
	}

	// 一覧の head_revision は, 作成時に返された revision と一致する.
	res, err := c.ListItems(context.Background(), connect.NewRequest(&apiv1alpha1.ListItemsRequest{PageSize: 1, OrderBy: "item.id"}))
	if err != nil {
		t.Fatalf("ListItems() error = %v, want nil", err)
	}
	if got, want := res.Msg.GetEntries()[0], created[0]; !proto.Equal(got.GetItem(), want.GetItem()) || !proto.Equal(got.GetHeadRevision(), want.GetRevision()) {
		t.Errorf("1件目 = %v, want item %v と revision %v", got, want.GetItem(), want.GetRevision())
	}
}

func TestListItems_PageTokenMustMatchRequest(t *testing.T) {
	s, c := newTestServer(t)
	for _, data := range []string{"a", "b", "c"} {
		createItem(t, s, c, data)
	}
	ctx := context.Background()
	first, err := c.ListItems(ctx, connect.NewRequest(&apiv1alpha1.ListItemsRequest{PageSize: 1}))
	if err != nil {
		t.Fatalf("ListItems() error = %v, want nil", err)
	}
	token := first.Msg.GetNextPageToken()
	if token == "" {
		t.Fatal("1件ずつ取得したにもかかわらず next_page_token が空です")
	}

	// page_size は途中で変更してよい (AIP-158).
	if _, err := c.ListItems(ctx, connect.NewRequest(&apiv1alpha1.ListItemsRequest{PageSize: 2, PageToken: token})); err != nil {
		t.Errorf("page_size を変更した ListItems() error = %v, want nil", err)
	}

	tests := []struct {
		name   string
		req    *apiv1alpha1.ListItemsRequest
		reason string
	}{
		{name: "order_by が異なる", req: &apiv1alpha1.ListItemsRequest{PageToken: token, OrderBy: "item.id"}, reason: "PAGE_TOKEN_MISMATCH"},
		{name: "形式が不正", req: &apiv1alpha1.ListItemsRequest{PageToken: "not-a-token"}, reason: "PAGE_TOKEN_MALFORMED"},
		{name: "checksum 部分を変更", req: &apiv1alpha1.ListItemsRequest{PageToken: replaceByte(token, len(token)-3)}, reason: "PAGE_TOKEN_MISMATCH"},
	}
	for _, tt := range tests {
		_, err := c.ListItems(ctx, connect.NewRequest(tt.req))
		wantViolation(t, tt.name, err, "page_token", tt.reason)
	}
}

// replaceByte は, s の i バイト目を別の base64 文字に置き換える.
func replaceByte(s string, i int) string {
	c := byte('A')
	if s[i] == c {
		c = 'B'
	}
	return s[:i] + string(c) + s[i+1:]
}

func TestListItems_RejectsBadRequest(t *testing.T) {
	_, c := newTestServer(t)
	tests := []struct {
		name          string
		req           *apiv1alpha1.ListItemsRequest
		field, reason string
	}{
		{name: "負の page_size", req: &apiv1alpha1.ListItemsRequest{PageSize: -1}, field: "page_size", reason: "PAGE_SIZE_NEGATIVE"},
		{name: "並び順のフィールド名の誤記", req: &apiv1alpha1.ListItemsRequest{OrderBy: "item.idd"}, field: "order_by", reason: "ORDER_BY_FIELD_UNKNOWN"},
		{name: "途中が ItemEntry にない並び順のフィールド", req: &apiv1alpha1.ListItemsRequest{OrderBy: "head_revision.contents.name"}, field: "order_by", reason: "ORDER_BY_FIELD_UNKNOWN"},
		{name: "item.id 以外の並び順", req: &apiv1alpha1.ListItemsRequest{OrderBy: "item.kind"}, field: "order_by", reason: "ORDER_BY_FIELD_UNSUPPORTED"},
		{name: "入れ子の並び順のフィールド", req: &apiv1alpha1.ListItemsRequest{OrderBy: "head_revision.content.create_time desc"}, field: "order_by", reason: "ORDER_BY_FIELD_UNSUPPORTED"},
		{name: "並び順のフィールドが2つ", req: &apiv1alpha1.ListItemsRequest{OrderBy: "item.id, item.id desc"}, field: "order_by", reason: "ORDER_BY_TOO_MANY_FIELDS"},
		{name: "order_by の構文が不正", req: &apiv1alpha1.ListItemsRequest{OrderBy: "item.id up"}, field: "order_by", reason: "ORDER_BY_SYNTAX"},
		{name: "asc", req: &apiv1alpha1.ListItemsRequest{OrderBy: "item.id asc"}, field: "order_by", reason: "ORDER_BY_SYNTAX"},
	}
	for _, tt := range tests {
		_, err := c.ListItems(context.Background(), connect.NewRequest(tt.req))
		wantViolation(t, tt.name, err, tt.field, tt.reason)
	}
}

func TestListItems_Filter(t *testing.T) {
	s, c := newTestServer(t)
	var ids []string
	var times []time.Time
	for _, data := range []string{"a", "b", "c"} {
		res := createItem(t, s, c, data)
		ids = append(ids, res.GetItem().GetId())
		times = append(times, res.GetRevision().GetContent().GetCreateTime().AsTime())
		// 記録時刻はミリ秒単位なので, 続けて作成すると同じ時刻になりうる. 境界の比較を確かめるため, 時刻をずらす.
		time.Sleep(2 * time.Millisecond)
	}
	at := func(i int) string { return times[i].Format(time.RFC3339Nano) }

	tests := []struct {
		name   string
		filter string
		want   []string // 古い順
	}{
		{name: "kind", filter: "item.kind = ITEM_KIND_ASSET", want: ids},
		{name: "extension は作成できないので空", filter: "item.kind = ITEM_KIND_EXTENSION"},
		{name: "以降", filter: fmt.Sprintf("head_revision.content.create_time >= %q", at(1)), want: ids[1:]},
		{name: "より後", filter: fmt.Sprintf("head_revision.content.create_time > %q", at(1)), want: ids[2:]},
		{name: "より前", filter: fmt.Sprintf("head_revision.content.create_time < %q", at(1)), want: ids[:1]},
		{name: "以前", filter: fmt.Sprintf("head_revision.content.create_time <= %q", at(1)), want: ids[:2]},
		{name: "timestamp 関数", filter: fmt.Sprintf("head_revision.content.create_time >= timestamp(%q)", at(2)), want: ids[2:]},
		{name: "AND で範囲と kind", filter: fmt.Sprintf("item.kind = ITEM_KIND_ASSET AND head_revision.content.create_time >= %q AND head_revision.content.create_time < %q", at(1), at(2)), want: ids[1:2]},
		{name: "同じ側の条件は狭い方を採用", filter: fmt.Sprintf("head_revision.content.create_time >= %q AND head_revision.content.create_time >= %q", at(0), at(2)), want: ids[2:]},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := listItemIDs(t, c, &apiv1alpha1.ListItemsRequest{Filter: tt.filter, OrderBy: "item.id", PageSize: 1}, int32(len(tt.want)))
			if !slices.Equal(got, tt.want) {
				t.Errorf("filter %q の ID = %v, want %v", tt.filter, got, tt.want)
			}
		})
	}
}

func TestListItems_RejectsUnsupportedFilter(t *testing.T) {
	_, c := newTestServer(t)
	tests := []struct {
		name   string
		filter string
		reason string
	}{
		{name: "構文が不正", filter: "item.kind = (", reason: "FILTER_SYNTAX"},
		{name: "フィールド名の誤記", filter: "item.knid = ITEM_KIND_ASSET", reason: "FILTER_FIELD_UNKNOWN"},
		{name: "item. を付けない", filter: "kind = ITEM_KIND_ASSET", reason: "FILTER_FIELD_UNKNOWN"},
		{name: "途中が ItemEntry にない", filter: `head_revision.contents.name = "a"`, reason: "FILTER_FIELD_UNKNOWN"},
		{name: "メッセージでないフィールドの下", filter: "item.kind.number = 1", reason: "FILTER_FIELD_UNKNOWN"},
		{name: "まだ使えない item.id", filter: `item.id = "a"`, reason: "FILTER_FIELD_UNSUPPORTED"},
		{name: "まだ使えない名前", filter: `head_revision.content.name = "a"`, reason: "FILTER_FIELD_UNSUPPORTED"},
		{name: "まだ使えない作成者", filter: `head_revision.content.author_user = "user"`, reason: "FILTER_FIELD_UNSUPPORTED"},
		{name: "まだ使えない入れ子のフィールド", filter: "head_revision.content.create_time.seconds > 0", reason: "FILTER_FIELD_UNSUPPORTED"},
		{name: "OR", filter: "item.kind = ITEM_KIND_ASSET OR item.kind = ITEM_KIND_EXTENSION", reason: "FILTER_OPERATOR_UNSUPPORTED"},
		{name: "NOT", filter: "NOT item.kind = ITEM_KIND_ASSET", reason: "FILTER_OPERATOR_UNSUPPORTED"},
		{name: "!=", filter: "item.kind != ITEM_KIND_ASSET", reason: "FILTER_OPERATOR_UNSUPPORTED"},
		{name: "has", filter: "item.kind:ITEM_KIND_ASSET", reason: "FILTER_OPERATOR_UNSUPPORTED"},
		{name: "比較でない式", filter: "ITEM_KIND_ASSET", reason: "FILTER_OPERATOR_UNSUPPORTED"},
		{name: "左辺がフィールドでない", filter: `"a" = item.kind`, reason: "FILTER_OPERATOR_UNSUPPORTED"},
		{name: "kind を < で比較", filter: "item.kind < ITEM_KIND_EXTENSION", reason: "FILTER_OPERATOR_UNSUPPORTED"},
		{name: "時刻を = で比較", filter: `head_revision.content.create_time = "2026-10-01T00:00:00Z"`, reason: "FILTER_OPERATOR_UNSUPPORTED"},
		{name: "UNSPECIFIED", filter: "item.kind = ITEM_KIND_UNSPECIFIED", reason: "FILTER_VALUE_INVALID"},
		{name: "廃止した値", filter: "item.kind = ITEM_KIND_COLLECTION", reason: "FILTER_VALUE_INVALID"},
		{name: "ItemKind にない値", filter: "item.kind = ITEM_KIND_FOLDER", reason: "FILTER_VALUE_INVALID"},
		{name: "kind を文字列と比較", filter: `item.kind = "ITEM_KIND_ASSET"`, reason: "FILTER_VALUE_INVALID"},
		{name: "時刻の形式が不正", filter: `head_revision.content.create_time >= "yesterday"`, reason: "FILTER_VALUE_INVALID"},
		{name: "timestamp 関数の時刻の形式が不正", filter: `head_revision.content.create_time >= timestamp("yesterday")`, reason: "FILTER_VALUE_INVALID"},
		{name: "時刻を数値と比較", filter: "head_revision.content.create_time >= 0", reason: "FILTER_VALUE_INVALID"},
		{name: "kind を2回指定", filter: "item.kind = ITEM_KIND_ASSET AND item.kind = ITEM_KIND_ASSET", reason: "FILTER_FIELD_REPEATED"},
	}
	for _, tt := range tests {
		_, err := c.ListItems(context.Background(), connect.NewRequest(&apiv1alpha1.ListItemsRequest{Filter: tt.filter}))
		wantViolation(t, tt.name, err, "filter", tt.reason)
	}
}

func TestPageSize_DefaultAndCap(t *testing.T) {
	tests := []struct {
		in   int32
		want int
	}{
		{in: 0, want: defaultPageSize},
		{in: 1, want: 1},
		{in: maxPageSize, want: maxPageSize},
		{in: maxPageSize + 1, want: maxPageSize},
	}
	for _, tt := range tests {
		if got, err := pageSize(tt.in); err != nil || got != tt.want {
			t.Errorf("pageSize(%d) = %d, %v, want %d, nil", tt.in, got, err, tt.want)
		}
	}
}

func TestListItems_CanBeCalledWithHTTPGet(t *testing.T) {
	s, hs := startTestServer(t)
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL, connect.WithHTTPGet())
	createItem(t, s, c, "a")

	// NO_SIDE_EFFECTS を指定しているため, Connect クライアントは GET で呼び出す. ブラウザや中継キャッシュを利用できる.
	res, err := c.ListItems(context.Background(), connect.NewRequest(&apiv1alpha1.ListItemsRequest{}))
	if err != nil {
		t.Fatalf("GET による ListItems() error = %v, want nil", err)
	}
	if got := res.Msg.GetTotalSize(); got != 1 {
		t.Errorf("total_size = %d, want 1", got)
	}
}
