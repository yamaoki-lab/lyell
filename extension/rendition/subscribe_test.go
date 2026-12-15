package rendition_test

import (
	"context"
	"slices"
	"sync"
	"testing"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/extension/rendition"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	collectionv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/collection/v1alpha1"
)

func derivedFrom(item string) *apiv1alpha1.Link {
	return &apiv1alpha1.Link{
		Type: apiv1alpha1.LinkType_LINK_TYPE_DERIVED_FROM, Target: &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_ItemId{ItemId: item}},
	}
}

// change は, item に新しい revision を記録する.
func (f fixture) change(item *apiv1alpha1.Item, content *apiv1alpha1.RevisionContent) {
	f.t.Helper()
	resp, err := f.client.CommitRevision(f.t.Context(), connect.NewRequest(&apiv1alpha1.CommitRevisionRequest{
		ItemId: item.GetId(), ExpectedHead: item.GetHead(), Content: content,
	}))
	if err != nil {
		f.t.Fatal(err)
	}
	item.Head = resp.Msg.GetRevision().GetId()
}

// prepared は, Prepare が呼ばれたボックスを順に送る.
func prepared(answer bool) (<-chan string, func(context.Context, rendition.Box) bool) {
	boxes := make(chan string, 64)
	return boxes, func(_ context.Context, box rendition.Box) bool {
		boxes <- box.Revision.GetItemId()
		return answer
	}
}

func TestNotify_PreparesOutput(t *testing.T) {
	boxes, prepare := prepared(true)
	nices := make(chan int, 8)
	f := start(t, rendition.App{Prepare: prepare, Make: func(ctx context.Context, req rendition.MakeRequest) (string, error) {
		key, err := joinKey(ctx, req.Box)
		if err != nil {
			return "", err
		}
		job, err := req.Handle.Job(key)
		if err != nil {
			return "", err
		}
		nices <- job.Nice
		return makeJoined(ctx, req)
	}})
	source := f.asset("a")
	box := f.box(source.GetId())
	if got := receive(t, boxes); got != box {
		t.Errorf("作った時に Prepare が受け取ったボックス = %s, want %s", got, box)
	}
	if nice := receive(t, nices); nice != extension.JobIdle {
		t.Errorf("前もって作るジョブの nice 値 = %d, want JobIdle", nice)
	}
	f.wantOpen("前もって作った後", box, 200, "a", 1)

	f.change(source, f.blob("b"))
	if got := receive(t, boxes); got != box {
		t.Errorf("入力が変わった時に Prepare が受け取ったボックス = %s, want %s", got, box)
	}
	receive(t, nices)
	f.wantOpen("入力の変更の後", box, 200, "b", 2)
}

// 自身の出力の revision は無視し, 出力をボックスとして扱わない. 間に他の item を挟むリンクも辿る.
func TestNotify_FindsOnlyBoxes(t *testing.T) {
	boxes, prepare := prepared(false)
	f := start(t, rendition.App{
		Prepare: prepare,
		// 入力が変わっても, キーは変えない.
		Key: func(_ context.Context, box rendition.Box) ([]byte, error) {
			return []byte(box.Revision.GetItemId()), nil
		},
		Make: func(ctx context.Context, req rendition.MakeRequest) (string, error) {
			if err := join(ctx, req); err != nil {
				return "", err
			}
			file, err := req.CreateFile(ctx, "out.txt", "")
			if err != nil {
				return "", err
			}
			return req.CreateCollection(ctx, "test", "", []*collectionv1alpha1.Reference{{Target: &collectionv1alpha1.Reference_RevisionId{RevisionId: file}}})
		},
	})
	source := f.asset("a")
	middle := f.create(&apiv1alpha1.CreateItemRequest{
		Kind: apiv1alpha1.ItemKind_ITEM_KIND_ASSET, Content: f.blob("middle"), Links: &apiv1alpha1.LinkList{Links: []*apiv1alpha1.Link{derivedFrom(source.GetId())}},
	})
	box := f.box(middle.GetId())
	receive(t, boxes)
	if status, body := f.do("GET", "items/"+box+"/content", ""); status != 200 {
		t.Fatalf("応答 = %d %s, want 200", status, body)
	}
	f.change(source, f.blob("b"))
	// 最後のボックスまでに Prepare が呼ばれたものを集める. 回数は, まとめて読んだ revision の数で変わる.
	last := f.box()
	var got []string
	for id := ""; id != last; got = append(got, id) {
		id = receive(t, boxes)
	}
	if got = slices.Compact(got); !slices.Equal(got, []string{box, last}) {
		t.Errorf("出力を作った後に Prepare が受け取ったボックス = %v, want %s と %s (%s の出力は除く)", got, box, last, box)
	}
}

// interrupted は, 最初のジョブのみ, release が閉じられるかキャンセルされるまで完了しない Make を返す.
func interrupted(started, release chan struct{}) func(context.Context, rendition.MakeRequest) (string, error) {
	first := make(chan struct{}, 1)
	first <- struct{}{}
	return func(ctx context.Context, req rendition.MakeRequest) (string, error) {
		select {
		case <-first:
			started <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				return "", ctx.Err()
			}
		default:
		}
		return makeJoined(ctx, req)
	}
}

func TestNotify_ReplacesOutdatedJob(t *testing.T) {
	started, release := make(chan struct{}, 1), make(chan struct{})
	f := start(t, rendition.App{Make: interrupted(started, release)})
	defer close(release)
	source := f.asset("a")
	box := f.box(source.GetId())
	opened := f.openAsync(box)
	receive(t, started)
	f.change(source, f.blob("b"))
	if got := receive(t, opened); got != "b" || f.made.Load() != 2 {
		t.Errorf("待っていた Open の応答 = %s, Make の回数 = %d, want b, 2", got, f.made.Load())
	}
}

// キャンセルしない場合. どの場合も, 最後に記録したボックスの Prepare が呼ばれた時に, 変更は処理されている.
func TestNotify_KeepsJob(t *testing.T) {
	for _, tt := range []struct {
		name     string
		outdated func(rendition.Box, extension.Job) bool
		change   func(f fixture, source, box *apiv1alpha1.Item)
	}{
		{"Outdated が残す", func(_ rendition.Box, job extension.Job) bool { return job.State != extension.JobRunning }, func(f fixture, source, _ *apiv1alpha1.Item) {
			f.change(source, f.blob("b"))
		}},
		{"キーが変わらない", nil, func(f fixture, _, box *apiv1alpha1.Item) {
			f.change(box, &apiv1alpha1.RevisionContent{Name: "renamed"})
		}},
		{"古い revision を開いた Open が待っている", nil, func(f fixture, _, box *apiv1alpha1.Item) {
			f.change(box, &apiv1alpha1.RevisionContent{ExtensionData: []byte("changed")})
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			boxes, prepare := prepared(false)
			started, release := make(chan struct{}, 1), make(chan struct{})
			finish := sync.OnceFunc(func() { close(release) })
			f := start(t, rendition.App{Prepare: prepare, Outdated: tt.outdated, Make: interrupted(started, release), Key: func(ctx context.Context, box rendition.Box) ([]byte, error) {
				key, err := joinKey(ctx, box)
				return append(key, box.Revision.GetContent().GetExtensionData()...), err
			}})
			defer finish()
			source := f.asset("a")
			box := f.create(&apiv1alpha1.CreateItemRequest{
				Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: name, Links: &apiv1alpha1.LinkList{Links: []*apiv1alpha1.Link{derivedFrom(source.GetId())}},
			})
			opened := f.openAsync(box.GetId())
			receive(t, started)
			tt.change(f, source, box)
			last := f.box()
			for receive(t, boxes) != last {
			}
			finish()
			if got := receive(t, opened); got != "a" || f.made.Load() != 1 {
				t.Errorf("待っていた Open の応答 = %s, Make の回数 = %d, want a, 1", got, f.made.Load())
			}
		})
	}
}
