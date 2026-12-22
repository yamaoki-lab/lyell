package rendition

import (
	"testing"

	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
)

func TestTracker_Outdated(t *testing.T) {
	var tr tracker
	end := tr.start([]byte("old"), &apiv1alpha1.Revision{Id: "head", ItemId: "box"})
	defer tr.start([]byte("other"), &apiv1alpha1.Revision{Id: "other-head", ItemId: "other"})()
	head := &apiv1alpha1.Revision{Id: "head", ItemId: "box"}
	if got := tr.outdated(head, []byte("new")); len(got) != 1 || string(got[0]) != "old" {
		t.Errorf("実行中の outdated() = %q, want old だけ", got)
	}
	end()
	if got := tr.outdated(head, []byte("new")); len(got) != 0 {
		t.Errorf("終わった後の outdated() = %q, want 空", got)
	}
}

func TestTracker_Replace(t *testing.T) {
	var tr tracker
	key := []byte("old")
	before := tr.wait(key)
	var during func() []byte
	tr.replace(key, []byte("new"), func() { during = tr.wait(key) })
	for when, next := range map[string]func() []byte{"置き換えの前": before, "キャンセルの間": during} {
		if got := string(next()); got != "new" {
			t.Errorf("%sから待っていた Open の次のキー = %q, want new", when, got)
		}
	}
	// 待つ Open がいなくなれば, 後の Open には伝わらない.
	if got := tr.wait(key)(); got != nil {
		t.Errorf("置き換えの後から待った Open の次のキー = %q, want nil", got)
	}

	// 待つ Open が無い時も, キャンセルの間に待ち始めた Open に伝わる.
	tr.replace(key, []byte("new"), func() { during = tr.wait(key) })
	if got := string(during()); got != "new" {
		t.Errorf("キャンセルの間に待ち始めた Open の次のキー = %q, want new", got)
	}
}

// キャンセルに気付いた Open が, 次のキーを受け取れる.
func TestTracker_ReplaceTellsNextBeforeCancel(t *testing.T) {
	var tr tracker
	key := []byte("old")
	next := tr.wait(key)
	tr.replace(key, []byte("new"), func() {
		if got := string(next()); got != "new" {
			t.Errorf("キャンセルの時の次のキー = %q, want new", got)
		}
	})
}

// 同じジョブを待つ Open の 1 つが抜けても, 残った Open は次のキーを受け取れる.
func TestTracker_ReplaceAfterOneOpenLeaves(t *testing.T) {
	var tr tracker
	key := []byte("old")
	stays := tr.wait(key)
	tr.wait(key)()
	tr.replace(key, []byte("new"), func() {})
	if got := string(stays()); got != "new" {
		t.Errorf("残った Open の次のキー = %q, want new", got)
	}
}

// 古い revision を開いて待つ Open が残っている間は, そのジョブを不要としない.
func TestTracker_OutdatedWhileOneOpenWaits(t *testing.T) {
	var tr tracker
	key := []byte("old")
	old := &apiv1alpha1.Revision{ItemId: "item", Id: "r1"}
	defer tr.start(key, old)()
	stays := tr.wait(key)
	defer stays()
	tr.wait(key)()
	if got := tr.outdated(&apiv1alpha1.Revision{ItemId: "item", Id: "r2"}, []byte("new")); len(got) != 0 {
		t.Errorf("outdated() = %q, want 無し", got)
	}
}
