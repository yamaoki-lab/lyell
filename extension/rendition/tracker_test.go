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
