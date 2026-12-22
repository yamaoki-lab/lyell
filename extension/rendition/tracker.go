package rendition

import (
	"sync"

	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
)

// tracker は, 実行中のジョブと, ジョブを待つ Open を, 記録された revision を読む goroutine 向けに管理する.
type tracker struct {
	mu   sync.Mutex
	jobs map[string]*apiv1alpha1.Revision // 実行中のジョブのキーごとの, ボックスの revision
	// waits は, キーごとの, そのジョブを待つ Open が共有する待機状態.
	waits map[string]*waiters
}

type waiters struct {
	count int
	next  []byte // ジョブを置き換えるためにキャンセルした時か, 入力が変わってジョブが失敗した時の新しいキー
}

// start は, ジョブの実行中だけ, そのボックスとキーを記録する. 入力を読む前に呼ぶ. 後に呼ぶと, その間の変更に気付けない.
func (t *tracker) start(key []byte, box *apiv1alpha1.Revision) (end func()) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.jobs == nil {
		t.jobs = make(map[string]*apiv1alpha1.Revision)
	}
	t.jobs[string(key)] = box
	return func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		delete(t.jobs, string(key))
	}
}

func (t *tracker) running() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.jobs) > 0
}

// outdated は, head の item の実行中のジョブのうち, キーが今の key と違うものを返す.
// ボックスの古い revision を開いて待っている Open があれば, その出力は今も必要なので除く.
func (t *tracker) outdated(head *apiv1alpha1.Revision, key []byte) [][]byte {
	t.mu.Lock()
	defer t.mu.Unlock()
	var keys [][]byte
	for k, box := range t.jobs {
		if k != string(key) && box.GetItemId() == head.GetItemId() && (box.GetId() == head.GetId() || t.waits[k] == nil) {
			keys = append(keys, []byte(k))
		}
	}
	return keys
}

// wait は, key のジョブを待つことを記録する. ジョブを探すか投入する前に呼ぶ.
// 返される関数は, 待ち終えた時に呼ぶ. ジョブが置き換えられていれば, 新しいキーを返す.
func (t *tracker) wait(key []byte) (next func() []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.waits == nil {
		t.waits = make(map[string]*waiters)
	}
	w := t.waits[string(key)]
	if w == nil {
		w = &waiters{}
		t.waits[string(key)] = w
	}
	w.count++
	return func() []byte {
		t.mu.Lock()
		defer t.mu.Unlock()
		if w.count--; w.count == 0 {
			delete(t.waits, string(key))
		}
		return w.next
	}
}

// changed は, old のジョブを待つ Open に, 入力が変わったことによる次のキーを伝える. ジョブが終わる前に呼ぶ.
func (t *tracker) changed(old, key []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if w := t.waits[string(old)]; w != nil {
		w.next = key
	}
}

// replace は, old のジョブを待つ Open に次のキーを伝えてから, cancel を呼ぶ. cancel が戻るまでに待ち始めた Open にも伝わる.
func (t *tracker) replace(old, key []byte, cancel func()) {
	done := t.wait(old)
	defer done()
	t.mu.Lock()
	t.waits[string(old)].next = key
	t.mu.Unlock()
	cancel()
}
