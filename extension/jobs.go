package extension

import (
	"context"
	"errors"
)

var (
	// ErrNoWorker は, Worker を実装していない拡張機能がジョブを投入したこと.
	ErrNoWorker = errors.New("拡張機能は Worker を実装していません")
	// ErrNoJob は, 指定したキーのジョブが無いこと.
	ErrNoJob = errors.New("ジョブがありません")
	// ErrWaitInJob は, ジョブの中から WaitJob を呼んだこと.
	ErrWaitInJob = errors.New("ジョブの中では, ジョブの完了を待てません")
)

// Worker は, バックグラウンドのジョブを実行する拡張機能が, Extension に加えて実装する.
//
// ジョブは, Lyell が止まると失われる. 再起動した後も必要なら, 次に item が開かれた時等に投入し直す. デバイスの制御のような終わりのない処理は, ジョブにしない.
type Worker interface {
	// RunJob は, 順番が来たジョブを実行する. context は, ジョブがキャンセルされるか, サーバが閉じられると終わる. 無視すると, 終わるまで実行枠を占有し, サーバも閉じられない.
	// nil を返すと完了になる. *UnavailableError を返すと, 失敗にせず, このマシンでは実行できないジョブとして残す. 他のエラーは失敗になる. どちらのエラーも, メッセージはジョブの一覧に出る.
	RunJob(context.Context, JobRequest) error
}

// JobRequest は, 実行するジョブ.
type JobRequest struct {
	Key []byte
	// RevisionID は, 投入した時に指定した revision. 待っている間に削除されていれば, Handle の Read が ErrNotOnMachine を返す. 間引かれていれば Content が nil になる.
	RevisionID string
	// OSNice は, ジョブが起動するプロセスに設定する, OS の nice 値. 開始した時のジョブの nice 値で, 負の値を設定するには特別な権限が要るので, 負なら 0.
	OSNice int
	// Report は, 進捗 (0 から 1) と短いテキストを, ジョブの一覧に出す.
	Report func(progress float64, text string)
	// Handle は, RevisionID を開く時と同じ範囲を扱える. RunJob が戻るまで使える.
	Handle OpenHandle
}

// ジョブの nice 値の境目. nice 値は, OS の nice と同じく, -20 から 19 までで, 小さいほど急ぐ. 0 は通常のジョブ.
const (
	// JobAwaited 以下のジョブは, 人が待っているもの. 他のジョブには使わせないコアを使える.
	JobAwaited = -10
	// JobIdle 以上のジョブは, 空いている時に実行すればよいもの. 省電力モードの間は開始しない.
	JobIdle = 10
)

// JobState は, ジョブの状態. 値は, 子プロセスとの通信に使う lyell.api.v1alpha1.JobState と対応する.
type JobState int

const (
	// JobWaiting は, 順番を待っていること.
	JobWaiting JobState = iota + 1
	// JobRunning は, 実行中であること.
	JobRunning
	// JobBlocked は, このマシンでは実行できないこと. RetryJob で待機中に戻せる.
	JobBlocked
	// JobCanceling は, 止めるよう求めたが, まだ終わっていないこと.
	JobCanceling
	// JobDone は, 完了したこと.
	JobDone
	// JobFailed は, 失敗したこと.
	JobFailed
	// JobCanceled は, キャンセルされて終わったこと.
	JobCanceled
)

// JobSpec は, 投入するジョブ.
type JobSpec struct {
	// Key は, この拡張機能の終わっていないジョブの中で一意な値. Lyell は読まない.
	Key []byte
	// RevisionID は, ジョブの対象で, ハンドルの対象範囲にある, この拡張機能の item の revision.
	RevisionID string
	// Nice が小さいジョブから実行する. 同じなら投入した順. 範囲外なら, 最も近い端の値にする.
	Nice int
	// Cores は, 使うと見込まれるコア数. 1 未満なら 1. 開始するかの判断だけに使い, 実際に使うコア数は制限しない.
	Cores int
	// Text は, ジョブの一覧に出す短いテキスト.
	Text string
}

// Job は, ある時点のジョブの状態.
type Job struct {
	Key   []byte
	Nice  int
	Cores int
	Text  string
	State JobState
	// Err は, JobBlocked か JobFailed の理由で, RunJob が返したエラー.
	Err error
	// Progress は, 0 から 1 までの進捗.
	Progress float64
}

// JobHandle は, 拡張機能自身のジョブを扱う. 他の拡張機能のジョブには届かない. キーのジョブが無ければ ErrNoJob を返す.
type JobHandle interface {
	// SubmitJob は, ジョブを投入する. 同じキーのジョブが終わっていなければ, 何も変えずにそのジョブを返す. 同じ処理かは拡張機能が判断し, 違えばキャンセルする.
	SubmitJob(ctx context.Context, spec JobSpec) (Job, error)
	// Job は, キーのジョブを返す.
	Job(key []byte) (Job, error)
	// SetJobNice は, nice 値を変える. 待機中のジョブは, 変えたことで開始できるようになれば, すぐに開始する.
	SetJobNice(key []byte, nice int) (Job, error)
	// CancelJob は, ジョブを止めるよう求める. 実行中なら, 終わるのを待たずに戻る.
	CancelJob(key []byte) (Job, error)
	// RetryJob は, JobBlocked のジョブを待機中に戻す.
	RetryJob(key []byte) (Job, error)
	// WaitJob は, ジョブが終わるか, JobBlocked になるまで待つ. 待つ側のジョブがコアを占有したままだと, 待たれるジョブを開始できないことがあるので, JobRequest の Handle と, RunJob に渡された context では, 待たずに ErrWaitInJob を返す. 順番のある処理は, 前のジョブが作った item が記録された後に, 次のジョブを投入する.
	WaitJob(ctx context.Context, key []byte) (Job, error)
}
