// Package rendition は, 大きな元データの代わりにビューアが開く中身 (レンディション) を生成する拡張機能の, 公式のベースを提供する.
//
// アプリは App に, ボックス (中身がレンディションである, この拡張機能の item) のデータの検査, 必要な出力を表すキー, 出力を生成する関数を設定し, New の結果を自身の拡張機能として登録する.
// ベースは, 出力の記録を探し, 無ければジョブを投入して完了を待ち, できた出力を返す. 使うのは, パッケージ extension と extension/collection の公開インタフェースだけである.
//
// 1 つのファイルからなる出力は, 1 つの item になる. 複数のファイルからなる出力は, ファイルごとの item を, コレクションの item でまとめる.
// このマシンの記録が, 別のマシンから転送された出力を指していれば, その出力を使う.
//
// 記録と出力は削除しない. 待っている Open が全て終わっても, 次に開く時に使えるよう, ジョブは続ける.
//
// # 入力の変更
//
// ベースは, このマシンに記録された revision を読み (extension.Subscriber), リンクの連鎖を辿ってその item に到達するボックスと, 変更されたボックス自身について, 次のことをする. この拡張機能が作った item の revision は無視する.
//
//   - 変更でキーが変わったボックスの, 前のキーのジョブが実行中なら, App の Outdated が false を返さない限りキャンセルする. そのジョブを待っていた Open は, 新しいキーのジョブを待ち直す.
//   - App の Prepare が true を返せば, 開かれる前に, 空いている時に実行するジョブで出力を作る.
//
// 既定では, 前もって出力を作ることはしない. 同じ item が続けて変更されると, 最後の変更だけを扱うことがある.
// 投入したジョブの完了を待たずに, 処理を終えたと報告する. ジョブは再起動で失われるが, 開く時に作れるため. 同じ理由で, 入力がこのマシンに無い等で失敗したボックスは, 試し直さずに飛ばす.
// 子プロセスで動かす時は, server.ChildExtension の SubscribeRecorded を設定しなければ, 何もしない.
package rendition

import (
	"context"
	"errors"
	"fmt"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
)

// Box は, 出力を求められているボックスの revision と, その入力を読むハンドル.
type Box struct {
	Revision *apiv1alpha1.Revision
	Handle   extension.OpenHandle
}

// App は, アプリだけが知っている要素. Name, Key, Make は必須.
//
// 関数は, 同時に複数の呼び出しから使われる. 入力がこのマシンに無い時は, ハンドルの extension.ErrNotOnMachine をそのまま返せばよい.
type App struct {
	// Name は, 登録する拡張機能の名前.
	Name string
	// Validate は, ボックスの新しい revision を検査する. nil なら全て受け入れる.
	Validate func(context.Context, extension.ValidateRequest) error
	// Key は, ボックスが必要とする出力を表す, 1 バイト以上 1024 バイト以下のキーを返す. 出力を左右するもの (読み取る item の head, 生成のパラメータ等) を全て反映する. Open, ジョブ, 入力の変更の処理のそれぞれで呼ばれる.
	// 出力はそれを作ったボックスに属するので, ボックスの間で共有しないよう, ボックスの item の ID も含める.
	Key func(context.Context, Box) ([]byte, error)
	// CanMake は, このマシンで出力を生成できなければ, その理由を *extension.UnavailableError で返す. 待たせずに答えるため, ジョブを投入する前に呼ばれる. nil なら, 常に生成できるとみなす.
	CanMake func(context.Context, Box) error
	// SameJob は, 同じキーの終わっていないジョブが, 今必要な処理と同じかを返す. 同じでなければキャンセルして投入し直す. nil なら, 常に同じとみなす.
	SameJob func(Box, extension.Job) bool
	// Prepare は, 入力かボックスが変わった時に, 開かれる前に出力を作っておくかを返す. 出力が既にあるかは確かめなくてよい. 次の revision を待たせるので, すぐに戻ること. nil なら, 作らない.
	Prepare func(context.Context, Box) bool
	// Outdated は, ジョブの実行中にキーが変わった時に, そのジョブの出力が不要になったかを返す. 不要ならキャンセルする. Box は, 今の head のもの. nil なら, 常に不要とみなす.
	Outdated func(Box, extension.Job) bool
	// Make は, 出力を生成し, 開いた時に返す出力の revision の ID を返す. *extension.UnavailableError を返すと, ジョブは失敗ではなく, このマシンでは実行できない状態になる.
	Make func(context.Context, MakeRequest) (revisionID string, err error)
	// Cores は, Make が使うと見込まれるコア数. 1 未満なら 1.
	Cores int
}

// New は, app の拡張機能の登録を返す.
func New(app App) (extension.Registration, error) {
	if app.Name == "" || app.Key == nil || app.Make == nil {
		return extension.Registration{}, errors.New("rendition: Name, Key, Make を指定してください")
	}
	return extension.Registration{Name: app.Name, Extension: &base{app: app}}, nil
}

type base struct {
	app  App
	jobs tracker
}

func (b *base) Validate(ctx context.Context, req extension.ValidateRequest) error {
	if b.app.Validate == nil {
		return nil
	}
	return b.app.Validate(ctx, req)
}

// ReviewRecords は, 記録を全て残す. 出力の item を削除する手段が無く, 記録だけを削除すると, 使われない出力が残るため.
func (b *base) ReviewRecords(context.Context, extension.ReviewRequest) error { return nil }

func (b *base) Open(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
	box := Box{Revision: req.Revision, Handle: req.Handle}
	key, err := b.app.Key(ctx, box)
	if err != nil {
		return extension.OpenResult{}, inputMissing(err)
	}
	for {
		output, err := findOutput(ctx, req.Handle, key)
		if err != nil {
			return extension.OpenResult{}, err
		}
		if output != "" {
			return extension.OpenResult{RevisionID: output}, req.Handle.MarkRecord(ctx, key)
		}
		if b.app.CanMake != nil {
			if err := b.app.CanMake(ctx, box); err != nil {
				return extension.OpenResult{}, inputMissing(err)
			}
		}
		replaced := b.jobs.wait(key)
		job, err := b.wait(ctx, box, key)
		next := replaced()
		if err != nil {
			return extension.OpenResult{}, err
		}
		var changed *inputChangedError
		switch {
		case job.State == extension.JobDone:
		case errors.As(job.Err, &changed):
			// このハンドルでは古い head しか読めないので, ジョブが計算したキーでやり直す.
			key = changed.key
		case job.State == extension.JobBlocked:
			return extension.OpenResult{}, job.Err
		case job.State == extension.JobCanceled && next != nil:
			key = next
		case job.State == extension.JobCanceled:
			return extension.OpenResult{}, errors.New("レンディションのジョブがキャンセルされました")
		default:
			return extension.OpenResult{}, fmt.Errorf("レンディションを生成できませんでした: %w", job.Err)
		}
	}
}

// wait は, key の出力を生成するジョブを, 無ければ投入し, 終わるか実行できなくなるまで待つ. 人が待っているので, nice 値は extension.JobAwaited にする.
func (b *base) wait(ctx context.Context, box Box, key []byte) (extension.Job, error) {
	job, err := box.Handle.Job(key)
	if err != nil && !errors.Is(err, extension.ErrNoJob) {
		return extension.Job{}, err
	}
	pending := err == nil && job.State < extension.JobDone
	if pending && b.app.SameJob != nil && !b.app.SameJob(box, job) {
		job, err = box.Handle.CancelJob(key)
		if err != nil {
			return extension.Job{}, err
		}
		pending = job.State < extension.JobDone
	}
	// キャンセル中のジョブは出力を返せない. 同じキーで投入し直せるよう, 終わるのを待つ.
	if job.State == extension.JobCanceling {
		if _, err := box.Handle.WaitJob(ctx, key); err != nil {
			return extension.Job{}, err
		}
		pending = false
	}
	if !pending {
		_, err = box.Handle.SubmitJob(ctx, b.jobSpec(box, key, extension.JobAwaited))
	} else if job.Nice > extension.JobAwaited {
		_, err = box.Handle.SetJobNice(key, extension.JobAwaited)
	}
	if err != nil {
		return extension.Job{}, err
	}
	if pending && job.State == extension.JobBlocked {
		// 入力やツールが後から揃うことがあるので, 開くたびにもう一度試す. 同時に開いた別の Open が先に待機状態へ戻していれば失敗するが, そのジョブを待てばよい.
		_, _ = box.Handle.RetryJob(key)
	}
	return box.Handle.WaitJob(ctx, key)
}

func (b *base) jobSpec(box Box, key []byte, nice int) extension.JobSpec {
	return extension.JobSpec{Key: key, RevisionID: box.Revision.GetId(), Nice: nice, Cores: b.app.Cores, Text: box.Revision.GetContent().GetName()}
}

// findOutput は, key の記録が指す出力の revision の ID を返す. 記録が無いか, 出力がこのマシンに無ければ空を返す.
func findOutput(ctx context.Context, h extension.OpenHandle, key []byte) (string, error) {
	record, err := h.Record(ctx, key)
	if errors.Is(err, extension.ErrNoRecord) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	rev, err := h.Read(ctx, &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_RevisionId{RevisionId: record.RevisionID}})
	if errors.Is(err, extension.ErrNotOnMachine) || err == nil && rev.GetContent() == nil {
		return "", nil
	}
	return rev.GetId(), err
}

// inputMissing は, 入力がこのマシンに無いことを, API の呼び出し側に返すエラーにする.
func inputMissing(err error) error {
	var unavailable *extension.UnavailableError
	if errors.As(err, &unavailable) || !errors.Is(err, extension.ErrNotOnMachine) {
		return err
	}
	return &extension.UnavailableError{Reason: extension.InputMissing, Message: "レンディションの入力がこのマシンにありません"}
}
