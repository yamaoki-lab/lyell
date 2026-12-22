package rendition

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/extension/collection"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	collectionv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/collection/v1alpha1"
)

// errInputChanged は, ジョブを投入してから始まるまでに入力が変わったことを表す. 新しいキーは, tracker で待っている Open に伝える.
var errInputChanged = errors.New("入力が変わったため, 新しい入力で作り直します")

// MakeRequest は, 出力を生成するジョブで Make に渡す引数. 入力は Box のハンドルの LendBlob で, 作業ディレクトリは WorkDir で借りる.
type MakeRequest struct {
	Box
	// OSNice は, 起動するプロセスに設定する, OS の nice 値.
	OSNice int
	// Report は, 進捗 (0 から 1) と短いテキストを, ジョブの一覧に出す.
	Report func(progress float64, text string)
}

// CreateFile は, 作業ディレクトリのファイルを取り込んで出力の item を作り, その revision の ID を返す. file は, 作業ディレクトリからの相対パス.
// name は item の名前. 空なら, ファイル名の前に "." を付けた名前にする.
func (r MakeRequest) CreateFile(ctx context.Context, file, name string) (string, error) {
	sum, _, err := r.Handle.AdoptFile(ctx, file)
	if err != nil {
		return "", err
	}
	if name == "" {
		name = "." + filepath.Base(file)
	}
	return r.create(ctx, &apiv1alpha1.CreateItemRequest{
		Kind: apiv1alpha1.ItemKind_ITEM_KIND_ASSET, Content: &apiv1alpha1.RevisionContent{BlobSha256: sum, Name: name},
	})
}

// CreateCollection は, 出力をまとめるコレクションの item を作り, その revision の ID を返す. 拡張機能 lyell.collection の登録を必要とする.
// name は item の名前. 空なら ".collection" にする.
func (r MakeRequest) CreateCollection(ctx context.Context, format, name string, references []*collectionv1alpha1.Reference) (string, error) {
	data, links, err := collection.Build(ctx, collection.HandleHeads(r.Handle), format, references)
	if err != nil {
		return "", err
	}
	if name == "" {
		name = ".collection"
	}
	return r.create(ctx, &apiv1alpha1.CreateItemRequest{
		Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: collection.Name,
		Content: &apiv1alpha1.RevisionContent{ExtensionData: data, Name: name}, Links: &apiv1alpha1.LinkList{Links: links},
	})
}

func (r MakeRequest) create(ctx context.Context, req *apiv1alpha1.CreateItemRequest) (string, error) {
	resp, err := r.Handle.CreateItem(ctx, req)
	return resp.GetRevision().GetId(), err
}

// RunJob は, 出力を生成して記録する.
func (b *base) RunJob(ctx context.Context, req extension.JobRequest) error {
	rev, err := req.Handle.Read(ctx, &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_RevisionId{RevisionId: req.RevisionID}})
	if err != nil {
		return fmt.Errorf("ボックスを読み取れません: %w", err)
	}
	defer b.jobs.start(req.Key, rev)()
	box := Box{Revision: rev, Handle: req.Handle}
	// キーの計算で読んだ head はこのハンドルで固定されるので, Make もキーと同じ入力を読む.
	key, err := b.app.Key(ctx, box)
	if err != nil {
		return inputMissing(err)
	}
	if !bytes.Equal(key, req.Key) {
		// Open は, このハンドルでは古い head しか読めないので, ジョブが計算したキーでやり直す. 子プロセスではエラーが文だけになって Lyell から戻るため, 同じプロセスの Open にメモリ上で伝える.
		b.jobs.changed(req.Key, key)
		return errInputChanged
	}
	// 記録を確かめてから投入するまでに, 前のジョブが完了していることがある.
	if output, err := findOutput(ctx, req.Handle, key); err != nil || output != "" {
		return err
	}
	output, err := b.app.Make(ctx, MakeRequest{Box: box, OSNice: req.OSNice, Report: req.Report})
	if err != nil {
		return inputMissing(err)
	}
	return req.Handle.SetRecord(ctx, key, output)
}
