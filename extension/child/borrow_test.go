//go:build unix

package child_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	"github.com/yamaoki-lab/lyell/extension"
	pb "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/server"
)

type borrowingExtension struct {
	testExtension
	result string
}

func (e borrowingExtension) Subscribe(req extension.SubscribeRequest) {
	go func() {
		paths, err := borrowFiles(req.Reader)
		if err != nil {
			fmt.Println("貸し出し失敗", err)
			return
		}
		if err := os.WriteFile(e.result, []byte(strings.Join(paths, "\n")), 0o600); err != nil {
			fmt.Println(err)
			return
		}
		fmt.Println("返却せずに終了")
		os.Exit(1) // 2 件を返却せずにクラッシュする.
	}()
}

func borrowFiles(reader extension.RecordedReader) ([]string, error) {
	ctx := context.Background()
	page, err := reader.ReadAfter(ctx, 0)
	if err != nil {
		return nil, err
	}
	if _, err := reader.Borrow(ctx, uuid.NewString()); !errors.Is(err, extension.ErrNotOnMachine) {
		return nil, fmt.Errorf("存在しない revision: %v", err)
	}
	id := page[0].RevisionID
	var paths []string
	for i := range 3 {
		request, cancel := context.WithCancel(ctx)
		b, err := reader.Borrow(request, id)
		cancel() // 借りた後は, 取得時のコンテキストに依存しない.
		if err != nil || b.Revision.GetId() != id {
			return nil, fmt.Errorf("Borrow: %v, %v", b.Revision, err)
		}
		file, err := b.Handle.LendBlob(ctx, id)
		if err != nil {
			return nil, err
		}
		dir, err := b.Handle.WorkDir()
		if err != nil {
			return nil, err
		}
		if i != 0 {
			paths = append(paths, file.Path, dir)
			continue
		}
		if _, err := b.Handle.LendBlob(ctx, uuid.NewString()); !errors.Is(err, extension.ErrOutOfScope) {
			return nil, fmt.Errorf("範囲外の貸し出し: %v", err)
		}
		if err := createOutput(ctx, reader, b.Handle, page[0].Number); err != nil {
			return nil, err
		}
		b.Return()
		b.Return()
		if _, err := b.Handle.WorkDir(); !errors.Is(err, extension.ErrHandleClosed) {
			return nil, fmt.Errorf("返却後の WorkDir: %v", err)
		}
		if _, err := b.Handle.LendBlob(ctx, id); !errors.Is(err, extension.ErrHandleClosed) {
			return nil, fmt.Errorf("返却後の LendBlob: %v", err)
		}
		for _, path := range []string{file.Path, dir} {
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				return nil, fmt.Errorf("返却後の %q: %v", path, err)
			}
		}
	}
	for _, path := range paths {
		if _, err := os.Stat(path); err != nil {
			return nil, err
		}
	}
	return paths, nil
}

func createOutput(ctx context.Context, reader extension.RecordedReader, h extension.OpenHandle, after int64) error {
	sum, _, err := h.WriteBlob(ctx, strings.NewReader("output"))
	if err != nil {
		return err
	}
	made, err := h.CreateItem(ctx, &pb.CreateItemRequest{Kind: pb.ItemKind_ITEM_KIND_ASSET, Content: &pb.RevisionContent{BlobSha256: sum}})
	if err != nil {
		return err
	}
	page, err := reader.ReadAfter(ctx, after)
	if err != nil || len(page) != 1 || page[0].MadeBy != name || page[0].RevisionID != made.GetRevision().GetId() {
		return fmt.Errorf("作成した出力: %v, %v", page, err)
	}
	return reader.ReportProcessed(ctx, page[0].Number)
}

func TestChildBorrow(t *testing.T) {
	result := filepath.Join(t.TempDir(), "paths")
	f := start(t, server.ChildExtension{
		Path: buildTestChild(t), Args: []string{"serve", name, "borrow", result}, SubscribeRecorded: true,
	})
	const data = "borrowed"
	sum := fmt.Sprintf("%x", sha256.Sum256([]byte(data)))
	if resp := f.request(t.Context(), "PUT", "blobs/sha256/"+sum, data); resp.StatusCode >= 300 {
		t.Fatalf("PUT: %d", resp.StatusCode)
	}
	_, err := f.client.CreateItem(t.Context(), connect.NewRequest(&pb.CreateItemRequest{
		Kind: pb.ItemKind_ITEM_KIND_ASSET, Content: &pb.RevisionContent{BlobSha256: sum},
	}))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "貸し出しを確認できない", func() bool {
		log := f.log.String()
		return strings.Contains(log, "返却せずに終了") || strings.Contains(log, "貸し出し失敗")
	})
	resultData, err := os.ReadFile(result)
	paths := strings.Split(string(resultData), "\n")
	if err != nil || len(paths) != 4 {
		t.Fatalf("貸し出し中のパス = %q, %v, log = %s", paths, err, f.log.String())
	}
	eventually(t, "クラッシュ後も貸し出し中のファイルまたは作業ディレクトリが残っている", func() bool {
		for _, path := range paths {
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				return false
			}
		}
		return true
	})
}
