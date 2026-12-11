package child

import (
	"context"
	"os"

	"github.com/yamaoki-lab/lyell/extension"
	pb "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
)

func (h handle) LendBlob(ctx context.Context, revisionID string) (extension.LentFile, error) {
	resp, err := call(ctx, h.client.LendBlob, &pb.LendBlobRequest{CallId: h.call, RevisionId: revisionID})
	if err != nil {
		return extension.LentFile{}, err
	}
	path := resp.GetPath()
	// Lyell がこの呼び出しに貸し出したファイルを, 子プロセスでも読み取り用に開く.
	file, err := os.Open(path)
	if err != nil {
		return extension.LentFile{}, err
	}
	context.AfterFunc(h.files, func() { _ = file.Close() })
	return extension.LentFile{Path: path, File: file}, nil
}

func (h handle) WorkDir() (string, error) {
	if h.ctx.Err() != nil {
		return "", extension.ErrHandleClosed
	}
	resp, err := call(h.ctx, h.client.WorkDir, &pb.WorkDirRequest{CallId: h.call})
	return resp.GetPath(), err
}

func (h handle) AdoptFile(ctx context.Context, name string) (string, int64, error) {
	resp, err := call(ctx, h.client.AdoptFile, &pb.AdoptFileRequest{CallId: h.call, Name: name})
	return resp.GetSha256(), resp.GetSize(), err
}
