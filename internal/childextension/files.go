package childextension

import (
	"context"
	"path/filepath"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	pb "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/childcontract"
)

func (s *handles) LendBlob(ctx context.Context, req *connect.Request[pb.LendBlobRequest]) (*connect.Response[pb.LendBlobResponse], error) {
	h, err := handleOf[extension.FileHandle](s, req.Msg.GetCallId())
	if err != nil {
		return nil, err
	}
	file, err := h.LendBlob(ctx, req.Msg.GetRevisionId())
	if err != nil {
		return nil, childcontract.EncodeError(err)
	}
	path, err := filepath.Abs(file.Path)
	return respond(&pb.LendBlobResponse{Path: path}, err)
}

func (s *handles) WorkDir(_ context.Context, req *connect.Request[pb.WorkDirRequest]) (*connect.Response[pb.WorkDirResponse], error) {
	h, err := handleOf[extension.FileHandle](s, req.Msg.GetCallId())
	if err != nil {
		return nil, err
	}
	dir, err := h.WorkDir()
	if err != nil {
		return nil, childcontract.EncodeError(err)
	}
	path, err := filepath.Abs(dir)
	return respond(&pb.WorkDirResponse{Path: path}, err)
}

func (s *handles) AdoptFile(ctx context.Context, req *connect.Request[pb.AdoptFileRequest]) (*connect.Response[pb.AdoptFileResponse], error) {
	h, err := handleOf[extension.FileHandle](s, req.Msg.GetCallId())
	if err != nil {
		return nil, err
	}
	sum, size, err := h.AdoptFile(ctx, req.Msg.GetName())
	return respond(&pb.AdoptFileResponse{Sha256: sum, Size: size}, err)
}
