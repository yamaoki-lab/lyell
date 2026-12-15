package child

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	pb "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1/childprocessv1alpha1connect"
)

type fileClient struct {
	childprocessv1alpha1connect.HandleServiceClient
	path string
}

func (c fileClient) LendBlob(context.Context, *connect.Request[pb.LendBlobRequest]) (*connect.Response[pb.LendBlobResponse], error) {
	return connect.NewResponse(&pb.LendBlobResponse{Path: c.path}), nil
}

func (fileClient) WorkDir(ctx context.Context, _ *connect.Request[pb.WorkDirRequest]) (*connect.Response[pb.WorkDirResponse], error) {
	return nil, ctx.Err()
}

func TestFileLifetime(t *testing.T) {
	path := filepath.Join(t.TempDir(), "input")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		ctx, end := context.WithCancel(t.Context())
		defer end()
		h := (&service{handles: fileClient{path: path}}).handle(ctx, "call")
		lent, err := h.LendBlob(ctx, "input")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = lent.File.Close() }()
		if _, err := lent.File.Stat(); err != nil {
			t.Fatal(err)
		}
		end()
		synctest.Wait()
		if _, err := lent.File.Read(make([]byte, 1)); !errors.Is(err, os.ErrClosed) {
			t.Errorf("呼び出し後の Read = %v, want os.ErrClosed", err)
		}
		if _, err := h.WorkDir(); !errors.Is(err, extension.ErrHandleClosed) {
			t.Errorf("呼び出し後の WorkDir = %v, want ErrHandleClosed", err)
		}
	})
}
