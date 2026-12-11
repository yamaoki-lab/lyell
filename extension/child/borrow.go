package child

import (
	"context"
	"errors"
	"io"
	"sync"

	"github.com/yamaoki-lab/lyell/extension"
	pb "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/childcontract"
)

func (r recordedReader) Borrow(ctx context.Context, revisionID string) (extension.Borrowed, error) {
	if err := ctx.Err(); err != nil {
		return extension.Borrowed{}, err
	}
	// 借り終わるまでだけ ctx のキャンセルに従い, その後は Return までストリームを保つ.
	lifetime, cancel := context.WithCancel(context.Background())
	stop := context.AfterFunc(ctx, cancel)
	stream := r.client.Borrow(lifetime)
	err := stream.Send(&pb.BorrowRequest{RevisionId: revisionID})
	var resp *pb.BorrowResponse
	if err == nil || errors.Is(err, io.EOF) {
		resp, err = stream.Receive()
	}
	if !stop() {
		err = ctx.Err()
	}
	if err != nil {
		cancel()
		_ = stream.CloseRequest()
		_ = stream.CloseResponse()
		return extension.Borrowed{}, childcontract.DecodeError(err)
	}
	return extension.Borrowed{
		Revision: resp.GetRevision(),
		Handle:   handle{client: r.handles, call: resp.GetCallId(), ctx: context.Background(), files: lifetime},
		Return: sync.OnceFunc(func() {
			defer cancel()
			// Lyell がハンドルを返却して応答側を閉じるまで待つ.
			if stream.CloseRequest() == nil {
				_, _ = stream.Receive()
			}
			_ = stream.CloseResponse()
		}),
	}, nil
}
