package childextension

import (
	"context"
	"errors"
	"io"

	"connectrpc.com/connect"

	pb "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/childcontract"
)

// 購読位置は再起動後も共有するが, ハンドルはこの接続だけに貸し出す.
type recordedService struct {
	*recordedSubscription
	handles *handles
}

func (s recordedService) Borrow(ctx context.Context, stream *connect.BidiStream[pb.BorrowRequest, pb.BorrowResponse]) error {
	req, err := stream.Receive()
	if err != nil {
		return err
	}
	loan, err := s.reader.Borrow(ctx, req.GetRevisionId())
	if err != nil {
		return childcontract.EncodeError(err)
	}
	defer loan.Return()
	id, end := s.handles.lend(loan.Handle)
	defer end()
	if err := stream.Send(&pb.BorrowResponse{Revision: loan.Revision, CallId: id}); err != nil {
		return err
	}
	// Return で要求側が閉じられるか, 子プロセスとの接続が切れるまで待つ.
	_, err = stream.Receive()
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err == nil {
		return connect.NewError(connect.CodeInvalidArgument, errors.New("1 本のストリームで借りられる revision は 1 つです"))
	}
	return err
}
