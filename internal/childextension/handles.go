package childextension

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/yamaoki-lab/lyell/extension"
	childprocessv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/childcontract"
)

// handles は, 子プロセスに, 進行中の呼び出しのハンドルの操作を提供する. 対象範囲は, 貸し出されたハンドルが確かめる.
type handles struct {
	worker atomic.Bool
	mu     sync.Mutex
	calls  map[string]any // 呼び出しの ID ごとの, extension.Handle か extension.RecordHandle
}

// lend は, 呼び出しの ID を割り当てて, ハンドルを使えるようにする.
func (s *handles) lend(handle any) (id string, end func()) {
	id = uuid.NewString()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls[id] = handle
	return id, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.calls, id)
	}
}

// handleOf は, 進行中の呼び出しのハンドルを返す. 呼び出しに貸し出していない種類の操作は拒否する.
func handleOf[H any](s *handles, callID string) (H, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var none H
	lent, ok := s.calls[callID]
	if !ok {
		return none, childcontract.EncodeError(extension.ErrHandleClosed)
	}
	handle, ok := lent.(H)
	if !ok {
		return none, childcontract.EncodeError(fmt.Errorf("この呼び出しのハンドルには無い操作です: %w", extension.ErrOutOfScope))
	}
	return handle, nil
}

func respond[R any](resp *R, err error) (*connect.Response[R], error) {
	if err != nil {
		return nil, childcontract.EncodeError(err)
	}
	return connect.NewResponse(resp), nil
}

func (s *handles) Read(ctx context.Context, req *connect.Request[childprocessv1alpha1.ReadRequest]) (*connect.Response[childprocessv1alpha1.ReadResponse], error) {
	h, err := handleOf[extension.Handle](s, req.Msg.GetCallId())
	if err != nil {
		return nil, err
	}
	rev, err := h.Read(ctx, req.Msg.GetTarget())
	return respond(&childprocessv1alpha1.ReadResponse{Revision: rev}, err)
}

func (s *handles) OwnItems(ctx context.Context, req *connect.Request[childprocessv1alpha1.OwnItemsRequest]) (*connect.Response[childprocessv1alpha1.OwnItemsResponse], error) {
	h, err := handleOf[extension.Handle](s, req.Msg.GetCallId())
	if err != nil {
		return nil, err
	}
	revisions, err := h.OwnItems(ctx, extension.OwnItemsRequest{Target: req.Msg.GetTarget(), After: req.Msg.GetAfter()})
	return respond(&childprocessv1alpha1.OwnItemsResponse{Revisions: revisions}, err)
}

func (s *handles) OpenBlob(ctx context.Context, req *connect.Request[childprocessv1alpha1.OpenBlobRequest], stream *connect.ServerStream[childprocessv1alpha1.OpenBlobResponse]) error {
	h, err := handleOf[extension.Handle](s, req.Msg.GetCallId())
	if err != nil {
		return err
	}
	blob, err := h.OpenBlob(ctx, req.Msg.GetRevisionId())
	if err != nil {
		return childcontract.EncodeError(err)
	}
	defer func() { _ = blob.Close() }()
	// 空の blob でも, 開けたことを伝える.
	if err := stream.Send(&childprocessv1alpha1.OpenBlobResponse{}); err != nil {
		return err
	}
	buf := make([]byte, childcontract.ChunkSize)
	for {
		n, err := blob.Read(buf)
		if n > 0 {
			if err := stream.Send(&childprocessv1alpha1.OpenBlobResponse{Data: buf[:n]}); err != nil {
				return err
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return childcontract.EncodeError(err)
		}
	}
}

func (s *handles) GetRecord(ctx context.Context, req *connect.Request[childprocessv1alpha1.GetRecordRequest]) (*connect.Response[childprocessv1alpha1.GetRecordResponse], error) {
	h, err := handleOf[extension.RecordHandle](s, req.Msg.GetCallId())
	if err != nil {
		return nil, err
	}
	record, err := h.Record(ctx, req.Msg.GetKey())
	return respond(&childprocessv1alpha1.GetRecordResponse{Record: recordToProto(record)}, err)
}

func (s *handles) MarkRecord(ctx context.Context, req *connect.Request[childprocessv1alpha1.MarkRecordRequest]) (*connect.Response[childprocessv1alpha1.MarkRecordResponse], error) {
	h, err := handleOf[extension.RecordHandle](s, req.Msg.GetCallId())
	if err != nil {
		return nil, err
	}
	return respond(&childprocessv1alpha1.MarkRecordResponse{}, h.MarkRecord(ctx, req.Msg.GetKey()))
}

func (s *handles) DeleteRecord(ctx context.Context, req *connect.Request[childprocessv1alpha1.DeleteRecordRequest]) (*connect.Response[childprocessv1alpha1.DeleteRecordResponse], error) {
	h, err := handleOf[extension.RecordHandle](s, req.Msg.GetCallId())
	if err != nil {
		return nil, err
	}
	return respond(&childprocessv1alpha1.DeleteRecordResponse{}, h.DeleteRecord(ctx, req.Msg.GetKey()))
}

func (s *handles) SetRecord(ctx context.Context, req *connect.Request[childprocessv1alpha1.SetRecordRequest]) (*connect.Response[childprocessv1alpha1.SetRecordResponse], error) {
	h, err := handleOf[extension.OpenHandle](s, req.Msg.GetCallId())
	if err != nil {
		return nil, err
	}
	return respond(&childprocessv1alpha1.SetRecordResponse{}, h.SetRecord(ctx, req.Msg.GetKey(), req.Msg.GetRevisionId()))
}

func (s *handles) CreateItem(ctx context.Context, req *connect.Request[childprocessv1alpha1.CreateItemRequest]) (*connect.Response[childprocessv1alpha1.CreateItemResponse], error) {
	h, err := handleOf[extension.OpenHandle](s, req.Msg.GetCallId())
	if err != nil {
		return nil, err
	}
	resp, err := h.CreateItem(ctx, req.Msg.GetRequest())
	return respond(&childprocessv1alpha1.CreateItemResponse{Response: resp}, err)
}

func (s *handles) WriteBlob(ctx context.Context, stream *connect.ClientStream[childprocessv1alpha1.WriteBlobRequest]) (*connect.Response[childprocessv1alpha1.WriteBlobResponse], error) {
	if !stream.Receive() {
		return nil, errors.Join(io.ErrUnexpectedEOF, stream.Err())
	}
	h, err := handleOf[extension.OpenHandle](s, stream.Msg().GetCallId())
	if err != nil {
		return nil, err
	}
	sum, size, err := h.WriteBlob(ctx, &uploadReader{stream: stream, rest: stream.Msg().GetData()})
	return respond(&childprocessv1alpha1.WriteBlobResponse{Sha256: sum, Size: size}, err)
}

type uploadReader struct {
	stream *connect.ClientStream[childprocessv1alpha1.WriteBlobRequest]
	rest   []byte
}

func (r *uploadReader) Read(p []byte) (int, error) {
	for len(r.rest) == 0 {
		if !r.stream.Receive() {
			if err := r.stream.Err(); err != nil {
				return 0, err
			}
			return 0, io.EOF
		}
		r.rest = r.stream.Msg().GetData()
	}
	n := copy(p, r.rest)
	r.rest = r.rest[n:]
	return n, nil
}

func recordToProto(r extension.Record) *childprocessv1alpha1.Record {
	return &childprocessv1alpha1.Record{Key: r.Key, RevisionId: r.RevisionID, MarkTime: timestamppb.New(r.MarkTime)}
}
