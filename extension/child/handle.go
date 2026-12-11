package child

import (
	"context"
	"errors"
	"io"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	childprocessv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1/childprocessv1alpha1connect"
	"github.com/yamaoki-lab/lyell/internal/childcontract"
)

// handle は, 接続越しの extension.OpenHandle. 対象範囲と貸し出しの終わりは, Lyell が確かめる.
type handle struct {
	unsupported
	client childprocessv1alpha1connect.HandleServiceClient
	call   string
}

// call は, 1 回の RPC を行う.
func call[Q, R any](ctx context.Context, rpc func(context.Context, *connect.Request[Q]) (*connect.Response[R], error), req *Q) (*R, error) {
	resp, err := rpc(ctx, connect.NewRequest(req))
	if err != nil {
		return nil, childcontract.DecodeError(err)
	}
	return resp.Msg, nil
}

func (h handle) Read(ctx context.Context, target *apiv1alpha1.LinkTarget) (*apiv1alpha1.Revision, error) {
	resp, err := call(ctx, h.client.Read, &childprocessv1alpha1.ReadRequest{CallId: h.call, Target: target})
	return resp.GetRevision(), err
}

func (h handle) OwnItems(ctx context.Context, req extension.OwnItemsRequest) ([]*apiv1alpha1.Revision, error) {
	resp, err := call(ctx, h.client.OwnItems, &childprocessv1alpha1.OwnItemsRequest{CallId: h.call, Target: req.Target, After: req.After})
	return resp.GetRevisions(), err
}

func (h handle) OpenBlob(ctx context.Context, revisionID string) (io.ReadCloser, error) {
	ctx, cancel := context.WithCancel(ctx)
	stream, err := h.client.OpenBlob(ctx, connect.NewRequest(&childprocessv1alpha1.OpenBlobRequest{CallId: h.call, RevisionId: revisionID}))
	if err != nil {
		cancel()
		return nil, childcontract.DecodeError(err)
	}
	r := &blobReader{stream: stream, cancel: cancel}
	// 開けたことを確かめるため, Lyell は最初に空の応答を送る.
	if !stream.Receive() {
		err := stream.Err()
		if err == nil {
			err = io.ErrUnexpectedEOF
		}
		return nil, errors.Join(childcontract.DecodeError(err), r.Close())
	}
	return r, nil
}

type blobReader struct {
	stream *connect.ServerStreamForClient[childprocessv1alpha1.OpenBlobResponse]
	cancel context.CancelFunc
	rest   []byte
}

func (r *blobReader) Read(p []byte) (int, error) {
	for len(r.rest) == 0 {
		if !r.stream.Receive() {
			if err := r.stream.Err(); err != nil {
				return 0, childcontract.DecodeError(err)
			}
			return 0, io.EOF
		}
		r.rest = r.stream.Msg().GetData()
	}
	n := copy(p, r.rest)
	r.rest = r.rest[n:]
	return n, nil
}

func (r *blobReader) Close() error {
	r.cancel()
	_ = r.stream.Close()
	return nil
}

func (h handle) Record(ctx context.Context, key []byte) (extension.Record, error) {
	resp, err := call(ctx, h.client.GetRecord, &childprocessv1alpha1.GetRecordRequest{CallId: h.call, Key: key})
	if err != nil {
		return extension.Record{}, err
	}
	return recordFromProto(resp.GetRecord()), nil
}

func (h handle) MarkRecord(ctx context.Context, key []byte) error {
	_, err := call(ctx, h.client.MarkRecord, &childprocessv1alpha1.MarkRecordRequest{CallId: h.call, Key: key})
	return err
}

func (h handle) DeleteRecord(ctx context.Context, key []byte) error {
	_, err := call(ctx, h.client.DeleteRecord, &childprocessv1alpha1.DeleteRecordRequest{CallId: h.call, Key: key})
	return err
}

func (h handle) SetRecord(ctx context.Context, key []byte, revisionID string) error {
	_, err := call(ctx, h.client.SetRecord, &childprocessv1alpha1.SetRecordRequest{CallId: h.call, Key: key, RevisionId: revisionID})
	return err
}

func (h handle) CreateItem(ctx context.Context, req *apiv1alpha1.CreateItemRequest) (*apiv1alpha1.CreateItemResponse, error) {
	resp, err := call(ctx, h.client.CreateItem, &childprocessv1alpha1.CreateItemRequest{CallId: h.call, Request: req})
	return resp.GetResponse(), err
}

func (h handle) WriteBlob(ctx context.Context, data io.Reader) (string, int64, error) {
	ctx, cancel := context.WithCancel(ctx)
	// data の読み取りに失敗したら, 終わりまで送らずに取り消し, 途中までのバイト列を保存させない.
	defer cancel()
	stream := h.client.WriteBlob(ctx)
	if err := stream.Send(&childprocessv1alpha1.WriteBlobRequest{CallId: h.call}); err != nil && !errors.Is(err, io.EOF) {
		return "", 0, childcontract.DecodeError(err)
	}
	buf := make([]byte, childcontract.ChunkSize)
	for {
		n, err := data.Read(buf)
		if n > 0 {
			// io.EOF は, Lyell が先にエラーを返したこと. CloseAndReceive がそのエラーを返す.
			if sendErr := stream.Send(&childprocessv1alpha1.WriteBlobRequest{Data: buf[:n]}); errors.Is(sendErr, io.EOF) {
				break
			} else if sendErr != nil {
				return "", 0, childcontract.DecodeError(sendErr)
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", 0, err
		}
	}
	resp, err := stream.CloseAndReceive()
	if err != nil {
		return "", 0, childcontract.DecodeError(err)
	}
	return resp.Msg.GetSha256(), resp.Msg.GetSize(), nil
}

func recordFromProto(r *childprocessv1alpha1.Record) extension.Record {
	return extension.Record{Key: r.GetKey(), RevisionID: r.GetRevisionId(), MarkTime: r.GetMarkTime().AsTime()}
}

// unsupported は, 子プロセスではまだ使えないハンドルの操作.
type unsupported struct{}

func (unsupported) SubmitJob(context.Context, extension.JobSpec) (extension.Job, error) {
	return extension.Job{}, errors.ErrUnsupported
}

func (unsupported) Job([]byte) (extension.Job, error) { return extension.Job{}, errors.ErrUnsupported }

func (unsupported) SetJobNice([]byte, int) (extension.Job, error) {
	return extension.Job{}, errors.ErrUnsupported
}

func (unsupported) CancelJob([]byte) (extension.Job, error) {
	return extension.Job{}, errors.ErrUnsupported
}

func (unsupported) RetryJob([]byte) (extension.Job, error) {
	return extension.Job{}, errors.ErrUnsupported
}

func (unsupported) WaitJob(context.Context, []byte) (extension.Job, error) {
	return extension.Job{}, errors.ErrUnsupported
}

func (unsupported) LendBlob(context.Context, string) (extension.LentFile, error) {
	return extension.LentFile{}, errors.ErrUnsupported
}

func (unsupported) WorkDir() (string, error) { return "", errors.ErrUnsupported }

func (unsupported) AdoptFile(context.Context, string) (string, int64, error) {
	return "", 0, errors.ErrUnsupported
}
