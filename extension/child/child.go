// Package child は, 拡張機能を, Lyell が起動する子プロセスとして動かす.
//
//	func main() {
//		if err := child.Serve("example.clock", clock{}); err != nil {
//			log.Fatal(err)
//		}
//	}
//
// 拡張機能は, Lyell のプロセスの中で動かす時と同じものを渡せる. ただし, Open のストリームは Seek できないので, Range には応答しない. ツールには, 貸し出したファイルをパスで渡せる.
//
// Lyell を組み込むプロダクトは, 子プロセスとそこから起動したツールが使えるメモリ, CPU, ディスク等を制限することがある. 今は制限しない環境でも, 後から制限されうる. 拡張機能は, マシンのすべてのリソースを使えることを前提にせず, 使う量を搭載メモリやコア数だけから決めない. 確保に失敗した時やツールが強制終了された時は, 処理をエラーにして返す.
package child

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	childprocessv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1/childprocessv1alpha1connect"
	"github.com/yamaoki-lab/lyell/internal/childcontract"
	"github.com/yamaoki-lab/lyell/internal/childproc"
)

// Serve は, 名前 name の拡張機能 ext を, このプロセスを起動した Lyell に提供する. Lyell との接続が切れるか, SIGTERM を受けると, 起動した孫プロセスを残さないよう, プロセスグループごと強制終了するので, Serve は戻らず, defer も実行されない.
// このプロセスがグループのリーダでない時 (Lyell 以外が起動した時等) は, 関係の無いプロセスを止めないよう, グループには何もせずに戻る. 呼び出し側は, すぐにプロセスを終える.
func Serve(name string, ext extension.Extension) error {
	conns, err := childproc.Inherit()
	if err != nil {
		return err
	}
	defer func() { _ = conns.Close() }()
	childproc.EndGroupOnSignal()
	mux := http.NewServeMux()
	client := childproc.NewClient(conns.Call, 0, 0, nil)
	handles := childprocessv1alpha1connect.NewHandleServiceClient(client, childcontract.BaseURL)
	s := &service{
		name: name, ext: ext,
		recorded: recordedReader{handles: handles, client: childprocessv1alpha1connect.NewRecordedReaderServiceClient(client, childcontract.BaseURL)},
		handles:  handles,
	}
	mux.Handle(childprocessv1alpha1connect.NewExtensionServiceHandler(s))
	if _, ok := ext.(extension.Worker); ok {
		mux.Handle(childprocessv1alpha1connect.NewWorkerServiceHandler(s))
	}
	childproc.ServeHTTP(conns.Serve, mux)
	childproc.EndGroup()
	return nil
}

type service struct {
	subscribed sync.Once
	recorded   recordedReader
	name       string
	ext        extension.Extension
	handles    childprocessv1alpha1connect.HandleServiceClient
}

func (s *service) handle(ctx context.Context, id string) handle {
	return handle{client: s.handles, call: id, ctx: ctx, files: ctx}
}

func (s *service) Handshake(_ context.Context, req *connect.Request[childprocessv1alpha1.HandshakeRequest]) (*connect.Response[childprocessv1alpha1.HandshakeResponse], error) {
	_, worker := s.ext.(extension.Worker)
	subscriber, supportsRecorded := s.ext.(extension.Subscriber)
	if supportsRecorded && req.Msg.GetSubscribeRecorded() && req.Msg.GetContract() == childcontract.Version && req.Msg.GetExtension() == s.name {
		s.subscribed.Do(func() { subscriber.Subscribe(extension.SubscribeRequest{Reader: s.recorded}) })
	}
	return connect.NewResponse(&childprocessv1alpha1.HandshakeResponse{Contract: childcontract.Version, Extension: s.name, SupportsJobs: worker, SupportsRecorded: supportsRecorded}), nil
}

func (s *service) Validate(ctx context.Context, req *connect.Request[childprocessv1alpha1.ValidateRequest]) (*connect.Response[childprocessv1alpha1.ValidateResponse], error) {
	h := struct{ extension.Handle }{s.handle(ctx, req.Msg.GetCallId())}
	err := s.ext.Validate(ctx, extension.ValidateRequest{Revision: req.Msg.GetRevision(), Handle: h})
	return connect.NewResponse(&childprocessv1alpha1.ValidateResponse{Failure: childcontract.EncodeFailure(err)}), nil
}

func (s *service) ReviewRecords(ctx context.Context, req *connect.Request[childprocessv1alpha1.ReviewRecordsRequest]) (*connect.Response[childprocessv1alpha1.ReviewRecordsResponse], error) {
	records := make([]extension.Record, len(req.Msg.GetRecords()))
	for i, r := range req.Msg.GetRecords() {
		records[i] = recordFromProto(r)
	}
	h := struct{ extension.RecordHandle }{s.handle(ctx, req.Msg.GetCallId())}
	err := s.ext.ReviewRecords(ctx, extension.ReviewRequest{Records: records, Handle: h})
	return connect.NewResponse(&childprocessv1alpha1.ReviewRecordsResponse{Failure: childcontract.EncodeFailure(err)}), nil
}

func (s *service) Open(ctx context.Context, req *connect.Request[childprocessv1alpha1.OpenRequest], stream *connect.ServerStream[childprocessv1alpha1.OpenResponse]) error {
	result, err := s.ext.Open(ctx, extension.OpenRequest{
		Revision: req.Msg.GetRevision(), HeadOnly: req.Msg.GetHeadOnly(), DerivedFromHeads: req.Msg.GetDerivedFromHeads(), AsItem: req.Msg.GetAsItem(),
		Handle: s.handle(ctx, req.Msg.GetCallId()),
	})
	if err != nil {
		return stream.Send(&childprocessv1alpha1.OpenResponse{Part: &childprocessv1alpha1.OpenResponse_Failure{Failure: childcontract.EncodeFailure(err)}})
	}
	if result.Stream != nil {
		closeStream := sync.OnceFunc(func() { _ = result.Stream.Close() })
		defer closeStream()
		// クライアントが切断したら, 読み取りの途中でも閉じる.
		defer context.AfterFunc(ctx, closeStream)()
	}
	if err := stream.Send(&childprocessv1alpha1.OpenResponse{Part: &childprocessv1alpha1.OpenResponse_Header{Header: &childprocessv1alpha1.OpenHeader{
		HasStream: result.Stream != nil, RevisionId: result.RevisionID, Etag: result.ETag,
		ContentType: result.ContentType, ContentSecurityPolicy: result.ContentSecurityPolicy,
	}}}); err != nil || result.Stream == nil || req.Msg.GetHeadOnly() {
		return err
	}
	buf := make([]byte, childcontract.ChunkSize)
	for {
		n, err := result.Stream.Read(buf)
		if n > 0 {
			if err := stream.Send(&childprocessv1alpha1.OpenResponse{Part: &childprocessv1alpha1.OpenResponse_Data{Data: buf[:n]}}); err != nil {
				return err
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}
