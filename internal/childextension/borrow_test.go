package childextension

import (
	"context"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	pb "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1/childprocessv1alpha1connect"
	"github.com/yamaoki-lab/lyell/internal/childcontract"
	"github.com/yamaoki-lab/lyell/internal/childproc"
)

type lendingReader struct {
	extension.RecordedReader
	ready    <-chan struct{} // 閉じるまで, 貸し出しを待たせる
	returned atomic.Int32
}

func (r *lendingReader) Borrow(context.Context, string) (extension.Borrowed, error) {
	<-r.ready
	return extension.Borrowed{Return: func() { r.returned.Add(1) }}, nil
}

// serveBorrow は, reader の revision を貸し出すサービスに, 子プロセスと同じ接続でつなぐ.
func serveBorrow(t *testing.T, reader extension.RecordedReader) (childprocessv1alpha1connect.RecordedReaderServiceClient, *handles) {
	t.Helper()
	h := &handles{calls: make(map[string]any)}
	server, client := net.Pipe()
	t.Cleanup(func() { _ = server.Close(); _ = client.Close() })
	mux := http.NewServeMux()
	mux.Handle(childprocessv1alpha1connect.NewRecordedReaderServiceHandler(recordedService{&recordedSubscription{reader: reader}, h}))
	go childproc.ServeHTTP(server, mux)
	return childprocessv1alpha1connect.NewRecordedReaderServiceClient(childproc.NewClient(client, 0, 0, nil), childcontract.BaseURL), h
}

func wantReturned(t *testing.T, reader *lendingReader, h *handles) {
	t.Helper()
	synctest.Wait()
	h.mu.Lock()
	defer h.mu.Unlock()
	if n := reader.returned.Load(); n != 1 || len(h.calls) != 0 {
		t.Errorf("返却 %d 回, 残っているハンドル %d 個, want 1, 0", n, len(h.calls))
	}
}

func TestBorrow_RejectsSecondRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ready := make(chan struct{})
		close(ready)
		reader := &lendingReader{ready: ready}
		client, h := serveBorrow(t, reader)
		stream := client.Borrow(t.Context())
		if err := stream.Send(&pb.BorrowRequest{RevisionId: "a"}); err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Receive(); err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(&pb.BorrowRequest{RevisionId: "b"}); err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Receive(); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("2 件目の要求の error = %v, want InvalidArgument", err)
		}
		wantReturned(t, reader, h)
	})
}

// 貸し出しを待つ間に子プロセスが要求を取り消すと, 応答は届かない. 借りたものは返却する.
func TestBorrow_ReturnsWhenResponseIsLost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ready := make(chan struct{})
		reader := &lendingReader{ready: ready}
		client, h := serveBorrow(t, reader)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stream := client.Borrow(ctx)
		if err := stream.Send(&pb.BorrowRequest{RevisionId: "a"}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		cancel()
		synctest.Wait()
		close(ready)
		wantReturned(t, reader, h)
	})
}
