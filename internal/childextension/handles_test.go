package childextension

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	pb "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1/childprocessv1alpha1connect"
	"github.com/yamaoki-lab/lyell/internal/childcontract"
)

type uploadSink struct{ extension.OpenHandle }

func (uploadSink) WriteBlob(_ context.Context, r io.Reader) (string, int64, error) {
	b, err := io.ReadAll(r)
	return string(b), int64(len(b)), err
}

func TestWriteBlobFirstRequest(t *testing.T) {
	h := &handles{calls: map[string]any{"upload": uploadSink{}}}
	_, handler := childprocessv1alpha1connect.NewHandleServiceHandler(h)
	server := httptest.NewServer(handler)
	defer server.Close()
	client := childprocessv1alpha1connect.NewHandleServiceClient(server.Client(), server.URL)
	id, end := h.lend(struct{ extension.Handle }{})
	defer end()
	denied := client.WriteBlob(t.Context())
	if err := denied.Send(&pb.WriteBlobRequest{CallId: id}); err != nil {
		t.Fatal(err)
	}
	if _, err := denied.CloseAndReceive(); !errors.Is(childcontract.DecodeError(err), extension.ErrOutOfScope) {
		t.Fatalf("読み取り専用の WriteBlob = %v", err)
	}
	stream := client.WriteBlob(t.Context())
	for _, part := range []*pb.WriteBlobRequest{{CallId: "upload", Data: []byte("first")}, {Data: []byte("second")}} {
		if err := stream.Send(part); err != nil {
			t.Fatal(err)
		}
	}
	resp, err := stream.CloseAndReceive()
	if err != nil {
		t.Fatal(err)
	}
	if got := resp.Msg.GetSha256(); got != "firstsecond" {
		t.Errorf("受け取ったデータ = %q, want firstsecond", got)
	}
}

type streamService struct {
	childprocessv1alpha1connect.UnimplementedExtensionServiceHandler
	handles *handles
	read    chan struct{}
}

func (s streamService) Open(ctx context.Context, req *connect.Request[pb.OpenRequest], stream *connect.ServerStream[pb.OpenResponse]) error {
	if err := stream.Send(&pb.OpenResponse{Part: &pb.OpenResponse_Header{Header: &pb.OpenHeader{HasStream: true}}}); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.read:
	}
	h, err := handleOf[extension.OpenHandle](s.handles, req.Msg.GetCallId())
	if err != nil {
		return err
	}
	if _, _, err := h.WriteBlob(ctx, http.NoBody); err != nil {
		return err
	}
	return stream.Send(&pb.OpenResponse{Part: &pb.OpenResponse_Data{Data: []byte("ok")}})
}

func TestOpenHandleLifetime(t *testing.T) {
	h := &handles{calls: make(map[string]any)}
	read := make(chan struct{})
	_, handler := childprocessv1alpha1connect.NewExtensionServiceHandler(streamService{handles: h, read: read})
	server := httptest.NewServer(handler)
	defer server.Close()
	p := New(Config{IdleTimeout: time.Hour})
	p.current = &child{handles: h, client: childprocessv1alpha1connect.NewExtensionServiceClient(server.Client(), server.URL)}
	result, err := p.Open(t.Context(), extension.OpenRequest{Handle: uploadSink{}})
	if err != nil {
		t.Fatal(err)
	}
	close(read)
	data, err := io.ReadAll(result.Stream)
	if err != nil || string(data) != "ok" {
		t.Errorf("Read = %q, %v", data, err)
	}
	if err := result.Stream.Close(); err != nil {
		t.Fatal(err)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.calls) != 0 {
		t.Errorf("Close 後に %d 件の貸し出しが残った", len(h.calls))
	}
}
