package child

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	pb "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1/childprocessv1alpha1connect"
	"github.com/yamaoki-lab/lyell/internal/childcontract"
	"github.com/yamaoki-lab/lyell/internal/childextension"
)

// loanReader は, borrow が指定するとおりに貸し出す, Lyell 側のリーダ.
type loanReader struct {
	*memoryReader
	borrow func(context.Context) (extension.Borrowed, error)
}

func (r loanReader) Borrow(ctx context.Context, _ string) (extension.Borrowed, error) {
	return r.borrow(ctx)
}

// borrowPiped は, 子プロセスが受け取るリーダを返す.
func borrowPiped(t *testing.T, borrow func(context.Context) (extension.Borrowed, error)) extension.RecordedReader {
	t.Helper()
	reader := loanReader{newMemoryReader(extension.Recorded{Number: 1}), borrow}
	_, readers := subscribePiped(t, childextension.Config{IdleTimeout: 24 * time.Hour, StartTimeout: time.Minute}, reader)
	return <-readers
}

type lendingHandle struct {
	extension.OpenHandle
	path string
}

func (h lendingHandle) LendBlob(context.Context, string) (extension.LentFile, error) {
	return extension.LentFile{Path: h.path}, nil
}

func TestBorrow_LastsUntilReturn(t *testing.T) {
	path := filepath.Join(t.TempDir(), "input")
	if err := os.WriteFile(path, []byte("input"), 0o600); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		var returning, returned atomic.Bool
		child := borrowPiped(t, func(context.Context) (extension.Borrowed, error) {
			return extension.Borrowed{Revision: &apiv1alpha1.Revision{Id: "rev"}, Handle: lendingHandle{path: path}, Return: func() {
				returning.Store(true)
				time.Sleep(time.Second) // 後片付けに掛かる時間
				returned.Store(true)
			}}, nil
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		b, err := child.Borrow(ctx, "rev")
		if err != nil {
			t.Fatal(err)
		}
		lent, err := b.Handle.LendBlob(t.Context(), "rev")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = lent.File.Close() }()

		// 借りた後のキャンセルは, Lyell に届くのに十分な時間が経っても, 貸し出しにもファイルにも影響しない.
		cancel()
		time.Sleep(time.Minute)
		synctest.Wait()
		if data, err := io.ReadAll(lent.File); returning.Load() || err != nil || string(data) != "input" {
			t.Errorf("キャンセルの後: 返却されたか = %t, ファイル = %q, %v, want false, input", returning.Load(), data, err)
		}

		b.Return()
		if !returned.Load() {
			t.Error("Return が, Lyell の後片付けを待たずに戻った")
		}
		synctest.Wait()
		if _, err := lent.File.Read(make([]byte, 1)); !errors.Is(err, os.ErrClosed) {
			t.Errorf("返却後のファイルの Read = %v, want os.ErrClosed", err)
		}
		if _, err := b.Handle.LendBlob(t.Context(), "rev"); !errors.Is(err, extension.ErrHandleClosed) {
			t.Errorf("返却後の LendBlob = %v, want ErrHandleClosed", err)
		}
	})
}

func TestBorrow_CanceledWhileWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var ended atomic.Bool
		child := borrowPiped(t, func(ctx context.Context) (extension.Borrowed, error) {
			<-ctx.Done()
			ended.Store(true)
			return extension.Borrowed{}, ctx.Err()
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := child.Borrow(ctx, "rev")
			done <- err
		}()
		synctest.Wait()
		if len(done) != 0 || ended.Load() {
			t.Fatal("キャンセルの前に Borrow が終わった")
		}
		cancel()
		synctest.Wait()
		if len(done) != 1 || !ended.Load() {
			t.Fatalf("キャンセルの直後: Borrow が終わったか = %t, Lyell の側に届いたか = %t, want true, true", len(done) == 1, ended.Load())
		}
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("Borrow() error = %v, want context.Canceled", err)
		}
	})
}

// cannedResponse は, 決まった応答を返す Lyell. 最後のバイトを読ませる時に read を呼ぶ.
type cannedResponse struct {
	body   *bytes.Reader
	read   func()
	ctx    context.Context //nolint:containedctx // 呼び出しの後片付けが終わったかを確かめる.
	closed atomic.Bool
}

func (r *cannedResponse) RoundTrip(req *http.Request) (*http.Response, error) {
	r.ctx = req.Context()
	go func() { _, _ = io.Copy(io.Discard, req.Body) }()
	return &http.Response{StatusCode: http.StatusOK, ProtoMajor: 2, Header: http.Header{"Content-Type": {"application/connect+proto"}}, Body: r, Request: req}, nil
}

func (r *cannedResponse) Read(p []byte) (int, error) {
	n, err := r.body.Read(p)
	if r.body.Len() == 0 {
		r.read()
	}
	return n, err
}

func (r *cannedResponse) Close() error {
	r.closed.Store(true)
	return nil
}

// Borrow が失敗したら, ストリームを開いたまま残さない. 応答が届いたのと同時にキャンセルされた場合も, 使えないハンドルを返さずに失敗する.
func TestBorrow_FailureReleasesStream(t *testing.T) {
	lent, err := proto.Marshal(&pb.BorrowResponse{Revision: &apiv1alpha1.Revision{Id: "rev"}, CallId: "call"})
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name     string
		flag     byte // Connect のストリームの終わりなら 2
		body     []byte
		cancel   bool
		canceled bool
	}{
		{"応答と同時のキャンセル", 0, lent, true, true},
		{"Lyell のエラー", 2, []byte(`{"error":{"code":"unknown","message":"貸し出せない"}}`), false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			resp := &cannedResponse{body: bytes.NewReader(append([]byte{tt.flag, 0, 0, 0, byte(len(tt.body))}, tt.body...)), read: func() {
				if tt.cancel {
					cancel()
				}
			}}
			client := childprocessv1alpha1connect.NewRecordedReaderServiceClient(&http.Client{Transport: resp}, childcontract.BaseURL)
			_, err := recordedReader{client: client}.Borrow(ctx, "rev")
			if err == nil || errors.Is(err, context.Canceled) != tt.canceled {
				t.Errorf("Borrow() error = %v, want キャンセルか = %t のエラー", err, tt.canceled)
			}
			if resp.ctx.Err() == nil || !resp.closed.Load() {
				t.Errorf("失敗の後: ストリームの context = %v, 応答を閉じたか = %t, want 終了, true", resp.ctx.Err(), resp.closed.Load())
			}
		})
	}
}
