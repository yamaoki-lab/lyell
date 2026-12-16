package child

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sync"
	"testing"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1/childprocessv1alpha1connect"
	"github.com/yamaoki-lab/lyell/internal/childcontract"
	"github.com/yamaoki-lab/lyell/internal/childextension"
	"github.com/yamaoki-lab/lyell/internal/childproc"
)

const pipedName = "test.piped"

// pipedChild は, このプロセスの中で動かす子プロセス. Lyell とは net.Pipe でつなぐので, synctest の中で使える.
type pipedChild struct {
	serve, call net.Conn // Lyell 側の接続端
	stop        func()
}

func (c *pipedChild) Conns() (net.Conn, net.Conn) { return c.serve, c.call }
func (c *pipedChild) Stop()                       { c.stop() }

// startPiped は, Serve と同じ組み合わせで ext を動かす. stopped は, 止めた時に 1 回だけ呼ばれる.
func startPiped(ext extension.Extension, stopped func()) *pipedChild {
	serve, toLyell := net.Pipe()
	call, fromLyell := net.Pipe()
	client := childproc.NewClient(toLyell, 0, 0, nil)
	handles := childprocessv1alpha1connect.NewHandleServiceClient(client, childcontract.BaseURL)
	mux := http.NewServeMux()
	mux.Handle(childprocessv1alpha1connect.NewExtensionServiceHandler(&service{
		name: pipedName, ext: ext, handles: handles,
		recorded: recordedReader{handles: handles, client: childprocessv1alpha1connect.NewRecordedReaderServiceClient(client, childcontract.BaseURL)},
	}))
	go childproc.ServeHTTP(fromLyell, mux)
	return &pipedChild{serve: serve, call: call, stop: sync.OnceFunc(func() {
		for _, conn := range []net.Conn{serve, toLyell, call, fromLyell} {
			_ = conn.Close()
		}
		stopped()
	})}
}

// pipedSubscriber は, 子プロセスの中で受け取ったリーダを, テストに渡す拡張機能.
type pipedSubscriber struct {
	extension.Extension
	readers chan extension.RecordedReader
}

func (s pipedSubscriber) Subscribe(req extension.SubscribeRequest) { s.readers <- req.Reader }

// subscribePiped は, reader を購読する Proxy と, 子プロセスが受け取るリーダを返す. synctest の中で呼ぶ.
func subscribePiped(t *testing.T, cfg childextension.Config, reader extension.RecordedReader) (*childextension.Proxy, <-chan extension.RecordedReader) {
	t.Helper()
	ext := pipedSubscriber{readers: make(chan extension.RecordedReader, 8)}
	if cfg.Start == nil {
		cfg.Start = func(context.Context, func(string)) (childextension.Process, error) {
			return startPiped(ext, func() {}), nil
		}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	cfg.Name, cfg.SubscribeRecorded = pipedName, true
	proxy := childextension.New(cfg)
	t.Cleanup(func() { _ = proxy.Close() })
	proxy.Subscribe(extension.SubscribeRequest{Reader: reader})
	return proxy, ext.readers
}

// memoryReader は, メモリの中の記録を返す, Lyell の側のリーダ.
type memoryReader struct {
	extension.RecordedReader

	mu        sync.Mutex
	list      []extension.Recorded
	processed int64
	closed    bool
	changed   chan struct{} // list か closed が変わると閉じ, 新しいものに替える
	reads     int           // Progress を呼んだ回数
}

func newMemoryReader(list ...extension.Recorded) *memoryReader {
	return &memoryReader{list: list, changed: make(chan struct{})}
}

func (r *memoryReader) err() error {
	if r.closed {
		return extension.ErrReaderClosed
	}
	return nil
}

func (r *memoryReader) after(number int64) []extension.Recorded {
	i := slices.IndexFunc(r.list, func(rev extension.Recorded) bool { return rev.Number > number })
	if i < 0 {
		return nil
	}
	return slices.Clone(r.list[i:])
}

func (r *memoryReader) Progress(context.Context) (extension.Progress, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.reads++; r.reads > 1000 {
		r.closed = true // 待たずに読み直し続ける誤りがあっても, テストを終わらせる.
	}
	p := extension.Progress{Processed: r.processed}
	if len(r.list) > 0 {
		p.Latest = r.list[len(r.list)-1].Number
	}
	return p, r.err()
}

func (r *memoryReader) HasRecordedAfter(_ context.Context, number int64) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.after(number)) > 0, r.err()
}

func (r *memoryReader) ReadAfter(ctx context.Context, number int64) ([]extension.Recorded, error) {
	for {
		r.mu.Lock()
		page, err, changed := r.after(number), r.err(), r.changed
		r.mu.Unlock()
		if err != nil || len(page) > 0 {
			return page, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (r *memoryReader) ReportProcessed(_ context.Context, number int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.err(); err != nil {
		return err
	}
	r.processed = number
	return nil
}
