// Package childextension は, 子プロセスで動く拡張機能を, Lyell のプロセスの中の拡張機能と同じように見せる.
package childextension

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	childprocessv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1/childprocessv1alpha1connect"
	"github.com/yamaoki-lab/lyell/internal/childcontract"
	"github.com/yamaoki-lab/lyell/internal/childproc"
)

// Process は, 起動した子プロセス.
type Process interface {
	// Conns は, Lyell がサーバになる接続と, クライアントになる接続を返す.
	Conns() (serve, call net.Conn)
	// Stop は, 子プロセスを孫プロセスごと止め, 終わるまで待つ. 何度呼んでもよい.
	Stop()
}

// Config は, New に渡す設定.
type Config struct {
	// Name は, 拡張機能の名前.
	Name string
	// Start は, 子プロセスを起動する. output は, 子プロセスの出力の 1 行ごとに呼ぶ.
	Start func(ctx context.Context, output func(line string)) (Process, error)
	// StartTimeout は, Start を呼んでから Handshake が終わるまでの上限.
	StartTimeout time.Duration
	// 子プロセスが PingInterval の間何も送らなければ ping を送り, PingTimeout 以内に応答が無ければ止める.
	PingInterval, PingTimeout time.Duration
	// IdleTimeout は, 使われない子プロセスを止めるまでの時間.
	IdleTimeout time.Duration
	// RestartDelay は, 2 回続けて失敗した後, 次に起動するまでの時間. 失敗するたびに倍にし, 上限は無い.
	RestartDelay time.Duration
	Logger       *slog.Logger
	// SubscribeRecorded は, revision の記録を待って子プロセスを起動するか.
	SubscribeRecorded bool
}

// Proxy は, 子プロセスで動く拡張機能. 子プロセスは, 最初に必要になった時に起動する.
type Proxy struct {
	cfg Config
	// shutdown は, Close が turn や購読の終了を待つ前に, 進行中の起動を中断する.
	shutdown context.Context
	stop     context.CancelFunc
	// turn は, 子プロセスの起動を 1 つずつにし, current と retryAt を守る. 待機中に context の終了を検知できるよう, channel にする.
	turn    chan struct{}
	current *child
	retryAt time.Time // 次に起動してよい時刻

	recorded *recordedSubscription
	failures atomic.Int32 // 続けて失敗した回数
}

// child は, Handshake の済んだ子プロセス.
type child struct {
	process          Process
	client           childprocessv1alpha1connect.ExtensionServiceClient
	worker           childprocessv1alpha1connect.WorkerServiceClient
	handles          *handles
	supportsRecorded bool
	disconnected     chan struct{}
	broken           atomic.Bool // 接続が切れた

	mu        sync.Mutex
	active    int         // 進行中の呼び出しと, 開いたままのストリームの数
	idleSince time.Time   // active が最後に 0 になった時刻
	idle      *time.Timer // active が 0 になってから IdleTimeout 後に stopIdle を呼ぶ. 子プロセスごとに 1 つを使い回す.
}

// New は, 子プロセスを起動せずに Proxy を返す.
func New(cfg Config) *Proxy {
	shutdown, stop := context.WithCancel(context.Background())
	return &Proxy{cfg: cfg, shutdown: shutdown, stop: stop, turn: make(chan struct{}, 1)}
}

// Close は, 子プロセスを止め, 以後は起動しない.
func (p *Proxy) Close() error {
	p.stop()
	if p.recorded != nil {
		p.recorded.stop()
		<-p.recorded.done
	}
	p.turn <- struct{}{}
	defer func() { <-p.turn }()
	if p.current != nil {
		p.current.process.Stop()
	}
	return nil
}

func (p *Proxy) start(ctx context.Context) (*child, error) {
	// 起動を待つ他の呼び出し元のため, この呼び出しがキャンセルされても起動は続ける.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.cfg.StartTimeout)
	defer cancel()
	stop := context.AfterFunc(p.shutdown, cancel)
	defer stop()

	process, err := p.cfg.Start(ctx, func(line string) {
		p.cfg.Logger.Info("拡張機能の子プロセスの出力", "extension", p.cfg.Name, "line", line)
	})
	if err != nil {
		return nil, fmt.Errorf("子プロセスを起動できません: %w", err)
	}
	// 中断した後に起動が終わった子プロセスは, 誰も使わない.
	if err := ctx.Err(); err != nil {
		process.Stop()
		return nil, fmt.Errorf("子プロセスの起動を中断しました: %w", err)
	}
	serve, call := process.Conns()
	c := &child{process: process, disconnected: make(chan struct{}), handles: &handles{calls: make(map[string]any)}}
	// 接続の切れた子プロセスは使えないので止め, 次の呼び出しで起動し直す.
	watched := &watchedConn{Conn: call, closed: sync.OnceFunc(func() {
		c.lost()
		go process.Stop()
	})}
	// ping の時間切れでは, HTTP/2 が接続を閉じる前に呼び出し元が戻り得る.
	client := childproc.NewClient(watched, p.cfg.PingInterval, p.cfg.PingTimeout, func() { c.broken.Store(true) })
	c.client = childprocessv1alpha1connect.NewExtensionServiceClient(client, childcontract.BaseURL)
	c.worker = childprocessv1alpha1connect.NewWorkerServiceClient(client, childcontract.BaseURL)
	mux := http.NewServeMux()
	mux.Handle(childprocessv1alpha1connect.NewHandleServiceHandler(c.handles))
	if p.recorded != nil {
		mux.Handle(childprocessv1alpha1connect.NewRecordedReaderServiceHandler(recordedService{p.recorded, c.handles}))
	}
	go childproc.ServeHTTP(serve, mux)

	resp, err := c.client.Handshake(ctx, connect.NewRequest(&childprocessv1alpha1.HandshakeRequest{Contract: childcontract.Version, Extension: p.cfg.Name, SubscribeRecorded: p.recorded != nil}))
	if err == nil {
		err = ctx.Err()
	}
	if err == nil && (resp.Msg.GetContract() != childcontract.Version || resp.Msg.GetExtension() != p.cfg.Name) {
		err = fmt.Errorf("契約の番号 %d と名前 %q が, %d と %q に一致しません", resp.Msg.GetContract(), resp.Msg.GetExtension(), childcontract.Version, p.cfg.Name)
	}
	if err != nil {
		process.Stop()
		return nil, fmt.Errorf("子プロセスとの最初のやり取りに失敗しました: %w", err)
	}
	c.handles.worker.Store(resp.Msg.GetSupportsJobs())
	c.supportsRecorded = resp.Msg.GetSupportsRecorded()
	return c, nil
}

// notResponding は, 子プロセスの失敗を記録し, API の呼び出し側に返すエラーにする.
func (p *Proxy) notResponding(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	p.cfg.Logger.ErrorContext(ctx, "拡張機能の子プロセスが応答しない", "extension", p.cfg.Name, "err", err)
	return &extension.UnavailableError{Reason: extension.NotResponding, Message: fmt.Sprintf("拡張機能 %q が応答しません", p.cfg.Name)}
}

// watchedConn は, 子プロセスが終わったか, ping への応答が無くて HTTP のクライアントが接続を閉じたことを知らせる.
type watchedConn struct {
	net.Conn
	closed func()
}

// Read は, 進行中の呼び出しが失敗する前に, 接続が切れたことを知らせる.
func (c *watchedConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if err != nil {
		c.closed()
	}
	return n, err
}

func (c *watchedConn) Close() error {
	defer c.closed()
	return c.Conn.Close()
}

// Validate は, extension.Extension を実装する.
func (p *Proxy) Validate(ctx context.Context, req extension.ValidateRequest) error {
	c, id, end, err := p.begin(ctx, req.Handle)
	if err != nil {
		return p.notResponding(ctx, err)
	}
	defer end()
	resp, err := c.client.Validate(ctx, connect.NewRequest(&childprocessv1alpha1.ValidateRequest{CallId: id, Revision: req.Revision}))
	if err != nil {
		return p.notResponding(ctx, err)
	}
	p.failures.Store(0)
	return childcontract.DecodeFailure(resp.Msg.GetFailure())
}

// ReviewRecords は, extension.Extension を実装する.
func (p *Proxy) ReviewRecords(ctx context.Context, req extension.ReviewRequest) error {
	c, id, end, err := p.begin(ctx, req.Handle)
	if err != nil {
		return p.notResponding(ctx, err)
	}
	defer end()
	records := make([]*childprocessv1alpha1.Record, len(req.Records))
	for i, r := range req.Records {
		records[i] = recordToProto(r)
	}
	resp, err := c.client.ReviewRecords(ctx, connect.NewRequest(&childprocessv1alpha1.ReviewRecordsRequest{CallId: id, Records: records}))
	if err != nil {
		return p.notResponding(ctx, err)
	}
	p.failures.Store(0)
	return childcontract.DecodeFailure(resp.Msg.GetFailure())
}

// Open は, extension.Extension を実装する.
func (p *Proxy) Open(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
	c, id, end, err := p.begin(ctx, req.Handle)
	if err != nil {
		return extension.OpenResult{}, p.notResponding(ctx, err)
	}
	streamCtx, cancel := context.WithCancel(ctx)
	s := &openStream{finish: sync.OnceFunc(func() { cancel(); end() })}
	stream, err := c.client.Open(streamCtx, connect.NewRequest(&childprocessv1alpha1.OpenRequest{
		CallId: id, Revision: req.Revision, HeadOnly: req.HeadOnly, DerivedFromHeads: req.DerivedFromHeads, AsItem: req.AsItem,
	}))
	if err != nil {
		s.finish()
		return extension.OpenResult{}, p.notResponding(ctx, err)
	}
	s.stream = stream
	if !stream.Receive() {
		err := stream.Err()
		s.finish()
		return extension.OpenResult{}, p.notResponding(ctx, errors.Join(errors.New("応答がありません"), err))
	}
	p.failures.Store(0)
	header := stream.Msg().GetHeader()
	if header == nil {
		defer s.finish()
		if err := childcontract.DecodeFailure(stream.Msg().GetFailure()); err != nil {
			return extension.OpenResult{}, err
		}
		return extension.OpenResult{}, errors.New("子プロセスの応答に header も failure もありません")
	}
	result := extension.OpenResult{
		RevisionID: header.GetRevisionId(), ETag: header.GetEtag(), ContentType: header.GetContentType(), ContentSecurityPolicy: header.ContentSecurityPolicy,
	}
	if header.GetHasStream() {
		result.Stream = s
	} else {
		s.finish()
	}
	return result, nil
}

// openStream は, 子プロセスが返す中身のバイト列. Close は, 待っている Read を終わらせる.
type openStream struct {
	stream *connect.ServerStreamForClient[childprocessv1alpha1.OpenResponse]
	finish func()
	rest   []byte
}

func (s *openStream) Read(b []byte) (int, error) {
	for len(s.rest) == 0 {
		if !s.stream.Receive() {
			if err := s.stream.Err(); err != nil {
				return 0, err
			}
			return 0, io.EOF
		}
		s.rest = s.stream.Msg().GetData()
	}
	n := copy(b, s.rest)
	s.rest = s.rest[n:]
	return n, nil
}

func (s *openStream) Close() error {
	s.finish()
	return nil
}
