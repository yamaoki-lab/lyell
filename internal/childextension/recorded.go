package childextension

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	pb "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
)

type recordedSubscription struct {
	reader extension.RecordedReader
	stop   context.CancelFunc
	done   chan struct{}
	report chan struct{}
}

// Subscribe は, 記録があるまで子プロセスを起動せず, 購読を始める.
func (p *Proxy) Subscribe(req extension.SubscribeRequest) {
	if !p.cfg.SubscribeRecorded {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &recordedSubscription{reader: req.Reader, stop: cancel, done: make(chan struct{}), report: make(chan struct{}, 1)}
	p.recorded = s
	go func() {
		defer close(s.done)
		p.watchRecorded(ctx, s)
	}()
}

func (p *Proxy) watchRecorded(ctx context.Context, s *recordedSubscription) {
	for ctx.Err() == nil {
		progress, err := s.reader.Progress(ctx)
		if err == nil {
			var page []extension.Recorded
			page, err = s.reader.ReadAfter(ctx, progress.Processed)
			if err == nil {
				err = p.deliverRecorded(ctx, s, page[len(page)-1].Number)
			}
		}
		if errors.Is(err, extension.ErrReaderClosed) || ctx.Err() != nil {
			return
		}
		if err != nil {
			delay := p.cfg.RestartDelay
			if wait, ok := errors.AsType[restartWait](err); ok {
				delay = wait.Duration
			} else {
				p.cfg.Logger.WarnContext(ctx, "記録を子プロセスに届けられなかった", "extension", p.cfg.Name, "err", err)
			}
			select {
			case <-time.After(delay):
			case <-ctx.Done():
			}
		}
	}
}

// deliverRecorded は, 子プロセスが処理済みの番号を報告するまで, アイドル停止させない.
func (p *Proxy) deliverRecorded(ctx context.Context, s *recordedSubscription, through int64) error {
	c, _, end, err := p.begin(ctx, nil)
	if err != nil {
		return err
	}
	defer end()
	if !c.supportsRecorded {
		p.cfg.Logger.Warn("子プロセスが記録の購読に対応していない", "extension", p.cfg.Name)
		return extension.ErrReaderClosed
	}
	// 起動を待つ間に revision が削除されることがある. 残っていなければ, 報告を待ち続けずにアイドル停止を許す.
	backlog, ok := s.reader.(interface {
		HasRecordedAfter(context.Context, int64) (bool, error)
	})
	var recheck <-chan time.Time
	if ok && p.cfg.IdleTimeout > 0 {
		ticker := time.NewTicker(p.cfg.IdleTimeout)
		defer ticker.Stop()
		recheck = ticker.C
	}
	for {
		progress, err := s.reader.Progress(ctx)
		if err != nil {
			return err
		}
		if progress.Processed >= through {
			p.failures.Store(0)
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.disconnected:
			return restartWait{p.crashDelay(ctx, c)}
		case <-recheck:
			pending, err := backlog.HasRecordedAfter(ctx, progress.Processed)
			if err != nil || !pending {
				return err
			}
		case <-s.report:
		}
	}
}

func (s *recordedSubscription) Progress(ctx context.Context, _ *connect.Request[pb.ProgressRequest]) (*connect.Response[pb.ProgressResponse], error) {
	p, err := s.reader.Progress(ctx)
	return respond(&pb.ProgressResponse{Processed: p.Processed, Latest: p.Latest}, err)
}

func (s *recordedSubscription) ReadAfter(ctx context.Context, req *connect.Request[pb.ReadAfterRequest]) (*connect.Response[pb.ReadAfterResponse], error) {
	page, err := s.reader.ReadAfter(ctx, req.Msg.GetNumber())
	resp := &pb.ReadAfterResponse{Revisions: make([]*pb.RecordedRevision, 0, len(page))}
	for _, rev := range page {
		resp.Revisions = append(resp.Revisions, &pb.RecordedRevision{
			Number: rev.Number, ItemId: rev.ItemID, RevisionId: rev.RevisionID, ItemKind: rev.ItemKind, Extension: rev.Extension, MadeBy: rev.MadeBy,
		})
	}
	return respond(resp, err)
}

func (s *recordedSubscription) ReportProcessed(ctx context.Context, req *connect.Request[pb.ReportProcessedRequest]) (*connect.Response[pb.ReportProcessedResponse], error) {
	err := s.reader.ReportProcessed(ctx, req.Msg.GetNumber())
	if err == nil {
		select {
		case s.report <- struct{}{}:
		default:
		}
	}
	return respond(&pb.ReportProcessedResponse{}, err)
}
