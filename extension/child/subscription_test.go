package child

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	pb "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/childcontract"
	"github.com/yamaoki-lab/lyell/internal/childextension"
)

func wantReport(t *testing.T, r extension.RecordedReader, number int64) {
	t.Helper()
	if err := r.ReportProcessed(t.Context(), number); err != nil {
		t.Fatalf("ReportProcessed(%d) error = %v, want nil", number, err)
	}
}

func (r *memoryReader) update(change func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	change()
	close(r.changed)
	r.changed = make(chan struct{})
}

func TestSubscription_KeepsChildUntilReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ext := pipedSubscriber{readers: make(chan extension.RecordedReader, 8)}
		stopped := make(chan struct{}, 64)
		cfg := childextension.Config{IdleTimeout: time.Minute, StartTimeout: time.Minute, Start: func(context.Context, func(string)) (childextension.Process, error) {
			return startPiped(ext, func() { stopped <- struct{}{} }), nil
		}}
		subscribePiped(t, cfg, newMemoryReader(extension.Recorded{Number: 1}, extension.Recorded{Number: 2}))
		child := <-ext.readers
		// 1 ページの途中までの報告では, まだ止めない.
		wantReport(t, child, 1)
		// 未処理の revision の再確認と重ならない時刻に報告する.
		time.Sleep(10*time.Minute + 30*time.Second)
		synctest.Wait()
		select {
		case <-stopped:
			t.Fatal("未報告の revision があるのに, アイドル停止した")
		default:
		}
		// アイドルの時間は, 次の再確認ではなく, 報告した時から数える.
		wantReport(t, child, 2)
		reported := time.Now()
		<-stopped
		if got := time.Since(reported); got != time.Minute {
			t.Errorf("報告からアイドル停止までの時間 = %v, want 1 分", got)
		}
	})
}

func TestSubscription_ReportResetsFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ext := pipedSubscriber{readers: make(chan extension.RecordedReader, 8)}
		processes := make(chan *pipedChild, 8)
		cfg := childextension.Config{IdleTimeout: 24 * time.Hour, StartTimeout: time.Minute, RestartDelay: time.Hour, Start: func(context.Context, func(string)) (childextension.Process, error) {
			p := startPiped(ext, func() {})
			processes <- p
			return p, nil
		}}
		reader := newMemoryReader(extension.Recorded{Number: 1})
		subscribePiped(t, cfg, reader)
		began := time.Now()
		<-ext.readers
		// 起動の失敗ではなくクラッシュになるように, Handshake が終わってから止める.
		synctest.Wait()
		(<-processes).Stop()
		child := <-ext.readers
		// Lyell が報告を待ち始めてから報告する.
		synctest.Wait()
		wantReport(t, child, 1)
		synctest.Wait()
		(<-processes).Stop()
		synctest.Wait()
		reader.update(func() { reader.list = append(reader.list, extension.Recorded{Number: 2}) })
		<-ext.readers
		if waited := time.Since(began); waited != 0 {
			t.Errorf("報告の後の最初のクラッシュから起動し直すまでの時間 = %v, want 0", waited)
		}
	})
}

func TestSubscription_UnsupportedChild(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var log bytes.Buffer
		starts, stops := 0, 0
		cfg := childextension.Config{
			IdleTimeout: time.Minute, StartTimeout: time.Minute, RestartDelay: time.Minute, Logger: slog.New(slog.NewTextHandler(&log, nil)),
			Start: func(context.Context, func(string)) (childextension.Process, error) {
				if starts++; starts > 1 {
					return nil, errors.New("起動し直した")
				}
				return startPiped(struct{ extension.Extension }{}, func() { stops++ }), nil
			},
		}
		reader := newMemoryReader(extension.Recorded{Number: 1})
		subscribePiped(t, cfg, reader)
		time.Sleep(time.Hour)
		synctest.Wait()
		if starts != 1 || stops != 1 || reader.reads != 1 || !strings.Contains(log.String(), "子プロセスが記録の購読に対応していない") {
			t.Errorf("起動 %d 回, 停止 %d 回, 読み直し %d 回, log = %s, want 1, 1, 1 と購読に対応していない警告", starts, stops, reader.reads, log.String())
		}
	})
}

func TestHandshake_SubscribesWhenRequested(t *testing.T) {
	for _, tt := range []struct {
		name string
		req  *pb.HandshakeRequest
		want int
	}{
		{"要求された", &pb.HandshakeRequest{Contract: childcontract.Version, Extension: pipedName, SubscribeRecorded: true}, 1},
		{"要求されていない", &pb.HandshakeRequest{Contract: childcontract.Version, Extension: pipedName}, 0},
		{"契約の番号が違う", &pb.HandshakeRequest{Contract: childcontract.Version + 1, Extension: pipedName, SubscribeRecorded: true}, 0},
		{"名前が違う", &pb.HandshakeRequest{Contract: childcontract.Version, Extension: "other", SubscribeRecorded: true}, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ext := pipedSubscriber{readers: make(chan extension.RecordedReader, 1)}
			resp, err := (&service{name: pipedName, ext: ext}).Handshake(t.Context(), connect.NewRequest(tt.req))
			if err != nil || !resp.Msg.GetSupportsRecorded() || len(ext.readers) != tt.want {
				t.Errorf("Handshake() = %v, %v, Subscribe の回数 = %d, want 購読に対応, %d", resp, err, len(ext.readers), tt.want)
			}
		})
	}
}

func TestSubscription_PassesFields(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		want := []extension.Recorded{
			{Number: 3, ItemID: "box", RevisionID: "box-1", ItemKind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: "test.box"},
			{Number: 5, ItemID: "output", RevisionID: "output-1", ItemKind: apiv1alpha1.ItemKind_ITEM_KIND_ASSET, MadeBy: "test.maker"},
		}
		_, readers := subscribePiped(t, childextension.Config{IdleTimeout: time.Minute, StartTimeout: time.Minute}, newMemoryReader(want...))
		child := <-readers
		if got, err := child.ReadAfter(t.Context(), 0); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("ReadAfter() = %+v, %v, want %+v", got, err, want)
		}
		wantReport(t, child, 3)
		if got, err := child.Progress(t.Context()); err != nil || got != (extension.Progress{Processed: 3, Latest: 5}) {
			t.Errorf("Progress() = %+v, %v, want 3, 5", got, err)
		}
	})
}

func TestSubscription_ReaderClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := newMemoryReader(extension.Recorded{Number: 1})
		_, readers := subscribePiped(t, childextension.Config{IdleTimeout: 24 * time.Hour, StartTimeout: time.Minute, RestartDelay: time.Minute}, reader)
		child := <-readers
		wantReport(t, child, 1)
		waiting := make(chan error, 1)
		go func() {
			_, err := child.ReadAfter(t.Context(), 1)
			waiting <- err
		}()
		synctest.Wait()
		reader.update(func() { reader.closed = true })
		_, readErr := child.ReadAfter(t.Context(), 0)
		_, progressErr := child.Progress(t.Context())
		for call, err := range map[string]error{
			"待っている ReadAfter": <-waiting, "ReadAfter": readErr, "Progress": progressErr, "ReportProcessed": child.ReportProcessed(t.Context(), 1),
		} {
			if !errors.Is(err, extension.ErrReaderClosed) {
				t.Errorf("閉じた後の %s の error = %v, want ErrReaderClosed", call, err)
			}
		}
		// Lyell の側も, 閉じたリーダを読み直さない.
		synctest.Wait()
		before := reader.reads
		time.Sleep(time.Hour)
		synctest.Wait()
		if reader.reads != before {
			t.Errorf("閉じた後の 1 時間に, リーダを %d 回読み直した", reader.reads-before)
		}
	})
}

// slowReader は, ctx が終わった後, 少し経ってから ReadAfter を終える.
type slowReader struct {
	*memoryReader
	finished bool
}

func (r *slowReader) ReadAfter(ctx context.Context, _ int64) ([]extension.Recorded, error) {
	<-ctx.Done()
	time.Sleep(time.Second)
	r.finished = true
	return nil, ctx.Err()
}

func TestSubscription_CloseWaitsForReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := &slowReader{memoryReader: newMemoryReader()}
		proxy, _ := subscribePiped(t, childextension.Config{}, reader)
		synctest.Wait()
		closed := make(chan struct{})
		go func() {
			defer close(closed)
			_ = proxy.Close()
		}()
		select {
		case <-closed:
		case <-time.After(time.Minute):
			t.Fatal("Close が購読を止めない")
		}
		if !reader.finished {
			t.Error("Close が, 購読の終了を待たずに戻った")
		}
	})
}

func TestSubscription_CloseCancelsStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		cfg := childextension.Config{StartTimeout: time.Minute, Start: func(ctx context.Context, _ func(string)) (childextension.Process, error) {
			close(entered)
			<-ctx.Done()
			return nil, ctx.Err()
		}}
		proxy, _ := subscribePiped(t, cfg, newMemoryReader(extension.Recorded{Number: 1}))
		<-entered
		began := time.Now()
		if err := proxy.Close(); err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(began); elapsed != 0 {
			t.Errorf("購読のための起動中の Close の経過時間 = %v, want 0", elapsed)
		}
	})
}
