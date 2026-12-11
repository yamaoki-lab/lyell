package childextension

import (
	"context"
	"testing"
	"time"

	"github.com/yamaoki-lab/lyell/extension"
)

type recordedWithoutBacklog struct{ extension.RecordedReader }

func (recordedWithoutBacklog) Progress(context.Context) (extension.Progress, error) {
	return extension.Progress{Latest: 1}, nil
}

func (recordedWithoutBacklog) HasRecordedAfter(context.Context, int64) (bool, error) {
	return false, nil
}

type notificationProcess struct {
	Process
	stopped chan struct{}
}

func (p notificationProcess) Stop() { close(p.stopped) }

func TestDeliverRecorded_DeletedRevisionAllowsIdleStop(t *testing.T) {
	p := New(Config{IdleTimeout: time.Millisecond})
	proc := notificationProcess{stopped: make(chan struct{})}
	p.current = &child{process: proc, supportsRecorded: true, handles: &handles{calls: make(map[string]any)}}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := p.deliverRecorded(ctx, &recordedSubscription{reader: recordedWithoutBacklog{}}, 1); err != nil {
		t.Fatal(err)
	}
	select {
	case <-proc.stopped:
	case <-ctx.Done():
		t.Error("通知の revision が全て削除された後もアイドル停止できない")
	}
}
