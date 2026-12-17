package server

import (
	"bytes"
	"context"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/jobqueue"
)

func TestJobs_CloseKeepsStoreOpenUntilJobsFinish(t *testing.T) {
	s := startJobServer(t, 1)
	unlock := s.unlock
	s.unlock = func() error {
		if _, err := s.items.RecordedAfter(context.Background(), 0, 1); err == nil {
			t.Error("Close() が DB を閉じる前にロックを外した")
		}
		return unlock()
	}
	started := make(chan struct{})
	s.run = func(ctx context.Context, req extension.JobRequest) error {
		close(started)
		<-ctx.Done()
		_, err := req.Handle.Read(context.WithoutCancel(ctx), revisionTarget(req.RevisionID))
		if err != nil {
			t.Errorf("キャンセル後の Read() error = %v, want nil", err)
		}
		// Close がジョブを待っている間は, 他の Server を開けない.
		wantInUse(t, lockTestConfig(filepath.Dir(s.db)))
		return ctx.Err()
	}
	s.open(contentExtension, func(ctx context.Context, rev *apiv1alpha1.Revision, h extension.OpenHandle) string {
		if _, err := h.SubmitJob(ctx, extension.JobSpec{Key: []byte("running"), RevisionID: rev.GetId()}); err != nil {
			t.Errorf("SubmitJob() error = %v", err)
		}
		return ""
	})
	select {
	case <-started:
	case <-time.After(20 * time.Second):
		t.Fatal("ジョブが始まらない")
	}
	if err := s.Close(); err != nil {
		t.Errorf("Close() error = %v", err)
	}
}

func TestJobs_LogsPanicThroughConfigLogger(t *testing.T) {
	var log bytes.Buffer
	dir := t.TempDir()
	s, err := Open(t.Context(), Config{
		DBPath: filepath.Join(dir, "lyell.db"), BlobDir: filepath.Join(dir, "blobs"),
		Logger: slog.New(slog.NewTextHandler(&log, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	o := s.jobs.Owner(contentExtension)
	key := []byte("panic")
	if _, _, err := o.Submit(jobqueue.Spec{Key: key, Run: func(context.Context, func(float64, string)) error {
		panic("test job panic")
	}}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if j, err := o.Wait(ctx, key); err != nil || j.State != jobqueue.StateFailed {
		t.Fatalf("Wait() = %+v, %v, want 失敗", j, err)
	}
	if got := log.String(); !strings.Contains(got, "level=ERROR") || !strings.Contains(got, "test job panic") {
		t.Errorf("パニックのログ = %q", got)
	}
}
