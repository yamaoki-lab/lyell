package server

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/jobqueue"
)

func TestJobs_ReleasesLentFilesAndWorkDir(t *testing.T) {
	s := startJobServer(t, 1)
	var paths []string
	s.run = func(ctx context.Context, req extension.JobRequest) error {
		h := req.Handle
		sum, _, err := h.WriteBlob(ctx, strings.NewReader("job output"))
		if err != nil {
			return err
		}
		out, err := h.CreateItem(ctx, &apiv1alpha1.CreateItemRequest{
			Kind: apiv1alpha1.ItemKind_ITEM_KIND_ASSET, Content: &apiv1alpha1.RevisionContent{BlobSha256: sum},
		})
		if err != nil {
			return err
		}
		rev := out.GetRevision().GetId()
		if _, err := h.Read(ctx, revisionTarget(rev)); err != nil {
			return err
		}
		f, err := h.LendBlob(ctx, rev)
		if err != nil {
			return err
		}
		if data, err := io.ReadAll(f.File); err != nil || string(data) != "job output" {
			t.Errorf("貸し出した中身 = %q, %v, want job output", data, err)
		}
		work, err := h.WorkDir()
		if err != nil {
			return err
		}
		paths = []string{f.Path, work}
		return os.WriteFile(filepath.Join(work, "out"), []byte("temporary"), 0o600)
	}
	key := []byte("lend")
	s.open(contentExtension, func(ctx context.Context, rev *apiv1alpha1.Revision, h extension.OpenHandle) string {
		if _, err := h.SubmitJob(ctx, extension.JobSpec{Key: key, RevisionID: rev.GetId()}); err != nil {
			t.Errorf("SubmitJob() error = %v", err)
		}
		return ""
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if j, err := s.jobs.Owner(contentExtension).Wait(ctx, key); err != nil || j.State != jobqueue.StateDone {
		t.Fatalf("Wait() = %+v, %v, want 完了", j, err)
	}
	for _, path := range paths {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("ジョブの終了後の %s の Stat() error = %v, want ErrNotExist", path, err)
		}
	}
}
