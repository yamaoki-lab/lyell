package rendition_test

import (
	"context"
	"errors"
	"testing"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/extension/rendition"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
)

func register(t *testing.T, app rendition.App) extension.Extension {
	t.Helper()
	reg, err := rendition.New(app)
	if err != nil {
		t.Fatal(err)
	}
	return reg.Extension
}

func TestValidate_DelegatesToApp(t *testing.T) {
	rejected := errors.New("ボックスが不正")
	rev := &apiv1alpha1.Revision{ItemId: "box"}
	ext := register(t, rendition.App{
		Name: name, Key: joinKey, Make: makeJoined,
		Validate: func(_ context.Context, req extension.ValidateRequest) error {
			if req.Revision.GetItemId() != rev.GetItemId() {
				t.Errorf("Validate の入力 = %v, want %v", req.Revision, rev)
			}
			return rejected
		},
	})
	if err := ext.Validate(t.Context(), extension.ValidateRequest{Revision: rev}); !errors.Is(err, rejected) {
		t.Errorf("Validate() error = %v, want %v", err, rejected)
	}
}

// outputHandle は, 記録が指す出力だけがこのマシンに無い場合を作る.
type outputHandle struct {
	extension.OpenHandle
	box    *apiv1alpha1.Revision
	spec   extension.JobSpec
	output string
}

func (h *outputHandle) Record(context.Context, []byte) (extension.Record, error) {
	return extension.Record{RevisionID: "missing"}, nil
}

func (h *outputHandle) Read(_ context.Context, target *apiv1alpha1.LinkTarget) (*apiv1alpha1.Revision, error) {
	if target.GetRevisionId() == h.box.GetId() {
		return h.box, nil
	}
	return nil, extension.ErrNotOnMachine
}

func (h *outputHandle) Job([]byte) (extension.Job, error) {
	return extension.Job{}, extension.ErrNoJob
}

func (h *outputHandle) SubmitJob(_ context.Context, spec extension.JobSpec) (extension.Job, error) {
	h.spec = spec
	return extension.Job{}, context.Canceled
}

func (h *outputHandle) SetRecord(_ context.Context, _ []byte, output string) error {
	h.output = output
	return nil
}

func TestOpen_SubmitsForMissingOutput(t *testing.T) {
	ext := register(t, rendition.App{Name: name, Key: joinKey, Make: makeJoined, Cores: 3})
	h := &outputHandle{box: &apiv1alpha1.Revision{Id: "rev", ItemId: "box", Content: &apiv1alpha1.RevisionContent{Name: "sample"}}}
	_, err := ext.Open(t.Context(), extension.OpenRequest{Revision: h.box, Handle: h})
	if !errors.Is(err, context.Canceled) || h.spec.Nice != extension.JobAwaited || h.spec.Cores != 3 || h.spec.Text != "sample" {
		t.Errorf("投入したジョブ = %+v, Open() error = %v, want JobAwaited, 3, sample, context.Canceled", h.spec, err)
	}
}

func TestRunJob_ForwardsJobSettings(t *testing.T) {
	ext := register(t, rendition.App{
		Name: name, Key: joinKey,
		Make: func(_ context.Context, req rendition.MakeRequest) (string, error) {
			if req.OSNice != 7 || req.Report == nil {
				t.Errorf("OSNice = %d, Report の有無 = %t, want 7, true", req.OSNice, req.Report != nil)
			} else {
				req.Report(0.5, "途中")
			}
			return "new", nil
		},
	})
	h := &outputHandle{box: &apiv1alpha1.Revision{Id: "rev", ItemId: "box"}}
	var reported bool
	err := ext.(extension.Worker).RunJob(t.Context(), extension.JobRequest{
		Handle: h, RevisionID: "rev", Key: []byte("box"), OSNice: 7,
		Report: func(progress float64, text string) { reported = progress == 0.5 && text == "途中" },
	})
	if err != nil || !reported || h.output != "new" {
		t.Errorf("RunJob() error = %v, 進捗の報告 = %t, 記録 = %q, want nil, true, new", err, reported, h.output)
	}
}

func TestOpen_CanMakeMissingInput(t *testing.T) {
	ext := register(t, rendition.App{
		Name: name, Key: joinKey, Make: makeJoined,
		CanMake: func(context.Context, rendition.Box) error { return extension.ErrNotOnMachine },
	})
	h := &outputHandle{box: &apiv1alpha1.Revision{Id: "rev", ItemId: "box"}}
	_, err := ext.Open(t.Context(), extension.OpenRequest{Revision: h.box, Handle: h})
	var unavailable *extension.UnavailableError
	if !errors.As(err, &unavailable) || unavailable.Reason != extension.InputMissing {
		t.Errorf("CanMake の入力が無い時の error = %v, want InputMissing", err)
	}
}

func TestRunJob_MissingInput(t *testing.T) {
	ext := register(t, rendition.App{
		Name: name, Make: makeJoined,
		Key: func(context.Context, rendition.Box) ([]byte, error) { return nil, extension.ErrNotOnMachine },
	})
	worker := ext.(extension.Worker)
	h := &outputHandle{box: &apiv1alpha1.Revision{Id: "rev"}}
	err := worker.RunJob(t.Context(), extension.JobRequest{Handle: h, RevisionID: "missing"})
	if !errors.Is(err, extension.ErrNotOnMachine) {
		t.Errorf("ボックスが無い時の error = %v, want ErrNotOnMachine", err)
	}
	err = worker.RunJob(t.Context(), extension.JobRequest{Handle: h, RevisionID: "rev"})
	var unavailable *extension.UnavailableError
	if !errors.As(err, &unavailable) || unavailable.Reason != extension.InputMissing {
		t.Errorf("Key の入力が無い時の error = %v, want InputMissing", err)
	}
}
