package child

import (
	"context"
	"errors"
	"io"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
)

// unsupported は, 子プロセスではまだ使えないハンドルの操作.
type unsupported struct{}

func (unsupported) Read(context.Context, *apiv1alpha1.LinkTarget) (*apiv1alpha1.Revision, error) {
	return nil, errors.ErrUnsupported
}

func (unsupported) OpenBlob(context.Context, string) (io.ReadCloser, error) {
	return nil, errors.ErrUnsupported
}

func (unsupported) OwnItems(context.Context, extension.OwnItemsRequest) ([]*apiv1alpha1.Revision, error) {
	return nil, errors.ErrUnsupported
}

func (unsupported) Record(context.Context, []byte) (extension.Record, error) {
	return extension.Record{}, errors.ErrUnsupported
}

func (unsupported) MarkRecord(context.Context, []byte) error { return errors.ErrUnsupported }

func (unsupported) DeleteRecord(context.Context, []byte) error { return errors.ErrUnsupported }

func (unsupported) SetRecord(context.Context, []byte, string) error { return errors.ErrUnsupported }

func (unsupported) WriteBlob(context.Context, io.Reader) (string, int64, error) {
	return "", 0, errors.ErrUnsupported
}

func (unsupported) CreateItem(context.Context, *apiv1alpha1.CreateItemRequest) (*apiv1alpha1.CreateItemResponse, error) {
	return nil, errors.ErrUnsupported
}

func (unsupported) SubmitJob(context.Context, extension.JobSpec) (extension.Job, error) {
	return extension.Job{}, errors.ErrUnsupported
}

func (unsupported) Job([]byte) (extension.Job, error) { return extension.Job{}, errors.ErrUnsupported }

func (unsupported) SetJobNice([]byte, int) (extension.Job, error) {
	return extension.Job{}, errors.ErrUnsupported
}

func (unsupported) CancelJob([]byte) (extension.Job, error) {
	return extension.Job{}, errors.ErrUnsupported
}

func (unsupported) RetryJob([]byte) (extension.Job, error) {
	return extension.Job{}, errors.ErrUnsupported
}

func (unsupported) WaitJob(context.Context, []byte) (extension.Job, error) {
	return extension.Job{}, errors.ErrUnsupported
}

func (unsupported) LendBlob(context.Context, string) (extension.LentFile, error) {
	return extension.LentFile{}, errors.ErrUnsupported
}

func (unsupported) WorkDir() (string, error) { return "", errors.ErrUnsupported }

func (unsupported) AdoptFile(context.Context, string) (string, int64, error) {
	return "", 0, errors.ErrUnsupported
}
