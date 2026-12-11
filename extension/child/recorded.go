package child

import (
	"context"
	"errors"

	"github.com/yamaoki-lab/lyell/extension"
	pb "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1/childprocessv1alpha1connect"
)

type recordedReader struct {
	client childprocessv1alpha1connect.RecordedReaderServiceClient
}

func (r recordedReader) Progress(ctx context.Context) (extension.Progress, error) {
	msg, err := call(ctx, r.client.Progress, &pb.ProgressRequest{})
	return extension.Progress{Processed: msg.GetProcessed(), Latest: msg.GetLatest()}, err
}

func (r recordedReader) ReadAfter(ctx context.Context, number int64) ([]extension.Recorded, error) {
	msg, err := call(ctx, r.client.ReadAfter, &pb.ReadAfterRequest{Number: number})
	if err != nil {
		return nil, err
	}
	page := make([]extension.Recorded, 0, len(msg.GetRevisions()))
	for _, rev := range msg.GetRevisions() {
		page = append(page, extension.Recorded{
			Number: rev.GetNumber(), ItemID: rev.GetItemId(), RevisionID: rev.GetRevisionId(), ItemKind: rev.GetItemKind(), Extension: rev.GetExtension(), MadeBy: rev.GetMadeBy(),
		})
	}
	return page, nil
}

func (r recordedReader) ReportProcessed(ctx context.Context, number int64) error {
	_, err := call(ctx, r.client.ReportProcessed, &pb.ReportProcessedRequest{Number: number})
	return err
}

// Borrow は, まだ子プロセスに転送しない.
func (r recordedReader) Borrow(context.Context, string) (extension.Borrowed, error) {
	return extension.Borrowed{}, errors.ErrUnsupported
}
