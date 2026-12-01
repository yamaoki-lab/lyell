package server

import (
	"context"
	"errors"
	"fmt"

	"connectrpc.com/connect"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/itemstore"
)

func registerExtensions(registrations []extension.Registration) (map[string]extension.Extension, error) {
	extensions := make(map[string]extension.Extension, len(registrations))
	for _, registration := range registrations {
		if err := itemstore.ValidateExtensionName(registration.Name); err != nil {
			return nil, err
		}
		if _, ok := extensions[registration.Name]; ok {
			return nil, fmt.Errorf("拡張機能 %q が重複しています", registration.Name)
		}
		if registration.Extension == nil {
			return nil, fmt.Errorf("拡張機能 %q の実装が指定されていません", registration.Name)
		}
		extensions[registration.Name] = registration.Extension
	}
	return extensions, nil
}

func (s *itemService) validateExtension(ctx context.Context, name string, rev itemstore.Revision) error {
	ext, ok := s.extensions[name]
	if !ok {
		err := connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("拡張機能 %q は登録されていません", name))
		detail, detailErr := connect.NewErrorDetail(&errdetails.PreconditionFailure{
			Violations: []*errdetails.PreconditionFailure_Violation{{Type: "EXTENSION_NOT_REGISTERED", Subject: name}},
		})
		if detailErr == nil {
			err.AddDetail(detail)
		}
		return err
	}
	input := revisionToProto(rev)
	input.Id = ""
	if rev.ItemID == (itemstore.ID{}) {
		input.ItemId = ""
	}
	if err := ext.Validate(ctx, extension.ValidateRequest{Revision: input}); err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return s.connectError(ctx, err)
		}
		return invalidArgument("content.extension_data", reject(apiv1alpha1.FieldViolationReason_FIELD_VIOLATION_REASON_EXTENSION_DATA_REJECTED, err))
	}
	return nil
}

func extensionBlob() error {
	return invalidArgument("content.blob_sha256", reject(apiv1alpha1.FieldViolationReason_FIELD_VIOLATION_REASON_BLOB_FOR_EXTENSION, errors.New("拡張機能の revision には blob_sha256 を指定できません")))
}
