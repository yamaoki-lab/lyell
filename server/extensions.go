package server

import (
	"context"
	"errors"
	"fmt"
	"strings"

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

// extension は, 登録された拡張機能を返す. 登録されていなければ FAILED_PRECONDITION を返す.
func (s *itemService) extension(name string) (extension.Extension, error) {
	if ext, ok := s.extensions[name]; ok {
		return ext, nil
	}
	return nil, failedPrecondition(apiv1alpha1.PreconditionViolationType_PRECONDITION_VIOLATION_TYPE_EXTENSION_NOT_REGISTERED, name, fmt.Errorf("拡張機能 %q は登録されていません", name))
}

// violationPrefix は, PreconditionViolationType の値の名前の接頭辞. reasonPrefix と同じく, 詳細情報の type にはこの接頭辞を除いた名前を設定する.
const violationPrefix = "PRECONDITION_VIOLATION_TYPE_"

// failedPrecondition は, 1 つの violation を持つ PreconditionFailure を付与した FAILED_PRECONDITION を返す.
func failedPrecondition(violation apiv1alpha1.PreconditionViolationType, subject string, cause error) error {
	err := connect.NewError(connect.CodeFailedPrecondition, cause)
	detail, detailErr := connect.NewErrorDetail(&errdetails.PreconditionFailure{
		Violations: []*errdetails.PreconditionFailure_Violation{{Type: strings.TrimPrefix(violation.String(), violationPrefix), Subject: subject, Description: cause.Error()}},
	})
	if detailErr == nil {
		err.AddDetail(detail)
	}
	return err
}

func (s *itemService) validateExtension(ctx context.Context, name string, rev itemstore.Revision) error {
	ext, err := s.extension(name)
	if err != nil {
		return err
	}
	input := revisionToProto(rev)
	input.Id = ""
	if rev.ItemID == (itemstore.ID{}) {
		input.ItemId = ""
	}
	h := s.newHandle(name, rev)
	defer h.close()
	if err := ext.Validate(ctx, extension.ValidateRequest{Revision: input, Handle: h}); err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return s.connectError(ctx, err)
		}
		var unavailable *extension.UnavailableError
		if errors.As(err, &unavailable) && unavailable.Reason == extension.NotResponding {
			return connect.NewError(connect.CodeUnavailable, unavailable)
		}
		return invalidArgument("content.extension_data", reject(apiv1alpha1.FieldViolationReason_FIELD_VIOLATION_REASON_EXTENSION_DATA_REJECTED, err))
	}
	return nil
}

func extensionBlob() error {
	return invalidArgument("content.blob_sha256", reject(apiv1alpha1.FieldViolationReason_FIELD_VIOLATION_REASON_BLOB_FOR_EXTENSION, errors.New("拡張機能の revision には blob_sha256 を指定できません")))
}
