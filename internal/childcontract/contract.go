// Package childcontract は, 拡張機能の子プロセスとの契約のうち, Lyell と子プロセスの両方が使う部分.
package childcontract

import (
	"errors"

	"connectrpc.com/connect"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/yamaoki-lab/lyell/extension"
	childprocessv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
)

const (
	// Version は, 契約の番号. 互換性の無い変更をした時に増やす.
	Version = 1
	// BaseURL は, 接続を直接渡すため名前解決には使われないが, クライアントに必要な URL.
	BaseURL = "http://lyell.invalid"
	// ChunkSize は, ストリームで 1 回に運ぶバイト数.
	ChunkSize = 64 << 10

	domain = "lyell.childprocess"
)

// reasons は, 接続越しに errors.Is で判別できるようにする, ハンドルのエラー.
var reasons = map[string]error{
	"OUT_OF_SCOPE":   extension.ErrOutOfScope,
	"NOT_ON_MACHINE": extension.ErrNotOnMachine,
	"NO_BLOB":        extension.ErrNoBlob,
	"HANDLE_CLOSED":  extension.ErrHandleClosed,
	"READER_CLOSED":  extension.ErrReaderClosed,
	"NO_RECORD":      extension.ErrNoRecord,
	"NO_WORKER":      extension.ErrNoWorker,
	"NO_JOB":         extension.ErrNoJob,
	"WAIT_IN_JOB":    extension.ErrWaitInJob,
}

// EncodeError は, ハンドルのエラーを RPC のエラーにする. CreateItem が返す Connect のエラーは, 詳細ごとそのまま渡す.
func EncodeError(err error) error {
	var ce *connect.Error
	if err == nil || errors.As(err, &ce) {
		return err
	}
	ce = connect.NewError(connect.CodeUnknown, err)
	for reason, known := range reasons {
		if errors.Is(err, known) {
			if detail, detailErr := connect.NewErrorDetail(&errdetails.ErrorInfo{Domain: domain, Reason: reason}); detailErr == nil {
				ce.AddDetail(detail)
			}
		}
	}
	return ce
}

type handleError struct {
	message string
	known   error
}

func (e *handleError) Error() string { return e.message }
func (e *handleError) Unwrap() error { return e.known }

// DecodeError は, EncodeError で渡されたエラーを元に戻す.
func DecodeError(err error) error {
	var ce *connect.Error
	if !errors.As(err, &ce) {
		return err
	}
	for _, detail := range ce.Details() {
		value, valueErr := detail.Value()
		if info, ok := value.(*errdetails.ErrorInfo); valueErr == nil && ok && info.GetDomain() == domain && reasons[info.GetReason()] != nil {
			return &handleError{message: ce.Message(), known: reasons[info.GetReason()]}
		}
	}
	return err
}

// EncodeFailure は, 拡張機能が返したエラーをメッセージにする.
func EncodeFailure(err error) *childprocessv1alpha1.Failure {
	if err == nil {
		return nil
	}
	failure := &childprocessv1alpha1.Failure{Message: err.Error()}
	var unavailable *extension.UnavailableError
	if errors.As(err, &unavailable) {
		failure.Message = unavailable.Message
		switch unavailable.Reason {
		case extension.EnvironmentUnmet:
			failure.UnavailableReason = childprocessv1alpha1.UnavailableReason_UNAVAILABLE_REASON_ENVIRONMENT_UNMET
		case extension.InputMissing:
			failure.UnavailableReason = childprocessv1alpha1.UnavailableReason_UNAVAILABLE_REASON_INPUT_MISSING
		}
	}
	return failure
}

// DecodeFailure は, EncodeFailure で渡されたエラーを元に戻す.
func DecodeFailure(failure *childprocessv1alpha1.Failure) error {
	if failure == nil {
		return nil
	}
	switch failure.GetUnavailableReason() {
	case childprocessv1alpha1.UnavailableReason_UNAVAILABLE_REASON_ENVIRONMENT_UNMET:
		return &extension.UnavailableError{Reason: extension.EnvironmentUnmet, Message: failure.GetMessage()}
	case childprocessv1alpha1.UnavailableReason_UNAVAILABLE_REASON_INPUT_MISSING:
		return &extension.UnavailableError{Reason: extension.InputMissing, Message: failure.GetMessage()}
	}
	return errors.New(failure.GetMessage())
}
