package childcontract

import (
	"errors"
	"fmt"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/yamaoki-lab/lyell/extension"
)

func TestError_KeepsKnownErrors(t *testing.T) {
	for reason, known := range reasons {
		got := DecodeError(EncodeError(fmt.Errorf("対象: %w", known)))
		if !errors.Is(got, known) || got.Error() != "対象: "+known.Error() {
			t.Errorf("%s: 往復した後のエラー = %v, want %v", reason, got, known)
		}
	}
	invalid := connect.NewError(connect.CodeInvalidArgument, errors.New("リクエストの誤り"))
	if got := DecodeError(EncodeError(invalid)); connect.CodeOf(got) != connect.CodeInvalidArgument {
		t.Errorf("往復した後の Connect のエラー = %v, want %v", got, invalid)
	}
	if got := EncodeError(nil); got != nil {
		t.Errorf("EncodeError(nil) = %v", got)
	}
	// 理由が同じでも, 別のドメインの ErrorInfo はハンドルのエラーとして扱わない.
	other := connect.NewError(connect.CodeUnknown, errors.New("別のサービスのエラー"))
	if detail, err := connect.NewErrorDetail(&errdetails.ErrorInfo{Domain: "example.com", Reason: "OUT_OF_SCOPE"}); err != nil {
		t.Fatal(err)
	} else {
		other.AddDetail(detail)
	}
	if got := DecodeError(other); errors.Is(got, extension.ErrOutOfScope) {
		t.Errorf("別のドメインの ErrorInfo を戻したエラー = %v, want ErrOutOfScope 以外", got)
	}
}

func TestDecodeError_KeepsUnrecognizedErrors(t *testing.T) {
	for _, tt := range []struct{ domain, reason string }{
		{"another.service", "OUT_OF_SCOPE"},
		{domain, "FUTURE_REASON"},
	} {
		want := connect.NewError(connect.CodeFailedPrecondition, errors.New("拒否"))
		detail, err := connect.NewErrorDetail(&errdetails.ErrorInfo{Domain: tt.domain, Reason: tt.reason})
		if err != nil {
			t.Fatal(err)
		}
		want.AddDetail(detail)
		if got := DecodeError(want); got != want {
			t.Errorf("DecodeError(%s/%s) = %v, want 元の Connect エラー", tt.domain, tt.reason, got)
		}
	}
	want := errors.New("通常のエラー")
	if got := DecodeError(want); got != want {
		t.Errorf("DecodeError() = %v, want %v", got, want)
	}
}

func TestFailure_KeepsUnavailableReason(t *testing.T) {
	for _, reason := range []extension.UnavailableReason{extension.EnvironmentUnmet, extension.InputMissing} {
		err := fmt.Errorf("外側: %w", &extension.UnavailableError{Reason: reason, Message: "理由"})
		var got *extension.UnavailableError
		if !errors.As(DecodeFailure(EncodeFailure(err)), &got) || got.Reason != reason || got.Message != "理由" {
			t.Errorf("往復した後のエラー = %v, want 理由 %d", got, reason)
		}
	}
	if got := DecodeFailure(EncodeFailure(errors.New("拒否"))); got == nil || got.Error() != "拒否" {
		t.Errorf("往復した後のエラー = %v, want 拒否", got)
	}
	if got := DecodeFailure(EncodeFailure(nil)); got != nil {
		t.Errorf("往復した後の結果 = %v, want nil", got)
	}
}
