package extension

// UnavailableReason は, 登録された拡張機能が revision を開けない理由.
type UnavailableReason int

const (
	// EnvironmentUnmet は, 環境が拡張機能の要件を満たしていないこと (使用するツールが無い等).
	EnvironmentUnmet UnavailableReason = iota + 1
	// InputMissing は, 入力がこのマシンに無いこと.
	InputMissing
	// NotResponding は, 拡張機能の子プロセスを起動できないか, 応答しないこと. Lyell が返すもので, 拡張機能は使わない.
	NotResponding
)

// UnavailableError は, このマシンの状態のために revision を開けないことを表す. Message は API の呼び出し側に返される.
type UnavailableError struct {
	Reason  UnavailableReason
	Message string
}

func (e *UnavailableError) Error() string { return e.Message }
