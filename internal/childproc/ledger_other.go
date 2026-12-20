//go:build !unix

package childproc

// Ledger は, この OS では子プロセスを使えないので, 何も記録しない.
type Ledger struct{}

// NewLedger は, 何も記録しない Ledger を返す.
func NewLedger(string) *Ledger { return &Ledger{} }

func (l *Ledger) add(int, string) (remove func(), err error) { return nil, ErrUnsupported }

// Close は, この OS では何もしない.
func (l *Ledger) Close() error { return nil }

// StopLeftovers は, この OS では何もしない.
func StopLeftovers(string) error { return nil }
