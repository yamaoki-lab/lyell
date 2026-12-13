//go:build unix && !linux && !darwin

package childproc

// identify は, この OS ではまだ実装していない.
func identify(int) (identity, error) { return identity{}, ErrUnsupported }
