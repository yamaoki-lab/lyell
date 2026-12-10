package blobstore

import (
	"path/filepath"
	"strings"
	"testing"
)

// 既定では, 小さな blob を /dev/shm に貸し出す.
func TestLending_LendsSmallBlobInMemoryByDefault(t *testing.T) {
	s := New(&fakeLender{LocalStore: NewLocalStore(t.TempDir())})
	sum := putTestBlob(t, s, "small")
	l := NewLending(s)
	closeLending(t, l)
	e := l.NewLease()
	defer func() { _ = e.Close() }()
	f, err := e.Lend(t.Context(), sum)
	if err != nil {
		t.Fatal(err)
	}
	if prefix := filepath.Join("/dev/shm", "lyell-session-"); !strings.HasPrefix(f.Path, prefix) {
		t.Errorf("Lend() = %s, want %s で始まるパス", f.Path, prefix)
	}
}
