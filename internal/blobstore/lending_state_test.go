package blobstore

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func stateErrorLease(t *testing.T) (*fakeLender, *Lease, Sum) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("Windows ではハードリンクを使わない")
	}
	backend := &fakeLender{LocalStore: NewLocalStore(t.TempDir())}
	s := New(backend)
	sum := putTestBlob(t, s, "data")
	l := NewLending(s)
	closeLending(t, l)
	l.memoryDir, l.root = "", false
	e := l.NewLease()
	t.Cleanup(func() { _ = e.Close() })
	return backend, e, sum
}

func TestLease_VerifiesWhenStateFailsOnReturn(t *testing.T) {
	backend, e, sum := stateErrorLease(t)
	// 状態の値は同じでも, 読み取れなければ blob を読み直す.
	e.l.state = func(*os.File) (fileState, error) { return fileState{}, nil }
	if f, err := e.Lend(t.Context(), sum); err != nil || !f.Shared {
		t.Fatalf("Lend() = %v, %v, want 共有", f, err)
	}
	backend.corrupt = true
	e.l.state = func(*os.File) (fileState, error) { return fileState{}, os.ErrPermission }
	var modified *ModifiedError
	if err := e.Close(); !errors.As(err, &modified) {
		t.Errorf("Close() error = %v, want ModifiedError", err)
	}
}

func TestLease_CopiesWhenWatchStateFails(t *testing.T) {
	_, e, sum := stateErrorLease(t)
	var watch *os.File
	e.l.state = func(f *os.File) (fileState, error) {
		watch = f
		return fileState{}, os.ErrPermission
	}
	if f, err := e.Lend(t.Context(), sum); err != nil || f.Shared {
		t.Errorf("Lend() = %v, %v, want 共有しないコピー", f, err)
	}
	checkLendWatchClosed(t, watch)
}

func TestLease_CopiesWhenProbeStateFails(t *testing.T) {
	_, e, sum := stateErrorLease(t)
	var probes int
	e.l.state = func(f *os.File) (fileState, error) {
		if filepath.Base(f.Name()) == "blob" {
			return fileState{changed: time.Unix(1, 0)}, nil
		}
		probes++
		return fileState{}, os.ErrPermission
	}
	if f, err := e.Lend(t.Context(), sum); err != nil || f.Shared {
		t.Errorf("Lend() = %v, %v, want 共有しないコピー", f, err)
	}
	// 読み取れない時は時刻が進むのを待たずにコピーに切り替える.
	if probes != 1 {
		t.Errorf("時刻の確認 = %d 回, want 1 回", probes)
	}
}
