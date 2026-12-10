package server

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/yamaoki-lab/lyell/internal/itemstore"
)

func TestFiles_WarnsAndRemovesLeftoversOnRestart(t *testing.T) {
	const crashDir = "LYELL_TEST_LENDING_CRASH_DIR"
	dir := os.Getenv(crashDir)
	if dir != "" {
		checkLendingCleanupWarning(t, dir)
		return
	}
	if runtime.GOOS != "windows" && os.Geteuid() == 0 {
		t.Skip("親ディレクトリの権限で削除を失敗させられない")
	}
	dir = t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 32*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFiles_WarnsAndRemovesLeftoversOnRestart$")
	cmd.Env = append(os.Environ(), crashDir+"="+dir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("貸し出しを残す子プロセス: %v\n%s", err, out)
	}
	sessions, err := filepath.Glob(filepath.Join(dir, "blobs", ".lend", "lyell-session-*"))
	if err != nil || len(sessions) != 1 {
		t.Fatalf("再起動前のセッション = %v, %v, want 1 件", sessions, err)
	}
	s, err := Open(t.Context(), lendingCleanupConfig(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if _, err := os.Stat(sessions[0]); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("再起動後の残骸の Stat() error = %v, want ErrNotExist", err)
	}
}

func lendingCleanupConfig(dir string) Config {
	return Config{DBPath: filepath.Join(dir, "lyell.db"), BlobDir: filepath.Join(dir, "blobs")}
}

func checkLendingCleanupWarning(t *testing.T, dir string) {
	t.Helper()
	var log bytes.Buffer
	cfg := lendingCleanupConfig(dir)
	cfg.Logger = slog.New(slog.NewTextHandler(&log, nil))
	s, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	// 片付けられなかったセッションを残したまま, s.Close を呼ばずに子プロセスを終える.
	// メモリへのコピーの対象外となる大きさの blob を使う.
	sum, err := parseSum(putBlob(t, s, strings.Repeat("x", 1<<20)))
	if err != nil {
		t.Fatal(err)
	}
	rev := itemstore.Revision{ID: itemstore.ID(uuid.New())}
	service := itemService{items: s.items, blobs: s.blobs, log: s.log, lending: s.lending}
	h := service.newOpenHandle(contentExtension, rev)
	h.read[rev.ID] = &sum
	f, err := h.LendBlob(t.Context(), rev.ID.String())
	if err != nil {
		t.Fatal(err)
	}
	unblock, err := blockLentRemoval(f.Path)
	if err != nil {
		t.Fatal(err)
	}
	defer unblock()
	h.close()
	if got := log.String(); !strings.Contains(got, "level=WARN") ||
		!strings.Contains(got, "拡張機能に貸し出したファイルを片付けられなかった") ||
		!strings.Contains(got, "extension="+contentExtension) {
		t.Errorf("片付けに失敗した時のログ = %q", got)
	}
	if _, err := os.Stat(filepath.Dir(f.Path)); err != nil {
		t.Errorf("再起動前に貸し出しが残っていない: %v", err)
	}
}
