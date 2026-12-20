//go:build unix

package child_test

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"

	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
	"github.com/yamaoki-lab/lyell/server"
)

// stubborn は, 番号を出力し, 接続の切断にも SIGTERM にも反応しない.
func stubborn() int {
	signal.Ignore(syscall.SIGTERM)
	fmt.Printf("<%d>\n", os.Getpid())
	time.Sleep(5 * time.Minute)
	return 0
}

func leftoverConfig(dir string, args ...string) server.Config {
	return server.Config{DBPath: filepath.Join(dir, "lyell.db"), BlobDir: filepath.Join(dir, "blobs"), ChildExtensions: []server.ChildExtension{
		{Name: name, Path: os.Args[0], Args: append([]string{"serve", name}, args...)},
	}}
}

// crashingServer は, 子プロセスを起動し, その出力をログに書き, 強制終了されるのを待つ.
func crashingServer(dir string) int {
	cfg := leftoverConfig(dir, "stubborn")
	cfg.Logger = slog.New(slog.NewTextHandler(os.Stdout, nil))
	s, err := server.Open(context.Background(), cfg)
	if err != nil {
		fmt.Println(err)
		return 1
	}
	fmt.Println(createEmpty(s))
	return 1
}

// createEmpty は, 拡張機能の item を作る. 検査のために, 子プロセスが起動する.
func createEmpty(s *server.Server) error {
	mux := http.NewServeMux()
	s.Register(mux)
	hs := httptest.NewServer(mux)
	defer hs.Close()
	_, err := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL).CreateItem(context.Background(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{
		Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: name, Content: &apiv1alpha1.RevisionContent{},
	}))
	return err
}

func TestServer_StopsLeftoversOfCrash(t *testing.T) {
	dir := t.TempDir()
	crashed := exec.Command(os.Args[0], "serve", name, "crashing-server", dir)
	out, err := crashed.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := crashed.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = crashed.Process.Kill(), crashed.Wait() })
	var log string
	var pid int
	for lines := bufio.NewScanner(out); pid == 0 && lines.Scan(); {
		log += lines.Text() + "\n"
		if _, rest, ok := strings.Cut(lines.Text(), "<"); ok {
			_, _ = fmt.Sscan(rest, &pid)
		}
	}
	if pid == 0 {
		t.Fatalf("子プロセスが起動しない:\n%s", log)
	}
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	_, _ = crashed.Process.Kill(), crashed.Wait()
	if ended(pid)() {
		t.Fatal("次の起動の前に, 子プロセスが終わっている")
	}
	s, err := server.Open(t.Context(), leftoverConfig(dir))
	if err != nil {
		t.Fatal(err)
	}
	// 戻った時には, 子プロセスが使っていたファイルを手放している.
	if !ended(pid)() {
		t.Error("Open が戻った時に, 残った子プロセスが終わっていません")
	}
	if err := createEmpty(s); err != nil {
		t.Errorf("後片付けの後の CreateItem() error = %v", err)
	}
	if err := s.Close(); err != nil {
		t.Error(err)
	}
	if left, err := os.ReadDir(filepath.Join(dir, "lyell.db-children")); err != nil || len(left) != 0 {
		t.Errorf("サーバを閉じた後の子プロセスの記録 = %v, %v, want 空", left, err)
	}
}

// 記録も後片付けもできなくても, サーバは起動し, 子プロセスを使える.
func TestServer_ContinuesWithoutLedger(t *testing.T) {
	dir := t.TempDir()
	// 記録のディレクトリを作成も読み取りもできないようにする.
	if err := os.WriteFile(filepath.Join(dir, "lyell.db-children"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	var log bytes.Buffer
	cfg := leftoverConfig(dir)
	cfg.Logger = slog.New(slog.NewTextHandler(&log, nil))
	s, err := server.Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := createEmpty(s); err != nil {
		t.Errorf("CreateItem() error = %v", err)
	}
	if err := s.Close(); err != nil {
		t.Error(err)
	}
	for _, want := range []string{"後片付けに失敗した", "子プロセスを記録できなかった"} {
		if n := strings.Count(log.String(), want); n != 1 {
			t.Errorf("警告 %q が %d 回, want 1 回:\n%s", want, n, &log)
		}
	}
}
