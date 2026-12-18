package server

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func lockTestConfig(dir string) Config {
	return Config{DBPath: filepath.Join(dir, "lyell.db"), BlobDir: filepath.Join(dir, "blobs")}
}

func mustOpen(t *testing.T, cfg Config) *Server {
	t.Helper()
	s, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("Open() error = %v, want nil", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func wantInUse(t *testing.T, cfg Config) {
	t.Helper()
	s, err := Open(t.Context(), cfg)
	if err == nil {
		_ = s.Close()
	}
	if !errors.Is(err, ErrInUse) {
		t.Errorf("2 つ目の Open() error = %v, want ErrInUse", err)
	}
}

func TestOpen_RefusesDBInUse(t *testing.T) {
	dir := t.TempDir()
	cfg := lockTestConfig(dir)
	first := mustOpen(t, cfg)
	// 拒否された Open が後片付けをすると, 1 つ目の Server が使っているファイルを消してしまうことがある.
	stale := filepath.Join(cfg.BlobDir, ".tmp", "put-stale")
	old := time.Now().Add(-48 * time.Hour)
	if err := errors.Join(os.MkdirAll(filepath.Dir(stale), 0o755), os.WriteFile(stale, nil, 0o644), os.Chtimes(stale, old, old)); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		wantInUse(t, cfg)
	}
	other := cfg
	other.BlobDir = filepath.Join(dir, "other")
	wantInUse(t, other)
	if _, err := os.Stat(stale); err != nil {
		t.Errorf("拒否された Open の後の一時ファイルの Stat() error = %v, want nil", err)
	}
	// 別の DB なら, 同時に開ける.
	mustOpen(t, lockTestConfig(t.TempDir()))

	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(cfg.DBPath + "-lock"); err != nil {
		t.Errorf("Close() の後のロックファイルの Stat() error = %v, want nil", err)
	}
	mustOpen(t, cfg)
	// 2 回目の Close は, 新しい Server のロックも外さない.
	if err := first.Close(); err != nil {
		t.Errorf("2 回目の Close() error = %v, want nil", err)
	}
	wantInUse(t, cfg)
}

func TestOpen_RefusesSymlinkToDBInUse(t *testing.T) {
	cfg := lockTestConfig(t.TempDir())
	mustOpen(t, cfg)
	link := cfg
	link.DBPath = filepath.Join(t.TempDir(), "link.db")
	if err := os.Symlink(cfg.DBPath, link.DBPath); err != nil {
		t.Skipf("シンボリックリンクを作れない: %v", err)
	}
	wantInUse(t, link)
}

// DB がまだ無い時に, それを指すシンボリックリンクを通して開いても, リンク先の DB をロックする.
func TestOpen_RefusesSymlinkToNewDBInUse(t *testing.T) {
	for _, tt := range []struct {
		name string
		// links は, 作るシンボリックリンク (一時ディレクトリから見たパス) と, そのリンク先 (リンクのあるディレクトリから見たパス).
		links        [][2]string
		first, other string
	}{
		{"同じリンク", [][2]string{{"link.db", "real/x.db"}}, "link.db", "link.db"},
		{"リンク先", [][2]string{{"link.db", "real/x.db"}}, "link.db", "real/x.db"},
		{"リンクへのリンク", [][2]string{{"link.db", "real/next.db"}, {"real/next.db", "x.db"}}, "link.db", "real/x.db"},
		{"リンクされたディレクトリ内の親ディレクトリ配下を指すリンク", [][2]string{{"dir", "real/sub"}, {"real/sub/link.db", "../x.db"}}, "dir/link.db", "real/x.db"},
	} {
		for _, absolute := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/absolute=%t", tt.name, absolute), func(t *testing.T) {
				dir := t.TempDir()
				if err := os.MkdirAll(filepath.Join(dir, "real", "sub"), 0o755); err != nil {
					t.Fatal(err)
				}
				for _, l := range tt.links {
					link, target := filepath.Join(dir, l[0]), filepath.FromSlash(l[1])
					if absolute {
						target = filepath.Join(filepath.Dir(link), target)
					}
					if err := os.Symlink(target, link); err != nil {
						t.Skipf("シンボリックリンクを作れない: %v", err)
					}
				}
				cfg := lockTestConfig(dir)
				cfg.DBPath = filepath.Join(dir, tt.first)
				mustOpen(t, cfg)
				cfg.DBPath = filepath.Join(dir, tt.other)
				wantInUse(t, cfg)
			})
		}
	}
}

// リンクが循環していれば, Open はリンクをたどり続けずにエラーを返す.
func TestOpen_RefusesSymlinkLoop(t *testing.T) {
	dir := t.TempDir()
	cfg := lockTestConfig(dir)
	other := filepath.Join(dir, "other.db")
	if err := errors.Join(os.Symlink(other, cfg.DBPath), os.Symlink(cfg.DBPath, other)); err != nil {
		t.Skipf("シンボリックリンクを作れません: %v", err)
	}
	s, err := Open(t.Context(), cfg)
	if err == nil {
		_ = s.Close()
		t.Error("循環するリンクの Open() の error が nil でした. 期待値はエラーです")
	}
}

func TestOpen_ReleasesDBOnFailure(t *testing.T) {
	cfg := lockTestConfig(t.TempDir())
	if err := os.WriteFile(cfg.DBPath, []byte("SQLite の DB ではないファイル"), 0o600); err != nil {
		t.Fatal(err)
	}
	if s, err := Open(t.Context(), cfg); err == nil || errors.Is(err, ErrInUse) {
		if err == nil {
			_ = s.Close()
		}
		t.Fatalf("壊れた DB の Open() error = %v, want ErrInUse 以外のエラー", err)
	}
	if err := os.Remove(cfg.DBPath); err != nil {
		t.Fatal(err)
	}
	mustOpen(t, cfg)
}

func TestOpen_RequiresDBPath(t *testing.T) {
	t.Chdir(t.TempDir())
	if s, err := Open(t.Context(), Config{BlobDir: "blobs"}); err == nil {
		_ = s.Close()
		t.Error("DBPath が空の Open() が成功した")
	}
	if left, err := os.ReadDir("."); err != nil || len(left) != 0 {
		t.Errorf("DBPath が空の Open() が作成したエントリ = %v, %v, want なし", left, err)
	}
}

// 新しい DB をほぼ同時に開いても, schema の作成が重ならない.
func TestOpen_ConcurrentFirstOpen(t *testing.T) {
	for range 20 {
		cfg := lockTestConfig(t.TempDir())
		var wg sync.WaitGroup
		servers, errs := make([]*Server, 2), make([]error, 2)
		for i := range servers {
			wg.Go(func() { servers[i], errs[i] = Open(t.Context(), cfg) })
		}
		wg.Wait()
		opened := 0
		for i, s := range servers {
			if errs[i] == nil {
				opened++
				_ = s.Close()
			} else if !errors.Is(errs[i], ErrInUse) {
				t.Errorf("Open() error = %v, want nil か ErrInUse", errs[i])
			}
		}
		if opened != 1 {
			t.Fatalf("開けた Server = %d 個, want 1", opened)
		}
	}
}

// TestOpen_RefusesDBInUseByOtherProcess は, このテスト自身を別のプロセスとして起動し, DB を開いた状態のそのプロセスを強制終了する.
func TestOpen_RefusesDBInUseByOtherProcess(t *testing.T) {
	const holderDir = "LYELL_TEST_LOCK_HOLDER_DIR"
	if dir := os.Getenv(holderDir); dir != "" {
		mustOpen(t, lockTestConfig(dir))
		fmt.Println("opened")
		time.Sleep(time.Minute)
		return
	}
	dir := t.TempDir()
	holder := exec.Command(os.Args[0], "-test.run=^TestOpen_RefusesDBInUseByOtherProcess$")
	holder.Env = append(os.Environ(), holderDir+"="+dir)
	out, err := holder.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := holder.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = holder.Process.Kill(), holder.Wait() })
	if line, err := bufio.NewReader(out).ReadString('\n'); line != "opened\n" {
		t.Fatalf("別のプロセスの出力 = %q, %v, want opened", line, err)
	}
	wantInUse(t, lockTestConfig(dir))

	_, _ = holder.Process.Kill(), holder.Wait()
	// Windows では, プロセスが終わってからロックが外れるまでに, 少し時間がかかることがある.
	deadline := time.Now().Add(10 * time.Second)
	for {
		s, err := Open(t.Context(), lockTestConfig(dir))
		if err == nil {
			_ = s.Close()
			return
		}
		if !errors.Is(err, ErrInUse) || time.Now().After(deadline) {
			t.Fatalf("別のプロセスが落ちた後の Open() error = %v, want nil", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
