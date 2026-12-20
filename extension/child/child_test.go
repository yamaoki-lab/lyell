//go:build unix

package child_test

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/extension/child"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/childextension"
	"github.com/yamaoki-lab/lyell/internal/childproc"
)

const name = "test.child"

// TestMain は, このテスト自身を拡張機能の子プロセスとしても使う.
func TestMain(m *testing.M) {
	if len(os.Args) > 2 && os.Args[1] == "serve" {
		var ext extension.Extension = testExtension{}
		if len(os.Args) > 3 {
			switch os.Args[3] {
			case "jobs":
				ext = jobExtension{}
			case "borrow":
				ext = borrowingExtension{result: os.Args[4]}
			case "grandchild":
				ext = grandchildExtension{hang: len(os.Args) > 4}
			case "crashing-parent":
				os.Exit(crashingParent(os.Args[4:]))
			case "stubborn":
				os.Exit(stubborn())
			case "crashing-server":
				os.Exit(crashingServer(os.Args[4]))
			case "recorded-probe":
				os.Exit(probeRecorded())
			case "recorded", "recorded-crash":
				ext = recordingExtension{crash: os.Args[3] == "recorded-crash"}
			}
		}
		if err := child.Serve(os.Args[2], ext); err != nil {
			fmt.Println(err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// testExtension は, revision のデータが表す動作をする.
type testExtension struct{}

// kept は, 呼び出しが終わった後のハンドル.
var kept extension.Handle

func (testExtension) Validate(ctx context.Context, req extension.ValidateRequest) error {
	switch string(req.Revision.GetContent().GetExtensionData()) {
	case "environment-unmet":
		return &extension.UnavailableError{Reason: extension.EnvironmentUnmet, Message: "ツールがありません"}
	case "reject":
		return errors.New("このデータは使えません")
	case "keep":
		kept = req.Handle
	case "output":
		if _, ok := req.Handle.(extension.OpenHandle); ok {
			return errors.New("Validate に OpenHandle が渡された")
		}
		target := req.Revision.GetLinks().GetLinks()[0].GetTarget()
		rev, err := req.Handle.Read(ctx, target)
		if err != nil || rev.GetItemId() != target.GetItemId() {
			return fmt.Errorf("Validate の Read: %v, %v", rev, err)
		}
	}
	return nil
}

// ReviewRecords は, 出力の記録を全て削除する. 他の記録に対しては, エラーを返す.
func (testExtension) ReviewRecords(ctx context.Context, req extension.ReviewRequest) error {
	if string(req.Records[0].Key) == outputKey {
		if _, ok := req.Handle.(extension.OpenHandle); ok {
			return errors.New("ReviewRecords に OpenHandle が渡された")
		}
		record, err := req.Handle.Record(ctx, req.Records[0].Key)
		if err != nil || record.RevisionID != req.Records[0].RevisionID {
			return fmt.Errorf("Record: %v, %v", record, err)
		}
		if err := req.Handle.MarkRecord(ctx, record.Key); err != nil {
			return err
		}
		return req.Handle.DeleteRecord(ctx, record.Key)
	}
	return fmt.Errorf("%s %s %d", req.Records[0].Key, req.Records[0].RevisionID, req.Records[0].MarkTime.Unix())
}

func text(s string) (extension.OpenResult, error) {
	return extension.OpenResult{Stream: io.NopCloser(strings.NewReader(s)), ContentType: "text/plain", ETag: `"v1"`}, nil
}

// endless は, 最初に first を返し, 閉じられるまで待つストリーム.
type endless struct {
	first  io.Reader
	closed chan struct{}
	file   string
}

func (e *endless) Read(p []byte) (int, error) {
	if n, _ := e.first.Read(p); n > 0 {
		return n, nil
	}
	<-e.closed
	return 0, io.EOF
}

func (e *endless) Close() error {
	close(e.closed)
	return os.WriteFile(e.file, nil, 0o600)
}

func (testExtension) Open(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
	mode, arg, _ := strings.Cut(string(req.Revision.GetContent().GetExtensionData()), " ")
	switch mode {
	case "headers":
		return openHeaders(req, arg)
	case "env":
		return text(strings.Join(os.Environ(), "\n"))
	case "pid":
		return text(strconv.Itoa(os.Getpid()))
	case "crash":
		os.Exit(1)
	case "panic":
		panic("拡張機能のパニック")
	case "unmet":
		return extension.OpenResult{}, &extension.UnavailableError{Reason: extension.EnvironmentUnmet, Message: "ツールがありません"}
	case "print":
		fmt.Println("子の出力")
		return text("")
	case "long":
		return text(strings.Repeat("0123456789", 20_000))
	case "endless":
		return extension.OpenResult{Stream: &endless{first: strings.NewReader("first"), closed: make(chan struct{}), file: arg}}, nil
	case "files":
		return useFiles(ctx, req.Handle, arg)
	case "output":
		return output(ctx, req)
	case "blob-errors":
		return blobErrors(ctx, req.Handle)
	case "errors":
		return handleErrors(ctx, req.Handle, arg)
	case "kept":
		_, err := kept.Read(ctx, &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_RevisionId{RevisionId: req.Revision.GetId()}})
		return text(strconv.FormatBool(errors.Is(err, extension.ErrHandleClosed)))
	}
	return text("")
}

type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

type process struct{ *childproc.Process }

func (p process) Conns() (serve, call net.Conn) { return p.Process.Conns.Serve, p.Process.Conns.Call }

// newProxy は, path を, 名前 served の拡張機能の子プロセスとして起動する Proxy を返す.
func newProxy(t *testing.T, cfg childextension.Config, path, served string) (*childextension.Proxy, *logBuffer) {
	t.Helper()
	log := &logBuffer{}
	cfg.Name, cfg.Logger, cfg.StartTimeout = name, slog.New(slog.NewTextHandler(log, nil)), 10*time.Second
	cfg.IdleTimeout = cmp.Or(cfg.IdleTimeout, time.Hour)
	cfg.Start = func(_ context.Context, output func(string)) (childextension.Process, error) {
		p, err := childproc.Start(childproc.Command{Path: path, Args: []string{"serve", served}, Output: output})
		if err != nil {
			return nil, err
		}
		return process{p}, nil
	}
	proxy := childextension.New(cfg)
	t.Cleanup(func() { _ = proxy.Close() })
	return proxy, log
}

func revision(data string) *apiv1alpha1.Revision {
	return &apiv1alpha1.Revision{Content: &apiv1alpha1.RevisionContent{ExtensionData: []byte(data)}}
}

func open(t *testing.T, proxy *childextension.Proxy, data string) (string, error) {
	t.Helper()
	result, err := proxy.Open(t.Context(), extension.OpenRequest{Revision: revision(data)})
	if err != nil {
		return "", err
	}
	defer func() { _ = result.Stream.Close() }()
	if result.ContentType != "text/plain" || result.ETag != `"v1"` {
		t.Errorf("Open() = %+v", result)
	}
	body, err := io.ReadAll(result.Stream)
	return string(body), err
}

func openPID(t *testing.T, proxy *childextension.Proxy) int {
	t.Helper()
	body, err := open(t, proxy, "pid")
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(body)
	if err != nil {
		t.Fatal(err)
	}
	return pid
}

func wantUnavailable(t *testing.T, when string, err error, reason extension.UnavailableReason) {
	t.Helper()
	var unavailable *extension.UnavailableError
	if !errors.As(err, &unavailable) || unavailable.Reason != reason {
		t.Errorf("%s: error = %v, want 理由 %d", when, err, reason)
	}
}

func gone(pid int) func() bool {
	return func() bool { return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) }
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	// 子プロセスの起動を待つ場合もある. ディスクの遅いマシンでは, それだけで 10 秒を超えることがある.
	const limit = time.Minute
	for deadline := time.Now().Add(limit); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Errorf("%v 待っても, %s", limit, what)
}

func TestProxy_Calls(t *testing.T) {
	proxy, log := newProxy(t, childextension.Config{}, os.Args[0], name)
	if err := proxy.Validate(t.Context(), extension.ValidateRequest{Revision: revision("pid")}); err != nil {
		t.Errorf("Validate() error = %v", err)
	}
	if err := proxy.Validate(t.Context(), extension.ValidateRequest{Revision: revision("reject")}); err == nil || err.Error() != "このデータは使えません" {
		t.Errorf("拒否するデータの Validate() error = %v", err)
	}
	records := []extension.Record{{Key: []byte("key"), RevisionID: "revision", MarkTime: time.Unix(7, 0)}}
	if err := proxy.ReviewRecords(t.Context(), extension.ReviewRequest{Records: records}); err == nil || err.Error() != "key revision 7" {
		t.Errorf("ReviewRecords() error = %v, want 渡した記録", err)
	}
	if first, second := openPID(t, proxy), openPID(t, proxy); first != second || first == os.Getpid() {
		t.Errorf("子プロセスの PID = %d, %d, want このプロセスとは異なり同じ値", first, second)
	}
	// 1 回に運ぶ量より大きい中身.
	if body, err := open(t, proxy, "long"); err != nil || body != strings.Repeat("0123456789", 20_000) {
		t.Errorf("長い中身の Open() = %d バイト, %v", len(body), err)
	}
	_, err := open(t, proxy, "unmet")
	wantUnavailable(t, "拡張機能が返した理由", err, extension.EnvironmentUnmet)
	if _, err := open(t, proxy, "print"); err != nil {
		t.Error(err)
	}
	eventually(t, "子プロセスの出力がログに無い", func() bool {
		return strings.Contains(log.String(), "line=子の出力") && strings.Contains(log.String(), "extension="+name)
	})
}

func TestProxy_ClosesStream(t *testing.T) {
	proxy, _ := newProxy(t, childextension.Config{}, os.Args[0], name)
	closed := filepath.Join(t.TempDir(), "closed")
	result, err := proxy.Open(t.Context(), extension.OpenRequest{Revision: revision("endless " + closed)})
	if err != nil {
		t.Fatal(err)
	}
	first := make([]byte, 5)
	if _, err := io.ReadFull(result.Stream, first); err != nil || string(first) != "first" {
		t.Fatalf("最初の中身 = %q, %v", first, err)
	}
	_ = result.Stream.Close()
	eventually(t, "子プロセスのストリームが閉じられない", func() bool {
		_, err := os.Stat(closed)
		return err == nil
	})
}

func TestProxy_NotResponding(t *testing.T) {
	t.Run("起動できない", func(t *testing.T) {
		proxy, _ := newProxy(t, childextension.Config{}, filepath.Join(t.TempDir(), "missing"), name)
		wantUnavailable(t, "Validate()", proxy.Validate(t.Context(), extension.ValidateRequest{}), extension.NotResponding)
	})
	t.Run("名前が違う", func(t *testing.T) {
		proxy, log := newProxy(t, childextension.Config{}, os.Args[0], "test.other")
		wantUnavailable(t, "Validate()", proxy.Validate(t.Context(), extension.ValidateRequest{}), extension.NotResponding)
		if !strings.Contains(log.String(), "test.other") {
			t.Errorf("ログに理由が無い: %s", log)
		}
	})
	t.Run("クラッシュとパニック", func(t *testing.T) {
		proxy, _ := newProxy(t, childextension.Config{}, os.Args[0], name)
		before := openPID(t, proxy)
		_, err := open(t, proxy, "panic")
		wantUnavailable(t, "パニック", err, extension.NotResponding)
		if openPID(t, proxy) != before {
			t.Error("1 つの呼び出しのパニックで, 子プロセスが入れ替わった")
		}
		_, err = open(t, proxy, "crash")
		wantUnavailable(t, "クラッシュ", err, extension.NotResponding)
		if openPID(t, proxy) == before {
			t.Error("クラッシュした子プロセスが起動し直されていない")
		}
	})
	t.Run("ping に応答しない", func(t *testing.T) {
		proxy, _ := newProxy(t, childextension.Config{PingInterval: 500 * time.Millisecond, PingTimeout: 3 * time.Second}, os.Args[0], name)
		pid := openPID(t, proxy)
		if err := syscall.Kill(pid, syscall.SIGSTOP); err != nil {
			t.Fatal(err)
		}
		// SIGSTOP を送った直後には, 子プロセスがまだ呼び出しに応答できることがある.
		// 停止の通知を受けてから, ping に応答しない時の動作を確かめる.
		var status syscall.WaitStatus
		for {
			_, err := syscall.Wait4(pid, &status, syscall.WUNTRACED, nil)
			if errors.Is(err, syscall.EINTR) {
				continue
			}
			// macOS などの BSD では, SIGSTOP による停止に対して status.Stopped が false を返す.
			// WUNTRACED だけを指定した Wait4 は停止または終了の時に戻るため, 終了していないことを確かめる.
			if err != nil || status.Exited() || status.Signaled() {
				t.Fatalf("子プロセスの停止: status = %v, error = %v, want SIGSTOP", status, err)
			}
			break
		}
		_, err := open(t, proxy, "pid")
		wantUnavailable(t, "止まった子プロセス", err, extension.NotResponding)
		if openPID(t, proxy) == pid {
			t.Error("止まった子プロセスが起動し直されていない")
		}
		eventually(t, "止まった子プロセスが残っている", gone(pid))
	})
	t.Run("閉じた後", func(t *testing.T) {
		proxy, _ := newProxy(t, childextension.Config{}, os.Args[0], name)
		pid := openPID(t, proxy)
		_ = proxy.Close()
		if !gone(pid)() {
			t.Errorf("閉じた後も, 子プロセス %d が残っている", pid)
		}
		_, err := open(t, proxy, "pid")
		wantUnavailable(t, "閉じた後", err, extension.NotResponding)
	})
}

type trackedStream struct {
	io.Reader
	path string
}

func (s trackedStream) Close() error { return os.WriteFile(s.path, nil, 0o600) }

func openHeaders(req extension.OpenRequest, path string) (extension.OpenResult, error) {
	if req.DerivedFromHeads["source"] != "head" {
		return extension.OpenResult{}, errors.New("derived_from の head が届かなかった")
	}
	if !req.AsItem {
		return extension.OpenResult{}, errors.New("item として開いたことが届きませんでした")
	}
	policy := "default-src 'none'"
	result := extension.OpenResult{ContentSecurityPolicy: &policy}
	if path == "saved" {
		result.RevisionID = "output"
		return result, nil
	}
	if req.HeadOnly {
		policy = ""
	} else {
		result.ContentSecurityPolicy = nil
	}
	result.Stream = trackedStream{strings.NewReader("body"), path}
	return result, nil
}

func TestOpenHeaders(t *testing.T) {
	proxy, _ := newProxy(t, childextension.Config{}, os.Args[0], name)
	for _, mode := range []string{"head", "body", "saved"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "closed")
			if mode == "saved" {
				path = mode
			}
			result, err := proxy.Open(t.Context(), extension.OpenRequest{Revision: revision("headers " + path), HeadOnly: mode == "head", DerivedFromHeads: map[string]string{"source": "head"}, AsItem: true})
			if err != nil {
				t.Fatal(err)
			}
			policy := result.ContentSecurityPolicy
			if mode == "saved" {
				if result.RevisionID != "output" || policy == nil || *policy != "default-src 'none'" {
					t.Errorf("保存済みの出力 = %+v", result)
				}
				return
			}
			if result.Stream == nil {
				t.Fatal("ストリームが無い")
			}
			defer func() { _ = result.Stream.Close() }()
			data, err := io.ReadAll(result.Stream)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "head" {
				if len(data) != 0 || policy == nil || *policy != "" {
					t.Errorf("HEAD: data = %q, policy = %v", data, policy)
				}
			} else if string(data) != "body" || policy != nil {
				t.Errorf("GET: data = %q, policy = %v", data, policy)
			}
			if _, err := os.Stat(path); err != nil {
				t.Errorf("読み終えたストリームの Close: %v", err)
			}
		})
	}
}
