package server

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
	"github.com/yamaoki-lab/lyell/internal/jobqueue"
)

// workingExtension は, 開く処理とジョブを関数で行う拡張機能.
type workingExtension struct {
	openingExtension
	run func(context.Context, extension.JobRequest) error
}

func (e workingExtension) RunJob(ctx context.Context, req extension.JobRequest) error {
	return e.run(ctx, req)
}

// jobServer は, ジョブを実行する contentExtension と, 実行しない lyell.idle を登録したサーバ.
type jobServer struct {
	*Server
	run func(context.Context, extension.JobRequest) error
	db  string
	// open は, 拡張機能 name の item を作って開き, Open の中で during を呼ぶ. 応答の中身を返す.
	open func(name string, during func(context.Context, *apiv1alpha1.Revision, extension.OpenHandle) string) string
}

func startJobServer(t *testing.T, cores int) *jobServer {
	t.Helper()
	dir := t.TempDir()
	s := &jobServer{db: filepath.Join(dir, "lyell.db")}
	var during func(context.Context, *apiv1alpha1.Revision, extension.OpenHandle) string
	open := openingExtension(func(ctx context.Context, req extension.OpenRequest) (extension.OpenResult, error) {
		return extension.OpenResult{RevisionID: during(ctx, req.Revision, req.Handle)}, nil
	})
	server, hs := startTestServerWithConfig(t, Config{DBPath: s.db, BlobDir: filepath.Join(dir, "blobs"), JobCores: cores, Extensions: []extension.Registration{
		{Name: contentExtension, Extension: workingExtension{open, func(ctx context.Context, req extension.JobRequest) error { return s.run(ctx, req) }}},
		{Name: "lyell.idle", Extension: open},
	}})
	s.Server = server
	c := apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL)
	s.open = func(name string, f func(context.Context, *apiv1alpha1.Revision, extension.OpenHandle) string) string {
		t.Helper()
		created, err := c.CreateItem(t.Context(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: name}))
		if err != nil {
			t.Fatal(err)
		}
		called := false
		during = func(ctx context.Context, rev *apiv1alpha1.Revision, h extension.OpenHandle) string {
			called = true
			return f(ctx, rev, h)
		}
		_, body := fetch(t, hs, "GET", itemsPath+created.Msg.GetItem().GetId()+"/content")
		if !called {
			t.Fatalf("%s の Open が呼ばれなかった", name)
		}
		return body
	}
	return s
}

// ジョブが作った出力を, 完了を待った Open が返す.
func TestJobs_OpenWaitsForOutput(t *testing.T) {
	s := startJobServer(t, 0)
	key := []byte("key")
	var lent extension.OpenHandle
	s.run = func(ctx context.Context, req extension.JobRequest) error {
		lent = req.Handle
		if string(req.Key) != "key" {
			t.Errorf("ジョブのキー = %q, want key", req.Key)
		}
		if _, err := req.Handle.Read(ctx, revisionTarget(req.RevisionID)); err != nil {
			t.Errorf("対象の Read() error = %v", err)
		}
		if _, err := req.Handle.Read(ctx, revisionTarget(uuid.NewString())); !errors.Is(err, extension.ErrOutOfScope) {
			t.Errorf("範囲外の Read() error = %v, want ErrOutOfScope", err)
		}
		if req.OSNice != 3 {
			t.Errorf("OSNice = %d, want 3", req.OSNice)
		}
		// 待ってしまうと自身の終わりを待ち続けるので, 短い期限で打ち切る.
		waitCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		for _, k := range []string{"key", "absent"} {
			if _, err := req.Handle.WaitJob(waitCtx, []byte(k)); !errors.Is(err, extension.ErrWaitInJob) {
				t.Errorf("ジョブの中の WaitJob(%s) error = %v, want ErrWaitInJob", k, err)
			}
		}
		req.Report(0.5, "途中")
		if j, err := req.Handle.Job(key); err != nil || j.State != extension.JobRunning || j.Progress != 0.5 || j.Text != "途中" {
			t.Errorf("実行中の Job() = %+v, %v, want 進捗 0.5", j, err)
		}
		sum, _, err := req.Handle.WriteBlob(ctx, strings.NewReader("output"))
		if err != nil {
			return err
		}
		resp, err := req.Handle.CreateItem(ctx, &apiv1alpha1.CreateItemRequest{Kind: apiv1alpha1.ItemKind_ITEM_KIND_ASSET, Content: &apiv1alpha1.RevisionContent{BlobSha256: sum}})
		if err != nil {
			return err
		}
		return req.Handle.SetRecord(ctx, req.Key, resp.GetRevision().GetId())
	}
	var opened extension.OpenHandle
	body := s.open(contentExtension, func(ctx context.Context, rev *apiv1alpha1.Revision, h extension.OpenHandle) string {
		opened = h
		if _, err := h.SubmitJob(ctx, extension.JobSpec{Key: key, RevisionID: rev.GetId(), Nice: 3, Cores: 2}); err != nil {
			t.Errorf("SubmitJob() error = %v", err)
			return ""
		}
		if j, err := h.WaitJob(ctx, key); err != nil || j.State != extension.JobDone || j.Nice != 3 || j.Cores != 2 || string(j.Key) != "key" {
			t.Errorf("WaitJob() = %+v, %v, want 完了", j, err)
		}
		r, err := h.Record(ctx, key)
		if err != nil {
			t.Errorf("Record() error = %v", err)
		}
		return r.RevisionID
	})
	if body != "output" {
		t.Errorf("開いた中身 = %q, want output", body)
	}
	for name, h := range map[string]extension.OpenHandle{"ジョブ": lent, "Open": opened} {
		if _, err := h.Job(key); !errors.Is(err, extension.ErrHandleClosed) {
			t.Errorf("%s の後の Job() error = %v, want ErrHandleClosed", name, err)
		}
		if _, err := h.SubmitJob(t.Context(), extension.JobSpec{Key: key, RevisionID: uuid.NewString()}); !errors.Is(err, extension.ErrHandleClosed) {
			t.Errorf("%s の後の SubmitJob() error = %v, want ErrHandleClosed", name, err)
		}
	}
}

func TestJobs_StatesThroughHandle(t *testing.T) {
	s := startJobServer(t, 1)
	results := make(chan error)
	s.run = func(ctx context.Context, _ extension.JobRequest) error {
		select {
		case err := <-results:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	key, other := []byte("key"), []byte("other")
	s.open(contentExtension, func(ctx context.Context, rev *apiv1alpha1.Revision, h extension.OpenHandle) string {
		want := func(name string, j extension.Job, err error, state extension.JobState) {
			t.Helper()
			if err != nil || j.State != state {
				t.Errorf("%s = %+v, %v, want 状態 %d", name, j, err, state)
			}
		}
		submit := func(key []byte, state extension.JobState) {
			t.Helper()
			j, err := h.SubmitJob(ctx, extension.JobSpec{Key: key, RevisionID: rev.GetId()})
			want("SubmitJob()", j, err, state)
		}
		// 実行中のジョブが無ければ受け取られないので, 待ち続けずに失敗にする.
		finish := func(err error) {
			t.Helper()
			select {
			case results <- err:
			case <-time.After(30 * time.Second):
				t.Errorf("RunJob が %v を受け取らなかった", err)
			}
		}
		submit(key, extension.JobRunning)
		submit(other, extension.JobWaiting) // 上限の 1 つを使っている
		if j, err := h.SetJobNice(other, 2); err != nil || j.Nice != 2 || j.State != extension.JobWaiting {
			t.Errorf("SetJobNice() = %+v, %v, want 2", j, err)
		}
		j, err := h.CancelJob(other)
		want("待機中の CancelJob()", j, err, extension.JobCanceled)

		finish(&extension.UnavailableError{Reason: extension.InputMissing, Message: "入力が無い"})
		j, err = h.WaitJob(ctx, key)
		want("WaitJob()", j, err, extension.JobBlocked)
		var unavailable *extension.UnavailableError
		if !errors.As(j.Err, &unavailable) || unavailable.Reason != extension.InputMissing {
			t.Errorf("実行できない理由 = %v, want RunJob が返した InputMissing", j.Err)
		}
		j, err = h.RetryJob(key)
		want("RetryJob()", j, err, extension.JobRunning)
		errFailed := errors.New("失敗")
		finish(errFailed)
		j, err = h.WaitJob(ctx, key)
		want("WaitJob()", j, err, extension.JobFailed)
		if !errors.Is(j.Err, errFailed) {
			t.Errorf("失敗の理由 = %v, want %v", j.Err, errFailed)
		}
		submit(key, extension.JobRunning)
		j, err = h.CancelJob(key)
		want("実行中の CancelJob()", j, err, extension.JobCanceling)
		j, err = h.WaitJob(ctx, key)
		want("WaitJob()", j, err, extension.JobCanceled)
		submit(key, extension.JobRunning) // サーバを閉じる時に, 実行中のまま残す

		if _, err := h.Job([]byte("absent")); !errors.Is(err, extension.ErrNoJob) {
			t.Errorf("無いキーの Job() error = %v, want ErrNoJob", err)
		}
		if _, err := h.SubmitJob(ctx, extension.JobSpec{Key: other, RevisionID: uuid.NewString()}); !errors.Is(err, extension.ErrOutOfScope) {
			t.Errorf("範囲外の SubmitJob() error = %v, want ErrOutOfScope", err)
		}
		// 対象範囲にあっても, 別の拡張機能の item は対象にできない.
		foreign := makeOutput(ctx, t, h, "lyell.idle")
		if _, err := h.SubmitJob(ctx, extension.JobSpec{Key: other, RevisionID: foreign}); err == nil {
			t.Error("別の拡張機能の item への SubmitJob() error = nil, want error")
		}
		return ""
	})
	s.open("lyell.idle", func(ctx context.Context, rev *apiv1alpha1.Revision, h extension.OpenHandle) string {
		if _, err := h.SubmitJob(ctx, extension.JobSpec{Key: key, RevisionID: rev.GetId()}); !errors.Is(err, extension.ErrNoWorker) {
			t.Errorf("Worker でない拡張機能の SubmitJob() error = %v, want ErrNoWorker", err)
		}
		if _, err := h.CancelJob(key); !errors.Is(err, extension.ErrNoJob) {
			t.Errorf("別の拡張機能のジョブの CancelJob() error = %v, want ErrNoJob", err)
		}
		return ""
	})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if j, err := s.jobs.Owner(contentExtension).Find(key); err != nil || jobToExtension(j).State != extension.JobCanceled {
		t.Errorf("閉じた後のジョブ = %v, %v, want キャンセル", j, err)
	}
}

// 待っている間に変えた nice 値が, OS に設定できる値で渡る.
func TestJobs_PassesNiceAtStart(t *testing.T) {
	s := startJobServer(t, 0)
	got := make(chan int, 1)
	s.run = func(_ context.Context, req extension.JobRequest) error {
		got <- req.OSNice
		return nil
	}
	s.SetLowPower(true)
	s.open(contentExtension, func(ctx context.Context, rev *apiv1alpha1.Revision, h extension.OpenHandle) string {
		for _, tt := range []struct{ nice, want int }{{extension.JobIdle - 1, extension.JobIdle - 1}, {-5, 0}} {
			key := []byte("key")
			if j, err := h.SubmitJob(ctx, extension.JobSpec{Key: key, RevisionID: rev.GetId(), Nice: extension.JobIdle}); err != nil || j.State != extension.JobWaiting {
				t.Fatalf("SubmitJob() = %+v, %v, want 待機中", j, err)
			}
			if j, err := h.SetJobNice(key, tt.nice); err != nil || j.State != extension.JobRunning {
				t.Fatalf("SetJobNice(%d) = %+v, %v, want 実行中", tt.nice, j, err)
			}
			if nice := <-got; nice != tt.want {
				t.Errorf("nice 値 %d のジョブの OSNice = %d, want %d", tt.nice, nice, tt.want)
			}
			if _, err := h.WaitJob(ctx, key); err != nil {
				t.Fatal(err)
			}
		}
		return ""
	})
}

// 待っている間に revision が消えても, 元の item の範囲でジョブを実行する.
func TestJobs_RevisionDeletedWhileWaiting(t *testing.T) {
	s := startJobServer(t, 0)
	conn, err := sql.Open("sqlite", s.db)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	var originalItem string
	s.run = func(ctx context.Context, req extension.JobRequest) error {
		_, err := req.Handle.Read(ctx, revisionTarget(req.RevisionID))
		if !errors.Is(err, extension.ErrNotOnMachine) {
			t.Errorf("削除後の Read() error = %v, want ErrNotOnMachine", err)
		}
		const derived = apiv1alpha1.LinkType_LINK_TYPE_DERIVED_FROM
		const belongs = apiv1alpha1.LinkType_LINK_TYPE_BELONGS_TO
		out, err := req.Handle.CreateItem(ctx, &apiv1alpha1.CreateItemRequest{
			Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: contentExtension,
		})
		if err != nil {
			return err
		}
		links := out.GetRevision().GetLinks().GetLinks()
		if len(links) != 2 || !slices.ContainsFunc(links, func(link *apiv1alpha1.Link) bool { return proto.Equal(link, itemLink(derived, originalItem)) }) ||
			!slices.ContainsFunc(links, func(link *apiv1alpha1.Link) bool { return proto.Equal(link, itemLink(belongs, originalItem)) }) {
			t.Errorf("出力のリンク = %v, want 元の item %q へのリンク 2 件", links, originalItem)
		}
		items, err := req.Handle.OwnItems(ctx, extension.OwnItemsRequest{Target: itemLink(derived, originalItem).GetTarget()})
		if err != nil {
			return err
		}
		if len(items) != 1 || items[0].GetItemId() != out.GetItem().GetId() {
			t.Errorf("OwnItems() = %v, want 作成した出力", items)
		}
		return nil
	}
	s.SetLowPower(true)
	key := []byte("key")
	s.open(contentExtension, func(ctx context.Context, rev *apiv1alpha1.Revision, h extension.OpenHandle) string {
		originalItem = rev.GetItemId()
		jobKey := []byte("key")
		j, err := h.SubmitJob(ctx, extension.JobSpec{Key: jobKey, RevisionID: rev.GetId(), Nice: extension.JobIdle})
		if err != nil || j.State != extension.JobWaiting {
			t.Errorf("省電力モードの SubmitJob() = %+v, %v, want 待機中", j, err)
			return ""
		}
		copy(jobKey, "new")
		id, err := parseID(rev.GetId())
		if err != nil {
			t.Errorf("revision ID = %v", err)
			return ""
		}
		if _, err := conn.Exec("PRAGMA foreign_keys = OFF"); err != nil {
			t.Errorf("外部キーの無効化: %v", err)
			return ""
		}
		if _, err := conn.Exec("DELETE FROM revisions WHERE id = ?", id[:]); err != nil {
			t.Errorf("revision の削除: %v", err)
			return ""
		}
		if _, err := h.SubmitJob(ctx, extension.JobSpec{Key: []byte("missing"), RevisionID: rev.GetId()}); !errors.Is(err, extension.ErrNotOnMachine) {
			t.Errorf("削除後の SubmitJob() error = %v, want ErrNotOnMachine", err)
		}
		return ""
	})
	s.SetLowPower(false)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if j, err := s.jobs.Owner(contentExtension).Wait(ctx, key); err != nil || j.State != jobqueue.StateDone {
		t.Errorf("Wait() = %+v, %v, want 完了", j, err)
	}
}
