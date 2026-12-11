package server

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	"github.com/yamaoki-lab/lyell/extension"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
)

// borrowingExtension は, リーダとジョブを使う拡張機能.
type borrowingExtension struct {
	*subscribingExtension
	run func(context.Context, extension.JobRequest) error
}

func (e borrowingExtension) RunJob(ctx context.Context, req extension.JobRequest) error {
	return e.run(ctx, req)
}

type borrowServer struct {
	*Server
	client apiv1alpha1connect.ItemServiceClient
	reader extension.RecordedReader
	db     string
	jobs   chan string // 実行したジョブの対象
	run    func(context.Context, extension.JobRequest) error
}

func startBorrowServer(t *testing.T) *borrowServer {
	t.Helper()
	dir := t.TempDir()
	s := &borrowServer{db: filepath.Join(dir, "lyell.db"), jobs: make(chan string, 1)}
	s.run = func(_ context.Context, req extension.JobRequest) error {
		s.jobs <- req.RevisionID
		return nil
	}
	ext := borrowingExtension{newSubscribingExtension(), func(ctx context.Context, req extension.JobRequest) error { return s.run(ctx, req) }}
	server, hs := startTestServerWithConfig(t, Config{DBPath: s.db, BlobDir: filepath.Join(dir, "blobs"), Extensions: []extension.Registration{{Name: contentExtension, Extension: ext}}})
	s.Server, s.client, s.reader = server, apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL), ext.reader
	return s
}

func (s *borrowServer) borrow(t *testing.T, rev *apiv1alpha1.Revision) extension.Borrowed {
	t.Helper()
	b, err := s.reader.Borrow(t.Context(), rev.GetId())
	if err != nil {
		t.Fatal(err)
	}
	if b.Revision.GetId() != rev.GetId() || b.Revision.GetContent().GetBlobSha256() != rev.GetContent().GetBlobSha256() {
		t.Errorf("借りた revision = %v, want %v", b.Revision, rev)
	}
	return b
}

// wantClosed は, 借りたハンドルのどの操作も使えないことを確かめる.
func wantClosed(t *testing.T, b extension.Borrowed) {
	t.Helper()
	ctx, id := t.Context(), b.Revision.GetId()
	_, read := b.Handle.Read(ctx, revisionTarget(id))
	_, open := b.Handle.OpenBlob(ctx, id)
	_, own := b.Handle.OwnItems(ctx, extension.OwnItemsRequest{Target: revisionTarget(id)})
	_, lend := b.Handle.LendBlob(ctx, id)
	_, _, write := b.Handle.WriteBlob(ctx, strings.NewReader("x"))
	_, create := b.Handle.CreateItem(ctx, &apiv1alpha1.CreateItemRequest{})
	_, submit := b.Handle.SubmitJob(ctx, extension.JobSpec{RevisionID: id})
	for call, err := range map[string]error{
		"Read": read, "OpenBlob": open, "OwnItems": own, "LendBlob": lend, "WriteBlob": write, "CreateItem": create, "SubmitJob": submit,
		"SetRecord": b.Handle.SetRecord(ctx, []byte("key"), id),
	} {
		if !errors.Is(err, extension.ErrHandleClosed) {
			t.Errorf("貸し出しが終わった後の %s の error = %v, want ErrHandleClosed", call, err)
		}
	}
}

func TestBorrow(t *testing.T) {
	s := startBorrowServer(t)
	ctx := t.Context()
	asset, other := createItem(t, s.Server, s.client, "input").GetRevision(), createItem(t, s.Server, s.client, "other").GetRevision()
	created, err := s.client.CreateItem(ctx, connect.NewRequest(&apiv1alpha1.CreateItemRequest{
		Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: contentExtension,
		Links: &apiv1alpha1.LinkList{Links: []*apiv1alpha1.Link{itemLink(apiv1alpha1.LinkType_LINK_TYPE_DERIVED_FROM, asset.GetItemId())}},
	}))
	if err != nil {
		t.Fatal(err)
	}
	own := created.Msg.GetRevision()

	b := s.borrow(t, asset)
	blob, err := b.Handle.OpenBlob(ctx, asset.GetId())
	if err != nil {
		t.Fatal(err)
	}
	if body, err := io.ReadAll(blob); err != nil || string(body) != "input" {
		t.Errorf("借りた revision の blob = %q, %v", body, err)
	}
	_ = blob.Close()
	for name, target := range map[string]*apiv1alpha1.LinkTarget{"他の revision": revisionTarget(other.GetId()), "リンク元": revisionTarget(own.GetId())} {
		if _, err := b.Handle.Read(ctx, target); !errors.Is(err, extension.ErrOutOfScope) {
			t.Errorf("%s の Read() error = %v, want ErrOutOfScope", name, err)
		}
	}

	// つながる自身の item を探し, そのジョブを投入する.
	found, err := b.Handle.OwnItems(ctx, extension.OwnItemsRequest{Target: itemTarget(asset.GetItemId())})
	if err != nil || len(found) != 1 || found[0].GetId() != own.GetId() {
		t.Fatalf("OwnItems() = %v, %v, want %s", found, err, own.GetId())
	}
	if _, err := b.Handle.SubmitJob(ctx, extension.JobSpec{Key: []byte("asset"), RevisionID: asset.GetId()}); err == nil {
		t.Error("他の item のジョブを投入できた")
	}
	if _, err := b.Handle.SubmitJob(ctx, extension.JobSpec{Key: []byte("own"), RevisionID: own.GetId()}); err != nil {
		t.Fatal(err)
	}
	if job, err := b.Handle.WaitJob(ctx, []byte("own")); err != nil || job.State != extension.JobDone || <-s.jobs != own.GetId() {
		t.Errorf("WaitJob() = %+v, %v, want 完了", job, err)
	}

	// 出力は, 借りた revision の item から作ったものになる. リーダでは, 自身が作ったと分かる.
	sum, _, err := b.Handle.WriteBlob(ctx, strings.NewReader("output"))
	if err != nil {
		t.Fatal(err)
	}
	made, err := b.Handle.CreateItem(ctx, &apiv1alpha1.CreateItemRequest{Kind: apiv1alpha1.ItemKind_ITEM_KIND_ASSET, Content: &apiv1alpha1.RevisionContent{BlobSha256: sum}})
	if err != nil {
		t.Fatal(err)
	}
	links := made.GetRevision().GetLinks().GetLinks()
	if len(links) != 2 || links[0].GetTarget().GetItemId() != asset.GetItemId() || links[1].GetTarget().GetItemId() != asset.GetItemId() {
		t.Errorf("出力のリンク = %v, want %s への 2 つ", links, asset.GetItemId())
	}
	output := recordedAsset(4, made.GetRevision())
	output.MadeBy = contentExtension
	wantRead(t, startRead(t, s.reader, 3), output)

	file, err := b.Handle.LendBlob(ctx, asset.GetId())
	if err != nil {
		t.Fatal(err)
	}
	b.Return()
	b.Return()
	wantClosed(t, b)
	if _, err := os.Stat(file.Path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("返却した後の貸し出したファイル: %v, want 削除済み", err)
	}
}

// 記録された後に無くなった revision は, 次に進めるよう ErrNotOnMachine になる. head でなくなっただけの revision は借りられる.
func TestBorrow_MissingRevision(t *testing.T) {
	s := startBorrowServer(t)
	old := createItem(t, s.Server, s.client, "old").GetRevision()
	commit(t, s.client, &apiv1alpha1.CommitRevisionRequest{ItemId: old.GetItemId(), ExpectedHead: old.GetId(), Content: &apiv1alpha1.RevisionContent{Name: "head"}})
	s.borrow(t, old).Return()
	thinRevision(t, s.db, old.GetId())
	for name, id := range map[string]string{"間引かれた": old.GetId(), "削除された": uuid.NewString()} {
		if _, err := s.reader.Borrow(t.Context(), id); !errors.Is(err, extension.ErrNotOnMachine) {
			t.Errorf("%s revision の Borrow() error = %v, want ErrNotOnMachine", name, err)
		}
	}
	if len(s.loans.open) != 0 {
		t.Errorf("残っている貸し出し = %d, want 0", len(s.loans.open))
	}
}

// GC の候補は, 行が残っていても貸し出さない.
func TestBorrow_UnprotectedRevision(t *testing.T) {
	s := startBorrowServer(t)
	first := createItem(t, s.Server, s.client, "first").GetRevision()
	head := commit(t, s.client, &apiv1alpha1.CommitRevisionRequest{
		ItemId: first.GetItemId(), ExpectedHead: first.GetId(), Content: &apiv1alpha1.RevisionContent{Name: "head"},
	})
	s.borrow(t, head).Return()

	// head を戻し, どこからも保持されない revision を作る.
	db, err := sql.Open("sqlite", s.db)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	old, item := uuid.MustParse(first.GetId()), uuid.MustParse(first.GetItemId())
	if _, err := db.Exec("UPDATE items SET head = ? WHERE id = ?", old[:], item[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := s.reader.Borrow(t.Context(), head.GetId()); !errors.Is(err, extension.ErrNotOnMachine) {
		t.Errorf("保護されていない revision の Borrow() error = %v, want ErrNotOnMachine", err)
	}
	if len(s.loans.open) != 0 {
		t.Errorf("残っている貸し出し = %d, want 0", len(s.loans.open))
	}
}

// 借りたハンドルをジョブの中で使っても, 他のジョブを待てない.
func TestBorrow_WaitInJob(t *testing.T) {
	s := startBorrowServer(t)
	created, err := s.client.CreateItem(t.Context(), connect.NewRequest(&apiv1alpha1.CreateItemRequest{Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: contentExtension}))
	if err != nil {
		t.Fatal(err)
	}
	b := s.borrow(t, created.Msg.GetRevision())
	defer b.Return()
	s.run = func(ctx context.Context, req extension.JobRequest) error {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		// ジョブのハンドルは, 他の context でも断る.
		other, cancelOther := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancelOther()
		if _, err := req.Handle.WaitJob(other, req.Key); !errors.Is(err, extension.ErrWaitInJob) {
			t.Errorf("ジョブのハンドルの WaitJob() error = %v, want ErrWaitInJob", err)
		}
		_, err := b.Handle.WaitJob(ctx, []byte("key"))
		return err
	}
	if _, err := b.Handle.SubmitJob(t.Context(), extension.JobSpec{Key: []byte("key"), RevisionID: b.Revision.GetId()}); err != nil {
		t.Fatal(err)
	}
	if job, err := b.Handle.WaitJob(t.Context(), []byte("key")); err != nil || !errors.Is(job.Err, extension.ErrWaitInJob) {
		t.Errorf("ジョブの中の WaitJob() error = %v, %v, want ErrWaitInJob", job.Err, err)
	}
}

func TestBorrow_EndsWithServer(t *testing.T) {
	s := startBorrowServer(t)
	asset := createItem(t, s.Server, s.client, "input").GetRevision()
	b := s.borrow(t, asset)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	wantClosed(t, b)
	b.Return()
	if _, err := s.reader.Borrow(t.Context(), asset.GetId()); !errors.Is(err, extension.ErrReaderClosed) {
		t.Errorf("閉じた後の Borrow() error = %v, want ErrReaderClosed", err)
	}
	// 閉じるのと同時に借りても, 貸し出しは残らない.
	if s.loans.add(&openHandle{}) {
		t.Error("閉じた後に貸し出しを始められた")
	}
}
