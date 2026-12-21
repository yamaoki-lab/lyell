package rendition_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/extension/collection"
	"github.com/yamaoki-lab/lyell/extension/rendition"
	apiv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
	collectionv1alpha1 "github.com/yamaoki-lab/lyell/gen/lyell/collection/v1alpha1"
	"github.com/yamaoki-lab/lyell/server"
)

const name = "test.join"

// joinKey は, ボックスの item と, derived_from のリンク先の現在の head からキーを作る.
func joinKey(ctx context.Context, box rendition.Box) ([]byte, error) {
	key := box.Revision.GetItemId()
	for _, link := range box.Revision.GetLinks().GetLinks() {
		rev, err := box.Handle.Read(ctx, link.GetTarget())
		if err != nil {
			return nil, err
		}
		key += "/" + rev.GetId()
	}
	return []byte(key), nil
}

// join は, 入力をつなげたファイル out.txt を作業ディレクトリに作る.
func join(ctx context.Context, req rendition.MakeRequest) error {
	dir, err := req.Handle.WorkDir()
	if err != nil {
		return err
	}
	var joined []byte
	for _, link := range req.Revision.GetLinks().GetLinks() {
		rev, err := req.Handle.Read(ctx, link.GetTarget())
		if err != nil {
			return err
		}
		lent, err := req.Handle.LendBlob(ctx, rev.GetId())
		if err != nil {
			return err
		}
		data, err := os.ReadFile(lent.Path)
		if err != nil {
			return err
		}
		joined = append(joined, data...)
	}
	return os.WriteFile(filepath.Join(dir, "out.txt"), joined, 0o600)
}

func makeJoined(ctx context.Context, req rendition.MakeRequest) (string, error) {
	if err := join(ctx, req); err != nil {
		return "", err
	}
	return req.CreateFile(ctx, "out.txt", "")
}

type fixture struct {
	t      *testing.T
	dir    string
	hs     *httptest.Server
	client apiv1alpha1connect.ItemServiceClient
	made   *atomic.Int32 // Make を呼んだ回数
}

func start(t *testing.T, app rendition.App) fixture {
	t.Helper()
	f := fixture{t: t, dir: t.TempDir(), made: &atomic.Int32{}}
	app.Name = name
	if app.Key == nil {
		app.Key = joinKey
	}
	run := app.Make
	if run == nil {
		run = makeJoined
	}
	app.Make = func(ctx context.Context, req rendition.MakeRequest) (string, error) {
		f.made.Add(1)
		return run(ctx, req)
	}
	registration, err := rendition.New(app)
	if err != nil {
		t.Fatal(err)
	}
	s, err := server.Open(t.Context(), server.Config{
		DBPath: filepath.Join(f.dir, "lyell.db"), BlobDir: filepath.Join(f.dir, "blobs"),
		Extensions: []extension.Registration{registration, collection.Registration()}, JobCores: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	mux := http.NewServeMux()
	s.Register(mux)
	f.hs = httptest.NewServer(mux)
	t.Cleanup(f.hs.Close)
	f.client = apiv1alpha1connect.NewItemServiceClient(f.hs.Client(), f.hs.URL)
	return f
}

// do は, 応答の状態と本体を返す. 別の goroutine からも呼べる.
func (f fixture) do(method, path, body string) (int, string) {
	req, err := http.NewRequestWithContext(f.t.Context(), method, f.hs.URL+"/lyell/api/v1alpha1/"+path, strings.NewReader(body))
	if err != nil {
		return 0, err.Error()
	}
	resp, err := f.hs.Client().Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer func() { _ = resp.Body.Close() }()
	got, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, err.Error()
	}
	return resp.StatusCode, string(got)
}

func (f fixture) blob(data string) *apiv1alpha1.RevisionContent {
	f.t.Helper()
	sum := sha256.Sum256([]byte(data))
	sha := hex.EncodeToString(sum[:])
	if status, body := f.do("PUT", "blobs/sha256/"+sha, data); status >= 300 || status == 0 {
		f.t.Fatalf("PUT = %d %s", status, body)
	}
	return &apiv1alpha1.RevisionContent{BlobSha256: sha}
}

func (f fixture) create(req *apiv1alpha1.CreateItemRequest) *apiv1alpha1.Item {
	f.t.Helper()
	resp, err := f.client.CreateItem(f.t.Context(), connect.NewRequest(req))
	if err != nil {
		f.t.Fatal(err)
	}
	return resp.Msg.GetItem()
}

func (f fixture) asset(data string) *apiv1alpha1.Item {
	f.t.Helper()
	return f.create(&apiv1alpha1.CreateItemRequest{Kind: apiv1alpha1.ItemKind_ITEM_KIND_ASSET, Content: f.blob(data)})
}

func (f fixture) box(inputs ...string) string {
	f.t.Helper()
	list := &apiv1alpha1.LinkList{}
	for _, id := range inputs {
		list.Links = append(list.Links, &apiv1alpha1.Link{
			Type: apiv1alpha1.LinkType_LINK_TYPE_DERIVED_FROM, Target: &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_ItemId{ItemId: id}},
		})
	}
	return f.create(&apiv1alpha1.CreateItemRequest{Kind: apiv1alpha1.ItemKind_ITEM_KIND_EXTENSION, Extension: name, Links: list}).GetId()
}

// wantOpen は, ボックスを開いた応答と, それまでに Make を呼んだ回数を確かめる.
func (f fixture) wantOpen(when, box string, status int, body string, made int32) {
	f.t.Helper()
	got, text := f.do("GET", "items/"+box+"/content", "")
	if got != status || !strings.Contains(text, body) {
		f.t.Errorf("%s: 応答 = %d %s, want %d %s", when, got, text, status, body)
	}
	if n := f.made.Load(); n != made {
		f.t.Errorf("%s: Make の回数 = %d, want %d", when, n, made)
	}
}

// openAsync は, 別の goroutine でボックスを開き, 応答の本体を送る.
func (f fixture) openAsync(box string) <-chan string {
	result := make(chan string, 1)
	go func() {
		_, body := f.do("GET", "items/"+box+"/content", "")
		result <- body
	}()
	return result
}

func receive[T any](t *testing.T, c <-chan T) T {
	t.Helper()
	select {
	case v := <-c:
		return v
	case <-time.After(64 * time.Second):
		t.Fatal("64 秒待っても届きません")
		panic("unreachable")
	}
}

func TestNew_RequiresFunctions(t *testing.T) {
	if _, err := rendition.New(rendition.App{Key: joinKey, Make: makeJoined}); err == nil {
		t.Error("Name の無い New() error = nil, want エラー")
	}
	if _, err := rendition.New(rendition.App{Name: name, Make: makeJoined}); err == nil {
		t.Error("Key の無い New() error = nil, want エラー")
	}
	if _, err := rendition.New(rendition.App{Name: name, Key: joinKey}); err == nil {
		t.Error("Make の無い New() error = nil, want エラー")
	}
}

func TestOpen_MakesOnceAndReusesOutput(t *testing.T) {
	f := start(t, rendition.App{})
	a, b := f.asset("a"), f.asset("b")
	box := f.box(a.GetId(), b.GetId())
	f.wantOpen("出力が無い", box, 200, "ab", 1)
	f.wantOpen("記録がある", box, 200, "ab", 1)

	list, err := f.client.ListItems(t.Context(), connect.NewRequest(&apiv1alpha1.ListItemsRequest{Filter: "item.kind = ITEM_KIND_ASSET", OrderBy: "item.id desc", PageSize: 1}))
	if err != nil {
		t.Fatal(err)
	}
	output := list.Msg.GetEntries()[0]
	if output.GetItem().GetMadeBy() != name || output.GetHeadRevision().GetContent().GetName() != ".out.txt" {
		t.Errorf("出力 = %v, want %s が作った .out.txt", output, name)
	}

	content := f.blob("c")
	if _, err := f.client.CommitRevision(t.Context(), connect.NewRequest(&apiv1alpha1.CommitRevisionRequest{ItemId: a.GetId(), ExpectedHead: a.GetHead(), Content: content})); err != nil {
		t.Fatal(err)
	}
	f.wantOpen("入力の更新後", box, 200, "cb", 2)
}

func TestOpen_MarksRecordAndRemakesLostOutput(t *testing.T) {
	f := start(t, rendition.App{})
	box := f.box(f.asset("a").GetId())
	f.wantOpen("出力が無い", box, 200, "a", 1)
	db, err := sql.Open("sqlite", filepath.Join(f.dir, "lyell.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec("UPDATE extension_records SET marked_at = 0"); err != nil {
		t.Fatal(err)
	}
	f.wantOpen("記録がある", box, 200, "a", 1)
	var marked int64
	if err := db.QueryRow("SELECT marked_at FROM extension_records").Scan(&marked); err != nil || marked == 0 {
		t.Errorf("使用中の印の時刻 = %d, %v, want 開いた時刻", marked, err)
	}
	if _, err := db.Exec("UPDATE revisions SET created_at = NULL, author_user = NULL, author_machine = NULL, blob_sha256 = NULL, blob_size = NULL, body = NULL WHERE item_id IN (SELECT id FROM items WHERE made_by IS NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	f.wantOpen("出力が間引かれた", box, 200, "a", 2)
}

func TestOpen_ReturnsCollection(t *testing.T) {
	f := start(t, rendition.App{Make: func(ctx context.Context, req rendition.MakeRequest) (string, error) {
		dir, err := req.Handle.WorkDir()
		if err != nil {
			return "", err
		}
		var refs []*collectionv1alpha1.Reference
		for _, file := range []string{"1.txt", "2.txt"} {
			if err := os.WriteFile(filepath.Join(dir, file), []byte(file), 0o600); err != nil {
				return "", err
			}
			id, err := req.CreateFile(ctx, file, "")
			if err != nil {
				return "", err
			}
			refs = append(refs, &collectionv1alpha1.Reference{Target: &collectionv1alpha1.Reference_RevisionId{RevisionId: id}})
		}
		id, err := req.CreateCollection(ctx, "test.tiles", "", refs)
		if err != nil {
			return "", err
		}
		rev, err := req.Handle.Read(ctx, &apiv1alpha1.LinkTarget{Id: &apiv1alpha1.LinkTarget_RevisionId{RevisionId: id}})
		if err == nil && rev.GetContent().GetName() != ".collection" {
			t.Errorf("コレクションの名前 = %q, want .collection", rev.GetContent().GetName())
		}
		return id, err
	}})
	_, body := f.do("GET", "items/"+f.box()+"/content", "")
	listing := &collectionv1alpha1.Listing{}
	if err := protojson.Unmarshal([]byte(body), listing); err != nil {
		t.Fatalf("一覧ではない応答 %s: %v", body, err)
	}
	if e := listing.GetEntries(); listing.GetFormat() != "test.tiles" || len(e) != 2 || e[0].GetName() != ".1.txt" || e[1].GetName() != ".2.txt" {
		t.Errorf("一覧 = %v, want .1.txt と .2.txt", listing)
	}
}

func TestOpen_Unavailable(t *testing.T) {
	unmet := &extension.UnavailableError{Reason: extension.EnvironmentUnmet, Message: "ツールがありません"}
	t.Run("CanMake", func(t *testing.T) {
		f := start(t, rendition.App{CanMake: func(context.Context, rendition.Box) error { return unmet }})
		f.wantOpen("生成できない", f.box(), 400, "ツールがありません", 0)
	})
	t.Run("実行できないジョブ", func(t *testing.T) {
		// 開くたびにもう一度試し, その時の理由か, できた出力を返す.
		results := []error{unmet, extension.ErrNotOnMachine, nil}
		f := start(t, rendition.App{Make: func(ctx context.Context, req rendition.MakeRequest) (string, error) {
			err := results[0]
			if results = results[1:]; err != nil {
				return "", err
			}
			return makeJoined(ctx, req)
		}})
		box := f.box(f.asset("a").GetId())
		f.wantOpen("ジョブが判定", box, 400, "ツールがありません", 1)
		f.wantOpen("ツールが揃った", box, 400, "入力がこのマシンにありません", 2)
		f.wantOpen("入力も揃った", box, 200, "a", 3)
	})
	t.Run("入力が無い", func(t *testing.T) {
		f := start(t, rendition.App{})
		f.wantOpen("キーの計算", f.box(uuid.NewString()), 400, "入力がこのマシンにありません", 0)
	})
	t.Run("ジョブで入力が無い", func(t *testing.T) {
		f := start(t, rendition.App{Make: func(context.Context, rendition.MakeRequest) (string, error) { return "", extension.ErrNotOnMachine }})
		f.wantOpen("生成", f.box(), 400, "入力がこのマシンにありません", 1)
	})
}

func TestOpen_RetriesFailedJob(t *testing.T) {
	var failed atomic.Bool
	f := start(t, rendition.App{Make: func(ctx context.Context, req rendition.MakeRequest) (string, error) {
		if !failed.Swap(true) {
			return "", errors.New("秘密のパス")
		}
		return makeJoined(ctx, req)
	}})
	box := f.box(f.asset("a").GetId())
	status, body := f.do("GET", "items/"+box+"/content", "")
	if status != 500 || strings.Contains(body, "秘密") {
		t.Errorf("失敗した時の応答 = %d %s, want 詳細の無い 500", status, body)
	}
	f.wantOpen("開き直す", box, 200, "a", 2)
}

// TestOpen_FollowsInputChangedWhileWaiting は, 順番を待つ間に入力が変わると, 待っていた Open が新しい入力の出力を返すことを確かめる.
func TestOpen_FollowsInputChangedWhileWaiting(t *testing.T) {
	started, release := make(chan struct{}, 2), make(chan struct{})
	var keys atomic.Int32
	f := start(t, rendition.App{
		Key: func(ctx context.Context, box rendition.Box) ([]byte, error) {
			defer keys.Add(1)
			return joinKey(ctx, box)
		},
		Make: func(ctx context.Context, req rendition.MakeRequest) (string, error) {
			started <- struct{}{}
			<-release
			return makeJoined(ctx, req)
		},
	})
	a, other := f.asset("old"), f.asset("other")
	content := f.blob("new")
	// 1 つしか無い実行枠を占有する.
	first := f.openAsync(f.box(other.GetId()))
	receive(t, started)
	before := keys.Load()
	second := f.openAsync(f.box(a.GetId()))
	for keys.Load() == before {
		time.Sleep(time.Millisecond)
	}
	if _, err := f.client.CommitRevision(t.Context(), connect.NewRequest(&apiv1alpha1.CommitRevisionRequest{ItemId: a.GetId(), ExpectedHead: a.GetHead(), Content: content})); err != nil {
		t.Fatal(err)
	}
	close(release)
	if got := receive(t, first); got != "other" {
		t.Errorf("1 つ目 = %s, want other", got)
	}
	if got := receive(t, second); got != "new" || f.made.Load() != 2 {
		t.Errorf("2 つ目 = %s, Make の回数 = %d, want new, 2", got, f.made.Load())
	}
}

// TestOpen_ReplacesDifferentJob は, 同じキーでも処理が違うジョブをキャンセルし, 投入し直すことを確かめる.
func TestOpen_ReplacesDifferentJob(t *testing.T) {
	started := make(chan struct{}, 2)
	var replaced atomic.Bool
	f := start(t, rendition.App{
		SameJob: func(rendition.Box, extension.Job) bool { return replaced.Swap(true) },
		Make: func(ctx context.Context, req rendition.MakeRequest) (string, error) {
			started <- struct{}{}
			if !replaced.Load() {
				<-ctx.Done()
				// すぐには終わらないジョブでも, 終わってから投入し直す.
				time.Sleep(50 * time.Millisecond)
				return "", ctx.Err()
			}
			return makeJoined(ctx, req)
		},
	})
	box := f.box(f.asset("a").GetId())
	first := f.openAsync(box)
	receive(t, started)
	f.wantOpen("違う処理のジョブがある", box, 200, "a", 2)
	if got := receive(t, first); got == "a" {
		t.Error("キャンセルされたジョブを待つ Open が成功した")
	}
}

// TestOpen_JoinsWaitingJob は, 同じ処理のジョブの nice 値を下げて待つことと, 出力ができた後に始まったジョブが作り直さないことを確かめる.
func TestOpen_JoinsWaitingJob(t *testing.T) {
	const low = 1
	var submitting atomic.Bool
	submitting.Store(true)
	submitted := make(chan extension.Job, 2)
	f := start(t, rendition.App{
		// ボックスを開く前に, 急がないジョブを投入する.
		Key: func(ctx context.Context, box rendition.Box) ([]byte, error) {
			key, err := joinKey(ctx, box)
			if err != nil || !submitting.Swap(false) {
				return key, err
			}
			job, err := box.Handle.SubmitJob(ctx, extension.JobSpec{Key: key, RevisionID: box.Revision.GetId(), Nice: low})
			if _, recordErr := box.Handle.Record(ctx, key); recordErr == nil {
				job, err = box.Handle.WaitJob(ctx, key)
			}
			submitted <- job
			return key, err
		},
		Make: func(ctx context.Context, req rendition.MakeRequest) (string, error) {
			key, err := joinKey(ctx, req.Box)
			if err != nil {
				return "", err
			}
			for {
				job, err := req.Handle.Job(key)
				if err != nil {
					return "", err
				}
				if job.Nice < low {
					if job.Nice != extension.JobAwaited {
						t.Errorf("合流後の nice 値 = %d, want JobAwaited", job.Nice)
					}
					break
				}
				select {
				case <-time.After(time.Millisecond):
				case <-ctx.Done():
					return "", ctx.Err()
				}
			}
			return makeJoined(ctx, req)
		},
	})
	box := f.box(f.asset("a").GetId())
	if got := receive(t, f.openAsync(box)); got != "a" || f.made.Load() != 1 {
		t.Errorf("応答 = %s, Make の回数 = %d, want a, 1", got, f.made.Load())
	}
	receive(t, submitted)

	submitting.Store(true)
	f.wantOpen("出力がある", box, 200, "a", 1)
	if job := receive(t, submitted); job.State != extension.JobDone {
		t.Errorf("出力ができた後のジョブ = %v, want 完了", job)
	}
}
