//go:build unix

package child_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	pb "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	childpb "github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1"
	"github.com/yamaoki-lab/lyell/gen/lyell/childprocess/v1alpha1/childprocessv1alpha1connect"
	"github.com/yamaoki-lab/lyell/internal/childcontract"
	"github.com/yamaoki-lab/lyell/internal/childproc"
	"github.com/yamaoki-lab/lyell/server"
)

type recordingExtension struct {
	testExtension
	crash bool
}

func (e recordingExtension) Subscribe(req extension.SubscribeRequest) {
	go func() {
		ctx := context.Background()
		p, err := req.Reader.Progress(ctx)
		if err != nil {
			fmt.Println(err)
			return
		}
		fmt.Println("購読を再開", p.Processed)
		for after := p.Processed; ; {
			page, err := req.Reader.ReadAfter(ctx, after)
			if err != nil {
				return
			}
			if e.crash {
				fmt.Println("読み取り後に終了", page[0].RevisionID)
				os.Exit(1)
			}
			last := page[len(page)-1]
			if last.ItemID == "" || last.ItemKind != pb.ItemKind_ITEM_KIND_ASSET || last.Extension != "" {
				fmt.Printf("記録の内容が不正: %+v\n", last)
				return
			}
			after = last.Number
			if err := req.Reader.ReportProcessed(ctx, after); err != nil {
				fmt.Println(err)
				return
			}
			fmt.Println("処理済み", last.RevisionID, after)
		}
	}()
}

func probeRecorded() int {
	conns, err := childproc.Inherit()
	if err != nil {
		fmt.Println(err)
		return 1
	}
	defer func() { _ = conns.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := childprocessv1alpha1connect.NewRecordedReaderServiceClient(childproc.NewClient(conns.Call, 0, 0, nil), childcontract.BaseURL)
	_, err = client.Progress(ctx, connect.NewRequest(&childpb.ProgressRequest{}))
	fmt.Println("購読未設定の Progress", connect.CodeOf(err))
	return 0
}

func TestChildRecorded(t *testing.T) {
	path := buildTestChild(t)
	t.Run("without subscription", func(t *testing.T) {
		f := start(t, server.ChildExtension{Path: path, Args: []string{"serve", name, "recorded-probe"}})
		_, _ = f.create("probe")
		eventually(t, "未許可のリーダへのアクセス拒否が記録されない", func() bool {
			return strings.Contains(f.log.String(), "購読未設定の Progress unimplemented")
		})
	})
	t.Run("wake and resume", func(t *testing.T) { testRecordedResume(t, path) })
}

func testRecordedResume(t *testing.T, path string) {
	t.Helper()
	var started atomic.Int32
	var processNow atomic.Pointer[childproc.Process]
	f := start(t, server.ChildExtension{SubscribeRecorded: true, Start: func(_ context.Context, output func(string)) (server.ChildProcess, error) {
		mode := "recorded"
		if started.Add(1) == 1 {
			mode = "recorded-crash"
		}
		p, err := childproc.Start(childproc.Command{Path: path, Args: []string{"serve", name, mode}, Output: output})
		if err != nil {
			return nil, err
		}
		processNow.Store(p)
		return process{p}, nil
	}})
	const data = "recorded data"
	sum := fmt.Sprintf("%x", sha256.Sum256([]byte(data)))
	if resp := f.request(t.Context(), "PUT", "blobs/sha256/"+sum, data); resp.StatusCode >= 300 || started.Load() != 0 {
		t.Fatalf("記録前に起動したか PUT に失敗: %d, %d", started.Load(), resp.StatusCode)
	}
	for want := int64(1); want <= 2; want++ {
		resp, err := f.client.CreateItem(t.Context(), connect.NewRequest(&pb.CreateItemRequest{
			Kind: pb.ItemKind_ITEM_KIND_ASSET, Content: &pb.RevisionContent{BlobSha256: sum},
		}))
		if err != nil {
			t.Fatal(err)
		}
		id := resp.Msg.GetRevision().GetId()
		eventually(t, "子プロセスが記録の処理済み番号を報告しない", func() bool {
			return strings.Contains(f.log.String(), fmt.Sprintf("処理済み %s %d", id, want))
		})
		switch want {
		case 1:
			if !strings.Contains(f.log.String(), "読み取り後に終了 "+id) || started.Load() != 2 {
				t.Fatalf("未処理の記録を再び読み取れない: 起動 %d 回, log = %s", started.Load(), f.log.String())
			}
			processNow.Load().Stop()
		case 2:
			if !strings.Contains(f.log.String(), "購読を再開 1") || started.Load() != 3 {
				t.Errorf("処理済みの番号から購読を再開できない: 起動 %d 回, log = %s", started.Load(), f.log.String())
			}
		}
	}
}
