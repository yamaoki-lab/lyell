//go:build unix

package child_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect"

	"github.com/yamaoki-lab/lyell/extension"
	pb "github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1"
	"github.com/yamaoki-lab/lyell/internal/childextension"
	"github.com/yamaoki-lab/lyell/server"
)

func useFiles(ctx context.Context, h extension.OpenHandle, id string) (extension.OpenResult, error) {
	if id == "closed" {
		if _, err := h.WorkDir(); !errors.Is(err, extension.ErrHandleClosed) {
			return extension.OpenResult{}, fmt.Errorf("WorkDir: %v", err)
		}
		return text("closed")
	}
	if _, err := h.LendBlob(ctx, id); !errors.Is(err, extension.ErrOutOfScope) {
		return extension.OpenResult{}, fmt.Errorf("未読の blob の貸し出し: %v", err)
	}
	target := &pb.LinkTarget{Id: &pb.LinkTarget_RevisionId{RevisionId: id}}
	if _, err := h.Read(ctx, target); err != nil {
		return extension.OpenResult{}, err
	}
	file, err := h.LendBlob(ctx, id)
	if err != nil {
		return extension.OpenResult{}, err
	}
	data, err := os.ReadFile(file.Path)
	if err != nil || !filepath.IsAbs(file.Path) {
		return extension.OpenResult{}, fmt.Errorf("貸し出しパス %q: %v", file.Path, err)
	}
	if fromFile, err := io.ReadAll(file.File); err != nil || string(fromFile) != string(data) {
		return extension.OpenResult{}, fmt.Errorf("貸し出したファイルの読み取り: %q, %v", fromFile, err)
	}
	dir, err := h.WorkDir()
	if err != nil || !filepath.IsAbs(dir) {
		return extension.OpenResult{}, fmt.Errorf("作業ディレクトリ %q: %v", dir, err)
	}
	if again, err := h.WorkDir(); err != nil || again != dir {
		return extension.OpenResult{}, fmt.Errorf("同じ作業ディレクトリが使えない: %q, %v", again, err)
	}
	if err := os.Symlink(file.Path, filepath.Join(dir, "outside")); err != nil {
		return extension.OpenResult{}, err
	}
	if _, _, err := h.AdoptFile(ctx, "outside"); err == nil {
		return extension.OpenResult{}, errors.New("外を指すリンクを取り込めた")
	}
	if _, _, err := h.AdoptFile(ctx, "../x"); err == nil {
		return extension.OpenResult{}, errors.New("作業ディレクトリの外を取り込めた")
	}
	if err := os.Mkdir(filepath.Join(dir, "sub"), 0o700); err != nil {
		return extension.OpenResult{}, err
	}
	if err := os.WriteFile(filepath.Join(dir, "sub", "out"), append(data, '!'), 0o600); err != nil {
		return extension.OpenResult{}, err
	}
	sum, size, err := h.AdoptFile(ctx, "sub/out")
	if err != nil || size != int64(len(data)+1) {
		return extension.OpenResult{}, fmt.Errorf("AdoptFile: %q, %d, %v", sum, size, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "sub", "out")); !errors.Is(err, os.ErrNotExist) {
		return extension.OpenResult{}, fmt.Errorf("取り込んだファイルが残っている: %v", err)
	}
	return text(strings.Join([]string{sum, file.Path, dir}, "\n"))
}

func TestChildFiles(t *testing.T) {
	f := start(t, server.ChildExtension{Path: buildTestChild(t), Args: []string{"serve", name}})
	const input = "leased data"
	sum := fmt.Sprintf("%x", sha256.Sum256([]byte(input)))
	if resp := f.request(t.Context(), "PUT", "blobs/sha256/"+sum, input); resp.StatusCode >= 300 {
		t.Fatalf("PUT: %d", resp.StatusCode)
	}
	asset, err := f.client.CreateItem(t.Context(), connect.NewRequest(&pb.CreateItemRequest{
		Kind: pb.ItemKind_ITEM_KIND_ASSET, Content: &pb.RevisionContent{BlobSha256: sum},
	}))
	if err != nil {
		t.Fatal(err)
	}
	id := asset.Msg.GetRevision().GetId()
	item := f.mustCreate("files "+id, &pb.Link{
		Type: pb.LinkType_LINK_TYPE_DERIVED_FROM, Target: &pb.LinkTarget{Id: &pb.LinkTarget_RevisionId{RevisionId: id}},
	})
	output := input + "!"
	wantSum := fmt.Sprintf("%x", sha256.Sum256([]byte(output)))
	parts := strings.Split(f.wantOpen(item, 200, wantSum), "\n")
	if len(parts) != 3 || parts[0] != wantSum {
		t.Fatalf("貸し出しの結果: %q\n%s", parts, f.log.String())
	}
	resp := f.request(t.Context(), "GET", "blobs/sha256/"+wantSum, "")
	if got, err := io.ReadAll(resp.Body); err != nil || resp.StatusCode != 200 || string(got) != output {
		t.Errorf("取り込んだ blob の GET: %d, %q, %v", resp.StatusCode, got, err)
	}
	for _, path := range parts[1:] {
		eventually(t, fmt.Sprintf("貸し出しパス %q が片付いていない", path), func() bool {
			_, err := os.Stat(path)
			return errors.Is(err, os.ErrNotExist)
		})
	}
}

type closedLease struct{ extension.OpenHandle }

func (closedLease) WorkDir() (string, error) { return "", extension.ErrHandleClosed }

func TestClosedWorkDir(t *testing.T) {
	proxy, _ := newProxy(t, childextension.Config{}, os.Args[0], name)
	result, err := proxy.Open(t.Context(), extension.OpenRequest{Revision: revision("files closed"), Handle: closedLease{}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = result.Stream.Close() }()
}
