package server

import (
	"context"
	"errors"
	"fmt"
	"io/fs"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/internal/blobstore"
)

// close は, 貸し出しを終え, 貸し出したファイルと作業ディレクトリを削除する. 削除できなかったものは, 次の起動時に削除する.
func (h *openHandle) close() {
	h.handle.close()
	err := h.files.Close()
	var modified *blobstore.ModifiedError
	switch {
	case errors.As(err, &modified):
		h.service.log.Error("拡張機能が, 貸し出した blob を書き換えた", "extension", h.handle.extension, "sha256", modified.Sum.String(), "err", err)
	case err != nil:
		h.service.log.Warn("拡張機能に貸し出したファイルを片付けられなかった", "extension", h.handle.extension, "err", err)
	}
}

func (h *openHandle) LendBlob(ctx context.Context, revisionID string) (extension.LentFile, error) {
	sum, err := h.readBlob(revisionID)
	if err != nil {
		return extension.LentFile{}, err
	}
	f, err := h.files.Lend(ctx, sum)
	if errors.Is(err, fs.ErrNotExist) {
		err = fmt.Errorf("blob %s: %w", sum, extension.ErrNotOnMachine)
	}
	if err != nil {
		// Lease が閉じる前に readBlob が成功しても, Lend の時点では Lease が閉じていることがある.
		return extension.LentFile{}, leaseError(err)
	}
	return extension.LentFile{Path: f.Path, File: f.File}, nil
}

func (h *openHandle) WorkDir() (string, error) {
	dir, err := h.files.WorkDir()
	return dir, leaseError(err)
}

func (h *openHandle) AdoptFile(ctx context.Context, name string) (string, int64, error) {
	sum, size, err := h.files.Adopt(ctx, name)
	if err != nil {
		return "", 0, leaseError(err)
	}
	return sum.String(), size, nil
}

// leaseError は, 貸し出しが終わった場合のエラーを, ハンドルの他のメソッドと同じにする.
func leaseError(err error) error {
	if errors.Is(err, blobstore.ErrLeaseClosed) {
		return extension.ErrHandleClosed
	}
	return err
}
