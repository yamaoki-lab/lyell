package server

import (
	"database/sql"
	"testing"

	"github.com/google/uuid"

	"github.com/yamaoki-lab/lyell/extension"
	"github.com/yamaoki-lab/lyell/gen/lyell/api/v1alpha1/apiv1alpha1connect"
)

func TestHasRecordedAfter_DeletedRevision(t *testing.T) {
	const name = "lyell.clock"
	ext := newSubscribingExtension()
	dir := t.TempDir()
	cfg := Config{DBPath: dir + "/lyell.db", BlobDir: dir + "/blobs", Extensions: []extension.Registration{{Name: name, Extension: ext}}}
	s, hs := startTestServerWithConfig(t, cfg)
	reader := ext.reader.(*recordedReader)
	want := func(when string, number int64, want bool) {
		t.Helper()
		if got, err := reader.HasRecordedAfter(t.Context(), number); err != nil || got != want {
			t.Errorf("%s: HasRecordedAfter(%d) = %t, %v, want %t", when, number, got, err, want)
		}
	}
	want("記録の前", 0, false)
	asset := createItem(t, s, apiv1alpha1connect.NewItemServiceClient(hs.Client(), hs.URL), "a").GetRevision()
	want("記録の後", 0, true)
	want("最後の番号より後", 1, false)

	// 削除する API はまだ無いので, DB から直接削除する.
	db, err := sql.Open("sqlite", cfg.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	id := uuid.MustParse(asset.GetId())
	if _, err := db.Exec("DELETE FROM revisions WHERE id = ?", id[:]); err != nil {
		t.Fatal(err)
	}
	want("削除の後", 0, false)
	// 最後に割り当てた番号は残るので, Progress では未処理の revision の有無は分からない.
	wantReaderProgress(t, reader, extension.Progress{Latest: 1})
}
