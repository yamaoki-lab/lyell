package itemstore

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"
)

func wantProgress(t *testing.T, s *Store, extension string, want Progress) {
	t.Helper()
	if got, err := s.Progress(context.Background(), extension); err != nil || got != want {
		t.Errorf("Progress(%q) = %+v, %v, want %+v", extension, got, err, want)
	}
}

func TestProgress_AdvancesUpToLatest(t *testing.T) {
	const name, other = "lyell.clock", "lyell.other"
	s := openRecordedStore(t, nil)
	ctx := context.Background()
	wantProgress(t, s, name, Progress{})
	if err := s.SetProcessed(ctx, name, 1); !errors.Is(err, ErrInvalid) {
		t.Errorf("何も記録していない時の SetProcessed(1) error = %v, want ErrInvalid", err)
	}
	items := createTestItems(t, s, 3)
	for _, tt := range []struct {
		number, want int64
		err          error
	}{
		{number: 0, want: 0},
		{number: 2, want: 2},
		{number: 1, want: 2}, // 戻らない
		{number: -1, want: 2, err: ErrInvalid},
		{number: 4, want: 2, err: ErrInvalid},
	} {
		if err := s.SetProcessed(ctx, name, tt.number); !errors.Is(err, tt.err) {
			t.Errorf("SetProcessed(%d) error = %v, want %v", tt.number, err, tt.err)
		}
		wantProgress(t, s, name, Progress{Processed: tt.want, Latest: 3})
	}
	wantProgress(t, s, other, Progress{Latest: 3})
	if err := s.SetProcessed(ctx, "invalid", 1); !errors.Is(err, ErrInvalid) {
		t.Errorf("拡張機能名の形式が不正な時の SetProcessed() error = %v, want ErrInvalid", err)
	}

	// 読み終えた最後の revision が報告の前に削除されても, 報告できる.
	deleteTestItem(t, s, items[2].ID)
	if err := s.SetProcessed(ctx, name, 3); err != nil {
		t.Errorf("削除された最後の番号の SetProcessed() error = %v, want nil", err)
	}
	wantProgress(t, s, name, Progress{Processed: 3, Latest: 3})

	// 番号が進まない報告は書き込まないので, 他の書き込みを待たない.
	if err := inTx(t, s, func(*sql.Tx) error {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		return s.SetProcessed(ctx, name, 3)
	}); err != nil {
		t.Errorf("書き込みトランザクション中の, 番号が進まない SetProcessed() error = %v, want nil", err)
	}
}

// 保存済みの番号を読んだ後, 書き込む前に, より大きい番号が保存されても戻さない.
func TestSetProcessed_ConcurrentReportsKeepLargest(t *testing.T) {
	const name = "lyell.clock"
	s := openRecordedStore(t, nil)
	createTestItems(t, s, 2)
	tx, err := s.write.Begin()
	if err != nil {
		t.Fatal(err)
	}
	// 別の処理が書き込み接続を持っている間に呼ぶと, 保存済みの番号 (無し) を読んだ後で待つ.
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := s.SetProcessed(context.Background(), name, 1); err != nil {
			t.Error(err)
		}
	})
	for s.write.Stats().WaitCount == 0 {
		time.Sleep(time.Millisecond)
	}
	if _, err := tx.Exec("INSERT INTO extension_progress (extension, number) VALUES (?, 2)", name); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	wantProgress(t, s, name, Progress{Processed: 2, Latest: 2})
}
